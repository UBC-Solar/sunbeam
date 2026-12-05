import math
from datetime import datetime, timedelta, timezone

import pytest

from db.telemetrydb.reader import IngressError, IngressInterrupted, TelemetryReader
from stage.context import StageContext
from stage.stage import HealthIssue
from stage.v3_0.ingress import Ingress
from state.frame import FrameView
from tests.infrastructure.conftest import FakeClock

T0 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


class FakeInflux:
    """ A WindowQuery over fixed points, recording what was asked for. """

    def __init__(self, points):
        self.points = sorted(points, key=lambda point: point[1])
        self.windows = []
        self.failures = []

    def __call__(self, start, stop):
        self.windows.append((start, stop))
        if self.failures:
            raise self.failures.pop(0)
        return [point for point in self.points if start <= point[1] < stop]


def make_reader(points, *, now=at(3600), **kwargs):
    influx = FakeInflux(points)
    clock = FakeClock()
    kwargs.setdefault("sleep", clock.sleep)
    kwargs.setdefault("monotonic", clock.monotonic)
    reader = TelemetryReader(["a", "b"], influx, start=T0, now=lambda: now, **kwargs)
    return reader, influx


def test_latest_is_the_last_point_in_the_window():
    reader, _ = make_reader([("a", at(0.01), 1.0), ("a", at(0.05), 2.0), ("a", at(0.1), 3.0), ("b", at(0.25), 9.0)])

    assert reader.latest(["a", "b"], at(0.0), at(0.1)) == {"a": 2.0, "b": None}
    assert reader.latest(["a", "b"], at(0.1), at(0.2)) == {"a": 3.0, "b": None}
    assert reader.latest(["a", "b"], at(0.2), at(0.3)) == {"a": None, "b": 9.0}


def test_catching_up_reads_a_chunk_per_query():
    points = [("a", at(i / 10 + 0.05), float(i)) for i in range(100)]
    reader, influx = make_reader(points, max_chunk_s=4.0)

    for tick in range(1, 101):
        assert reader.latest(["a"], at((tick - 1) / 10), at(tick / 10)) == {"a": float(tick - 1)}

    assert influx.windows == [(at(0), at(4)), (at(4), at(8)), (at(8), at(12))]


def test_live_reads_only_up_to_the_delay_behind_now():
    """ So points still on their way into InfluxDB aren't skipped past. """
    reader, influx = make_reader([], now=at(10.5), live_delay_s=1.0)

    reader.latest(["a"], at(8.9), at(9.0))
    assert influx.windows == [(at(0), at(9.5))]

    # Asked for more than has settled: reads exactly as far as asked
    reader.latest(["a"], at(9.5), at(9.9))
    assert influx.windows[-1] == (at(9.5), at(9.9))


def test_a_failed_query_is_retried_so_an_outage_isnt_missing_data():
    reader, influx = make_reader([("a", at(0.05), 1.0)])
    influx.failures = [TimeoutError("slow"), ConnectionError("down")]

    assert reader.latest(["a"], at(0), at(0.1)) == {"a": 1.0}
    assert len(influx.windows) == 3 and len(set(influx.windows)) == 1


def test_a_rejected_query_or_a_long_outage_fails():
    class Rejected(Exception):
        status = 401

    reader, influx = make_reader([])
    influx.failures = [Rejected("bad token")]
    with pytest.raises(IngressError, match="refused"):
        reader.latest(["a"], at(0), at(0.1))

    reader, influx = make_reader([], outage_limit_s=5.0)
    influx.failures = [TimeoutError("slow")] * 100
    with pytest.raises(IngressError, match="failing for 5 s"):
        reader.latest(["a"], at(0), at(0.1))


def test_a_stop_request_interrupts_retrying():
    reader, influx = make_reader([], should_stop=lambda: True)
    influx.failures = [TimeoutError("slow")] * 100
    with pytest.raises(IngressInterrupted):
        reader.latest(["a"], at(0), at(0.1))


def make_ingress(points, *, live=False, **kwargs):
    reader, _ = make_reader(points)
    context = StageContext(event_name="e", event_start=T0, is_live=lambda: live)
    return Ingress(context, output_signals=["a", "b"], frequency=10, reader=reader, **kwargs)


def run_at(ingress, seconds):
    return dict(ingress.run(FrameView(at(seconds))))


def test_ingress_identity_comes_from_its_frequency():
    ingress = make_ingress([])
    assert (ingress.stage_name, ingress.trigger.hz, ingress.outputs) == ("Ingress_10Hz", 10, ["a", "b"])


def nan_signals(outputs):
    return sorted(signal for signal, value in outputs.items() if math.isnan(value))


def test_a_signal_without_a_point_in_the_period_is_nan():
    ingress = make_ingress([("a", at(0.05), 1.0), ("b", at(0.05), 2.0), ("a", at(0.15), 3.0)])

    assert run_at(ingress, 0.1) == {"a": 1.0, "b": 2.0}
    # No holding: b has no point in [0.1, 0.2)
    outputs = run_at(ingress, 0.2)
    assert outputs["a"] == 3.0 and nan_signals(outputs) == ["b"]
    assert nan_signals(run_at(ingress, 0.3)) == ["a", "b"]


def test_only_a_long_gap_is_reported_once_and_its_end_too(caplog):
    points = [("a", at(0.05), 1.0), ("b", at(0.05), 2.0), ("a", at(0.55), 1.0), ("a", at(15.05), 4.0)]
    points += [("b", at(tick / 10 + 0.05), 2.0) for tick in range(1, 200)]
    ingress = make_ingress(points)

    with caplog.at_level("INFO"):
        for tick in range(1, 101):  # 10 s
            run_at(ingress, tick / 10)
        # a's gap started after its point at 0.55, so it's not 10 s long yet
        assert "No data" not in caplog.text
        for tick in range(101, 152):
            run_at(ingress, tick / 10)

    assert caplog.text.count("No data for a since 12:00:00.600") == 1
    assert "Data again for a, after 14 s without" in caplog.text
    assert "b" not in "".join(record.getMessage() for record in caplog.records)


def test_a_long_gap_is_a_health_issue_until_the_signal_has_data_again():
    points = [("a", at(0.05), 1.0), ("b", at(0.05), 2.0), ("a", at(15.05), 4.0)]
    points += [("b", at(tick / 10 + 0.05), 2.0) for tick in range(1, 200)]
    ingress = make_ingress(points)

    for tick in range(1, 100):
        run_at(ingress, tick / 10)
    assert ingress.health() == []
    for tick in range(100, 120):
        run_at(ingress, tick / 10)
    assert ingress.health() == [HealthIssue("a", "No data", at(0.1))]
    for tick in range(120, 152):
        run_at(ingress, tick / 10)
    assert ingress.health() == []


def test_signals_whose_gaps_start_together_are_logged_together(caplog):
    ingress = make_ingress([])
    with caplog.at_level("INFO"):
        for tick in range(1, 120):
            run_at(ingress, tick / 10)
    assert [record.getMessage() for record in caplog.records] == ["No data for a, b since 12:00:00.000."]


def test_a_long_gap_is_a_warning_when_live(caplog):
    ingress = make_ingress([], live=True)
    for tick in range(1, 120):
        run_at(ingress, tick / 10)
    assert [record.levelname for record in caplog.records] == ["WARNING"]


def test_a_resumed_ingress_remembers_a_gap_that_began_before_it():
    ingress = make_ingress([])
    for tick in range(1, 50):
        run_at(ingress, tick / 10)

    resumed = make_ingress([])
    resumed.memory.restore(ingress.memory.snapshot())
    assert resumed.memory.missing_since["a"] == at(0)
