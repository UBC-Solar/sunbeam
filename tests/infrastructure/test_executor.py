import math
"""
The executor end to end, on SQLite with a fake InfluxDB: real stages, pipelines, scheduler, writer and checkpoints.
"""
from datetime import datetime, timedelta, timezone

import pytest
from data_tools.localization import CanonicalName as C
from sqlalchemy import select
from sqlalchemy.orm import Session

from config.events import EventConfig
from db.sunbeamdb.models import Event, EventCheckpoint, RunLog, Sample, Signal, Vehicle
from db.sunbeamdb.writer import EventBusy, EventWriter
from pipeline.checkpoint import ResumeError
from pipeline.pipeline import StageFailed
from pipeline.executor import Executor
from state.frame import Frame
from tests.infrastructure.conftest import FakeClock, FakeControl, FakeOutputManager

START = datetime(2024, 7, 16, 15, 0, 0, tzinfo=timezone.utc)
END = START + timedelta(seconds=20)


def at(seconds: float) -> datetime:
    return START + timedelta(seconds=seconds)


class Unauthorized(RuntimeError):
    status = 401


class FakeInflux:
    """ PackVoltage once a second and PackCurrent five times, as in 2024; ``until`` is where the data stops. """

    def __init__(self, until: float = 1e9):
        self.until = until
        self.fail_from: float | None = None
        self.queries = 0

    def __call__(self, start, stop):
        self.queries += 1
        if self.fail_from is not None and stop > at(self.fail_from):
            raise Unauthorized("unauthorized")

        points = []
        first, last = (start - START).total_seconds(), min((stop - START).total_seconds(), self.until)
        for second in range(max(int(first) - 1, 0), int(last) + 2):
            points.append((C.PackVoltage, at(second + 0.5), 100.0 + second))
            for fifth in range(5):
                points.append((C.PackCurrent, at(second + fifth / 5 + 0.1), 10.0 + fifth))
        return [point for point in points if start <= point[1] < stop and point[1] < at(self.until)]


def make_event(engine, *, stages=("PackPower", "IntegratedPackPower"), ends_at=END, name="race") -> EventConfig:
    with Session(engine) as session:
        vehicle = session.scalar(select(Vehicle)) or Vehicle(name="car")
        session.add(vehicle)
        session.flush()
        session.add(Event(
            name=name, vehicle_id=vehicle.id, starts_at=START, ends_at=ends_at, pipeline_edition="v3_0",
            stages=list(stages),
        ))
        session.commit()
    return EventConfig(
        name=name, description=None, stages=list(stages), pipeline_edition="v3_0", starts_at=START, ends_at=ends_at,
    )


class RunControl(FakeControl):
    manager: "StopAt"


class StopAt(FakeOutputManager):
    """ Asks the worker to stop once it has processed a given event time, like the server would. """

    def __init__(self, control, stop_at=None):
        super().__init__()
        self.control, self.stop_at, self.timestamps = control, stop_at, []

    def on_tick(self, timestamp):
        super().on_tick(timestamp)
        self.timestamps.append(timestamp)
        if self.stop_at is not None and timestamp >= self.stop_at:
            self.control.request_stop()


def run(engine, event, *, influx=None, clock=None, stop_at=None, reprocess=False, **overrides):
    clock = clock or FakeClock(wall_start=START + timedelta(days=1))
    control = RunControl()
    manager = control.manager = StopAt(control, stop_at)
    overrides.setdefault("checkpoint_interval_s", 1e9)
    executor = Executor.from_event(
        event, engine, reprocess=reprocess, control=control, query=influx or FakeInflux(),
        now=clock.now, sleep=clock.sleep, monotonic_ns=clock.monotonic_ns, output_manager=manager, interactive=False,
        **overrides,
    )
    executor.run()
    return control


def samples(engine, event_name="race"):
    with Session(engine) as session:
        rows = session.execute(
            select(Signal.name, Sample.ts, Sample.value_f64)
            .join(Signal, Signal.id == Sample.signal_id).join(Event, Event.id == Sample.event_id)
            .where(Event.name == event_name).order_by(Sample.ts, Signal.name)
        ).all()
    return [(name, round((ts.replace(tzinfo=timezone.utc) - START).total_seconds(), 6), value) for name, ts, value in rows]


def checkpoint(engine):
    with Session(engine) as session:
        row = session.scalars(select(EventCheckpoint)).one()
        session.expunge(row)
        return row


def test_a_past_event_is_processed_to_its_end(engine):
    event = make_event(engine)
    control = run(engine, event)

    assert control.completions == [(True, "Event processed through 2024-07-16 15:00:20 UTC.")]
    assert control.started and control.stopped

    written = samples(engine)
    by_signal = {name: [(t, v) for n, t, v in written if n == name] for name in {n for n, _, _ in written}}
    # Telemetry lands on the tick after it arrived, with the tick's timestamp
    assert by_signal["PackVoltage"][:2] == [(1.0, 100.0), (2.0, 101.0)]
    assert by_signal["PackCurrent"][:2] == [(0.2, 10.0), (0.4, 11.0)]
    # PackPower waits for its first voltage, then runs at its own 5 Hz from the latest of each
    assert by_signal["PackPower"][0] == (1.0, 100.0 * 14.0)
    assert len(by_signal["PackPower"]) == len(by_signal["IntegratedPackPower"]) == 96
    assert max(t for _, t, _ in written) == 20.0

    row = checkpoint(engine)
    assert row.complete and row.owner is None
    assert row.watermark.replace(tzinfo=timezone.utc) == END


def test_a_stopped_run_resumes_to_exactly_what_an_uninterrupted_run_writes(engine):
    whole = make_event(engine, name="whole")
    run(engine, whole)

    event = make_event(engine)
    stopped = run(engine, event, stop_at=at(7.4))
    assert stopped.completions == [
        (False, "Worker stopped at 2024-07-16 15:00:07 UTC; the next run resumes from there."),
    ]
    row = checkpoint_of(engine, "race")
    assert not row.complete and row.watermark.replace(tzinfo=timezone.utc) == at(7.4)
    # What the stages remember is in the checkpoint
    assert row.state["memory"]["IntegratedPackPower"]["total_energy"] > 0

    resumed = run(engine, event)
    assert resumed.completions[0][0] is True
    assert resumed.manager.timestamps[0] == at(7.6)

    assert samples(engine, "race") == samples(engine, "whole")


def checkpoint_of(engine, event_name):
    with Session(engine) as session:
        row = session.scalars(
            select(EventCheckpoint).join(Event, Event.id == EventCheckpoint.event_id).where(Event.name == event_name)
        ).one()
        session.expunge(row)
        return row


def test_a_run_that_dies_resumes_from_its_last_checkpoint(engine):
    whole = make_event(engine, name="whole")
    run(engine, whole)

    event = make_event(engine)
    influx = FakeInflux()
    influx.fail_from = 12.0
    with pytest.raises(Exception, match="refused the query"):
        # Running live (so telemetry is read as it arrives, and fails partway), with a checkpoint every tick
        run(engine, event, influx=influx, checkpoint_interval_s=0, clock=FakeClock(wall_start=at(5)))
    died_at = checkpoint_of(engine, "race").watermark.replace(tzinfo=timezone.utc)
    assert START < died_at < END

    resumed = run(engine, event)
    assert resumed.manager.timestamps[0] > died_at
    # The same whether it was processed live, in one go afterwards, or some of each
    assert samples(engine, "race") == samples(engine, "whole")


def test_reprocess_starts_over_and_replaces_what_was_there(engine):
    event = make_event(engine)
    run(engine, event)
    before = samples(engine)

    again = run(engine, event)
    assert again.completions == [(True, "Event was already processed through 2024-07-16 15:00:20 UTC; reprocess to do it again.")]
    assert again.manager.ticks == 0

    redone = run(engine, event, reprocess=True)
    assert redone.manager.timestamps[0] == at(0.2)
    assert samples(engine) == before


def test_a_checkpoint_from_other_stages_is_refused_until_reprocessed(engine):
    event = make_event(engine)
    run(engine, event, stop_at=at(5))

    changed = EventConfig(**{**event.__dict__, "stages": ["PackPower"]})
    with pytest.raises(ResumeError, match=r"removed \['IntegratedPackPower'\].*reprocess"):
        run(engine, changed)

    # Refusing left the event resumable, and free for the next worker
    assert checkpoint(engine).owner is None
    assert run(engine, event).completions[0][0] is True


def test_an_event_can_only_have_one_worker(engine):
    event = make_event(engine)
    holder = EventWriter(event.name, engine)
    with pytest.raises(EventBusy):
        run(engine, event)
    holder.close()


def test_a_run_follows_the_wall_clock_once_it_has_caught_up(engine):
    """ An event with no end: catch up from its start, go live, and run until stopped. """
    event = make_event(engine, ends_at=None)
    clock = FakeClock(wall_start=at(10))
    control = run(engine, event, clock=clock, stop_at=at(13))

    assert control.completions == [(False, "Worker stopped at 2024-07-16 15:00:13 UTC; the next run resumes from there.")]
    # Ten seconds of catching up took no time; the last three were waited for, a second behind for telemetry to land
    assert clock.now() == at(14)
    assert not checkpoint(engine).complete

    later = FakeClock(wall_start=at(30))
    resumed = run(engine, event, clock=later, stop_at=at(31))
    assert resumed.manager.timestamps[0] == at(13.2)


def no_value(value) -> bool:
    """ A stored NaN; SQLite, which these tests use, keeps NaN as NULL. """
    return value is None or math.isnan(value)


def test_telemetry_that_stops_is_stored_as_nan_and_doesnt_fail(engine):
    # Telemetry stops halfway: ingress gives NaN from then on, which carries through PackPower
    past = make_event(engine, name="past")
    control = run(engine, past, influx=FakeInflux(until=10))
    assert control.completions[0][0] is True

    pack_power = [(t, value) for name, t, value in samples(engine, "past") if name == "PackPower"]
    assert all(not no_value(value) for t, value in pack_power if t < 9)
    assert all(no_value(value) for t, value in pack_power if t > 12)
    # IntegratedPackPower keeps its total through the gap
    assert not any(no_value(value) for name, _, value in samples(engine, "past") if name == "IntegratedPackPower")


def test_telemetry_that_has_stopped_is_reported_as_a_health_issue(engine):
    event = make_event(engine, name="past")
    clock = FakeClock(wall_start=START + timedelta(days=1))
    control = RunControl()
    control.manager = StopAt(control)
    executor = Executor.from_event(
        event, engine, control=control, query=FakeInflux(until=5), checkpoint_interval_s=1e9,
        now=clock.now, sleep=clock.sleep, monotonic_ns=clock.monotonic_ns, output_manager=control.manager,
        interactive=False,
    )
    executor.run()

    issues = executor._health()
    assert sorted(issue["subject"] for issue in issues) == ["PackCurrent", "PackVoltage"]
    assert {issue["problem"] for issue in issues} == {"No data"}
    assert all(issue["stage"].startswith("Ingress_") and issue["since"] for issue in issues)


def test_a_stage_that_raises_stops_the_run_for_a_developer_to_look_at(engine, monkeypatch):
    from stage.v3_0.integrated_pack_power import IntegratedPackPower

    original = IntegratedPackPower.run

    def broken(self, inputs):
        if inputs.timestamp >= at(15):
            self.context.log.warning("about to divide by zero")
            return Frame(inputs.timestamp, {C.IntegratedPackPower: 1 / 0})
        return original(self, inputs)

    monkeypatch.setattr(IntegratedPackPower, "run", broken)
    event = make_event(engine)
    with pytest.raises(StageFailed, match="Stage IntegratedPackPower failed at .* ZeroDivisionError"):
        run(engine, event, checkpoint_interval_s=0)

    # Everything before the failing tick is written, and a fixed stage resumes from the last checkpoint before it
    assert max(t for name, t, _ in samples(engine) if name == "IntegratedPackPower") < 15
    assert checkpoint(engine).watermark.replace(tzinfo=timezone.utc) < at(15)

    with Session(engine) as session:
        entries = session.scalars(select(RunLog).order_by(RunLog.id)).all()
    assert any("about to divide by zero" in entry.message and entry.data_ts is not None for entry in entries)
    assert any(entry.level == "ERROR" and "ZeroDivisionError" in entry.message and "Traceback" in entry.message
               for entry in entries)
