from datetime import datetime, timedelta, timezone

import pytest

from pipeline.scheduler import Scheduler, first_whole_second
from tests.infrastructure.conftest import FakeClock, FakePipeline

ANCHOR = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)


def make(pipelines, clock, **kwargs):
    kwargs.setdefault("anchor", ANCHOR)
    return Scheduler(pipelines, now=clock.now, sleep=clock.sleep, monotonic_ns=clock.monotonic_ns, **kwargs)


def offsets(pipeline):
    return [(timestamp - ANCHOR).total_seconds() for timestamp in pipeline.run_timestamps]


def test_ticks_fall_on_the_grid_from_the_anchor():
    """ The first tick is one period after the anchor, and a rate like 3 Hz doesn't drift. """
    clock = FakeClock(wall_start=ANCHOR + timedelta(hours=1))
    fast, thirds = FakePipeline("fast", 10), FakePipeline("thirds", 3)

    finished = make([fast, thirds], clock, end=ANCHOR + timedelta(seconds=2)).run(state=None)

    assert finished is True
    assert offsets(fast)[:3] == [0.1, 0.2, 0.3] and fast.run_count == 20
    assert offsets(thirds) == [0.333333, 0.666667, 1.0, 1.333333, 1.666667, 2.0]


def test_past_ticks_run_without_sleeping_and_future_ones_are_waited_for():
    """ One scheduler does both: it catches up through the past, then follows the wall clock. """
    clock = FakeClock(wall_start=ANCHOR + timedelta(seconds=10))
    pipeline = FakePipeline("p", 1)
    scheduler = make([pipeline], clock, end=ANCHOR + timedelta(seconds=13))
    seen = []

    scheduler.run(state=None, on_tick=lambda timestamp: seen.append((timestamp, clock.now(), scheduler.live)))

    # Ticks 1..10 were already due: no time passed. 11..13 each waited for their second.
    assert all(wall == ANCHOR + timedelta(seconds=10) for _, wall, _ in seen[:10])
    assert [live for _, _, live in seen] == [False] * 10 + [True] * 3
    assert seen[-1][1] == ANCHOR + timedelta(seconds=13)


def test_live_delay_keeps_the_run_behind_the_wall_clock():
    clock = FakeClock(wall_start=ANCHOR)
    pipeline = FakePipeline("p", 1)
    walls = []

    make([pipeline], clock, end=ANCHOR + timedelta(seconds=2), live_delay_s=1.5).run(
        state=None, on_tick=lambda timestamp: walls.append(clock.now() - timestamp),
    )

    assert walls == [timedelta(seconds=1.5)] * 2


def test_resuming_after_a_watermark_continues_the_same_grid():
    clock = FakeClock(wall_start=ANCHOR + timedelta(hours=1))
    whole = [FakePipeline("a", 10), FakePipeline("b", 3)]
    make(whole, clock, end=ANCHOR + timedelta(seconds=3)).run(state=None)

    watermark = ANCHOR + timedelta(seconds=1.3)
    resumed = [FakePipeline("a", 10), FakePipeline("b", 3)]
    make(resumed, clock, after=watermark, end=ANCHOR + timedelta(seconds=3)).run(state=None)

    for original, rerun in zip(whole, resumed):
        assert rerun.run_timestamps == [t for t in original.run_timestamps if t > watermark]


def test_pipelines_due_at_the_same_instant_run_in_the_order_given():
    clock = FakeClock(wall_start=ANCHOR + timedelta(hours=1))
    order = []

    class Recording(FakePipeline):
        def run(self, state, timestamp):
            order.append((timestamp, self.name))
            return super().run(state, timestamp)

    make([Recording("ingress", 1), Recording("compute", 2)], clock, end=ANCHOR + timedelta(seconds=1)).run(state=None)

    assert [name for _, name in order] == ["compute", "ingress", "compute"]


def test_a_stop_is_only_acted_on_between_instants_and_sets_the_watermark():
    clock = FakeClock(wall_start=ANCHOR + timedelta(hours=1))
    first, second = FakePipeline("first", 1), FakePipeline("second", 1)
    scheduler = make([first, second], clock)

    # Asked to stop as soon as anything has run: the instant must still complete
    finished = scheduler.run(state=None, should_stop=lambda: first.run_count >= 2)

    assert finished is False
    assert first.run_count == second.run_count == 2
    assert scheduler.watermark == ANCHOR + timedelta(seconds=2)


def test_a_stop_interrupts_waiting_for_a_future_tick():
    clock = FakeClock(wall_start=ANCHOR)
    pipeline = FakePipeline("p", 0.001)  # Not due for 1000 s
    stop_after = clock.now() + timedelta(seconds=1)

    finished = make([pipeline], clock).run(state=None, should_stop=lambda: clock.now() >= stop_after)

    assert finished is False and pipeline.run_count == 0
    assert clock.now() < ANCHOR + timedelta(seconds=2)


def test_lateness_is_only_reported_when_live():
    class Observer:
        def __init__(self):
            self.late = []

        def on_idle(self, ns): ...
        def on_pipeline_done(self, name, ns): ...
        def on_writer_done(self, ns): ...

        def on_pipeline_start(self, name, late_ns):
            self.late.append(late_ns)

    clock = FakeClock(wall_start=ANCHOR + timedelta(seconds=100))
    observer = Observer()
    make([FakePipeline("p", 1)], clock, observer=observer, end=ANCHOR + timedelta(seconds=102)).run(state=None)

    # 100 ticks of catching up (not "late"), then live and on time
    assert observer.late == [0] * 102


def test_outputs_and_errors_pass_through():
    clock = FakeClock(wall_start=ANCHOR + timedelta(hours=1))
    frames = []
    make([FakePipeline("p", 1, frames_per_run=2)], clock, end=ANCHOR + timedelta(seconds=2)).run(
        state=None, on_output=lambda pipeline, frame, timestamp: frames.append(frame),
    )
    assert len(frames) == 4

    with pytest.raises(RuntimeError, match="p failed"):
        make([FakePipeline("p", 1, fail_after=1)], clock).run(state=None)


def test_rejects_a_pipeline_without_a_rate():
    with pytest.raises(ValueError, match="positive"):
        make([FakePipeline("p", 0)], FakeClock())


def test_first_whole_second():
    assert first_whole_second(ANCHOR) == ANCHOR
    assert first_whole_second(ANCHOR + timedelta(microseconds=1)) == ANCHOR + timedelta(seconds=1)
