import datetime as dt
import heapq
import time
from collections.abc import Callable, Iterable
from typing import Any

from db.timeutil import utcnow
from pipeline.protocols import RunnablePipeline, ScheduledRun, SchedulerObserver

# The longest single sleep while waiting for a tick, so a stop request is noticed promptly
MAX_SLEEP_S = 0.25
# How far behind the wall clock a run can fall before it counts as catching up rather than live
CATCH_UP_THRESHOLD_S = 5.0

OutputHandler = Callable[[RunnablePipeline, Any, dt.datetime], None]
TickHandler = Callable[[dt.datetime], None]


def _tick_us(index: int, frequency: float) -> int:
    """ Tick ``index`` of a pipeline's grid, in microseconds after the anchor. Computed from the index rather than
    by adding periods, so a rate like 3 Hz doesn't drift. """
    return round(index * 1_000_000 / frequency)


def first_whole_second(moment: dt.datetime) -> dt.datetime:
    """ ``moment``, rounded up to a whole second. """
    return moment if moment.microsecond == 0 else moment.replace(microsecond=0) + dt.timedelta(seconds=1)


class Scheduler:
    """
    Runs pipelines through event time. Each pipeline ticks on a fixed grid from ``anchor`` (anchor + period, anchor +
    2 periods, ...), and a tick is due once the wall clock passes it (plus ``live_delay_s``). So there is one way of
    running: ticks already in the past run back to back, which is how a past event is processed, and how a worker
    that starts (or resumes) late catches up; once the next tick is in the future the scheduler sleeps until it's
    due, and the run is live.

    The grid depends only on the anchor, so a run resumed with ``after`` produces exactly the timestamps the
    original would have.
    """

    def __init__(
            self,
            pipelines: Iterable[RunnablePipeline],
            observer: SchedulerObserver | None = None,
            *,
            anchor: dt.datetime,
            after: dt.datetime | None = None,
            end: dt.datetime | None = None,
            live_delay_s: float = 0.0,
            now: Callable[[], dt.datetime] = utcnow,
            sleep: Callable[[float], None] = time.sleep,
            monotonic_ns: Callable[[], int] = time.monotonic_ns,
    ):
        """
        :param pipelines: In the order those due at the same instant should run
        :param anchor: Where every pipeline's grid starts; the first tick is one period later
        :param after: Only run ticks later than this (a checkpoint's watermark); defaults to the anchor
        :param end: Stop once the next tick would be later than this; None to run until stopped
        """
        self._heap: list[ScheduledRun] = []
        self._observer = observer
        self._anchor = anchor
        self._end = end
        self._live_delay = dt.timedelta(seconds=live_delay_s)
        self._now = now
        self._sleep = sleep
        self._monotonic_ns = monotonic_ns

        # Whether the last tick had to be waited for, i.e. the run has caught up with the wall clock
        self.live = False
        # The latest instant at which every due pipeline has run, which is where a run can be resumed from
        self.watermark: dt.datetime | None = None

        after_us = max(0, round(((after or anchor) - anchor).total_seconds() * 1_000_000))
        for order, pipeline in enumerate(pipelines):
            if pipeline.frequency <= 0:
                raise ValueError(f"Pipeline frequency must be positive: {pipeline.frequency}")

            # The first tick later than `after`
            index = int(after_us * pipeline.frequency / 1_000_000) + 1
            while index > 1 and _tick_us(index - 1, pipeline.frequency) > after_us:
                index -= 1
            while _tick_us(index, pipeline.frequency) <= after_us:
                index += 1

            heapq.heappush(self._heap, ScheduledRun(_tick_us(index, pipeline.frequency), order, pipeline, index))

    def _timestamp(self, tick_us: int) -> dt.datetime:
        return self._anchor + dt.timedelta(microseconds=tick_us)

    @property
    def next_timestamp(self) -> dt.datetime | None:
        return self._timestamp(self._heap[0].next_run_us) if self._heap else None

    def behind_s(self) -> float:
        """ How far the next tick is behind the wall clock; negative while waiting for it. """
        next_timestamp = self.next_timestamp
        if next_timestamp is None:
            return 0.0
        return (self._now() - (next_timestamp + self._live_delay)).total_seconds()

    def _wait_for(self, timestamp: dt.datetime, should_stop: Callable[[], bool] | None) -> float | None:
        """ Sleep until the tick at ``timestamp`` is due.

        :return float | None: How late it's starting, in seconds; None if a stop was requested first
        """
        while True:
            wait_s = ((timestamp + self._live_delay) - self._now()).total_seconds()
            if wait_s <= 0:
                if -wait_s > CATCH_UP_THRESHOLD_S:
                    self.live = False
                return -wait_s

            self.live = True
            if should_stop is not None and should_stop():
                return None

            start_ns = self._monotonic_ns()
            self._sleep(min(wait_s, MAX_SLEEP_S))
            if self._observer is not None:
                self._observer.on_idle(self._monotonic_ns() - start_ns)

    def run_once(self, state: Any, on_output: OutputHandler | None = None, late_s: float = 0.0) -> dt.datetime:
        """ Runs the next scheduled pipeline, without waiting for it to be due.

        :return datetime: The timestamp it ran at
        """
        scheduled = heapq.heappop(self._heap)
        timestamp = self._timestamp(scheduled.next_run_us)
        pipeline_name = scheduled.pipeline.name

        if self._observer is not None:
            # While catching up everything is "late" by design, which isn't what lateness is meant to show
            self._observer.on_pipeline_start(pipeline_name, int(late_s * 1_000_000_000) if self.live else 0)

        run_start_ns = self._monotonic_ns()
        try:
            for frame in scheduled.pipeline.run(state, timestamp):
                if on_output is not None:
                    write_start_ns = self._monotonic_ns()
                    on_output(scheduled.pipeline, frame, timestamp)
                    if self._observer is not None:
                        self._observer.on_writer_done(self._monotonic_ns() - write_start_ns)
        finally:
            if self._observer is not None:
                self._observer.on_pipeline_done(pipeline_name, self._monotonic_ns() - run_start_ns)

        scheduled.index += 1
        scheduled.next_run_us = _tick_us(scheduled.index, scheduled.pipeline.frequency)
        heapq.heappush(self._heap, scheduled)

        return timestamp

    def run(
            self,
            state: Any,
            on_output: OutputHandler | None = None,
            on_tick: TickHandler | None = None,
            *,
            should_stop: Callable[[], bool] | None = None,
    ) -> bool:
        """
        Run pipelines until ``should_stop`` returns True or the next tick falls after ``end``. A stop is only acted
        on between instants, once every pipeline due at the current one has run, so ``watermark`` is always somewhere
        the run can be resumed from.

        :param on_output: Called with every frame a pipeline yields
        :param on_tick: Called after every instant, with its timestamp
        :return bool: True if the end was reached, False if stopped first
        """
        while self._heap:
            timestamp = self._timestamp(self._heap[0].next_run_us)
            if self._end is not None and timestamp > self._end:
                return True
            if should_stop is not None and should_stop():
                return False

            late_s = self._wait_for(timestamp, should_stop)
            if late_s is None:
                return False

            # Everything due at this instant
            while self._heap and self._timestamp(self._heap[0].next_run_us) == timestamp:
                self.run_once(state, on_output, late_s)

            self.watermark = timestamp
            if on_tick is not None:
                on_tick(timestamp)

        return True
