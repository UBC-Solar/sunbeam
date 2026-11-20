from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol


class RunnablePipeline(Protocol):
    frequency: float  # Hz
    name: str

    def run(self, state: Any, timestamp: datetime) -> Iterable[Any]: ...


@dataclass(order=True)
class ScheduledRun:
    # Microseconds of event time since the schedule's anchor
    next_run_us: int

    # Pipelines due at the same instant run in the order they were given
    order: int
    pipeline: RunnablePipeline = field(compare=False)

    # Which tick of the pipeline's grid this is: tick k is k / frequency after the anchor
    index: int = field(compare=False)


class SchedulerObserver(Protocol):
    def on_idle(self, ns: int) -> None: ...
    def on_pipeline_start(self, pipeline_name: str, late_ns: int) -> None: ...
    def on_pipeline_done(self, pipeline_name: str, elapsed_ns: int) -> None: ...
    def on_writer_done(self, elapsed_ns: int) -> None: ...


@dataclass(frozen=True)
class Checkpoint:
    """
    Where a run has got to: every tick up to and including ``watermark`` is done, and ``state`` is everything a
    worker needs to carry on from the next one (see pipeline/checkpoint.py). ``complete`` once the event's end is
    reached.
    """
    watermark: datetime
    state: dict
    complete: bool = False


@dataclass(frozen=True)
class LogEntry:
    """ Something worth keeping with the run: a warning or error, or anything a stage logged. """
    logged_at: datetime
    level: str
    source: str
    message: str
    data_ts: datetime | None = None


class FrameWriter(Protocol):
    """ Where a run's output goes. """

    def write_frame(self, frame: Any) -> None: ...
    def write_checkpoint(self, checkpoint: Checkpoint) -> None: ...
    def write_log(self, entry: LogEntry) -> None: ...
    def close(self) -> None: ...


class BatchWriter(Protocol):
    """ Persists a batch in one transaction: all of it, or none. """

    def write_batch(self, frames: list[Any], checkpoint: Checkpoint | None = None, logs: list[LogEntry] | None = None) -> None: ...
    def is_retryable(self, exc: BaseException) -> bool: ...
    def keep_alive(self) -> None: ...
    def close(self) -> None: ...
