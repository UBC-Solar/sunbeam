import logging
import queue
import threading
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from state.frame import FrameView

# Typing-only: importing pipeline.protocols at runtime would be circular,
# since pipeline/__init__ imports the executor, which imports this module.
if TYPE_CHECKING:
    from pipeline.protocols import BatchWriter, Checkpoint, LogEntry

logger = logging.getLogger("sunbeam.worker.writer")


class Stop:
    """ Queue sentinel telling the writer thread to flush and exit. """


class Checkpoint:
    def __init__(self, checkpoint: "Checkpoint"):
        self.checkpoint = checkpoint


class Log:
    def __init__(self, entry: "LogEntry"):
        self.entry = entry


_STOP = Stop()


class WriterThreadError(RuntimeError):
    """ Raised on the caller's thread when the background writer thread has died. """


class QueuedEventWriter:
    """
    Puts a bounded queue and a background thread in front of a BatchWriter, so the scheduler thread never waits on
    the database.

    Nothing is dropped: if the database can't keep up and the queue fills, write_frame blocks the caller, and
    stats() shows the pressure long before that. A batch the database didn't take because it went away (a restart,
    a dropped connection) is sent again until it does, for up to ``max_outage_s``; the worker falls behind
    meanwhile, and catches up after. If the writer thread dies for good, the next write or close raises
    WriterThreadError.

    A checkpoint is written in the same transaction as every frame queued before it, so what's stored never claims
    more than is there.
    """

    def __init__(
            self,
            event_writer: "BatchWriter",
            batch_size: int = 1000,
            flush_interval_s: float = 0.1,
            *,
            max_outage_s: float = 600.0,
            close_grace_s: float = 20.0,
            sleep: Callable[[float], None] = time.sleep,
            monotonic: Callable[[], float] = time.monotonic,
    ):
        """
        :param max_outage_s: How long to keep retrying a batch before giving up on the run
        :param close_grace_s: The same once close() has been called, when someone is waiting for the worker to exit
        """
        self._event_writer = event_writer
        self._queue: queue.Queue = queue.Queue(maxsize=10_000)
        self._batch_size = batch_size
        self._flush_interval_s = flush_interval_s
        self._max_outage_s = max_outage_s
        self._close_grace_s = close_grace_s
        self._sleep = sleep
        self._monotonic = monotonic
        self._error: BaseException | None = None
        self._closed = False

        self._frames_enqueued = 0
        self._frames_written = 0
        self._batches_flushed = 0
        self._queue_high_water = 0
        self._flush_ns_total = 0
        self._flush_ns_max = 0
        self._retries = 0

        self._thread = threading.Thread(target=self._run, name="sunbeam-writer", daemon=True)
        self._thread.start()

    def write_frame(self, frame: FrameView) -> None:
        # Fast path for scheduler thread
        self._put(frame)

        self._frames_enqueued += 1
        depth = self._queue.qsize()
        if depth > self._queue_high_water:
            self._queue_high_water = depth

    def write_checkpoint(self, checkpoint: "Checkpoint") -> None:
        self._put(Checkpoint(checkpoint))

    def write_log(self, entry: "LogEntry") -> None:
        """ Never blocks or raises (it's called from logging, on any thread): with the queue full, the entry is
        dropped. """
        try:
            self._queue.put_nowait(Log(entry))
        except queue.Full:
            pass

    def stats(self) -> dict:
        batches = self._batches_flushed
        return {
            "queue_depth": self._queue.qsize(),
            "queue_capacity": self._queue.maxsize,
            "queue_high_water": self._queue_high_water,
            "frames_enqueued": self._frames_enqueued,
            "frames_written": self._frames_written,
            "batches_flushed": batches,
            "avg_flush_ms": (self._flush_ns_total / batches / 1e6) if batches else 0.0,
            "max_flush_ms": self._flush_ns_max / 1e6,
            "retries": self._retries,
        }

    def close(self, timeout_s: float | None = None) -> None:
        """
        Flush anything still queued, stop the background thread, and close the
        underlying writer. Safe to call more than once.

        :param float | None timeout_s: How long to wait for the flush; None (the default) waits until everything
            is written
        :raises WriterThreadError: The writer thread died, so some frames were not written
        """
        if self._closed:
            return
        self._closed = True

        try:
            if self._thread.is_alive() and self._error is None:
                self._put(_STOP)
            self._thread.join(timeout=timeout_s)
        finally:
            try:
                self._event_writer.close()
            except Exception:
                # Only gives the event up early; it frees itself once this worker has been silent for a while
                logger.warning("Couldn't release the event", exc_info=True)
        self._raise_if_failed()

    def _put(self, item) -> None:
        # A plain put() would block forever on a full queue if the writer thread has died, so keep checking on it
        while True:
            self._raise_if_failed()
            try:
                self._queue.put(item, timeout=1.0)
                return
            except queue.Full:
                continue

    def _raise_if_failed(self) -> None:
        if self._error is not None:
            raise WriterThreadError(
                f"Database writer thread failed ({type(self._error).__name__}: {self._error}); "
                f"queued frames were not written"
            ) from self._error

    def _flush(self, frames: list, checkpoint: "Checkpoint | None", logs: list) -> None:
        start_ns = time.monotonic_ns()
        first_failure: float | None = None
        delay_s = 0.5

        while True:
            try:
                self._event_writer.write_batch(frames, checkpoint, logs)
                break
            except Exception as exc:
                if not self._event_writer.is_retryable(exc):
                    raise
                now = self._monotonic()
                first_failure = now if first_failure is None else first_failure
                if now - first_failure > (self._close_grace_s if self._closed else self._max_outage_s):
                    raise
                self._retries += 1
                logger.warning("Database write failed; retrying in %.1f s: %s", delay_s, exc)
                self._sleep(delay_s)
                delay_s = min(delay_s * 2, 10.0)

        elapsed_ns = time.monotonic_ns() - start_ns
        self._frames_written += len(frames)
        self._batches_flushed += 1
        self._flush_ns_total += elapsed_ns
        if elapsed_ns > self._flush_ns_max:
            self._flush_ns_max = elapsed_ns

    def _run(self) -> None:
        try:
            self._write_until_stopped()
        except BaseException as e:
            self._error = e
            logger.error("Database writer thread failed", exc_info=True)

    def _keep_alive(self) -> None:
        try:
            self._event_writer.keep_alive()
        except Exception as exc:
            if not self._event_writer.is_retryable(exc):
                raise

    def _write_until_stopped(self) -> None:
        frames: list[FrameView] = []
        logs: list = []
        last_flush = time.monotonic()

        while True:
            timeout = max(0.0, self._flush_interval_s - (time.monotonic() - last_flush))

            try:
                item = self._queue.get(timeout=timeout)
            except queue.Empty:
                item = None

            if isinstance(item, Log):
                logs.append(item.entry)
                continue

            if isinstance(item, FrameView):
                frames.append(item)
                if len(frames) < self._batch_size:
                    continue

            checkpoint = item.checkpoint if isinstance(item, Checkpoint) else None
            if frames or logs or checkpoint is not None:
                self._flush(frames, checkpoint, logs)
                frames, logs = [], []
            elif item is None:
                self._keep_alive()

            if isinstance(item, Stop):
                return

            # Reset even when nothing was flushed, otherwise the timeout stays at 0 and this loop busy-spins
            last_flush = time.monotonic()
