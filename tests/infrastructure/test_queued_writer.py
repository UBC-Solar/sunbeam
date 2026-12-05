import threading
from datetime import datetime, timezone

import pytest

from db.sunbeamdb.queued_writer import QueuedEventWriter, WriterThreadError
from pipeline.protocols import Checkpoint, LogEntry
from state.frame import Frame
from tests.infrastructure.conftest import wait_until

T0 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)


class Outage(Exception):
    pass


class FakeBatchWriter:
    def __init__(self, failures=0, error=Outage("database is down")):
        self.batches = []
        self.failures = failures
        self.error = error
        self.keep_alives = 0
        self.closed = False
        self.gate = threading.Event()
        self.gate.set()

    def write_batch(self, frames, checkpoint=None, logs=None):
        self.gate.wait()
        if self.failures:
            self.failures -= 1
            raise self.error
        self.batches.append((list(frames), checkpoint, list(logs or [])))

    @staticmethod
    def is_retryable(exc):
        return isinstance(exc, Outage)

    def keep_alive(self):
        self.keep_alives += 1

    def close(self):
        self.closed = True

    @property
    def frames(self):
        return [frame for frames, _, _ in self.batches for frame in frames]


def frames(n):
    return [Frame(T0, {"speed": float(i)}) for i in range(n)]


def no_sleep(seconds):
    pass


def test_frames_are_written_in_order_and_close_waits_for_them():
    inner = FakeBatchWriter()
    writer = QueuedEventWriter(inner, batch_size=10)
    sent = frames(35)
    for frame in sent:
        writer.write_frame(frame)
    writer.close()

    assert inner.frames == sent and inner.closed
    stats = writer.stats()
    assert stats["frames_enqueued"] == stats["frames_written"] == 35 and stats["queue_depth"] == 0
    writer.close()  # Safe to repeat


def test_a_checkpoint_is_written_with_every_frame_queued_before_it():
    inner = FakeBatchWriter()
    inner.gate.clear()  # Hold the writer thread so everything is queued first
    writer = QueuedEventWriter(inner, batch_size=1000, flush_interval_s=60)
    before, after = frames(3), frames(2)
    checkpoint = Checkpoint(T0, {"k": 1})

    for frame in before:
        writer.write_frame(frame)
    writer.write_checkpoint(checkpoint)
    for frame in after:
        writer.write_frame(frame)
    inner.gate.set()
    writer.close()

    assert inner.batches[0][:2] == (before, checkpoint)
    assert inner.frames == before + after
    assert [batch[1] for batch in inner.batches].count(checkpoint) == 1


def test_a_batch_is_retried_while_the_database_is_away():
    inner = FakeBatchWriter(failures=3)
    writer = QueuedEventWriter(inner, sleep=no_sleep)
    sent = frames(5)
    for frame in sent:
        writer.write_frame(frame)
    writer.close()

    assert inner.frames == sent
    assert writer.stats()["retries"] == 3


def test_an_error_that_isnt_an_outage_kills_the_writer_and_surfaces_on_the_caller():
    inner = FakeBatchWriter(failures=1, error=KeyError("unknown signal"))
    writer = QueuedEventWriter(inner, flush_interval_s=0.01)
    writer.write_frame(frames(1)[0])

    assert wait_until(lambda: writer._error is not None)
    with pytest.raises(WriterThreadError, match="unknown signal"):
        writer.write_frame(frames(1)[0])
    with pytest.raises(WriterThreadError):
        writer.close()
    assert inner.closed


def test_an_outage_longer_than_the_limit_fails():
    clock = iter(range(0, 10_000_000, 100))
    inner = FakeBatchWriter(failures=10_000)
    writer = QueuedEventWriter(
        inner, flush_interval_s=0.01, max_outage_s=300, sleep=no_sleep, monotonic=lambda: next(clock),
    )
    writer.write_frame(frames(1)[0])

    assert wait_until(lambda: writer._error is not None)
    assert isinstance(writer._error, Outage)


def test_logs_are_written_and_never_block():
    inner = FakeBatchWriter()
    writer = QueuedEventWriter(inner)
    entry = LogEntry(T0, "WARNING", "stage", "message")
    writer.write_log(entry)
    writer.close()
    assert [log for _, _, logs in inner.batches for log in logs] == [entry]

    blocked = FakeBatchWriter()
    blocked.gate.clear()
    full = QueuedEventWriter(blocked)
    for _ in range(full._queue.maxsize + 50):
        full.write_log(entry)  # Dropped once full, rather than blocking whoever logged
    blocked.gate.set()
    full.close()


def test_an_idle_writer_keeps_its_claim_alive():
    inner = FakeBatchWriter()
    writer = QueuedEventWriter(inner, flush_interval_s=0.005)
    assert wait_until(lambda: inner.keep_alives >= 2)
    writer.close()
