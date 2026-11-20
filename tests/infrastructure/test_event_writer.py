from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from db.sunbeamdb.models import EventCheckpoint, RunLog, Sample, Signal
from db.sunbeamdb.writer import EventBusy, EventWriter, Superseded
from pipeline.protocols import Checkpoint, LogEntry
from state.frame import Frame

T0 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)


def frame(seconds, **values):
    return Frame(T0 + timedelta(seconds=seconds), values)


def samples(engine):
    with Session(engine) as session:
        rows = session.execute(
            select(Signal.name, Sample.ts, Sample.value_f64).join(Signal, Signal.id == Sample.signal_id)
            .order_by(Sample.ts, Signal.name)
        ).all()
    # SQLite drops the time zone
    return [(name, (ts.replace(tzinfo=timezone.utc) - T0).total_seconds(), value) for name, ts, value in rows]


def checkpoint_row(engine, seeded_event):
    with Session(engine) as session:
        row = session.get(EventCheckpoint, seeded_event.event_id)
        session.expunge(row)
        return row


def test_unknown_event_is_rejected(engine):
    with pytest.raises(ValueError, match="does not exist"):
        EventWriter("nope", engine)


def test_writes_values_at_the_frame_timestamp(engine, seeded_event):
    writer = EventWriter(seeded_event.event_name, engine)
    writer.write_batch([frame(0, speed=1.0, power=2.0), frame(1, speed=3.0)])

    assert samples(engine) == [("power", 0, 2.0), ("speed", 0, 1.0), ("speed", 1, 3.0)]


def test_writing_a_batch_twice_changes_nothing(engine, seeded_event):
    """ A retry after a failure whose outcome is unknown must be safe. """
    writer = EventWriter(seeded_event.event_name, engine)
    batch = [frame(0, speed=1.0), frame(1, speed=2.0)]
    writer.write_batch(batch)
    writer.write_batch(batch)

    assert samples(engine) == [("speed", 0, 1.0), ("speed", 1, 2.0)]


def test_a_run_replaces_older_samples_as_it_goes_not_up_front(engine, seeded_event):
    first = EventWriter(seeded_event.event_name, engine)
    first.write_batch([frame(t, speed=float(t)) for t in range(4)])
    first.close()

    second = EventWriter(seeded_event.event_name, engine, reprocess=True)
    # Claiming the event (and failing before writing) costs it nothing
    assert len(samples(engine)) == 4

    second.write_batch([frame(0.5, power=9.0)])
    assert samples(engine) == [("power", 0.5, 9.0), ("speed", 1, 1.0), ("speed", 2, 2.0), ("speed", 3, 3.0)]

    # Two frames of one tick split across batches: the second batch mustn't delete the first's
    second.write_batch([frame(2, speed=20.0)])
    second.write_batch([frame(2, power=21.0)])
    assert samples(engine) == [("power", 0.5, 9.0), ("power", 2, 21.0), ("speed", 2, 20.0), ("speed", 3, 3.0)]


def test_a_complete_checkpoint_removes_whatever_lies_past_the_end(engine, seeded_event):
    first = EventWriter(seeded_event.event_name, engine)
    first.write_batch([frame(t, speed=float(t)) for t in range(4)])
    first.close()

    second = EventWriter(seeded_event.event_name, engine, reprocess=True)
    second.write_batch([frame(1, speed=10.0)], Checkpoint(T0 + timedelta(seconds=1), {"k": 1}, complete=True))

    assert samples(engine) == [("speed", 1, 10.0)]
    row = checkpoint_row(engine, seeded_event)
    assert row.complete and row.state == {"k": 1}


def test_the_next_writer_resumes_from_the_checkpoint_and_keeps_what_it_covers(engine, seeded_event):
    first = EventWriter(seeded_event.event_name, engine)
    assert first.resume_from is None
    first.write_batch([frame(0, speed=0.0), frame(1, speed=1.0)], Checkpoint(T0 + timedelta(seconds=1), {"k": 1}))
    # Written after the checkpoint by a run that then died
    first.write_batch([frame(2, speed=2.0), frame(3, speed=3.0)])
    first.close()

    second = EventWriter(seeded_event.event_name, engine)
    assert second.resume_from == (T0 + timedelta(seconds=1), {"k": 1}, False)

    second.write_batch([frame(2, speed=22.0)])
    assert samples(engine) == [("speed", 0, 0.0), ("speed", 1, 1.0), ("speed", 2, 22.0), ("speed", 3, 3.0)]


def test_reprocess_ignores_the_checkpoint_and_forgets_it_on_the_first_write(engine, seeded_event):
    first = EventWriter(seeded_event.event_name, engine)
    first.write_batch([frame(0, speed=0.0)], Checkpoint(T0, {"k": 1}))
    first.close()

    second = EventWriter(seeded_event.event_name, engine, reprocess=True)
    assert second.resume_from is None
    assert checkpoint_row(engine, seeded_event).state == {"k": 1}

    second.write_batch([frame(0, speed=5.0)])
    row = checkpoint_row(engine, seeded_event)
    assert row.watermark is None and row.state is None


def test_only_one_writer_at_a_time(engine, seeded_event):
    first = EventWriter(seeded_event.event_name, engine)
    with pytest.raises(EventBusy, match="Another worker is writing"):
        EventWriter(seeded_event.event_name, engine)

    first.close()
    EventWriter(seeded_event.event_name, engine)


def test_a_silent_owner_can_be_replaced_and_then_cant_write(engine, seeded_event):
    now = [T0]
    stale = EventWriter(seeded_event.event_name, engine, now=lambda: now[0])
    stale.write_batch([frame(0, speed=0.0)])

    now[0] += timedelta(seconds=31)
    successor = EventWriter(seeded_event.event_name, engine, now=lambda: now[0])

    with pytest.raises(Superseded):
        stale.write_batch([frame(1, speed=1.0)])
    with pytest.raises(Superseded):
        stale._lease_refreshed -= 100
        stale.keep_alive()
    stale.close()  # Must not release the successor's claim

    # With no checkpoint to resume from, the successor starts the event over
    successor.write_batch([frame(1, speed=11.0)])
    assert samples(engine) == [("speed", 1, 11.0)]
    assert checkpoint_row(engine, seeded_event).owner is not None


def test_debug_values_and_unlisted_outputs_get_signals_on_demand(engine, seeded_event):
    writer = EventWriter(seeded_event.event_name, engine)
    writer.write_batch([Frame(T0, {"brand_new": 1.0}, debug={"Stage.residual": 0.5})])
    writer.write_batch([Frame(T0 + timedelta(seconds=1), {}, debug={"Stage.residual": 0.6})])

    assert samples(engine) == [("Stage.residual", 0, 0.5), ("brand_new", 0, 1.0), ("Stage.residual", 1, 0.6)]
    with Session(engine) as session:
        sources = dict(session.execute(select(Signal.name, Signal.source)).all())
    assert sources["Stage.residual"] == "debug" and sources["brand_new"] == "derived"


def test_log_entries_are_stored_with_the_run(engine, seeded_event):
    run_id = "6f1d2c1e-0000-4000-8000-000000000001"
    writer = EventWriter(seeded_event.event_name, engine, worker_run_id=run_id)
    writer.write_batch([], logs=[LogEntry(T0, "WARNING", "PackPower", "odd value", data_ts=T0)])

    with Session(engine) as session:
        (entry,) = session.scalars(select(RunLog)).all()
    assert (entry.level, entry.source, entry.message, str(entry.worker_run_id)) == ("WARNING", "PackPower", "odd value", run_id)


def test_retryable_errors_are_the_database_going_away():
    assert EventWriter.is_retryable(OperationalError("stmt", {}, Exception("server closed the connection")))
    assert not EventWriter.is_retryable(Superseded("taken over"))
    assert not EventWriter.is_retryable(KeyError("signal"))
