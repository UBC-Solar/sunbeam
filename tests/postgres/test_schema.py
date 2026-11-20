import math
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from sqlalchemy.exc import IntegrityError

from db.sunbeamdb.models import Event, EventCheckpoint, Sample, WorkerRun, WorkerStatus
from db.sunbeamdb.writer import EventBusy, EventWriter, Superseded
from pipeline.protocols import Checkpoint, LogEntry
from state.frame import Frame, FrameView

pytestmark = pytest.mark.postgres


class TestSchema:
    def test_hypertables_created(self, pg_engine):
        with pg_engine.connect() as conn:
            hypertables = set(
                conn.scalars(
                    text(
                        "SELECT hypertable_name FROM timescaledb_information.hypertables"
                    )
                )
            )

        assert hypertables == {"sample"}

    def test_worker_run_uuid_primary_key_round_trips(self, pg_engine, pg_seeded_event):
        with Session(pg_engine) as session:
            worker = WorkerRun(
                event_id=pg_seeded_event.event_id,
                pipeline_edition="v3_0",
                image_tag="sunbeam-worker:v3_0",
                status=WorkerStatus.REQUESTED,
            )
            session.add(worker)
            session.commit()
            worker_id = worker.id

        assert isinstance(worker_id, uuid.UUID)

        with Session(pg_engine) as session:
            fetched = session.get(WorkerRun, worker_id)
            assert fetched is not None
            assert fetched.status == WorkerStatus.REQUESTED
            # server_default=func.now() must fire and come back aware.
            assert fetched.created_at.tzinfo is not None

    def test_bigint_autoincrement_pks_work(self, pg_engine, pg_seeded_event):
        with Session(pg_engine) as session:
            event = session.get(Event, pg_seeded_event.event_id)
            assert event.id == pg_seeded_event.event_id


class TestEventWriterOnHypertable:
    def test_frames_persist_into_sample(self, pg_engine, pg_seeded_event):
        writer = EventWriter(pg_seeded_event.event_name, pg_engine)
        ts = datetime(2026, 7, 1, 12, 0, 1, tzinfo=timezone.utc)

        writer.write_frame(Frame(ts, {"speed": 10.0, "power": 200.0}, debug={"Stage.residual": 0.5}))
        writer.close()

        with Session(pg_engine) as session:
            samples = session.scalars(select(Sample)).all()

        assert len(samples) == 3
        assert all(sample.ts == ts for sample in samples)
        assert all(sample.ts.tzinfo is not None for sample in samples)

    def test_nan_is_stored_as_nan_and_read_back_as_null(self, pg_engine, pg_seeded_event):
        """ So whoever reads the database can tell an instant without a value from one never processed. """
        from server.services import data_service

        writer = EventWriter(pg_seeded_event.event_name, pg_engine)
        ts = datetime(2026, 7, 1, 12, 0, 1, tzinfo=timezone.utc)
        writer.write_frame(Frame(ts, {"speed": math.nan, "power": 1.0}, debug={"Stage.residual": math.nan}))
        writer.close()

        with Session(pg_engine) as session:
            values = dict(session.execute(text(
                "select signal.name, sample.value_f64 from sample join signal on signal.id = sample.signal_id"
            )).all())
            assert math.isnan(values["speed"]) and math.isnan(values["Stage.residual"]) and values["power"] == 1.0

            signal = data_service.get_signal(session, pg_seeded_event.event_name, "speed")
            _, queried, _ = data_service.query_samples(session, signal, None, None)
        assert queried == [None]

        def session_factory():
            return Session(pg_engine)

        batches = data_service.stream_batches(
            session_factory, event_name=pg_seeded_event.event_name, signal_names=["speed"], since_us=0, max_batches=1,
        )
        (_, payload, _) = [batch for batch in batches if batch[0] == "data"][0]
        assert payload["speed"]["values"] == [None]

    def test_rows_already_there_are_skipped_not_an_error(self, pg_engine, pg_seeded_event):
        """ COPY can't skip existing rows, so a batch with some goes by way of the staging table. """
        writer = EventWriter(pg_seeded_event.event_name, pg_engine)
        ts = datetime(2026, 7, 1, 12, 0, 1, tzinfo=timezone.utc)
        writer.write_frame(FrameView(ts, {"speed": 1.0}))

        # The same sample again (a retried batch), with a new one at the same tick
        writer.write_batch([FrameView(ts, {"power": 2.0}), FrameView(ts, {"speed": 1.0})])
        writer.write_batch([FrameView(ts + timedelta(seconds=1), {"speed": 3.0})])

        with Session(pg_engine) as session:
            values = sorted(sample.value_f64 or 0.0 for sample in session.scalars(select(Sample)))
        assert values == [1.0, 2.0, 3.0]

    def test_a_failed_batch_leaves_nothing_behind_not_even_its_checkpoint(self, pg_engine, pg_seeded_event):
        writer = EventWriter(pg_seeded_event.event_name, pg_engine)
        ts = datetime(2026, 7, 1, 12, 0, 1, tzinfo=timezone.utc)

        with pytest.raises(Exception):
            writer.write_batch(
                [FrameView(ts, {"speed": 1.0})], Checkpoint(ts, {"k": 1}),
                logs=[LogEntry(ts, "WARNING", "x" , None)],  # type: ignore[arg-type]  # A null message is refused
            )

        with Session(pg_engine) as session:
            assert session.scalars(select(Sample)).all() == []
            assert session.get(EventCheckpoint, pg_seeded_event.event_id).watermark is None

    def test_a_run_replaces_older_samples_as_it_goes_and_resumes_from_its_checkpoint(self, pg_engine, pg_seeded_event):
        start = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)

        def frame(second, value):
            return FrameView(start + timedelta(seconds=second), {"speed": value})

        first = EventWriter(pg_seeded_event.event_name, pg_engine)
        first.write_batch([frame(i, float(i)) for i in range(5)])
        first.close()

        second = EventWriter(pg_seeded_event.event_name, pg_engine, reprocess=True)
        second.write_batch([frame(0, 10.0), frame(1, 11.0)], Checkpoint(start + timedelta(seconds=1), {"k": 1}))
        second.write_batch([frame(2, 12.0)])  # After the checkpoint; then the worker dies
        second.close()

        third = EventWriter(pg_seeded_event.event_name, pg_engine)
        assert third.resume_from == (start + timedelta(seconds=1), {"k": 1}, False)
        third.write_batch([frame(2, 22.0)], Checkpoint(start + timedelta(seconds=2), {"k": 2}, complete=True))

        with Session(pg_engine) as session:
            values = [sample.value_f64 for sample in session.scalars(select(Sample).order_by(Sample.ts))]
        assert values == [10.0, 11.0, 22.0]

    def test_one_writer_at_a_time_and_a_replaced_one_is_shut_out(self, pg_engine, pg_seeded_event):
        now = [datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone.utc)]
        stale = EventWriter(pg_seeded_event.event_name, pg_engine, now=lambda: now[0])
        with pytest.raises(EventBusy):
            EventWriter(pg_seeded_event.event_name, pg_engine, now=lambda: now[0])

        now[0] += timedelta(seconds=31)
        EventWriter(pg_seeded_event.event_name, pg_engine, now=lambda: now[0])

        with pytest.raises(Superseded):
            stale.write_batch([FrameView(now[0], {"speed": 1.0})])
        with Session(pg_engine) as session:
            assert session.scalars(select(Sample)).all() == []

    def test_only_one_active_run_per_event(self, pg_engine, pg_seeded_event):
        def add(status):
            with Session(pg_engine) as session:
                session.add(WorkerRun(event_id=pg_seeded_event.event_id, pipeline_edition="v3_0", status=status))
                session.commit()

        add(WorkerStatus.COMPLETED)
        add(WorkerStatus.RUNNING)
        add(WorkerStatus.FAILED)
        with pytest.raises(IntegrityError):
            add(WorkerStatus.STARTING)
