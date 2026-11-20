import logging
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import datetime

from sqlalchemy import Connection, Engine, delete, insert, select, text, update
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.orm import Session

from db.sunbeamdb.models import Event, EventCheckpoint, RunLog, Sample, Signal
from db.timeutil import as_utc, utcnow
from state.frame import Frame, FrameView


logger = logging.getLogger("sunbeam.worker.writer")


# The sample columns every row gives, in this order. Taken from the model, so renaming one fails here, not in the
# database.
SAMPLE_COLUMNS = (
    Sample.__table__.c.event_id,
    Sample.__table__.c.signal_id,
    Sample.__table__.c.ts,
    Sample.__table__.c.value_f64,
)
_COLUMN_NAMES = ", ".join(column.name for column in SAMPLE_COLUMNS)


# Postgres's bulk-loading command: "read rows for these columns from the client" (see EventWriter._insert_rows)
COPY_SAMPLES = f"COPY {Sample.__tablename__} ({_COLUMN_NAMES}) FROM STDIN"
# The same, by way of a temporary table, for a batch with rows that are already there
CREATE_STAGING = (
    f"CREATE TEMP TABLE IF NOT EXISTS sample_staging (LIKE {Sample.__tablename__} INCLUDING DEFAULTS) "
    f"ON COMMIT DELETE ROWS"
)
COPY_STAGING = f"COPY sample_staging ({_COLUMN_NAMES}) FROM STDIN"
INSERT_STAGED = (
    f"INSERT INTO {Sample.__tablename__} ({_COLUMN_NAMES}) SELECT {_COLUMN_NAMES} FROM sample_staging "
    f"ON CONFLICT DO NOTHING"
)


SampleRow = tuple[int, int, object, float]  # event_id, signal_id, ts (a datetime), value_f64


# How long an event's owner can be silent before another worker may take the event over
LEASE_S = 30.0
# How often the owner says it's still there
LEASE_REFRESH_S = 5.0


class EventBusy(RuntimeError):
    """ Another worker is writing the event. """


class Superseded(RuntimeError):
    """ Another worker has taken the event over; this one must stop writing. """


class EventWriter:
    """
    Writes one event: its samples, its checkpoint, and its run log. Each batch is one transaction, so a checkpoint
    is only ever stored with all the samples it covers.

    **One writer.** Creating the writer claims the event (its ``event_checkpoint`` row), which fails with EventBusy
    while another worker holds it; every batch then checks the claim still stands, so a worker that was presumed
    dead and replaced can't write over its successor.

    **Rewriting.** A run writes forwards in time, and each batch first deletes any samples the event already has in
    the span it covers: what an earlier run (or earlier code) left there. So reprocessing replaces an event's
    samples as it goes, rather than emptying the event first and hoping the run succeeds. A batch written twice
    (a retry after an uncertain failure) changes nothing the second time.

    **Speed.** Samples are loaded with Postgres's COPY rather than INSERT. Postgres executes an INSERT one row at a
    time, even when SQLAlchemy sends thousands at once, and that is the limit on how fast a past event can be
    processed; COPY streams the rows into the table and is 3-4 times faster. SQLAlchemy has no COPY construct, so
    _insert_rows uses the psycopg connection underneath SQLAlchemy's for that; everything else is ordinary
    SQLAlchemy.
    """

    def __init__(
            self,
            event_name: str,
            engine: Engine,
            *,
            reprocess: bool = False,
            worker_run_id: uuid.UUID | str | None = None,
            lease_s: float = LEASE_S,
            now: Callable[[], datetime] = utcnow,
            monotonic: Callable[[], float] = time.monotonic,
    ):
        """
        :param reprocess: Ignore (and, on the first write, forget) the event's checkpoint, so the run starts from the
            event's beginning
        :raises ValueError: No such event
        :raises EventBusy: Another worker is writing it
        """
        self._engine = engine
        self._event_name = event_name
        self._owner = uuid.uuid4().hex
        self._worker_run_id = uuid.UUID(str(worker_run_id)) if worker_run_id is not None else None
        self._now = now
        self._monotonic = monotonic
        self._lease_refreshed = monotonic()

        # Where the previous run of the event got to: (watermark, state, complete), or None to start from the beginning
        self.resume_from: tuple[datetime, dict, bool] | None = None

        # Samples the event already had up to here have been dealt with (kept, on resuming, or deleted)
        self._cleared_through: datetime | None = None

        with Session(self._engine) as session:
            event = session.execute(select(Event).where(Event.name == event_name)).scalar_one_or_none()
            if event is None:
                raise ValueError(f"Event {event_name!r} does not exist in the database.")
            self._event_id = event.id

            row = session.get(EventCheckpoint, self._event_id, with_for_update=True)
            if row is None:
                row = EventCheckpoint(event_id=self._event_id)
                session.add(row)
            elif row.owner is not None and row.owner_seen_at is not None:
                silent_s = (as_utc(now()) - as_utc(row.owner_seen_at)).total_seconds()
                if silent_s < lease_s:
                    raise EventBusy(
                        f"Another worker is writing event {event_name!r} (last seen {silent_s:.0f} s ago). Stop it "
                        f"first. If it has died, the event frees up once the server notices (a few seconds, for a worker it "
                        f"launched), or {lease_s:.0f} s after the worker was last seen."
                    )

            # Forgetting the old checkpoint waits for the first batch (see write_batch), so a run that fails before
            # writing anything leaves the event resumable
            self._forget_checkpoint = reprocess
            if not reprocess and row.watermark is not None and row.state is not None:
                self.resume_from = (as_utc(row.watermark), row.state, row.complete)
                self._cleared_through = as_utc(row.watermark)

            row.owner = self._owner
            row.owner_seen_at = now()
            row.worker_run_id = self._worker_run_id

            self._signal_ids: dict[str, int] = {
                signal.name: signal.id
                for signal in session.scalars(select(Signal).where(Signal.event_id == self._event_id))
            }
            session.commit()

    def close(self) -> None:
        """ Give the event up, so another worker can write it straight away. """
        with self._engine.begin() as connection:
            connection.execute(
                update(EventCheckpoint)
                .where(EventCheckpoint.event_id == self._event_id, EventCheckpoint.owner == self._owner)
                .values(owner=None)
            )

    @staticmethod
    def is_retryable(exc: BaseException) -> bool:
        """ Whether a failed batch is worth sending again: the database went away, rather than refusing the batch. """
        if isinstance(exc, (OperationalError, InterfaceError)):
            return True
        if isinstance(exc, DBAPIError):
            return bool(exc.connection_invalidated)
        # COPY goes through psycopg directly, whose errors SQLAlchemy doesn't get to wrap
        return type(exc).__name__ in ("OperationalError", "InterfaceError") and type(exc).__module__.startswith("psycopg")

    def keep_alive(self) -> None:
        """ Say the worker still owns the event, if it hasn't lately. Called when there is nothing to write.

        :raises Superseded: Another worker has taken the event over
        """
        if self._monotonic() - self._lease_refreshed < LEASE_REFRESH_S:
            return
        with self._engine.begin() as connection:
            self._refresh_lease(connection)
        self._lease_refreshed = self._monotonic()

    def _refresh_lease(self, connection: Connection, **values) -> None:
        result = connection.execute(
            update(EventCheckpoint)
            .where(EventCheckpoint.event_id == self._event_id, EventCheckpoint.owner == self._owner)
            .values(owner_seen_at=self._now(), **values)
        )
        if result.rowcount == 0:
            raise Superseded(f"Another worker has taken over event {self._event_name!r}.")

    def write_frame(self, frame: FrameView) -> None:
        self.write_batch([frame])

    def write_batch(self, frames: list, checkpoint=None, logs: list | None = None) -> None:
        """
        Write the frames' values, then the checkpoint (a pipeline.protocols.Checkpoint) that covers them, and any
        log entries, in one transaction.

        :raises Superseded: Another worker has taken the event over; nothing was written
        """
        refresh = checkpoint is not None or self._monotonic() - self._lease_refreshed >= LEASE_REFRESH_S
        new_signal_ids: dict[str, int] = {}
        cleared_through = self._cleared_through

        with self._engine.begin() as connection:
            # Holding this lock until the transaction ends keeps another worker from claiming the event halfway
            # through the batch
            owner = connection.execute(
                select(EventCheckpoint.owner).where(EventCheckpoint.event_id == self._event_id).with_for_update(read=True)
            ).scalar_one_or_none()
            if owner != self._owner:
                raise Superseded(f"Another worker has taken over event {self._event_name!r}.")

            if frames:
                new_signal_ids = self._create_missing_signals(connection, frames)
                latest = max(frame.timestamp for frame in frames)
                if cleared_through is None or latest > cleared_through:
                    self._delete_samples(connection, after=cleared_through, through=latest)
                    cleared_through = latest
                self._insert_rows(connection, frames, {**self._signal_ids, **new_signal_ids})

            if checkpoint is not None:
                self._refresh_lease(
                    connection, watermark=checkpoint.watermark, state=checkpoint.state, complete=checkpoint.complete,
                )
                if checkpoint.complete:
                    # The event ends here; anything later is left over from an earlier, longer version of it
                    self._delete_samples(connection, after=checkpoint.watermark, through=None)
            elif self._forget_checkpoint:
                self._refresh_lease(connection, watermark=None, state=None, complete=False)
            elif refresh:
                self._refresh_lease(connection)

            if logs:
                connection.execute(insert(RunLog), [
                    {
                        "event_id": self._event_id, "worker_run_id": self._worker_run_id,
                        "logged_at": entry.logged_at, "data_ts": entry.data_ts, "level": entry.level,
                        "source": entry.source[:255], "message": entry.message,
                    }
                    for entry in logs
                ])

        # Only now that it's committed
        self._signal_ids.update(new_signal_ids)
        self._cleared_through = cleared_through
        self._forget_checkpoint = False
        if refresh:
            self._lease_refreshed = self._monotonic()

    def _create_missing_signals(self, connection: Connection, frames: list) -> dict[str, int]:
        """
        Rows for signals the event doesn't have yet: a stage's debug values ("<stage>.<name>"), and outputs the
        localization tables don't list for the event's date.
        """
        missing: dict[str, str] = {}
        for frame in frames:
            for signal, _ in frame:
                if signal not in self._signal_ids:
                    missing.setdefault(str(signal), "derived")
            for name in getattr(frame, "debug", {}):
                if name not in self._signal_ids:
                    missing.setdefault(name, "debug")

        created = {}
        for name, source in missing.items():
            signal_id = connection.execute(
                select(Signal.id).where(Signal.event_id == self._event_id, Signal.name == name)
            ).scalar_one_or_none()
            if signal_id is None:
                inserted = connection.execute(insert(Signal).values(name=name, source=source, event_id=self._event_id))
                assert inserted.inserted_primary_key is not None
                signal_id = inserted.inserted_primary_key[0]
            created[name] = signal_id
        return created

    def _delete_samples(self, connection: Connection, *, after: datetime | None, through: datetime | None) -> None:
        statement = delete(Sample).where(Sample.event_id == self._event_id)
        if after is not None:
            statement = statement.where(Sample.ts > after)
        if through is not None:
            statement = statement.where(Sample.ts <= through)
        connection.execute(statement)

    def _rows(self, frames: list, signal_ids: dict[str, int]) -> Iterator[SampleRow]:
        for frame in frames:
            for signal, value in frame:
                yield self._event_id, signal_ids[signal], frame.timestamp, value
            if isinstance(frame, Frame):
                for name, value in frame.debug.items():
                    yield self._event_id, signal_ids[name], frame.timestamp, value

    def _insert_rows(self, connection: Connection, frames: list, signal_ids: dict[str, int]) -> None:
        """
        Insert the frames' rows, skipping any that are already there.

        `connection.connection.driver_connection` is the psycopg connection SQLAlchemy is using, and psycopg's
        `cursor.copy()` sends each row given to `write_row`. COPY can't skip rows that exist, so when one does
        (the batch is a retry) it fails, and the rows go by way of a temporary table instead, which can.

        The default tests run on SQLite, which has no COPY; there, the rows go in with an ordinary insert.
        """
        if connection.dialect.name != "postgresql":
            columns = [column.name for column in SAMPLE_COLUMNS]
            values = [dict(zip(columns, row)) for row in self._rows(frames, signal_ids)]
            if values:
                connection.execute(insert(Sample).prefix_with("OR IGNORE"), values)
            return

        psycopg_connection = connection.connection.driver_connection
        assert psycopg_connection is not None, "COPY needs an open psycopg connection"

        def copy_rows(statement: str) -> None:
            with psycopg_connection.cursor() as cursor, cursor.copy(statement) as copy:
                for row in self._rows(frames, signal_ids):
                    copy.write_row(row)

        savepoint = connection.begin_nested()
        try:
            copy_rows(COPY_SAMPLES)
        except Exception as exc:
            if type(exc).__name__ != "UniqueViolation":
                raise
            savepoint.rollback()
            connection.execute(text(CREATE_STAGING))
            copy_rows(COPY_STAGING)
            connection.execute(text(INSERT_STAGED))
        else:
            savepoint.commit()

