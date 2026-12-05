import enum
from datetime import datetime
from typing import Optional
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    PrimaryKeyConstraint,
    String,
    Text,
    func,
    UniqueConstraint,
    Enum,
    Uuid,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
import uuid

from db.timeutil import is_past

class Base(DeclarativeBase):
    pass


# BIGINT on Postgres; plain INTEGER on SQLite, where only "INTEGER PRIMARY
# KEY" columns get rowid autoincrement semantics.
BigIntegerPK = BigInteger().with_variant(Integer, "sqlite")


class Vehicle(Base):
    __tablename__ = "vehicle"

    id: Mapped[int] = mapped_column(BigIntegerPK, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    events: Mapped[list["Event"]] = relationship(back_populates="vehicle")


class EventStatus(enum.Enum):
    """
    How far an event has been processed. Not stored: it follows from the event's worker runs and its checkpoint
    (see server/services/event_service.py), so it can't disagree with them.
    """
    # No worker has written anything
    UNPROCESSED = "unprocessed"
    # A worker is running it
    ONGOING = "ongoing"
    # Processed part of the way (see the checkpoint's watermark), with no worker running: the next run resumes it
    PARTIAL = "partial"
    # Processed through to its end
    PROCESSED = "processed"

class Event(Base):
    __tablename__ = "event"

    id: Mapped[int] = mapped_column(BigIntegerPK, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    vehicle_id: Mapped[int] = mapped_column(ForeignKey("vehicle.id"), nullable=False)

    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ends_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    pipeline_edition: Mapped[str] = mapped_column(String(32), nullable=False)
    # Names of the edition's stages to run, as registered in stage_registry.toml
    stages: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)

    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    vehicle: Mapped["Vehicle"] = relationship(back_populates="events")
    signals: Mapped[list["Signal"]] = relationship(back_populates="event")

    def is_past(self) -> bool:
        """ True if the event has ended, so a worker has nothing to follow live once it has caught up. """
        return is_past(self.ends_at)


class Signal(Base):
    __tablename__ = "signal"

    id: Mapped[int] = mapped_column(BigIntegerPK, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    unit: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)  # raw, derived
    frequency: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    event_id: Mapped[int] = mapped_column(ForeignKey("event.id"), nullable=False)

    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event: Mapped["Event"] = relationship(back_populates="signals")

    __table_args__ = (
        UniqueConstraint("event_id", "name", name="uq_signal_event_name"),
    )


class Sample(Base):
    """ One value of one signal at one instant """
    __tablename__ = "sample"

    event_id: Mapped[int] = mapped_column(ForeignKey("event.id"), nullable=False)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    signal_id: Mapped[int] = mapped_column(ForeignKey("signal.id"), nullable=False)

    value_f64: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    __table_args__ = (
        PrimaryKeyConstraint(
            "event_id",
            "signal_id",
            "ts",
            name="pk_sample",
        ),
    )

class EventCheckpoint(Base):
    """
    How far an event has been processed, and what a worker needs to carry on from there. One row per event, written
    by the worker in the same transaction as the samples it covers, so the two can't disagree.
    """
    __tablename__ = "event_checkpoint"

    event_id: Mapped[int] = mapped_column(ForeignKey("event.id", ondelete="CASCADE"), primary_key=True)

    # Every tick up to and including this is written. Null until the first checkpoint (and again after a reprocess
    # starts over).
    watermark: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    # The watermark has reached the event's end
    complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")

    # Signal values and each stage's memory at the watermark. Its shape belongs to the worker's code (see
    # pipeline/checkpoint.py), which may be newer than the server's: the server never looks inside.
    state: Mapped[Optional[dict]] = mapped_column(JSON, nullable=True)

    # The worker writing the event, and when it last said so. A worker may only take over once the owner has
    # been silent for a while, and every write checks the worker is still the owner: so one writer at a time,
    # however the workers were started.
    owner: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)

    owner_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    # The run that last wrote the event; null for a serverless worker
    worker_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(Uuid(as_uuid=True), nullable=True)

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now(),
    )


class RunLog(Base):
    """
    The worker's log: everything it logged at INFO and above (startup included) except its periodic timing lines,
    with each stage's entries tagged by stage and event time. Written by the worker with its samples, so it outlives
    the container and exists for serverless runs too; it's what the dashboard shows as the worker's log.
    """
    __tablename__ = "run_log"

    id: Mapped[int] = mapped_column(BigIntegerPK, primary_key=True, autoincrement=True)

    event_id: Mapped[int] = mapped_column(ForeignKey("event.id", ondelete="CASCADE"), nullable=False)

    # Null for a serverless worker
    worker_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(Uuid(as_uuid=True), nullable=True)

    logged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    # The event time being processed, for an entry from a stage
    data_ts: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    level: Mapped[str] = mapped_column(String(16), nullable=False)

    # The stage, or the part of the worker, that logged it
    source: Mapped[str] = mapped_column(String(255), nullable=False)

    message: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        Index("run_log_worker_run_idx", "worker_run_id", "id"),
        Index("run_log_event_idx", "event_id", "id"),
    )


class ConnectionKind(enum.Enum):
    # Telemetry a worker reads. (Postgres is not a Connection: the server and its
    # workers always share the one database the server was started against.)
    INFLUXDB = "influxdb"


class Connection(Base):
    """ Somewhere a worker can read telemetry from, chosen per launch on the dashboard. """
    __tablename__ = "connection"

    id: Mapped[int] = mapped_column(BigIntegerPK, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    kind: Mapped[ConnectionKind] = mapped_column(
        Enum(ConnectionKind),
        nullable=False,
        default=ConnectionKind.INFLUXDB,
    )
    url: Mapped[str] = mapped_column(String(1024), nullable=False)
    organization: Mapped[str] = mapped_column(String(255), nullable=False)
    bucket: Mapped[str] = mapped_column(String(255), nullable=False)
    token: Mapped[str] = mapped_column(Text, nullable=False)
    # What a launch uses when it doesn't name a connection; at most one per kind
    is_default: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now(),
    )

    # The most recent test, from the dashboard or a launch
    last_tested_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_test_ok: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    last_test_detail: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class WorkerStatus(enum.Enum):

    REQUESTED = "requested"

    # Building the worker's image from a git ref, before there is a container
    BUILDING = "building"

    STARTING = "starting"

    RUNNING = "running"

    STOP_REQUESTED = "stop_requested"

    STOPPING = "stopping"

    COMPLETED = "completed"

    FAILED = "failed"

    LOST = "lost"

    CANCELLED = "cancelled"


TERMINAL_WORKER_STATUSES = {
    WorkerStatus.COMPLETED,
    WorkerStatus.FAILED,
    WorkerStatus.CANCELLED,
    WorkerStatus.LOST,
}


_ACTIVE_RUN = "status NOT IN ({})".format(", ".join(f"'{status.name}'" for status in sorted(
    TERMINAL_WORKER_STATUSES, key=lambda status: status.name,
)))


class WorkerKind(enum.Enum):
    # Launched by the server as a Docker container it supervises.
    CONTAINER = "container"
    # A process that registered itself (e.g. sunbeam.py run by hand); the
    # server supervises it via heartbeats only and cannot force-kill it.
    EXTERNAL = "external"

class WorkerRun(Base):

    __tablename__ = "worker_run"

    # sqlalchemy.Uuid is dialect-agnostic: native UUID on Postgres, CHAR(32)
    # elsewhere (e.g. SQLite in tests).
    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    event_id: Mapped[int] = mapped_column(
        ForeignKey("event.id"),
        nullable=False,
    )

    pipeline_edition: Mapped[str] = mapped_column(String(32), nullable=False)
    # Null for external workers, which have no image.
    image_tag: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    status: Mapped[WorkerStatus] = mapped_column(
        Enum(WorkerStatus),
        nullable=False,
        default=WorkerStatus.REQUESTED,
    )
    kind: Mapped[WorkerKind] = mapped_column(
        Enum(WorkerKind),
        nullable=False,
        default=WorkerKind.CONTAINER,
        server_default="CONTAINER",
    )

    host: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    container_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    container_name: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    status_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    stop_requested: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # What the worker was started with. The name is a snapshot, so it survives the connection being renamed or
    # deleted; external workers report their URL and bucket instead. Null for runs from before these were recorded.
    influx_connection_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("connection.id", ondelete="SET NULL"),
        nullable=True,
    )
    influx_connection_name: Mapped[Optional[str]] = mapped_column(String(1024), nullable=True)
    # The git branch/tag/commit the image was built from, and the commit it resolved to; null ref means the
    # server's own (local) copy of the code
    source_ref: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    source_sha: Mapped[Optional[str]] = mapped_column(String(40), nullable=True)
    reprocess: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    stop_requested_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    stopped_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    failure_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    # The end of the container's logs, saved when the watchdog removes an old container
    log_tail: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    event: Mapped["Event"] = relationship()

    # At most one active run per event, enforced by the database rather than by checking first
    __table_args__ = (
        Index(
            "uq_worker_run_active_event", "event_id", unique=True,
            postgresql_where=text(_ACTIVE_RUN), sqlite_where=text(_ACTIVE_RUN),
        ),
    )
