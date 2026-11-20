import uuid
from datetime import datetime
from pydantic import BaseModel, ConfigDict
from db.sunbeamdb.models import ConnectionKind, EventStatus, WorkerKind, WorkerStatus


class LaunchWorkerRequest(BaseModel):
    # The worker runs the event's own pipeline edition
    event_id: int

    # The InfluxDB connection the worker reads from; None means the default connection
    influx_connection_id: int | None = None

    # A git branch, tag, or full commit SHA to build the worker from; None means the server's own copy of the code
    source_ref: str | None = None

    # Start from the event's beginning, replacing its samples as the run goes, rather than resuming from where the
    # event's last run stopped
    reprocess: bool = False


class EventCreate(BaseModel):
    name: str
    vehicle_id: int
    description: str | None = None
    pipeline_edition: str
    stages: list[str]

    # None for an ongoing event, which a worker runs live
    ends_at: datetime | None = None
    starts_at: datetime


class EventRead(BaseModel):
    id: int
    name: str
    vehicle_id: int
    description: str | None
    starts_at: datetime
    ends_at: datetime | None
    pipeline_edition: str
    stages: list[str]

    # Those the server's copy of the code doesn't have, so the event can only be launched from a git ref that does
    unregistered_stages: list[str]
    status: EventStatus

    # How far the event has been processed (its checkpoint's watermark); a run that isn't a reprocess resumes here
    processed_through: datetime | None

    # The event's end has passed, so a run works through it as fast as it can instead of following it live
    has_ended: bool

    # A worker run for the event hasn't reached a terminal status
    running: bool

    # Samples stored for the event; recounted at most every 5 s while it's ongoing, otherwise when its status changes
    sample_count: int


class VehicleCreate(BaseModel):
    name: str
    description: str | None = None


class VehicleUpdate(BaseModel):
    """ Only the fields sent change. """
    name: str | None = None
    description: str | None = None


class VehicleRead(BaseModel):
    id: int
    name: str
    description: str | None

    # A vehicle can only be deleted once it has none
    event_count: int


class PipelineEditionRead(BaseModel):
    id: str
    name: str

    # This copy of the code's stages for the edition, but ingress (the pipeline adds it itself)
    stages: list[str]


class EventUpdate(BaseModel):
    """ Only the fields sent change; send ends_at as null to make the event ongoing. """
    name: str | None = None
    vehicle_id: int | None = None
    description: str | None = None
    starts_at: datetime | None = None
    ends_at: datetime | None = None
    pipeline_edition: str | None = None
    stages: list[str] | None = None


class ConnectionFields(BaseModel):
    url: str
    organization: str
    bucket: str
    token: str


class ConnectionCreate(ConnectionFields):
    name: str
    is_default: bool = False


class ConnectionUpdate(BaseModel):
    name: str | None = None
    url: str | None = None
    organization: str | None = None
    bucket: str | None = None
    token: str | None = None


class ConnectionRead(ConnectionFields):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    kind: ConnectionKind
    is_default: bool
    created_at: datetime
    updated_at: datetime
    last_tested_at: datetime | None
    last_test_ok: bool | None
    last_test_detail: str | None


class ConnectionTestRequest(ConnectionFields):
    # Also require data over this event's window (see db.telemetrydb.connection_check.event_window)
    event_id: int | None = None


class ConnectionTestStep(BaseModel):
    name: str
    ok: bool
    detail: str


class ConnectionTestResult(BaseModel):
    ok: bool
    detail: str
    steps: list[ConnectionTestStep]

    # The span checked for data; None when no event was given, or it hasn't started
    window_start: datetime | None = None
    window_end: datetime | None = None


class HealthIssue(BaseModel):
    """ Something a stage reports as wrong right now (see Stage.health in stage/stage.py). """
    stage: str
    subject: str  # What it's about, usually a signal
    problem: str  # Short, so issues with the same problem group: "No data"
    since: datetime | None = None  # When it started, in data time, if known


class WorkerRunRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: int
    pipeline_edition: str
    image_tag: str | None
    status: WorkerStatus
    kind: WorkerKind

    host: str | None
    container_id: str | None
    container_name: str | None

    status_message: str | None
    stop_requested: bool
    influx_connection_id: int | None
    influx_connection_name: str | None
    source_ref: str | None
    source_sha: str | None
    reprocess: bool

    created_at: datetime
    started_at: datetime | None
    last_heartbeat_at: datetime | None
    stopped_at: datetime | None
    failure_reason: str | None

    # What an active run's stages report as wrong right now, from its latest metrics (the dashboard's health badge);
    # None for a run that has ended or hasn't reported yet. Only filled in by the worker list.
    health: list[HealthIssue] | None = None


class SignalInfo(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    unit: str | None
    frequency: float | None
    source: str


class SignalDataResponse(BaseModel):
    event_name: str
    signal: str
    unit: str | None
    frequency: float | None
    source: str  # raw, derived
    description: str | None

    start: datetime
    end: datetime
    count: int
    truncated: bool

    # Columnar, ascending; timestamps are epoch milliseconds.
    timestamps: list[int]
    values: list[float | None]


class WorkerHeartbeatRequest(BaseModel):
    status: WorkerStatus = WorkerStatus.RUNNING
    status_message: str | None = None
    host: str | None = None


class WorkerPermissionResponse(BaseModel):
    allowed: bool
    reason: str | None = None


class WorkerRegisterRequest(BaseModel):
    event_name: str
    pipeline_edition: str
    host: str | None = None
    # How the worker describes the InfluxDB it reads from, for display
    influx_connection_name: str | None = None
    reprocess: bool = False


class WorkerCompleteRequest(BaseModel):
    success: bool
    message: str | None = None


class StageMetric(BaseModel):
    name: str
    total_ms: float
    avg_ms: float
    max_ms: float
    calls: int


class PipelineMetric(BaseModel):
    name: str
    frequency: float | None = None  # Hz
    total_ms: float
    avg_ms: float
    max_ms: float | None = None  # The slowest tick; not reported by workers built before it was
    ticks: int
    late_now_ms: float
    late_max_ms: float
    stages: list[StageMetric] = []


class WriterQueueStats(BaseModel):
    queue_depth: int
    queue_capacity: int
    queue_high_water: int
    frames_enqueued: int
    frames_written: int
    batches_flushed: int
    avg_flush_ms: float
    max_flush_ms: float

    # Batches sent again after the database went away
    retries: int = 0


class RunProgressStats(BaseModel):
    """How far a worker has got through its event."""
    start: datetime
    end: datetime | None  # None for an event with no end; fraction and total_s are then None too
    current: datetime
    live: bool  # Caught up with the wall clock, rather than working through older telemetry
    behind_s: float
    fraction: float | None
    processed_s: float
    total_s: float | None
    elapsed_s: float
    lag_s: float = 0.0  # How old the newest processed data is, by the worker's clock
    speed: float | None = None  # Times faster than realtime; None until anything is processed
    eta_s: float | None = None  # To the event's end, or (with no end) to catching up


class RunLogRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    worker_run_id: uuid.UUID | None
    logged_at: datetime
    data_ts: datetime | None  # The event time being processed, for an entry from a stage
    level: str
    source: str  # The stage, or the part of the worker, that logged it
    message: str


class WorkerMetricsReport(BaseModel):
    idle_pct: float
    busy_pct: float
    writer_ms: float
    pipelines: list[PipelineMetric] = []
    writer_queue: WriterQueueStats | None = None
    progress: RunProgressStats | None = None
    health: list[HealthIssue] = []  # What the stages report as wrong right now


class WorkerMetricsRead(WorkerMetricsReport):
    reported_at: datetime