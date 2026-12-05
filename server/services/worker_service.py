import logging
import socket
import threading
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import docker
from docker.errors import DockerException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from config.context import Context, TelemetryDB
from db.sunbeamdb.models import TERMINAL_WORKER_STATUSES, Event, RunLog, WorkerKind, WorkerRun, WorkerStatus
from db.telemetrydb.connection_check import event_window
from db.timeutil import utcnow
from server.errors import Conflict
from server.services.connection_service import ConnectionService, ConnectionTestFailed
from server.services.image_builder import ImageBuildFailed, WorkerImageBuilder
from server.services.metrics_cache import MetricsCache
from stage.stage_library import StageLibrary

logger = logging.getLogger("sunbeam.server")


_UNSET: Any = object()


def _run_in_thread(target: Callable[[], None]) -> None:
    threading.Thread(target=target, name="sunbeam-worker-build", daemon=True).start()


def check_no_active_run(db: Session, event: Event) -> None:
    """
    Two runs of one event would both write the same samples, and an event can't change under a running worker.
    The database enforces the first too (see add_run): this is the check with the readable error.
    """
    active = db.scalar(
        select(WorkerRun).where(
            WorkerRun.event_id == event.id,
            WorkerRun.status.not_in(TERMINAL_WORKER_STATUSES),
        )
    )
    if active is not None:
        raise Conflict(
            f"Event {event.name!r} has an active worker ({active.id}, {active.status.value}); stop it first."
        )


def add_run(db: Session, worker: WorkerRun, event: Event) -> None:
    """ Insert the run. Two launches racing past check_no_active_run are stopped here, by worker_run's unique
    index on active runs per event.

    :raises Conflict: The event already has an active worker
    """
    db.add(worker)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise Conflict(f"Event {event.name!r} already has an active worker; stop it first.") from None
    db.refresh(worker)


class WorkerService:
    def __init__(
        self,
        docker_client=None,
        *,
        library: StageLibrary | None = None,
        worker_network: str | None = _UNSET,
        connections: ConnectionService | None = None,
        image_builder: WorkerImageBuilder | None = None,
        session_factory: Callable[[], Session] | sessionmaker | None = None,
        run_in_background: Callable[[Callable[[], None]], None] = _run_in_thread,
        worker_database_url: str | None = None,
        worker_server_url: str | None = None,
    ) -> None:
        """
        :param session_factory: Opens the session a git build uses once it finishes, off the request's thread;
            resolved lazily from server.db so tests never touch the real database configuration
        :param run_in_background: Runs a git build; tests pass one that runs it inline
        """
        self._docker = docker_client if docker_client is not None else docker.from_env()
        self._library = library or StageLibrary()
        # None is a valid override (no network), so only fall back to the
        # configured Context when the caller passed nothing at all.
        self._worker_network = Context().worker_network if worker_network is _UNSET else worker_network
        self._connections = connections or ConnectionService()
        self._image_builder = image_builder or WorkerImageBuilder(self._docker)
        self._session_factory = session_factory
        self._run_in_background = run_in_background
        self._worker_database_url = worker_database_url
        self._worker_server_url = worker_server_url

    def _make_session(self) -> Session:
        if self._session_factory is None:
            from server.db import get_session_factory
            self._session_factory = get_session_factory()
        return self._session_factory()

    @staticmethod
    def _get_worker(db: Session, worker_id: uuid.UUID, *, lock: bool = False) -> WorkerRun:
        worker = db.get(WorkerRun, worker_id, with_for_update=lock)
        if worker is None:
            raise LookupError("Worker not found")
        return worker

    def _worker_environment(self, *, worker: WorkerRun, event_name: str, telemetry_db: TelemetryDB) -> dict:
        """ Everything a launched worker needs to know; it reads nothing else to find its connections. """
        context = Context()
        return {
            "PYTHONUNBUFFERED": "1",
            "SUNBEAM_WORKER_RUN_ID": str(worker.id),
            "SUNBEAM_EVENT_NAME": event_name,
            "SUNBEAM_PIPELINE_EDITION": worker.pipeline_edition,
            "SUNBEAM_REPROCESS": "true" if worker.reprocess else "false",
            "SUNBEAM_DATABASE_URL": self._worker_database_url or context.worker_database_url,
            "SUNBEAM_SERVER_URL": self._worker_server_url or context.worker_server_url,
            **telemetry_db.as_env(),
        }

    def launch_worker(
        self,
        db: Session,
        *,
        event_id: int,
        influx_connection_id: int | None = None,
        source_ref: str | None = None,
        reprocess: bool = False,
    ) -> WorkerRun:
        """
        Test the connection against the event, then start a worker container running the event's pipeline
        edition. From a git ref, the run is BUILDING until its image is built in the background (unless that
        commit was built before).

        :raises LookupError: Unknown event or connection
        :raises Conflict: The event already has an active worker
        :raises ValueError: Unknown git ref, or (without one) an event whose edition or stages this server lacks
        :raises ConnectionTestFailed: The connection can't reach InfluxDB or sees no data for the event
        """
        event = db.get(Event, event_id)
        if event is None:
            raise LookupError(f"No event exists with id={event_id}")
        event_name = event.name
        pipeline_edition = event.pipeline_edition
        source_ref = (source_ref or "").strip() or None

        # Editions are added rarely enough that any ref being launched is assumed to have the event's edition too
        self._library.validate_pipeline_edition(pipeline_edition)
        if source_ref is None:
            # Only a git ref might have stages this copy of the code doesn't; that worker checks its own
            available = StageLibrary(pipeline_edition).stage_names
            missing = [stage for stage in event.stages if stage not in available]
            if missing:
                raise ValueError(
                    f"The server's copy of {pipeline_edition} has no {', '.join(missing)} stage. Launch from a git ref "
                    f"that has it, or remove it from the event."
                )
        check_no_active_run(db, event)

        connection = self._connections.resolve(db, influx_connection_id)

        # Fail fast: nothing is created for a connection that can't see the event's data
        result = self._connections.check_saved(db, connection, event_window(event.starts_at, event.ends_at))
        if not result.ok:
            raise ConnectionTestFailed(connection, result)

        source_sha = None
        if source_ref is not None:
            source_sha = self._image_builder.resolve_ref(source_ref)
            image_tag = self._image_builder.git_tag(pipeline_edition, source_sha)
            needs_build = not self._image_builder.has_image(image_tag)
        else:
            image_tag = self._image_builder.local_tag(pipeline_edition)
            needs_build = False

        worker = WorkerRun(
            event_id=event_id,
            pipeline_edition=pipeline_edition,
            image_tag=image_tag,
            status=WorkerStatus.BUILDING if needs_build else WorkerStatus.REQUESTED,
            influx_connection_id=connection.id,
            influx_connection_name=connection.name,
            source_ref=source_ref,
            source_sha=source_sha,
            reprocess=reprocess,
        )
        if needs_build:
            worker.status_message = "Building worker image."

        add_run(db, worker, event)

        # Captured now, so the build thread never has to re-read the connection (which may change meanwhile)
        environment = self._worker_environment(
            worker=worker,
            event_name=event_name,
            telemetry_db=TelemetryDB(
                database_url=connection.url,
                bucket=connection.bucket,
                organization=connection.organization,
                token=connection.token,
            ),
        )

        if needs_build:
            worker_id = worker.id
            self._run_in_background(lambda: self._build_then_start(worker_id, environment))
            return worker

        return self._start_container(db, worker, environment)

    def _build_then_start(self, worker_id: uuid.UUID, environment: dict) -> None:
        db = self._make_session()
        try:
            worker = db.get(WorkerRun, worker_id)
            if worker is None:
                return

            try:
                self._image_builder.build_git(worker.pipeline_edition, worker.source_sha)  # type: ignore[arg-type]
            except (ImageBuildFailed, DockerException) as exc:
                db.refresh(worker)
                if worker.status not in TERMINAL_WORKER_STATUSES:
                    worker.status = WorkerStatus.FAILED
                    worker.failure_reason = f"Worker image build failed: {exc}"
                    worker.status_message = "Worker image build failed."
                    worker.stopped_at = utcnow()
                    db.commit()
                logger.error("Failed to build image for worker %s: %s", worker_id, exc)
                return

            # Stopped (or cancelled by the watchdog) while it was building
            db.refresh(worker)
            if worker.status in TERMINAL_WORKER_STATUSES:
                return
            if worker.stop_requested:
                worker.status = WorkerStatus.CANCELLED
                worker.status_message = "Stopped before its container launched."
                worker.stopped_at = utcnow()
                db.commit()
                return

            self._start_container(db, worker, environment)
        except Exception:
            logger.exception("Building worker %s failed unexpectedly", worker_id)
        finally:
            db.close()

    def _start_container(self, db: Session, worker: WorkerRun, environment: dict) -> WorkerRun:
        container_name = f"sunbeam-worker-{str(worker.id)[:8]}"
        # Only external workers (registered, not launched) have no image
        assert worker.image_tag is not None

        worker.status = WorkerStatus.STARTING
        worker.status_message = None
        worker.container_name = container_name
        # The watchdog's startup grace counts from here, not from created_at (which is before any git build)
        worker.started_at = utcnow()
        db.commit()

        try:
            container = self._docker.containers.run(
                image=worker.image_tag,
                name=container_name,
                detach=True,
                environment=environment,
                network=self._worker_network,
                labels={
                    "sunbeam.kind": "worker",
                    "sunbeam.worker_run_id": str(worker.id),
                    "sunbeam.event_id": str(worker.event_id),
                    "sunbeam.pipeline_edition": worker.pipeline_edition,
                },
            )
        except DockerException as exc:
            worker.status = WorkerStatus.FAILED
            worker.failure_reason = f"Failed to launch Docker container: {exc}"
            worker.stopped_at = utcnow()
            db.commit()

            logger.error(
                "Failed to launch worker %s for event %s (%s): %s",
                worker.id, worker.event_id, worker.pipeline_edition, exc,
            )

            return worker

        worker.container_id = container.id
        worker.host = socket.gethostname()
        db.commit()

        logger.info(
            "Launched worker %s for event %s (%s, %s) as container %s",
            worker.id, worker.event_id, worker.pipeline_edition, worker.influx_connection_name, container_name,
        )

        return worker

    def register_worker(
        self,
        db: Session,
        *,
        event_name: str,
        pipeline_edition: str,
        host: str | None,
        influx_connection_name: str | None = None,
        reprocess: bool = False,
    ) -> WorkerRun:
        """
        Register an externally launched worker (e.g. sunbeam.py run by hand).
        The server issues the WorkerRun ID; the worker is supervised via
        heartbeats only, since there is no container to inspect or kill.
        """
        event = db.scalar(select(Event).where(Event.name == event_name))
        if event is None:
            raise LookupError(f"No event exists with name {event_name!r}")

        self._library.validate_pipeline_edition(pipeline_edition)
        check_no_active_run(db, event)

        worker = WorkerRun(
            event_id=event.id,
            pipeline_edition=pipeline_edition,
            image_tag=None,
            kind=WorkerKind.EXTERNAL,
            status=WorkerStatus.STARTING,
            host=host,
            started_at=utcnow(),
            # Reported by the worker, which was given its own connection; recorded as-is for display
            influx_connection_name=influx_connection_name,
            reprocess=reprocess,
        )

        add_run(db, worker, event)

        logger.info(
            "Registered external worker %s for event %r (%s) on host %s",
            worker.id, event_name, pipeline_edition, host,
        )

        return worker

    def request_stop(self, db: Session, worker_id: uuid.UUID) -> WorkerRun:
        worker = self._get_worker(db, worker_id)

        if worker.status in TERMINAL_WORKER_STATUSES:
            return worker

        worker.stop_requested = True
        worker.stop_requested_at = utcnow()
        worker.status = WorkerStatus.STOP_REQUESTED
        worker.status_message = "Stop requested by server."

        db.commit()
        db.refresh(worker)

        logger.info("Stop requested for worker %s", worker_id)

        return worker

    def heartbeat(
        self,
        db: Session,
        *,
        worker_id: uuid.UUID,
        status: WorkerStatus,
        status_message: str | None,
        host: str | None,
    ) -> WorkerRun:
        # Locked so this can't race the watchdog's own read-modify-write on
        # the same row (see WatchdogService._resolve): whichever of the two
        # commits first wins, and the other sees the committed terminal
        # status on its own (post-lock) re-check and backs off.
        worker = self._get_worker(db, worker_id, lock=True)

        if worker.status in TERMINAL_WORKER_STATUSES:
            return worker

        if worker.stop_requested:
            worker.status = WorkerStatus.STOP_REQUESTED
        else:
            worker.status = status

        worker.status_message = status_message
        worker.last_heartbeat_at = utcnow()

        if host is not None:
            worker.host = host

        db.commit()
        db.refresh(worker)

        return worker

    def permission_for(self, db: Session, worker_id: uuid.UUID) -> tuple[bool, str | None]:
        """ Whether the worker may keep running, and if not, why. """
        worker = db.get(WorkerRun, worker_id)
        if worker is None:
            return False, "Unknown worker."

        if worker.stop_requested:
            return False, "Stop requested."

        if worker.status in TERMINAL_WORKER_STATUSES:
            return False, f"Worker is terminal: {worker.status.value}."

        return True, None

    def complete(
        self,
        db: Session,
        *,
        worker_id: uuid.UUID,
        success: bool,
        message: str | None,
    ) -> WorkerRun:
        # Locked and re-checked like heartbeat: a run the watchdog already resolved (lost, cancelled) stays resolved
        worker = self._get_worker(db, worker_id, lock=True)

        if worker.status in TERMINAL_WORKER_STATUSES:
            logger.info(
                "Worker %s reported %s after it was already %s; keeping %s",
                worker_id, "success" if success else "failure", worker.status.value, worker.status.value,
            )
            db.commit()
            return worker

        if success:
            worker.status = WorkerStatus.COMPLETED
        elif worker.stop_requested:
            # Stopping because it was told to isn't a failure (it's how every realtime run ends)
            worker.status = WorkerStatus.CANCELLED
        else:
            worker.status = WorkerStatus.FAILED
        worker.status_message = message
        worker.failure_reason = None if success or worker.status == WorkerStatus.CANCELLED else message
        worker.stopped_at = utcnow()

        db.commit()
        db.refresh(worker)

        MetricsCache.clear(worker.id)

        logger.info(
            "Worker %s reported %s: %s",
            worker_id, "success" if success else "failure", message,
        )

        return worker

    def record_metrics(
        self,
        db: Session,
        *,
        worker_id: uuid.UUID,
        payload: dict,
    ) -> None:
        worker = db.get(WorkerRun, worker_id)
        if worker is None or worker.status in TERMINAL_WORKER_STATUSES:
            raise LookupError("Worker not found or no longer active")

        MetricsCache.set(worker_id, {**payload, "reported_at": utcnow().isoformat()})

    def get_metrics(self, worker_id: uuid.UUID) -> dict:
        metrics = MetricsCache.get(worker_id)
        if metrics is None:
            raise LookupError("No metrics available")
        return metrics

    def _get_container(self, db: Session, worker_id: uuid.UUID):
        worker = db.get(WorkerRun, worker_id)
        container = None
        if worker is not None and worker.container_id is not None:
            try:
                container = self._docker.containers.get(worker.container_id)
            except DockerException:
                pass

        if container is None:
            raise LookupError("Worker or its container could not be found")
        return container

    def get_logs(
        self,
        db: Session,
        worker_id: uuid.UUID,
        *,
        tail: int = 500,
    ) -> list[str]:
        try:
            container = self._get_container(db, worker_id)
        except LookupError:
            # An old run's container has been removed; the watchdog kept the end of its logs
            worker = db.get(WorkerRun, worker_id)
            if worker is None or worker.log_tail is None:
                raise
            return worker.log_tail.splitlines()[-tail:]
        raw = container.logs(tail=tail, timestamps=True)
        return raw.decode("utf-8", errors="replace").splitlines()

    def get_run_log(
            self, db: Session, worker_id: uuid.UUID, *, limit: int = 500, after: int | None = None,
    ) -> list[RunLog]:
        """
        The worker's log (see RunLog), oldest first: the newest ``limit`` entries, or with ``after`` (an entry's id)
        the first ``limit`` entries after it, which is how a live view picks up only what's new.
        """
        self._get_worker(db, worker_id)
        stmt = select(RunLog).where(RunLog.worker_run_id == worker_id)
        if after is not None:
            return list(db.scalars(stmt.where(RunLog.id > after).order_by(RunLog.id).limit(limit)))
        newest = db.scalars(stmt.order_by(RunLog.id.desc()).limit(limit)).all()
        return list(reversed(newest))

    def stream_logs(
        self,
        db: Session,
        worker_id: uuid.UUID,
        *,
        tail: int = 200,
    ) -> Iterator[bytes]:
        container = self._get_container(db, worker_id)
        return container.logs(stream=True, follow=True, tail=tail, timestamps=True)
