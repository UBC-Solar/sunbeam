import logging
import threading
from datetime import datetime, timedelta

import docker
from docker.errors import DockerException, NotFound
from sqlalchemy import update

from db.sunbeamdb.models import TERMINAL_WORKER_STATUSES, EventCheckpoint, WorkerKind, WorkerRun, WorkerStatus
from db.timeutil import as_utc, utcnow
from server.db import get_session_factory
from server.services.metrics_cache import MetricsCache

logger = logging.getLogger("sunbeam.server.watchdog")

NON_TERMINAL_STATUSES = [
    status for status in WorkerStatus if status not in TERMINAL_WORKER_STATUSES
]

HEARTBEATING_STATUSES = {
    WorkerStatus.RUNNING,
    WorkerStatus.STOP_REQUESTED,
    WorkerStatus.STOPPING,
}


class WatchdogService:
    """
    Reconciles WorkerRun rows against reality: the server is the source
    of truth for a run's lifecycle, not the worker process, which may be dead,
    hung, or unreachable. Runs on its own thread, independent of request
    handling.
    """

    def __init__(
        self,
        *,
        docker_client=None,
        session_factory=None,
        poll_interval_s: float = 5.0,
        heartbeat_timeout_s: float = 10.0,
        startup_grace_s: float = 60.0,
        stop_grace_s: float = 30.0,
        build_timeout_s: float = 20 * 60.0,
        container_retention_s: float = 7 * 24 * 3600.0,
        log_tail_lines: int = 2000,
    ) -> None:
        """
        :param container_retention_s: How long a finished run's container (and so its full logs) is kept
        :param log_tail_lines: How much of its logs is saved to the run when it's removed
        """
        self._docker = docker_client if docker_client is not None else docker.from_env()
        # A zero-arg callable returning a Session; resolved lazily so tests
        # never touch the real database configuration.
        self._session_factory = session_factory
        self._poll_interval_s = poll_interval_s
        self._heartbeat_timeout_s = heartbeat_timeout_s
        self._startup_grace_s = startup_grace_s
        self._stop_grace_s = stop_grace_s
        self._build_timeout_s = build_timeout_s
        self._container_retention_s = container_retention_s
        self._log_tail_lines = log_tail_lines
        # Workers can't heartbeat to a server that isn't running, so silence is only counted from here on
        self._started_at = utcnow()

        self._shutdown_event = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="sunbeam-server-watchdog",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._shutdown_event.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._shutdown_event.is_set():
            try:
                self._sweep()
            except Exception:
                logger.exception("Watchdog sweep failed")

            self._shutdown_event.wait(self._poll_interval_s)

    def _make_session(self):
        factory = self._session_factory or get_session_factory()
        return factory()

    def _sweep(self) -> None:
        db = self._make_session()
        try:
            workers = (
                db.query(WorkerRun)
                .filter(WorkerRun.status.in_(NON_TERMINAL_STATUSES))
                .all()
            )

            for worker in workers:
                try:
                    self._check_worker(db, worker)
                except DockerException:
                    logger.exception(
                        "Docker error while checking worker %s", worker.id
                    )

            self._remove_old_containers(db)
        finally:
            db.close()

    def _resolve(
            self, db, worker: WorkerRun, status: WorkerStatus, reason: str, *, container_gone: bool = False,
    ) -> None:
        """
        :param container_gone: The worker's container is known not to be running (exited, removed, or killed), so
            it can't write the event any more: the event is released straight away, rather than once the worker's
            hold on it lapses (see EventWriter), and can be launched again at once
        """
        # worker was read without a lock, so it may be stale by now (e.g. a
        # heartbeat could have landed concurrently). Re-fetch under
        # SELECT ... FOR UPDATE and re-check terminal status immediately
        # before writing, so this can't clobber a concurrent resolution.
        # WorkerService.heartbeat takes the same lock for the same reason.
        locked = db.get(WorkerRun, worker.id, with_for_update=True)
        if locked is None or locked.status in TERMINAL_WORKER_STATUSES:
            return

        logger.warning("Worker %s -> %s: %s", locked.id, status.value, reason)

        locked.status = status
        locked.status_message = reason
        locked.failure_reason = reason if status != WorkerStatus.COMPLETED else None
        locked.stopped_at = utcnow()

        if container_gone:
            # Only if it's still this run's: a worker that has since taken the event over keeps it
            db.execute(
                update(EventCheckpoint)
                .where(EventCheckpoint.worker_run_id == locked.id, EventCheckpoint.owner.is_not(None))
                .values(owner=None)
            )

        db.commit()
        MetricsCache.clear(locked.id)

    def _check_worker(self, db, worker: WorkerRun) -> None:
        now = utcnow()

        def older_than(since: datetime | None, limit_s: float) -> bool:
            return (now - (since or worker.created_at)).total_seconds() > limit_s

        # A container worker's container is the best evidence of how it's doing. A self-registered (external)
        # worker has none: there is nothing to inspect and nothing to kill, so it's supervised by the timing rules
        # below alone.
        container = None
        if worker.kind == WorkerKind.CONTAINER:
            if worker.container_id is None:
                self._check_unlaunched(db, worker, older_than)
                return

            try:
                container = self._docker.containers.get(worker.container_id)
            except NotFound:
                self._resolve(db, worker, WorkerStatus.LOST, "Container no longer exists.", container_gone=True)
                return

            if container.status in ("exited", "dead"):
                exit_code = container.attrs.get("State", {}).get("ExitCode")
                if exit_code == 0:
                    reason = "Container exited without reporting completion."
                else:
                    reason = f"Container exited unexpectedly (exit code {exit_code})."
                self._resolve(db, worker, WorkerStatus.FAILED, reason, container_gone=True)
                return

        if worker.status in (WorkerStatus.STOP_REQUESTED, WorkerStatus.STOPPING):
            if older_than(worker.stop_requested_at, self._stop_grace_s):
                if container is None:
                    self._resolve(
                        db, worker, WorkerStatus.LOST,
                        "External worker did not stop within the grace period (no container to kill).",
                    )
                    return

                logger.warning("Worker %s exceeded stop grace period, killing container", worker.id)
                self._resolve(
                    db, worker, WorkerStatus.CANCELLED, "Forcibly stopped after exceeding stop grace period.",
                    container_gone=self._kill(container, worker),
                )
                return

        if worker.status in HEARTBEATING_STATUSES:
            # Not while this server was down (restarting): the worker had nowhere to send its heartbeats
            last_heard = max(worker.last_heartbeat_at or worker.created_at, self._started_at)
            if older_than(last_heard, self._heartbeat_timeout_s):
                # A worker that's silent but not dead (hung, or cut off from the server) must not keep writing
                # once the run is lost and the event can be launched again
                killed = container is not None and self._kill(container, worker)
                self._resolve(db, worker, WorkerStatus.LOST, "Worker stopped heartbeating.", container_gone=killed)
            return

        if worker.status in (WorkerStatus.REQUESTED, WorkerStatus.STARTING):
            # started_at is stamped when the launch begins, which for a git build is long after created_at
            if older_than(worker.started_at, self._startup_grace_s):
                self._resolve(db, worker, WorkerStatus.LOST, "Worker never became healthy.")

    @staticmethod
    def _kill(container, worker: WorkerRun) -> bool:
        """ :return bool: Whether the container was killed """
        try:
            container.kill()
            return True
        except DockerException:
            logger.exception("Failed to kill container for worker %s", worker.id)
            return False

    def _remove_old_containers(self, db) -> None:
        """
        Remove the containers of runs that finished long ago, keeping the end of their logs with the run. Without
        this every run ever launched leaves a stopped container behind.
        """
        cutoff = utcnow() - timedelta(seconds=self._container_retention_s)
        old = (
            db.query(WorkerRun)
            .filter(
                WorkerRun.status.in_(TERMINAL_WORKER_STATUSES),
                WorkerRun.container_id.is_not(None),
                WorkerRun.log_tail.is_(None),
                WorkerRun.stopped_at.is_not(None),
            )
            .all()
        )
        for worker in old:
            if as_utc(worker.stopped_at) > as_utc(cutoff):
                continue
            try:
                container = self._docker.containers.get(worker.container_id)
                logs = container.logs(tail=self._log_tail_lines, timestamps=True).decode("utf-8", errors="replace")
                container.remove()
            except NotFound:
                logs = ""
            except DockerException:
                logger.exception("Failed to remove the container of worker %s", worker.id)
                continue
            # Empty rather than null once handled, so the run isn't looked at again
            worker.log_tail = logs
            db.commit()
            logger.info("Removed the container of worker %s, which stopped at %s", worker.id, worker.stopped_at)

    def _check_unlaunched(self, db, worker: WorkerRun, older_than) -> None:
        """ A container worker that has no container yet: building its image, or about to launch. """
        if worker.stop_requested:
            # The image build checks for this before launching anything
            self._resolve(db, worker, WorkerStatus.CANCELLED, "Stopped before its container launched.")
        elif worker.status == WorkerStatus.BUILDING:
            if older_than(worker.created_at, self._build_timeout_s):
                self._resolve(db, worker, WorkerStatus.FAILED, "Worker image build timed out.")
        elif older_than(worker.started_at, self._startup_grace_s):
            self._resolve(db, worker, WorkerStatus.LOST, "Worker never launched a container.")
