import uuid
from datetime import timedelta

import pytest

pytest.importorskip("docker")

from db.sunbeamdb.models import EventCheckpoint, WorkerKind, WorkerRun, WorkerStatus
from server.services.metrics_cache import MetricsCache
from server.services.watchdog_service import WatchdogService
from tests.infrastructure.conftest import naive_utcnow
from tests.infrastructure.test_worker_service import FakeContainer, FakeDockerClient


@pytest.fixture(autouse=True)
def naive_watchdog_clock(monkeypatch):
    monkeypatch.setattr("server.services.watchdog_service.utcnow", naive_utcnow)


@pytest.fixture(autouse=True)
def clean_metrics_cache():
    MetricsCache._store.clear()
    yield
    MetricsCache._store.clear()


@pytest.fixture
def fake_docker():
    return FakeDockerClient()


@pytest.fixture
def watchdog(fake_docker, session_factory):
    service = WatchdogService(
        docker_client=fake_docker,
        session_factory=session_factory,
        heartbeat_timeout_s=10.0,
        startup_grace_s=60.0,
        stop_grace_s=30.0,
        build_timeout_s=600.0,
    )
    # A server that has been up a while, so a worker's silence counts in full
    service._started_at = naive_utcnow() - timedelta(hours=1)
    return service


@pytest.fixture
def make_worker(session_factory, seeded_event):
    def _make(
        *,
        status=WorkerStatus.RUNNING,
        age_s: float = 0.0,
        heartbeat_age_s: float | None = None,
        stop_requested_age_s: float | None = None,
        container_id: str | None = None,
        kind=WorkerKind.CONTAINER,
        started_age_s: float | None = None,
    ) -> uuid.UUID:
        now = naive_utcnow()
        worker = WorkerRun(
            event_id=seeded_event.event_id,
            pipeline_edition="v3_0",
            image_tag="sunbeam-worker:v3_0" if kind == WorkerKind.CONTAINER else None,
            status=status,
            container_id=container_id,
            kind=kind,
            created_at=now - timedelta(seconds=age_s),
            started_at=now - timedelta(seconds=started_age_s) if started_age_s is not None else None,
            last_heartbeat_at=(
                now - timedelta(seconds=heartbeat_age_s)
                if heartbeat_age_s is not None
                else None
            ),
            stop_requested=stop_requested_age_s is not None,
            stop_requested_at=(
                now - timedelta(seconds=stop_requested_age_s)
                if stop_requested_age_s is not None
                else None
            ),
        )

        with session_factory() as session:
            session.add(worker)
            session.commit()
            return worker.id

    return _make


@pytest.fixture
def get_worker(session_factory):
    def _get(worker_id: uuid.UUID) -> WorkerRun:
        with session_factory() as session:
            return session.get(WorkerRun, worker_id)

    return _get


def add_container(fake_docker, **kwargs) -> FakeContainer:
    container = FakeContainer(**kwargs)
    fake_docker.containers.by_id[container.id] = container
    return container


class TestNeverLaunched:
    def test_young_worker_without_container_left_alone(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(status=WorkerStatus.REQUESTED, age_s=5)

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.REQUESTED

    def test_worker_that_never_launched_is_lost_after_grace(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(status=WorkerStatus.REQUESTED, age_s=120)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "never launched" in worker.status_message


class TestBuilding:
    def test_build_outlasting_startup_grace_left_alone(self, watchdog, make_worker, get_worker):
        worker_id = make_worker(status=WorkerStatus.BUILDING, age_s=300)

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.BUILDING

    def test_build_past_its_timeout_fails(self, watchdog, make_worker, get_worker):
        worker_id = make_worker(status=WorkerStatus.BUILDING, age_s=900)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.FAILED
        assert "build timed out" in worker.status_message

    def test_stopped_while_building_is_cancelled(self, watchdog, make_worker, get_worker):
        worker_id = make_worker(status=WorkerStatus.STOP_REQUESTED, age_s=5, stop_requested_age_s=1)

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.CANCELLED

    def test_startup_grace_counts_from_launch_not_creation(
        self, watchdog, fake_docker, make_worker, get_worker,
    ):
        # Built for ten minutes, then launched five seconds ago
        container = add_container(fake_docker)
        worker_id = make_worker(
            status=WorkerStatus.STARTING, age_s=600, started_age_s=5, container_id=container.id,
        )

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.STARTING


class TestContainerGone:
    def test_missing_container_marks_worker_lost(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(container_id="vanished")

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "no longer exists" in worker.status_message

    def test_clean_exit_without_completion_report_is_failed(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="exited", exit_code=0)
        worker_id = make_worker(container_id=container.id)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.FAILED
        assert "exited without reporting completion" in worker.status_message

    def test_nonzero_exit_is_failed_with_exit_code(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="exited", exit_code=137)
        worker_id = make_worker(container_id=container.id)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.FAILED
        assert "exit code 137" in worker.status_message


def claim_event(session_factory, event_id, worker_id) -> None:
    """ The event as its worker leaves it while writing: claimed, by that run. """
    with session_factory() as session:
        session.add(EventCheckpoint(
            event_id=event_id, owner="writer", owner_seen_at=naive_utcnow(), worker_run_id=worker_id,
        ))
        session.commit()


def event_owner(session_factory, event_id):
    with session_factory() as session:
        return session.get(EventCheckpoint, event_id).owner


class TestEventRelease:
    """ A worker whose container is known to be gone can't write any more, so its event can be launched at once. """

    def test_an_exited_containers_event_is_released(
        self, watchdog, fake_docker, make_worker, session_factory, seeded_event
    ):
        container = add_container(fake_docker, status="exited", exit_code=137)
        worker_id = make_worker(container_id=container.id)
        claim_event(session_factory, seeded_event.event_id, worker_id)

        watchdog._sweep()

        assert event_owner(session_factory, seeded_event.event_id) is None

    def test_a_killed_silent_workers_event_is_released(
        self, watchdog, fake_docker, make_worker, session_factory, seeded_event
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(container_id=container.id, heartbeat_age_s=60)
        claim_event(session_factory, seeded_event.event_id, worker_id)

        watchdog._sweep()

        assert event_owner(session_factory, seeded_event.event_id) is None

    def test_an_external_workers_event_waits_for_its_claim_to_lapse(
        self, watchdog, make_worker, session_factory, seeded_event
    ):
        """ Silent isn't dead, and there's no container to kill: it might still be writing. """
        worker_id = make_worker(kind=WorkerKind.EXTERNAL, heartbeat_age_s=60)
        claim_event(session_factory, seeded_event.event_id, worker_id)

        watchdog._sweep()

        assert event_owner(session_factory, seeded_event.event_id) == "writer"

    def test_another_runs_claim_is_left_alone(
        self, watchdog, fake_docker, make_worker, session_factory, seeded_event
    ):
        container = add_container(fake_docker, status="exited", exit_code=1)
        make_worker(container_id=container.id)
        claim_event(session_factory, seeded_event.event_id, uuid.uuid4())

        watchdog._sweep()

        assert event_owner(session_factory, seeded_event.event_id) == "writer"


class TestStopGrace:
    def test_worker_ignoring_stop_request_is_killed(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(
            status=WorkerStatus.STOP_REQUESTED,
            container_id=container.id,
            heartbeat_age_s=1,
            stop_requested_age_s=60,
        )

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert container.killed is True
        assert worker.status == WorkerStatus.CANCELLED
        assert "grace period" in worker.status_message

    def test_worker_within_stop_grace_not_killed(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(
            status=WorkerStatus.STOP_REQUESTED,
            container_id=container.id,
            heartbeat_age_s=1,
            stop_requested_age_s=5,
        )

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert container.killed is False
        assert worker.status == WorkerStatus.STOP_REQUESTED


class TestHeartbeatTimeout:
    def test_stale_heartbeat_marks_worker_lost(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(container_id=container.id, heartbeat_age_s=60)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "stopped heartbeating" in worker.status_message
        # Silent isn't dead: it mustn't keep writing once the event can be launched again
        assert container.killed

    def test_silence_while_the_server_was_down_doesnt_count(
        self, fake_docker, session_factory, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        # Its last heartbeat was before this server (re)started, more than the timeout ago
        worker_id = make_worker(container_id=container.id, heartbeat_age_s=60)
        restarted = WatchdogService(docker_client=fake_docker, session_factory=session_factory, heartbeat_timeout_s=10.0)

        restarted._sweep()

        assert get_worker(worker_id).status == WorkerStatus.RUNNING

    def test_fresh_heartbeat_left_alone(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(container_id=container.id, heartbeat_age_s=1)

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.RUNNING


class TestStartupGrace:
    def test_starting_worker_with_container_lost_after_grace(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(
            status=WorkerStatus.STARTING, container_id=container.id, age_s=120
        )

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "never became healthy" in worker.status_message

    def test_starting_worker_within_grace_left_alone(
        self, watchdog, fake_docker, make_worker, get_worker
    ):
        container = add_container(fake_docker, status="running")
        worker_id = make_worker(
            status=WorkerStatus.STARTING, container_id=container.id, age_s=5
        )

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.STARTING


class TestExternalWorkers:
    """Self-registered workers: no container to inspect, heartbeats only."""

    def test_healthy_external_worker_is_not_marked_lost(
        self, watchdog, make_worker, get_worker
    ):
        # A container-kind worker without a container would be LOST after the
        # startup grace; an external worker with fresh heartbeats must not be.
        worker_id = make_worker(
            kind=WorkerKind.EXTERNAL, age_s=300, heartbeat_age_s=1
        )

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.RUNNING

    def test_external_worker_heartbeat_timeout_is_lost(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(kind=WorkerKind.EXTERNAL, heartbeat_age_s=60)

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "stopped heartbeating" in worker.status_message

    def test_external_worker_ignoring_stop_is_lost_not_killed(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(
            kind=WorkerKind.EXTERNAL,
            status=WorkerStatus.STOP_REQUESTED,
            heartbeat_age_s=1,
            stop_requested_age_s=60,
        )

        watchdog._sweep()

        worker = get_worker(worker_id)
        assert worker.status == WorkerStatus.LOST
        assert "no container to kill" in worker.status_message

    def test_external_worker_that_never_started_is_lost_after_grace(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(
            kind=WorkerKind.EXTERNAL, status=WorkerStatus.STARTING, age_s=120
        )

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.LOST

    def test_external_worker_within_startup_grace_left_alone(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(
            kind=WorkerKind.EXTERNAL, status=WorkerStatus.STARTING, age_s=5
        )

        watchdog._sweep()

        assert get_worker(worker_id).status == WorkerStatus.STARTING


class TestResolveSideEffects:
    def test_resolution_clears_metrics_cache(
        self, watchdog, make_worker, get_worker
    ):
        worker_id = make_worker(container_id="vanished")
        MetricsCache.set(worker_id, {"idle_pct": 1.0})

        watchdog._sweep()

        assert MetricsCache.get(worker_id) is None

    def test_terminal_worker_is_not_touched(
        self, watchdog, session_factory, make_worker, get_worker
    ):
        worker_id = make_worker(status=WorkerStatus.COMPLETED, container_id="vanished")

        watchdog._sweep()

        # Terminal workers are excluded from the sweep entirely.
        assert get_worker(worker_id).status == WorkerStatus.COMPLETED


class TestOldContainers:
    def finish(self, session_factory, worker_id, age: timedelta):
        with session_factory() as session:
            worker = session.get(WorkerRun, worker_id)
            worker.status = WorkerStatus.COMPLETED
            worker.stopped_at = naive_utcnow() - age
            session.commit()

    def test_a_long_finished_runs_container_is_removed_keeping_its_logs(
        self, watchdog, fake_docker, session_factory, make_worker, get_worker
    ):
        old, recent = add_container(fake_docker, status="exited"), add_container(fake_docker, status="exited")
        old_id = make_worker(container_id=old.id)
        self.finish(session_factory, old_id, timedelta(days=8))
        recent_id = make_worker(container_id=recent.id)
        self.finish(session_factory, recent_id, timedelta(days=1))

        watchdog._sweep()

        assert getattr(old, "removed", False) and not getattr(recent, "removed", False)
        assert get_worker(old_id).log_tail == "line-1\nline-2"
        assert get_worker(recent_id).log_tail is None

    def test_a_container_already_gone_is_not_looked_for_again(
        self, watchdog, session_factory, make_worker, get_worker
    ):
        worker_id = make_worker(container_id="gone")
        self.finish(session_factory, worker_id, timedelta(days=8))

        watchdog._sweep()

        assert get_worker(worker_id).log_tail == ""
