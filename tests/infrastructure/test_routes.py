import uuid
from datetime import datetime

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("docker")

from docker.errors import DockerException
from fastapi.testclient import TestClient

from db.sunbeamdb.models import Event, EventCheckpoint, RunLog, Sample, WorkerRun, WorkerStatus
from server.deps import get_db
from server.routes.workers import get_worker_service
from server.services.metrics_cache import MetricsCache
from tests.infrastructure.conftest import FakeChecker, make_worker_service, naive_utcnow
from tests.infrastructure.test_worker_service import FakeDockerClient


@pytest.fixture(autouse=True)
def clean_metrics_cache():
    MetricsCache._store.clear()
    yield
    MetricsCache._store.clear()


@pytest.fixture(autouse=True)
def naive_service_clock(monkeypatch):
    monkeypatch.setattr("server.services.worker_service.utcnow", naive_utcnow)


@pytest.fixture
def fake_docker():
    return FakeDockerClient()


@pytest.fixture
def checker():
    return FakeChecker()


@pytest.fixture
def client(session_factory, fake_docker, checker):
    from server.main import create_app

    app = create_app(lifespan=None)

    def override_get_db():
        db = session_factory()
        try:
            yield db
        finally:
            db.close()

    service = make_worker_service(fake_docker, session_factory, checker=checker)

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_worker_service] = lambda: service

    with TestClient(app) as test_client:
        yield test_client


def end_event(session_factory, seeded_event):
    """ Give the seeded event an end date in the past, so workers replay it. """
    with session_factory() as session:
        session.get(Event, seeded_event.event_id).ends_at = datetime(2026, 7, 1, 13, 0, 0)
        session.commit()


@pytest.fixture
def make_worker(session_factory, seeded_event):
    def _make(*, status=WorkerStatus.RUNNING, **overrides) -> uuid.UUID:
        worker = WorkerRun(
            event_id=seeded_event.event_id,
            pipeline_edition="v3_0",
            image_tag="sunbeam-worker:v3_0",
            status=status,
            **overrides,
        )
        with session_factory() as session:
            session.add(worker)
            session.commit()
            return worker.id

    return _make


def launch_worker(client, seeded_event) -> dict:
    response = client.post(
        "/workers/launch",
        json={"event_id": seeded_event.event_id},
    )
    assert response.status_code == 200
    return response.json()


METRICS_PAYLOAD = {"idle_pct": 90.0, "busy_pct": 10.0, "writer_ms": 1.5, "pipelines": []}


class TestEventRoutes:
    def test_list_events(self, client, seeded_event):
        response = client.get("/events")

        assert response.status_code == 200
        events = response.json()
        assert len(events) == 1
        assert events[0]["name"] == seeded_event.event_name
        assert events[0]["pipeline_edition"] == "v3_0"

    def test_get_event_by_id(self, client, seeded_event):
        response = client.get(f"/events/{seeded_event.event_id}")

        assert response.status_code == 200
        assert response.json()["id"] == seeded_event.event_id

    def test_get_unknown_event_is_404(self, client):
        assert client.get("/events/999999").status_code == 404

    def test_event_without_an_end_has_not_ended(self, client, seeded_event):
        assert client.get(f"/events/{seeded_event.event_id}").json()["has_ended"] is False

    def test_past_event_has_ended(self, client, session_factory, seeded_event):
        end_event(session_factory, seeded_event)

        assert client.get(f"/events/{seeded_event.event_id}").json()["has_ended"] is True

    def test_status_follows_the_checkpoint_and_the_workers(self, client, session_factory, seeded_event, make_worker):
        def status():
            event = client.get(f"/events/{seeded_event.event_id}").json()
            return event["status"], event["processed_through"]

        assert status() == ("unprocessed", None)

        with session_factory() as session:
            session.add(EventCheckpoint(event_id=seeded_event.event_id, watermark=datetime(2026, 7, 1, 12, 30)))
            session.commit()
        assert status() == ("partial", "2026-07-01T12:30:00")

        worker_id = make_worker(status=WorkerStatus.RUNNING)
        assert status()[0] == "ongoing"

        # However the run ended (here it just died), the event is where its checkpoint says
        with session_factory() as session:
            session.get(WorkerRun, worker_id).status = WorkerStatus.LOST
            session.get(EventCheckpoint, seeded_event.event_id).complete = True
            session.commit()
        assert status()[0] == "processed"

    def test_new_event_has_not_run(self, client, seeded_event):
        event = client.get(f"/events/{seeded_event.event_id}").json()

        assert (event["status"], event["running"], event["sample_count"]) == ("unprocessed", False, 0)

    def test_event_with_an_active_worker_is_running(self, client, seeded_event, make_worker):
        make_worker(status=WorkerStatus.RUNNING)

        assert client.get("/events").json()[0]["running"] is True

    def test_event_whose_workers_all_finished_is_not_running(self, client, seeded_event, make_worker):
        make_worker(status=WorkerStatus.COMPLETED)

        assert client.get("/events").json()[0]["running"] is False

    def test_sample_count_counts_the_events_samples(self, client, session_factory, seeded_event):
        with session_factory() as session:
            session.add_all([
                Sample(event_id=seeded_event.event_id, signal_id=signal_id, ts=datetime(2026, 7, 1, 12), value_f64=1.0)
                for signal_id in seeded_event.signal_ids.values()
            ])
            session.commit()

        assert client.get("/events").json()[0]["sample_count"] == len(seeded_event.signal_ids)


class TestPipelineEditionRoutes:
    def test_lists_registered_editions(self, client):
        response = client.get("/pipeline-editions")

        assert response.status_code == 200
        v3_0 = next(edition for edition in response.json() if edition["id"] == "v3_0")
        assert v3_0["name"] == "Brightside 2024"
        assert "MotorPower" in v3_0["stages"]
        assert "Ingress" not in v3_0["stages"]


class TestLaunchRoute:
    def test_launch_returns_starting_worker(self, client, seeded_event, fake_docker):
        worker = launch_worker(client, seeded_event)

        assert worker["status"] == "starting"
        assert worker["event_id"] == seeded_event.event_id
        assert worker["container_id"] is not None
        assert len(fake_docker.containers.run_calls) == 1

    def test_launch_ignores_a_requested_edition(self, client, seeded_event, fake_docker):
        # The worker always runs the event's own edition
        response = client.post(
            "/workers/launch",
            json={"event_id": seeded_event.event_id, "pipeline_edition": "v4_0"},
        )

        assert response.json()["pipeline_edition"] == "v3_0"

    def test_launch_with_connection_and_reprocess(self, client, seeded_event, fake_docker):
        response = client.post(
            "/workers/launch",
            json={
                "event_id": seeded_event.event_id,
                "influx_connection_id": seeded_event.connection_id, "reprocess": True,
            },
        )

        worker = response.json()
        assert worker["influx_connection_id"] == seeded_event.connection_id
        assert worker["influx_connection_name"] == "test-influx"
        assert worker["source_ref"] is None
        assert worker["reprocess"] is True
        environment = fake_docker.containers.run_calls[0]["environment"]
        assert environment["SUNBEAM_INFLUX_BUCKET"] == "test-bucket"
        assert environment["SUNBEAM_REPROCESS"] == "true"

    def test_launch_unknown_connection_is_404(self, client, seeded_event):
        response = client.post(
            "/workers/launch",
            json={"event_id": seeded_event.event_id, "influx_connection_id": 999},
        )

        assert response.status_code == 404
        assert "No connection exists" in response.json()["detail"]

    def test_launch_with_a_failing_connection_is_422_and_launches_nothing(
        self, client, seeded_event, fake_docker, checker,
    ):
        checker.fail_with = "no data in 'test-bucket'"

        response = client.post(
            "/workers/launch",
            json={"event_id": seeded_event.event_id},
        )

        assert response.status_code == 422
        assert "no data in 'test-bucket'" in response.json()["detail"]
        assert fake_docker.containers.run_calls == []
        assert client.get("/workers").json() == []

    def test_launch_while_the_event_has_an_active_worker_is_409(self, client, seeded_event, make_worker):
        make_worker()

        response = client.post("/workers/launch", json={"event_id": seeded_event.event_id})

        assert response.status_code == 409
        assert "has an active worker" in response.json()["detail"]

    def test_launch_unknown_event_is_404(self, client):
        response = client.post(
            "/workers/launch",
            json={"event_id": 999999},
        )

        assert response.status_code == 404
        assert "No event exists" in response.json()["detail"]


class TestRegisterRoute:
    def test_register_returns_external_worker(self, client, seeded_event):
        response = client.post(
            "/workers/register",
            json={
                "event_name": seeded_event.event_name,
                "pipeline_edition": "v3_0",
                "host": "joshuas-laptop",
            },
        )

        assert response.status_code == 200
        body = response.json()
        assert body["kind"] == "external"
        assert body["status"] == "starting"
        assert body["image_tag"] is None
        assert body["host"] == "joshuas-laptop"

        # The issued ID immediately works for the rest of the lifecycle.
        worker_id = body["id"]
        permission = client.get(f"/workers/{worker_id}/permission").json()
        assert permission["allowed"] is True

    def test_register_unknown_event_is_404(self, client):
        response = client.post(
            "/workers/register",
            json={"event_name": "no-such-event", "pipeline_edition": "v3_0"},
        )

        assert response.status_code == 404
        assert "No event exists" in response.json()["detail"]

    def test_register_unknown_edition_is_400(self, client, seeded_event):
        response = client.post(
            "/workers/register",
            json={"event_name": seeded_event.event_name, "pipeline_edition": "nope"},
        )

        assert response.status_code == 400


class TestListWorkersRoute:
    def test_lists_all_workers(self, client, make_worker):
        make_worker(status=WorkerStatus.RUNNING)
        make_worker(status=WorkerStatus.COMPLETED)

        response = client.get("/workers")

        assert response.status_code == 200
        assert len(response.json()) == 2

    def test_active_only_filters_terminal_workers(self, client, make_worker):
        active_id = make_worker(status=WorkerStatus.RUNNING)
        make_worker(status=WorkerStatus.COMPLETED)
        make_worker(status=WorkerStatus.FAILED)

        response = client.get("/workers", params={"active_only": True})

        workers = response.json()
        assert [w["id"] for w in workers] == [str(active_id)]


class TestWorkerLifecycleRoutes:
    def test_heartbeat_updates_worker(self, client, make_worker):
        worker_id = make_worker(status=WorkerStatus.STARTING)

        response = client.post(
            f"/workers/{worker_id}/heartbeat",
            json={"status": "running", "status_message": "ok"},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "running"
        assert body["status_message"] == "ok"
        assert body["last_heartbeat_at"] is not None

    def test_heartbeat_unknown_worker_is_404(self, client):
        response = client.post(
            f"/workers/{uuid.uuid4()}/heartbeat", json={"status": "running"}
        )

        assert response.status_code == 404

    def test_permission_allowed_for_active_worker(self, client, make_worker):
        worker_id = make_worker()

        response = client.get(f"/workers/{worker_id}/permission")

        assert response.status_code == 200
        assert response.json() == {
            "allowed": True,
            "reason": None,
        }

    def test_stop_then_permission_denied(self, client, make_worker):
        worker_id = make_worker()

        stop_response = client.post(f"/workers/{worker_id}/stop")
        assert stop_response.status_code == 200
        assert stop_response.json()["status"] == "stop_requested"

        permission = client.get(f"/workers/{worker_id}/permission").json()
        assert permission["allowed"] is False
        assert permission["reason"] == "Stop requested."

    def test_stop_unknown_worker_is_404(self, client):
        assert client.post(f"/workers/{uuid.uuid4()}/stop").status_code == 404

    def test_complete_marks_worker(self, client, make_worker):
        worker_id = make_worker()

        response = client.post(
            f"/workers/{worker_id}/complete",
            json={"success": False, "message": "boom"},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "failed"
        assert body["failure_reason"] == "boom"

    def test_complete_unknown_worker_is_404(self, client):
        response = client.post(
            f"/workers/{uuid.uuid4()}/complete", json={"success": True}
        )

        assert response.status_code == 404


class TestMetricsRoutes:
    def test_report_then_read_metrics(self, client, make_worker):
        worker_id = make_worker()

        report = client.post(f"/workers/{worker_id}/metrics", json=METRICS_PAYLOAD)
        assert report.status_code == 204

        read = client.get(f"/workers/{worker_id}/metrics")
        assert read.status_code == 200
        body = read.json()
        assert body["idle_pct"] == 90.0
        assert body["reported_at"] is not None

    def test_progress_round_trips(self, client, make_worker):
        worker_id = make_worker()
        replay = {
            "start": "2024-07-16T15:00:00Z", "end": "2024-07-16T21:53:49Z",
            "current": "2024-07-16T17:41:06Z", "fraction": 0.39, "live": False, "behind_s": 100.0,
            "processed_s": 9666.0, "total_s": 24829.0, "elapsed_s": 11.6,
            "speed": 833.3, "eta_s": 18.2,
        }

        client.post(f"/workers/{worker_id}/metrics", json={**METRICS_PAYLOAD, "progress": replay})
        body = client.get(f"/workers/{worker_id}/metrics").json()

        assert body["progress"]["fraction"] == 0.39
        assert body["progress"]["speed"] == 833.3

    def test_progress_is_optional(self, client, make_worker):
        worker_id = make_worker()

        client.post(f"/workers/{worker_id}/metrics", json=METRICS_PAYLOAD)

        assert client.get(f"/workers/{worker_id}/metrics").json()["progress"] is None

    def test_report_for_terminal_worker_is_404(self, client, make_worker):
        worker_id = make_worker(status=WorkerStatus.COMPLETED)

        response = client.post(f"/workers/{worker_id}/metrics", json=METRICS_PAYLOAD)

        assert response.status_code == 404

    def test_read_without_report_is_404(self, client, make_worker):
        worker_id = make_worker()

        assert client.get(f"/workers/{worker_id}/metrics").status_code == 404

    def test_invalid_payload_is_422(self, client, make_worker):
        worker_id = make_worker()

        response = client.post(f"/workers/{worker_id}/metrics", json={"idle_pct": 1.0})

        assert response.status_code == 422


class TestLogsRoutes:
    def test_get_logs_for_launched_worker(self, client, seeded_event):
        worker = launch_worker(client, seeded_event)

        response = client.get(f"/workers/{worker['id']}/logs")

        assert response.status_code == 200
        assert response.json()["lines"] == ["line-1", "line-2"]

    def test_logs_without_container_is_404(self, client, make_worker):
        worker_id = make_worker()

        assert client.get(f"/workers/{worker_id}/logs").status_code == 404

    def test_logs_of_a_removed_container_come_from_what_was_saved(self, client, session_factory, make_worker):
        worker_id = make_worker(status=WorkerStatus.COMPLETED, container_id="removed", log_tail="a\nb\nc")

        assert client.get(f"/workers/{worker_id}/logs", params={"tail": 2}).json()["lines"] == ["b", "c"]

    def test_run_log_lists_what_the_worker_kept(self, client, session_factory, seeded_event, make_worker):
        worker_id = make_worker()
        with session_factory() as session:
            session.add_all([
                RunLog(
                    event_id=seeded_event.event_id, worker_run_id=worker_id, logged_at=datetime(2026, 7, 1, 12, 0, i),
                    data_ts=datetime(2026, 7, 1, 11), level="WARNING", source="PackPower", message=f"message {i}",
                )
                for i in range(3)
            ])
            session.commit()

        entries = client.get(f"/workers/{worker_id}/run-log", params={"limit": 2}).json()

        assert [entry["message"] for entry in entries] == ["message 1", "message 2"]
        assert entries[0]["source"] == "PackPower" and entries[0]["data_ts"] is not None
        assert client.get(f"/workers/{uuid.uuid4()}/run-log").status_code == 404

        after = client.get(f"/workers/{worker_id}/run-log", params={"after": entries[0]["id"]}).json()
        assert [entry["message"] for entry in after] == ["message 2"]

    def test_the_worker_list_carries_each_active_runs_health(self, client, make_worker):
        finished = make_worker(status=WorkerStatus.COMPLETED)
        troubled = make_worker()
        issue = {"stage": "Ingress_1Hz", "subject": "PackVoltage", "problem": "No data", "since": "2024-07-16T21:53:49Z"}
        MetricsCache.set(troubled, {"health": [issue]})
        MetricsCache.set(finished, {"health": [issue]})
        try:
            health = {worker["id"]: worker["health"] for worker in client.get("/workers").json()}
        finally:
            MetricsCache.clear(troubled)
            MetricsCache.clear(finished)

        # A run that has ended has no health: what was wrong while it ran has stopped mattering
        assert health[str(finished)] is None
        assert health[str(troubled)] == [issue]

    def test_stream_logs_emits_sse_lines(self, client, seeded_event):
        worker = launch_worker(client, seeded_event)

        with client.stream("GET", f"/workers/{worker['id']}/logs/stream") as response:
            assert response.status_code == 200
            body = "".join(response.iter_text())

        assert "data: line-1" in body
        assert "data: line-2" in body


class TestHealthRoute:
    def test_healthy(self, client, engine, monkeypatch):
        class FakeDockerDaemon:
            def ping(self):
                return True

            def close(self):
                pass

        monkeypatch.setattr("server.main.get_engine", lambda: engine)
        monkeypatch.setattr(
            "server.main.docker.from_env", lambda: FakeDockerDaemon()
        )

        response = client.get("/health")

        assert response.status_code == 200
        assert response.json() == {"status": "ok"}

    def test_database_down_is_503(self, client, monkeypatch):
        def broken_engine():
            raise RuntimeError("db down")

        monkeypatch.setattr("server.main.get_engine", broken_engine)

        response = client.get("/health")

        assert response.status_code == 503
        assert "PostgreSQL unavailable" in response.json()["detail"]

    def test_docker_down_is_503(self, client, engine, monkeypatch):
        monkeypatch.setattr("server.main.get_engine", lambda: engine)

        def broken_docker():
            raise DockerException("daemon down")

        monkeypatch.setattr("server.main.docker.from_env", broken_docker)

        response = client.get("/health")

        assert response.status_code == 503
        assert "Docker unavailable" in response.json()["detail"]
