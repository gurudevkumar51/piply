"""Run gates must hold new work without interrupting active work."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from piply.api.app import create_app
from piply.cli.main import app
from piply.core.auth import issue_session, read_session
from piply.core.scheduler import PipelineScheduler
from piply.core.service import PipelineService
from piply.core.store import RunConcurrencyLimitError, RunStore, ScheduledRunExistsError
from piply.engine.task_runner import TaskExecutionResult, TaskRunner


def _project(tmp_path: Path, *, parallel: bool = False) -> Path:
    path = tmp_path / "piply.yaml"
    path.write_text(
        f"""version: '1'
workspace: .
pipelines:
  flow:
    max_parallel_tasks: {2 if parallel else 1}
    tasks:
      first: {{type: cli, command: echo first}}
      second: {{type: cli, command: echo second}}
      last: {{type: cli, command: echo last, depends_on: [first, second]}}
""",
        encoding="utf-8",
    )
    return path


def _wait_until(predicate, seconds: float = 5) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("Runtime did not reach the expected state")


@pytest.mark.parametrize("parallel", [False, True])
def test_pause_finishes_active_tasks_and_holds_pending_work(tmp_path: Path, monkeypatch, parallel: bool) -> None:
    service = PipelineService(config_path=_project(tmp_path, parallel=parallel))
    started = {name: threading.Event() for name in ("first", "second", "last")}
    release = threading.Event()

    def run_task(self, task):
        started[task.task_id].set()
        if task.task_id != "last":
            # Only the test releases work; slow startup must not fail a task.
            # The finally block always releases workers, including on failure.
            release.wait()
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(TaskRunner, "run", run_task)
    run = service.trigger_pipeline("flow")
    try:
        assert started["first"].wait(5)
        if parallel:
            assert started["second"].wait(5)
        assert service.set_run_paused(run.run_id, True).paused
        # A different store instance (CLI or another request) sees the same gate.
        assert RunStore(service.database_path).get_run(run.run_id).paused
        release.set()
        _wait_until(lambda: service.store.list_task_runs(run.run_id)[0].status == "success")
        assert not started["last"].wait(0.25)
        tasks = {task.task_id: task for task in service.store.list_task_runs(run.run_id)}
        assert tasks["last"].status == "queued"
        if not parallel:
            assert not started["second"].is_set()
        assert service.store.get_run(run.run_id).status == "running"
        assert not service.set_run_paused(run.run_id, False).paused
        _wait_until(lambda: service.store.get_run(run.run_id).status == "success")
        assert started["last"].is_set()
        assert {task.status for task in service.store.list_task_runs(run.run_id)} == {"success"}
        assert len(service.list_runs()) == 1
    finally:
        release.set()
        service.shutdown_runtime()


def test_resume_between_parallel_pause_checks_keeps_pending_tasks(tmp_path: Path, monkeypatch) -> None:
    service = PipelineService(config_path=_project(tmp_path, parallel=True))
    checks = 0
    invoked = []

    def paused_once(store, run_id):
        nonlocal checks
        checks += 1
        # The downstream admission sees pause; any subsequent read sees resume.
        return checks == 3

    def run_task(self, task):
        invoked.append(task.task_id)
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(service.engine, "_run_paused", paused_once)
    monkeypatch.setattr(TaskRunner, "run", run_task)
    try:
        run = service.trigger_pipeline("flow", wait=True)
        assert run.status == "success"
        assert set(invoked) == {"first", "second", "last"}
        assert {task.status for task in service.store.list_task_runs(run.run_id)} == {"success"}
    finally:
        service.shutdown_runtime()


@pytest.mark.parametrize("parallel", [False, True])
def test_cancel_a_paused_run(tmp_path: Path, monkeypatch, parallel: bool) -> None:
    service = PipelineService(config_path=_project(tmp_path, parallel=parallel))
    run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
    service.set_run_paused(run.run_id, True)
    invoked = threading.Event()

    def run_task(self, task):
        invoked.set()
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(TaskRunner, "run", run_task)
    service.engine.dispatch(service.get_pipeline("flow"), run, service.store)
    try:
        _wait_until(lambda: service.store.get_run(run.run_id).status == "running")
        service.cancel_run(run.run_id)
        _wait_until(lambda: service.store.get_run(run.run_id).status == "cancelled")
        assert not invoked.is_set()
        assert {task.status for task in service.store.list_task_runs(run.run_id)} == {"cancelled"}
    finally:
        service.shutdown_runtime()


def test_pause_and_task_claim_share_an_atomic_gate(tmp_path: Path) -> None:
    service = PipelineService(config_path=_project(tmp_path))
    run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
    service.set_run_paused(run.run_id, True)
    assert not service.store.mark_task_running(run.run_id, "first")
    service.set_run_paused(run.run_id, False)
    assert service.store.mark_task_running(run.run_id, "first")
    assert not service.store.mark_task_running(run.run_id, "first")
    service.store.finish_run(run.run_id, status="success")
    with pytest.raises(ValueError, match="Only queued or running"):
        service.set_run_paused(run.run_id, True)
    with pytest.raises(KeyError):
        service.set_run_paused("missing", True)


@pytest.mark.parametrize("parallel", [False, True])
def test_persisted_cancellation_releases_a_paused_worker(tmp_path: Path, monkeypatch, parallel: bool) -> None:
    service = PipelineService(config_path=_project(tmp_path, parallel=parallel))
    run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
    service.set_run_paused(run.run_id, True)
    invoked = threading.Event()

    def run_task(self, task):
        invoked.set()
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(TaskRunner, "run", run_task)
    service.engine.dispatch(service.get_pipeline("flow"), run, service.store)
    worker = service.engine._threads[run.run_id]
    try:
        _wait_until(lambda: service.store.get_run(run.run_id).status == "running")
        RunStore(service.database_path).cancel_run(run.run_id)
        worker.join(5)
        assert not worker.is_alive(), "persisted cancellation must release the pause wait"
        assert not invoked.is_set()
        assert service.store.get_run(run.run_id).status == "cancelled"
    finally:
        service.engine.cancel(run.run_id)
        worker.join(5)


def test_resume_between_claim_and_pause_read_does_not_cancel_task(tmp_path: Path, monkeypatch) -> None:
    service = PipelineService(config_path=_project(tmp_path))
    original = service.store.mark_task_running
    rejected_once = False
    invoked = []

    def claim(run_id, task_id):
        nonlocal rejected_once
        if not rejected_once:
            rejected_once = True
            service.store.set_run_paused(run_id, True)
            service.store.set_run_paused(run_id, False)
            return False
        return original(run_id, task_id)

    def run_task(self, task):
        invoked.append(task.task_id)
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(service.store, "mark_task_running", claim)
    monkeypatch.setattr(TaskRunner, "run", run_task)
    run = service.trigger_pipeline("flow", wait=True)
    assert run.status == "success"
    assert invoked == ["first", "second", "last"]


@pytest.mark.parametrize("parallel", [False, True])
def test_paused_run_keeps_concurrency_slot_and_pipeline_timeout(tmp_path: Path, parallel: bool) -> None:
    service = PipelineService(config_path=_project(tmp_path, parallel=parallel))
    pipeline = service.get_pipeline("flow")
    pipeline.timeout_seconds = 3
    run = service.store.create_run(pipeline, trigger="manual")
    service.set_run_paused(run.run_id, True)
    service.engine.dispatch(pipeline, run, service.store)
    try:
        _wait_until(lambda: service.store.get_run(run.run_id).status == "running")
        assert service.store.count_running_runs("flow") == 1
        service.enqueue_pipeline_trigger("flow", trigger="manual")
        assert service.drain_trigger_queue() == []
        assert service.store.pending_queue_item("flow").error == "a run is already in progress"
        _wait_until(lambda: service.store.get_run(run.run_id).status == "timed_out")
        assert {task.status for task in service.store.list_task_runs(run.run_id)} == {"timed_out"}
    finally:
        service.shutdown_runtime()


def test_run_pause_api_permissions_and_live_ui(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")
    with TestClient(create_app(str(_project(tmp_path)))) as client:
        service = client.app.state.service
        service.create_user("root", "password-root", role="admin")
        service.create_user("reader", "password-reader")
        service.grant_permission("reader", "flow", ["view"])
        service.create_user("operator", "password-operator")
        service.grant_permission("operator", "flow", ["view", "run"])
        run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
        url = f"/api/runs/{run.run_id}"
        assert client.post(url + "/pause", auth=("reader", "password-reader")).status_code == 403
        paused = client.post(url + "/pause", auth=("operator", "password-operator"))
        assert paused.status_code == 200
        assert paused.json()["paused"] is True
        page = client.get(f"/runs/{run.run_id}", auth=("reader", "password-reader"))
        assert page.status_code == 200
        assert 'aria-label="Resume run"' in page.text
        assert client.get("/runs", auth=("reader", "password-reader")).status_code == 200
        assert client.post(url + "/resume", auth=("operator", "password-operator")).json()["paused"] is False
        assert client.post("/api/runs/missing/pause", auth=("root", "password-root")).status_code == 404
        service.store.finish_run(run.run_id, status="success")
        assert client.post(url + "/pause", auth=("root", "password-root")).status_code == 400


def test_cli_run_pause_controls_the_persisted_gate(tmp_path: Path) -> None:
    config = _project(tmp_path)
    service = PipelineService(config_path=config)
    run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
    runner = CliRunner()
    assert runner.invoke(app, ["pause-run", run.run_id, "--config", str(config)]).exit_code == 0
    assert service.store.get_run(run.run_id).paused
    assert runner.invoke(app, ["resume-run", run.run_id, "--config", str(config)]).exit_code == 0
    assert not service.store.get_run(run.run_id).paused
    service.store.finish_run(run.run_id, status="success")
    assert runner.invoke(app, ["pause-run", run.run_id, "--config", str(config)]).exit_code == 1


@pytest.mark.parametrize("status", ["timed_out", "cancelled"])
def test_resume_retry_includes_stopped_tasks(tmp_path: Path, monkeypatch, status: str) -> None:
    service = PipelineService(config_path=_project(tmp_path))
    run = service.store.create_run(service.get_pipeline("flow"), trigger="manual")
    for task_id in ("first", "second", "last"):
        service.store.finish_task_run(run.run_id, task_id, status="success" if task_id == "first" else status)
    service.store.finish_run(run.run_id, status=status)
    invoked = []

    def run_task(self, task):
        invoked.append(task.task_id)
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(TaskRunner, "run", run_task)
    retry = service.retry_run(run.run_id, mode="resume", wait=True)
    assert retry.status == "success"
    assert invoked == ["second", "last"]


def test_password_change_revokes_old_sessions(tmp_path: Path) -> None:
    service = PipelineService(config_path=_project(tmp_path))
    service.create_user("alice", "old-password")
    token = issue_session(service.store, "alice")
    assert read_session(service.store, token) == "alice"
    service.update_user("alice", role="admin")
    assert read_session(service.store, token) == "alice"
    service.update_user("alice", password="new-password")
    assert read_session(service.store, token) is None
    assert read_session(service.store, issue_session(service.store, "alice")) == "alice"
    assert read_session(service.store, issue_session(service.store, "alice", ttl_seconds=-1)) is None
    assert read_session(service.store, "ascii.non-ascii-\u00e9") is None


SCHEDULE_CONFIG = """version: '1'
workspace: .
pipelines:
  first_job:
    tags: [daily]
    schedule: {cron: '5 * * * *'}
    tasks: {t: {type: cli, command: echo first}}
  held:
    tags: [daily]
    schedule: {cron: '6 * * * *'}
    tasks: {t: {type: cli, command: echo held}}
  disabled:
    enabled: false
    schedule: {cron: '8 * * * *'}
    tasks: {t: {type: cli, command: echo disabled}}
  second_job:
    tags: [daily]
    schedule: {cron: '10 * * * *'}
    tasks: {t: {type: cli, command: echo second}}
  third_job:
    schedule: {cron: '15 * * * *'}
    tasks: {t: {type: cli, command: echo third}}
  fourth_job:
    schedule: {cron: '20 * * * *'}
    tasks: {t: {type: cli, command: echo fourth}}
  fifth_job:
    schedule: {cron: '30 14 * * *'}
    tasks: {t: {type: cli, command: echo fifth}}
  sixth_job:
    schedule: {cron: '0 4 * * *'}
    tasks: {t: {type: cli, command: echo sixth}}
  manual:
    tasks: {t: {type: cli, command: echo manual}}
"""


def test_upcoming_top_five_excludes_paused_disabled_and_materialized(tmp_path: Path) -> None:
    config = tmp_path / "piply.yaml"
    config.write_text(SCHEDULE_CONFIG, encoding="utf-8")
    service = PipelineService(config_path=config)
    service.set_pipeline_paused("held", True)
    now = datetime(2026, 10, 2, 12, 0, tzinfo=timezone.utc)
    upcoming = service.list_upcoming_pipelines(now=now)

    assert [item["pipeline_id"] for item in upcoming] == [
        "first_job",
        "second_job",
        "third_job",
        "fourth_job",
        "fifth_job",
    ]
    assert all(item["state"] == "scheduled" for item in upcoming)
    assert [item["pipeline_id"] for item in service.list_upcoming_pipelines(now=now, pipeline_ids={"sixth_job"})] == [
        "sixth_job"
    ]
    assert service.list_upcoming_pipelines(now=now, pipeline_ids=set()) == []

    # Materializing a pipeline's next slot removes it from that slot and moves to its next slot.
    first_slot = datetime(2026, 10, 2, 12, 5, tzinfo=timezone.utc)
    service.store.create_run(service.get_pipeline("first_job"), trigger="schedule", scheduled_for=first_slot)
    shifted = service.list_upcoming_pipelines(now=now)
    first_entry = next(item for item in shifted if item["pipeline_id"] == "first_job")
    assert first_entry["scheduled_for"] == datetime(2026, 10, 2, 13, 5, tzinfo=timezone.utc)


def test_upcoming_ui_respects_visibility_filters_and_run_now(tmp_path: Path, monkeypatch) -> None:
    config = tmp_path / "piply.yaml"
    config.write_text(SCHEDULE_CONFIG, encoding="utf-8")
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")
    now = datetime(2026, 10, 2, 12, 0, tzinfo=timezone.utc)
    orig_list = PipelineService.list_upcoming_pipelines
    orig_launch = PipelineService.launch_upcoming_schedule

    def _pinned_list(self, **kwargs):
        kwargs.setdefault("now", now)
        return orig_list(self, **kwargs)

    def _pinned_launch(self, *args, **kwargs):
        kwargs.setdefault("now", now)
        return orig_launch(self, *args, **kwargs)

    monkeypatch.setattr(PipelineService, "list_upcoming_pipelines", _pinned_list)
    monkeypatch.setattr(PipelineService, "launch_upcoming_schedule", _pinned_launch)
    monkeypatch.setattr(
        TaskRunner,
        "run",
        lambda self, task: TaskExecutionResult(status="success", exit_code=0),
    )

    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        service.set_pipeline_paused("held", True)
        service.create_user("root", "root-password", role="admin")
        service.create_user("reader", "reader-password")
        service.grant_permission("reader", "first_job", ["view"])
        auth = ("reader", "reader-password")

        page = client.get("/runs", auth=auth)
        assert page.status_code == 200
        assert "Next 5 upcoming pipelines" in page.text
        assert 'href="/pipelines/first_job"' in page.text
        assert 'href="/pipelines/held"' not in page.text
        assert 'href="/pipelines/disabled"' not in page.text
        assert 'href="/pipelines/second_job"' not in page.text
        assert "No upcoming scheduled pipelines." in client.get("/runs?tag=missing", auth=auth).text
        assert "No upcoming scheduled pipelines." in client.get("/runs?pipeline_id=held", auth=auth).text

        next_slot = service.list_upcoming_pipelines(pipeline_ids={"first_job"})[0]["scheduled_for"]
        denied = client.post(
            "/runs/upcoming/run",
            json={"pipeline_id": "first_job", "scheduled_for": next_slot.isoformat()},
            auth=auth,
        )
        assert denied.status_code == 403

        admin_page = client.get("/runs", auth=("root", "root-password"))
        assert "Run now" in admin_page.text
        assert 'href="/pipelines/held"' not in admin_page.text
        assert 'href="/pipelines/sixth_job"' not in admin_page.text

        launched = client.post(
            "/runs/upcoming/run",
            json={"pipeline_id": "first_job", "scheduled_for": next_slot.isoformat()},
            auth=("root", "root-password"),
        )
        assert launched.status_code == 200, launched.text
        body = launched.json()
        assert body["trigger"] == "schedule"
        assert datetime.fromisoformat(body["scheduled_for"]) == next_slot
        assert body["actor"] == "root"

        audit_events = service.store.list_audit_events(actor="root", action="run.create")
        assert any(
            item["detail"].get("early_launch") is True and item["detail"].get("scheduled_for") == next_slot.isoformat()
            for item in audit_events
        )


def test_upcoming_launch_consumes_slot_and_prevents_scheduler_double_run(tmp_path: Path, monkeypatch) -> None:
    config = tmp_path / "piply.yaml"
    config.write_text(
        """version: '1'
workspace: .
pipelines:
  ticked:
    schedule: {every: 15m}
    tasks:
      main: {type: cli, command: echo ok}
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")
    monkeypatch.setattr(
        TaskRunner,
        "run",
        lambda self, task: TaskExecutionResult(status="success", exit_code=0),
    )

    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        service.create_user("ops", "ops-password", role="admin")
        now = datetime(2026, 10, 2, 12, 3, tzinfo=timezone.utc)
        slot = service.list_upcoming_pipelines(now=now)[0]["scheduled_for"]
        assert slot == datetime(2026, 10, 2, 12, 15, tzinfo=timezone.utc)

        orig_list = PipelineService.list_upcoming_pipelines
        orig_launch = PipelineService.launch_upcoming_schedule

        def _pinned_list(s, **kw):
            kw.setdefault("now", now)
            return orig_list(s, **kw)

        def _pinned_launch(s, *a, **kw):
            kw.setdefault("now", now)
            return orig_launch(s, *a, **kw)

        monkeypatch.setattr(PipelineService, "list_upcoming_pipelines", _pinned_list)
        monkeypatch.setattr(PipelineService, "launch_upcoming_schedule", _pinned_launch)

        res = client.post(
            "/runs/upcoming/run",
            json={"pipeline_id": "ticked", "scheduled_for": slot.isoformat()},
            auth=("ops", "ops-password"),
        )
        assert res.status_code == 200
        run_id = res.json()["id"]
        _wait_until(lambda: service.store.get_run(run_id).status == "success")

        # When the original schedule wall-clock time arrives, the scheduler sees it already ran.
        at_slot = slot + timedelta(seconds=1)
        assert service.enqueue_due_schedules(now=at_slot) == 0
        assert service.drain_trigger_queue(now=at_slot) == []
        assert len(service.list_runs(pipeline_id="ticked", limit=10)) == 1


def test_upcoming_launch_rejections_concurrency_and_race(tmp_path: Path, monkeypatch) -> None:
    config = tmp_path / "piply.yaml"
    config.write_text(SCHEDULE_CONFIG, encoding="utf-8")
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")
    now = datetime(2026, 10, 2, 12, 0, tzinfo=timezone.utc)
    orig_list = PipelineService.list_upcoming_pipelines
    orig_launch = PipelineService.launch_upcoming_schedule

    def _pinned_list(s, **kw):
        kw.setdefault("now", now)
        return orig_list(s, **kw)

    def _pinned_launch(s, *a, **kw):
        kw.setdefault("now", now)
        return orig_launch(s, *a, **kw)

    monkeypatch.setattr(PipelineService, "list_upcoming_pipelines", _pinned_list)
    monkeypatch.setattr(PipelineService, "launch_upcoming_schedule", _pinned_launch)

    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        service.create_user("root", "root-password", role="admin")
        auth = ("root", "root-password")
        service.set_pipeline_paused("held", True)

        # Out-of-top-5 pipeline rejected when unfiltered
        sixth_slot = service.list_upcoming_pipelines(pipeline_ids={"sixth_job"})[0]["scheduled_for"]
        out_of_preview = client.post(
            "/runs/upcoming/run",
            json={"pipeline_id": "sixth_job", "scheduled_for": sixth_slot.isoformat()},
            auth=auth,
        )
        assert out_of_preview.status_code == 400

        # Paused, disabled, manual, unknown, and tampered/stale slots are rejected
        for pid, ts in (
            ("held", datetime(2026, 10, 2, 12, 6, tzinfo=timezone.utc)),
            ("disabled", datetime(2026, 10, 2, 12, 8, tzinfo=timezone.utc)),
            ("manual", datetime(2026, 10, 2, 12, 10, tzinfo=timezone.utc)),
            ("first_job", datetime(2026, 10, 2, 11, 55, tzinfo=timezone.utc)),
            ("first_job", datetime(2026, 10, 2, 12, 7, tzinfo=timezone.utc)),
        ):
            response = client.post(
                "/runs/upcoming/run",
                json={"pipeline_id": pid, "scheduled_for": ts.isoformat()},
                auth=auth,
            )
            assert response.status_code == 400, (pid, response.status_code, response.text)

        # Active run blocks early launch cleanly with HTTP 409
        blocker = service.store.create_run(service.get_pipeline("first_job"), trigger="manual")
        first_slot = service.list_upcoming_pipelines(pipeline_ids={"first_job"})[0]["scheduled_for"]
        conflict = client.post(
            "/runs/upcoming/run",
            json={"pipeline_id": "first_job", "scheduled_for": first_slot.isoformat()},
            auth=auth,
        )
        assert conflict.status_code == 409
        service.store.finish_run(blocker.run_id, status="success")

        # Concurrent requests race to launch the same slot: strictly 1 succeeds, other gets 409
        barrier = threading.Barrier(2)
        results: list[int] = []
        second_slot = service.list_upcoming_pipelines(pipeline_ids={"second_job"})[0]["scheduled_for"]
        gate = threading.Event()
        monkeypatch.setattr(
            TaskRunner,
            "run",
            lambda self, task: (gate.wait(timeout=2), TaskExecutionResult(status="success", exit_code=0))[1],
        )

        def _worker() -> None:
            barrier.wait(timeout=2)
            res = client.post(
                "/runs/upcoming/run",
                json={"pipeline_id": "second_job", "scheduled_for": second_slot.isoformat()},
                auth=auth,
            )
            results.append(res.status_code)

        t1 = threading.Thread(target=_worker)
        t2 = threading.Thread(target=_worker)
        t1.start()
        t2.start()
        t1.join(timeout=5)
        t2.join(timeout=5)
        gate.set()
        assert sorted(results) == [200, 409]
        runs_for_slot = [
            item for item in service.list_runs(pipeline_id="second_job") if item.scheduled_for == second_slot
        ]
        assert len(runs_for_slot) == 1

        # Repeating scheduler tick across that consumed slot produces zero new runs
        scheduler = PipelineScheduler(service)
        assert scheduler.is_running is False
        assert service.enqueue_due_schedules(now=second_slot + timedelta(seconds=1)) == 0
        assert len(service.list_runs(pipeline_id="second_job")) == 1


def test_postgres_unique_violation_helper_detects_23505() -> None:
    from piply.core.dialects import PostgresDialect

    class _FakePgError(Exception):
        sqlstate = "23505"

    assert PostgresDialect.__dict__["is_unique_violation"](object(), _FakePgError()) is True
    assert RunConcurrencyLimitError("p", 1, 1).limit == 1
    assert isinstance(ScheduledRunExistsError("dup"), ValueError)


def test_task_status_override_and_permissions_and_active_guards(tmp_path: Path, monkeypatch) -> None:
    """Manual Mark success/failed validates permissions, active guards, run recalculation, and audit."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    flag = tmp_path / "fail_middle.flag"
    flag.write_text("1", encoding="utf-8")
    (workspace / "ops.py").write_text(
        "\n".join(
            [
                "from pathlib import Path",
                "",
                "def step_a():",
                "    return {'from_a': 'ok'}",
                "",
                "def step_b(context):",
                f"    if Path({flag.as_posix()!r}).exists():",
                "        raise RuntimeError('boom-b')",
                "    return {'from_b': context['step_a']['from_a']}",
                "",
                "def step_c(context):",
                "    return {'from_c': context['step_b']['from_b']}",
            ]
        ),
        encoding="utf-8",
    )

    config = tmp_path / "piply.yaml"
    config.write_text(
        "\n".join(
            [
                'version: "1"',
                "workspace: workspace",
                "pipelines:",
                "  etl:",
                "    tasks:",
                "      step_a: {type: python, path: ops.py, function: step_a}",
                "      step_b: {type: python, path: ops.py, function: step_b, depends_on: [step_a]}",
                "      step_c: {type: python, path: ops.py, function: step_c, depends_on: [step_b]}",
                "  single_fail:",
                "    tasks:",
                '      only: {type: cli, command: "exit 2"}',
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")

    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        service.create_user("root", "root-password", role="admin")
        service.create_user("viewer", "viewer-password", role="user", permissions={"etl": ["view"]})
        service.create_user("runner", "runner-password", role="user", permissions={"*": ["run"]})
        auth_admin = ("root", "root-password")
        auth_viewer = ("viewer", "viewer-password")
        auth_runner = ("runner", "runner-password")

        etl_run = service.trigger_pipeline("etl", wait=True)
        assert etl_run.status == "failed"

        # Viewer lacks `run` permission
        forbidden = client.post(
            f"/api/runs/{etl_run.run_id}/tasks/step_b/status",
            json={"status": "success"},
            auth=auth_viewer,
        )
        assert forbidden.status_code == 403

        # Marking upstream failed/broken step_b as success keeps run non-green while step_c is upstream-skipped
        ok = client.post(
            f"/api/runs/{etl_run.run_id}/tasks/step_b/status",
            json={"status": "success", "reason": "Repaired externally"},
            auth=auth_runner,
        )
        assert ok.status_code == 200
        assert ok.json()["status"] == "failed"
        states = {t.task_id: t.status for t in service.store.list_task_runs(etl_run.run_id)}
        assert states == {"step_a": "success", "step_b": "success", "step_c": "skipped"}

        # Marking step_c as success completes the run as success
        all_ok = client.post(
            f"/api/runs/{etl_run.run_id}/tasks/step_c/status",
            json={"status": "success"},
            auth=auth_runner,
        )
        assert all_ok.status_code == 200
        assert all_ok.json()["status"] == "success"

        # Marking a task failed flips finished run back to failed
        flipped = client.post(
            f"/api/runs/{etl_run.run_id}/tasks/step_a/status",
            json={"status": "failed", "reason": "Late validation failure"},
            auth=auth_admin,
        )
        assert flipped.status_code == 200
        assert flipped.json()["status"] == "failed"

        # Verify audit events recorded
        audits = service.store.list_audit_events(limit=20)
        actions = [a["action"] for a in audits]
        assert "task.mark_success" in actions
        assert "task.mark_failed" in actions

        # Running or unpaused run rejects manual status override with 409 Conflict
        active_run = service.store.create_run(service.get_pipeline("single_fail"), trigger="manual")
        assert service.store.mark_task_running(active_run.run_id, "only") is True
        conflict = client.post(
            f"/api/runs/{active_run.run_id}/tasks/only/status",
            json={"status": "success"},
            auth=auth_admin,
        )
        assert conflict.status_code == 409
        service.store.finish_task_run(active_run.run_id, "only", status="failed", exit_code=2, error="boom")
        service.store.finish_run(active_run.run_id, status="failed", exit_code=2, error="boom")


def test_single_and_downstream_task_run_scopes_and_success_retry(tmp_path: Path, monkeypatch) -> None:
    """Right-click Run/Re-Run supports single-task, downstream-only, and retry from succeeded task."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    marker_log = tmp_path / "exec.log"
    (workspace / "ops.py").write_text(
        "\n".join(
            [
                "from pathlib import Path",
                "",
                "def _append(msg):",
                f"    p = Path({marker_log.as_posix()!r})",
                "    p.write_text((p.read_text() if p.exists() else '') + msg + '\\n')",
                "",
                "def step_a():",
                "    _append('A')",
                "    return {'v': 10}",
                "",
                "def step_b(context):",
                "    _append('B')",
                "    return {'v': context['step_a']['v'] + 5}",
                "",
                "def step_c(context):",
                "    _append('C')",
                "    return {'v': context['step_b']['v'] * 2}",
                "",
                "def side_x():",
                "    _append('X')",
                "    return {'v': 99}",
            ]
        ),
        encoding="utf-8",
    )

    config = tmp_path / "piply.yaml"
    config.write_text(
        "\n".join(
            [
                'version: "1"',
                "workspace: workspace",
                "pipelines:",
                "  dag:",
                "    max_concurrent_runs: 1",
                "    tasks:",
                "      step_a: {type: python, path: ops.py, function: step_a}",
                "      step_b: {type: python, path: ops.py, function: step_b, depends_on: [step_a]}",
                "      step_c: {type: python, path: ops.py, function: step_c, depends_on: [step_b]}",
                "      side_x: {type: python, path: ops.py, function: side_x}",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PIPLY_SCHEDULER_ENABLED", "false")

    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        full = service.trigger_pipeline("dag", wait=True)
        assert full.status == "success"
        marker_log.unlink()

        def _wait_done(run_id: str):
            for _ in range(80):
                item = service.store.get_run(run_id)
                if item and item.status not in {"queued", "running"}:
                    return item
                time.sleep(0.1)
            raise AssertionError("run did not finish")

        # 1. Single-task Re-Run from run detail executes ONLY step_b using step_a output from source run
        single_resp = client.post(
            f"/api/runs/{full.run_id}/tasks/step_b/run",
            json={"scope": "single"},
        )
        assert single_resp.status_code == 200
        single_run = _wait_done(single_resp.json()["id"])
        assert single_run.status == "success"
        assert [t.task_id for t in service.store.list_task_runs(single_run.run_id)] == ["step_b"]
        assert service.get_task_output(single_run.run_id, "step_b").json_value == '{"v": 15}'
        assert marker_log.read_text().splitlines() == ["B"]

        marker_log.unlink()

        # 2. Downstream Re-Run from run detail runs step_b + step_c (not step_a, not side_x)
        down_resp = client.post(
            f"/api/runs/{full.run_id}/tasks/step_b/run",
            json={"scope": "downstream"},
        )
        assert down_resp.status_code == 200
        down_run = _wait_done(down_resp.json()["id"])
        assert down_run.status == "success"
        assert [t.task_id for t in service.store.list_task_runs(down_run.run_id)] == ["step_b", "step_c"]
        assert service.get_task_output(down_run.run_id, "step_c").json_value == '{"v": 30}'
        assert marker_log.read_text().splitlines() == ["B", "C"]

        marker_log.unlink()

        # 3. Pipeline endpoint also accepts scope="single" and retry_run allows starting from a succeeded task
        pipe_single = client.post("/api/pipelines/dag/tasks/step_a/run", json={"scope": "single"})
        assert pipe_single.status_code == 200
        pipe_run = _wait_done(pipe_single.json()["id"])
        assert [t.task_id for t in service.store.list_task_runs(pipe_run.run_id)] == ["step_a"]

        resumed = service.retry_run(full.run_id, mode="resume", task_id="step_b", wait=True)
        assert resumed.status == "success"
        resumed_tasks = {t.task_id: t.status for t in service.store.list_task_runs(resumed.run_id)}
        assert resumed_tasks == {"step_a": "success", "step_b": "success", "step_c": "success", "side_x": "success"}

        # 4. Concurrency admission guard returns 409 Conflict when pipeline is busy
        blocker = service.store.create_run(service.get_pipeline("dag"), trigger="manual")
        conflict = client.post(f"/api/runs/{full.run_id}/tasks/step_b/run", json={"scope": "single"})
        assert conflict.status_code == 409
        service.store.finish_run(blocker.run_id, status="success")
