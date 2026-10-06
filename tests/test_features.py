"""Tests for priority, timeouts, conditions, artifacts, preview, backfill, and retention."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from piply.api.app import create_app
from piply.core.loader import ConfigError, load_project
from piply.core.models import SensorDefinition
from piply.core.service import PipelineService
from piply.engine.task_runner import TaskExecutionResult, TaskRunner
from piply.settings import SettingsError, load_settings


def _write(tmp_path: Path, body: str, *, files: dict[str, str] | None = None) -> Path:
    """Write a workspace and config, returning the config path."""
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    for name, content in (files or {}).items():
        (workspace / name).write_text(content, encoding="utf-8")
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(body, encoding="utf-8")
    return config_path


def test_priority_orders_independent_tasks(tmp_path: Path) -> None:
    """The highest-priority ready task gets the sole execution slot."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Priority Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    max_parallel_tasks: 1",
                "    tasks:",
                "      low:",
                "        type: cli",
                "        priority: low",
                "        command: python -c \"print('low')\"",
                "      urgent:",
                "        type: cli",
                '        priority: "***"',
                "        command: python -c \"print('urgent')\"",
                "      normal:",
                "        type: cli",
                "        command: python -c \"print('normal')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    pipeline = service.get_pipeline("flow")
    assert pipeline.tasks["urgent"].priority == 3
    assert pipeline.tasks["low"].priority == -1
    assert pipeline.tasks["normal"].priority == 0

    run = service.trigger_pipeline("flow", wait=True)
    _, _, logs = service.get_run(run.run_id)
    ordered = [line.task_id for line in reversed(logs) if line.task_id and "Running task" in line.message]
    assert ordered == ["urgent", "normal", "low"]


def test_star_suffix_task_ids_set_priority(tmp_path: Path) -> None:
    """`extract***` is shorthand for a task named `extract` with priority 3."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Star Priority Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    max_parallel_tasks: 1",
                "    tasks:",
                "      extract***:",
                "        type: cli",
                "        command: python -c \"print('extract')\"",
                "      transform**:",
                "        type: cli",
                "        command: python -c \"print('transform')\"",
                "      validate*:",
                "        type: cli",
                "        depends_on: [extract]",
                "        command: python -c \"print('validate')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    pipeline = service.get_pipeline("flow")

    # Ids are normalized, so dependencies reference the clean name.
    assert sorted(pipeline.tasks) == ["extract", "transform", "validate"]
    assert pipeline.tasks["extract"].priority == 3
    assert pipeline.tasks["transform"].priority == 2
    assert pipeline.tasks["validate"].priority == 1
    assert pipeline.tasks["validate"].depends_on == ("extract",)

    run = service.trigger_pipeline("flow", wait=True)
    record, _, logs = service.get_run(run.run_id)
    ordered = [line.task_id for line in reversed(logs) if line.task_id and "Running task" in line.message]

    assert record.status == "success"
    assert ordered == ["extract", "transform", "validate"]


def test_parallel_priority_controls_slots_in_each_round(tmp_path: Path, monkeypatch) -> None:
    """Priority selects admission, not the wall-clock order of concurrent logs."""
    config = _write(
        tmp_path,
        """version: '1'
workspace: workspace
pipelines:
  flow:
    max_parallel_tasks: 2
    tasks:
      low: {type: cli, command: echo unused, priority: -1}
      urgent: {type: cli, command: echo unused, priority: 3}
      normal: {type: cli, command: echo unused}
      urgent_child: {type: cli, command: echo unused, priority: 5, depends_on: [urgent]}
""",
    )
    service = PipelineService(config_path=config)
    started = {task_id: threading.Event() for task_id in ("low", "urgent", "normal", "urgent_child")}
    released = {task_id: threading.Event() for task_id in started}

    def run_task(self, task):
        started[task.task_id].set()
        # The test's finally block releases every worker even on assertion failure.
        released[task.task_id].wait()
        return TaskExecutionResult(status="success", exit_code=0)

    monkeypatch.setattr(TaskRunner, "run", run_task)
    run = service.trigger_pipeline("flow")
    try:
        assert started["urgent"].wait(10)
        assert started["normal"].wait(10)
        assert not started["low"].is_set()
        released["urgent"].set()
        assert started["urgent_child"].wait(10)
        assert not started["low"].is_set()
        released["urgent_child"].set()
        assert started["low"].wait(10)
        released["low"].set()
        released["normal"].set()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and service.store.get_run(run.run_id).status in {"queued", "running"}:
            time.sleep(0.02)
        assert service.store.get_run(run.run_id).status == "success"
        assert {task.status for task in service.store.list_task_runs(run.run_id)} == {"success"}
    finally:
        for event in released.values():
            event.set()
        service.shutdown_runtime()


def test_dependency_order_beats_priority(tmp_path: Path) -> None:
    """A high-priority task still waits for its dependency."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Priority Dependency Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      first:",
                "        type: cli",
                "        priority: -5",
                "        command: python -c \"print('first')\"",
                "      second:",
                "        type: cli",
                "        priority: 99",
                "        depends_on: [first]",
                "        command: python -c \"print('second')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    run = service.trigger_pipeline("flow", wait=True)
    record, _, logs = service.get_run(run.run_id)

    assert record.status == "success"
    ordered = [line.task_id for line in reversed(logs) if line.task_id and "Running task" in line.message]
    assert ordered == ["first", "second"]


def test_task_timeout_marks_run_timed_out(tmp_path: Path) -> None:
    """A task that overruns its timeout is killed and reported as timed_out."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Timeout Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      slow:",
                "        type: python",
                "        path: slow.py",
                "        timeout: 2s",
                "        kill_grace_period: 1",
            ]
        ),
        files={"slow.py": "import time\nprint('started', flush=True)\ntime.sleep(60)\n"},
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    started = time.monotonic()
    run = service.trigger_pipeline("flow", wait=True)
    elapsed = time.monotonic() - started

    record, task_runs, logs = service.get_run(run.run_id)
    assert record.status == "timed_out"
    assert task_runs[0].status == "timed_out"
    assert task_runs[0].timeout_seconds == 2
    assert elapsed < 30, "the task should have been terminated near its timeout"
    assert any("timed out after 2 seconds" in line.message for line in logs)


def test_pipeline_timeout_stops_remaining_tasks(tmp_path: Path) -> None:
    """A pipeline-level timeout ends the run even when each task is under its own limit."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Pipeline Timeout Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    timeout: 2s",
                "    tasks:",
                "      slow:",
                "        type: python",
                "        path: slow.py",
            ]
        ),
        files={"slow.py": "import time\nprint('started', flush=True)\ntime.sleep(60)\n"},
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    run = service.trigger_pipeline("flow", wait=True)
    record, task_runs, logs = service.get_run(run.run_id)

    assert record.status == "timed_out"
    assert task_runs[0].status == "timed_out"
    assert any("Pipeline timed out after 2 seconds" in line.message for line in logs)


def test_invalid_priority_is_rejected(tmp_path: Path) -> None:
    """A misspelled priority fails config validation instead of defaulting silently."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Bad Priority",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      task:",
                "        type: cli",
                "        priority: urgentish",
                "        command: echo hi",
            ]
        ),
    )

    try:
        load_project(config_path)
    except ConfigError as exc:
        assert "priority" in str(exc)
    else:  # pragma: no cover - the loader must reject this
        raise AssertionError("an invalid priority should raise ConfigError")


def test_run_if_skips_task_without_failing_the_run(tmp_path: Path) -> None:
    """A false run_if skips the task and leaves the run successful."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Conditional Test",
                "workspace: workspace",
                "variables:",
                "  report: payment",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      payment_only:",
                "        type: cli",
                "        run_if: \"{report} == 'payment'\"",
                "        command: python -c \"print('payment ran')\"",
                "      refund_only:",
                "        type: cli",
                "        run_if: \"{report} == 'refund'\"",
                "        command: python -c \"print('refund ran')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    run = service.trigger_pipeline("flow", wait=True)
    record, task_runs, logs = service.get_run(run.run_id)
    statuses = {task.task_id: task.status for task in task_runs}

    assert record.status == "success"
    assert statuses == {"payment_only": "success", "refund_only": "skipped"}
    assert any("payment ran" in line.message for line in logs)
    assert not any("refund ran" in line.message for line in logs)


def test_artifacts_are_recorded_and_listed(tmp_path: Path) -> None:
    """Declared artifact globs are recorded against the task that produced them."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Artifact Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      build:",
                "        type: python",
                "        path: build.py",
                "        cwd: .",
                "        artifacts:",
                "          - 'out/*.txt'",
            ]
        ),
        files={
            "build.py": "\n".join(
                [
                    "from pathlib import Path",
                    "out = Path('out')",
                    "out.mkdir(exist_ok=True)",
                    "(out / 'report.txt').write_text('hello', encoding='utf-8')",
                    "(out / 'summary.txt').write_text('world', encoding='utf-8')",
                    "print('built')",
                ]
            )
        },
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    run = service.trigger_pipeline("flow", wait=True)
    artifacts = service.list_run_artifacts(run.run_id)
    names = sorted(str(item["name"]) for item in artifacts)

    assert names == ["report.txt", "summary.txt"]
    assert all(item["exists"] for item in artifacts)
    assert all(int(item["size_bytes"]) == 5 for item in artifacts)


def test_preview_reports_order_variables_and_conditions(tmp_path: Path) -> None:
    """The dry run resolves variables, entities, order, and conditional skips."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Preview Test",
                "workspace: workspace",
                "variables:",
                "  report: payment",
                "pipelines:",
                "  flow:",
                "    entities:",
                "      region:",
                "        - eu",
                "        - us",
                "    tasks:",
                "      load:",
                "        type: cli",
                "        priority: 5",
                "        command: python -c \"print('load {region}')\"",
                "      publish:",
                "        type: cli",
                "        depends_on: [load]",
                "        run_if: \"{report} == 'refund'\"",
                "        command: python -c \"print('publish')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    preview = service.preview_pipeline("flow")
    payload = preview.as_dict()

    assert payload["variables"]["report"] == "payment"
    assert sorted(payload["entities"]["region"]) == ["eu", "us"]
    assert len(payload["stages"]) == 2
    assert set(payload["stages"][0]) == {"eu.load", "us.load"}

    publish = next(item for item in payload["tasks"] if item["task_id"].endswith("publish"))
    assert publish["will_run"] is False
    assert "run_if evaluated false" in publish["skip_reason"]

    load_task = next(item for item in payload["tasks"] if item["task_id"] == "eu.load")
    assert load_task["priority"] == 5
    assert "load eu" in load_task["command"]


def test_downstream_pipeline_inherits_upstream_env(tmp_path: Path) -> None:
    """Env values from the upstream deployment reach the downstream pipeline."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Env Inheritance Test",
                "workspace: workspace",
                "pipelines:",
                "  upstream:",
                "    env:",
                "      TENANT_CODE: acme-42",
                "    triggers_on_success:",
                "      - downstream",
                "    tasks:",
                "      emit:",
                "        type: cli",
                "        command: python -c \"print('emitted')\"",
                "  downstream:",
                "    tasks:",
                "      consume:",
                "        type: python",
                "        path: consume.py",
            ]
        ),
        files={"consume.py": "import os\nprint('TENANT_CODE=' + os.environ.get('TENANT_CODE', 'missing'))\n"},
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    service.trigger_pipeline("upstream", wait=True)

    downstream_runs: list = []
    for _ in range(60):
        downstream_runs = service.list_runs(pipeline_id="downstream")
        if downstream_runs and downstream_runs[0].status in {"success", "failed"}:
            break
        time.sleep(0.2)

    assert downstream_runs
    _, _, logs = service.get_run(downstream_runs[0].run_id)
    assert any("TENANT_CODE=acme-42" in line.message for line in logs)


def test_defaults_env_resolves_against_each_pipelines_variables(tmp_path: Path) -> None:
    """A `{placeholder}` in defaults.env renders per pipeline, not once at the root.

    Declaring `DBT_CLIENT: "{practice}"` once under defaults is only useful if
    each deployment renders it with its own practice; resolving it against root
    variables would silently give every tenant the same value.
    """
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Defaults Env Test",
                "workspace: workspace",
                "variables:",
                "  practice: UNSET",
                "defaults:",
                "  env:",
                '    DBT_CLIENT: "{practice}"',
                "    STATIC: fixed",
                "pipeline_templates:",
                "  tenant_flow:",
                "    tasks:",
                "      run_dbt:",
                "        type: cli",
                "        command: dbt run",
                "pipelines:",
                "  shared_downstream:",
                "    tasks:",
                "      run_dbt:",
                "        type: cli",
                "        command: dbt run",
                "pipeline_deployments:",
                "  acme_flow:",
                "    template: tenant_flow",
                "    variables:",
                "      practice: ACME",
                "  globex_flow:",
                "    template: tenant_flow",
                "    variables:",
                "      practice: GLOBEX",
            ]
        ),
    )

    project = load_project(config_path)
    env_of = {pid: pipeline.tasks["run_dbt"].env for pid, pipeline in project.pipelines.items()}

    assert env_of["acme_flow"]["DBT_CLIENT"] == "ACME"
    assert env_of["globex_flow"]["DBT_CLIENT"] == "GLOBEX"
    # A pipeline with no practice of its own falls back to the root default,
    # which makes an accidental manual run obvious instead of silent.
    assert env_of["shared_downstream"]["DBT_CLIENT"] == "UNSET"
    # Values without placeholders are unaffected.
    assert all(env["STATIC"] == "fixed" for env in env_of.values())


def test_deployment_env_reaches_every_hop_of_a_trigger_chain(tmp_path: Path) -> None:
    """A deployment's env and variables survive a multi-hop downstream chain.

    Deployment -> silver -> gold -> semantic is the shape a per-tenant dbt
    project uses: only the first pipeline knows the tenant, so every hop after
    it must inherit that value or the wrong tenant's data gets written.
    """
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Chain Inheritance Test",
                "workspace: workspace",
                "pipeline_templates:",
                "  extract_template:",
                "    env_file: .env",
                "    env:",
                '      DBT_CLIENT: "{practice}"',
                "    tasks:",
                "      pre_flight:",
                "        type: cli",
                "        cwd: .",
                "        command: python show_env.py extract",
                "pipelines:",
                "  silver:",
                "    triggers_on_success: [gold]",
                "    env:",
                '      DBT_CLIENT: "{practice}"',
                "    tasks:",
                "      load_silver:",
                "        type: cli",
                "        cwd: .",
                "        command: python show_env.py silver",
                "  gold:",
                "    triggers_on_success: [semantic]",
                "    env:",
                '      DBT_CLIENT: "{practice}"',
                "    tasks:",
                "      load_gold:",
                "        type: cli",
                "        cwd: .",
                "        command: python show_env.py gold",
                "  semantic:",
                "    env:",
                '      DBT_CLIENT: "{practice}"',
                "    tasks:",
                "      load_semantic:",
                "        type: cli",
                "        cwd: .",
                "        command: python show_env.py semantic",
                "pipeline_deployments:",
                "  TENANT_ETL:",
                "    template: extract_template",
                "    variables:",
                "      practice: TENANT_A",
                "    triggers_on_success: [silver]",
            ]
        ),
        files={
            ".env": "SHARED_SECRET=from-env-file\n",
            "show_env.py": "\n".join(
                [
                    "import os, sys",
                    "client = os.environ.get('DBT_CLIENT', 'MISSING')",
                    "shared = os.environ.get('SHARED_SECRET', 'MISSING')",
                    "print(f'{sys.argv[1]} DBT_CLIENT={client} SHARED={shared}')",
                ]
            ),
        },
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    service.trigger_pipeline("TENANT_ETL", wait=True)

    for _ in range(100):
        semantic_runs = service.list_runs(pipeline_id="semantic")
        if semantic_runs and semantic_runs[0].status in {"success", "failed"}:
            break
        time.sleep(0.2)

    seen: dict[str, str] = {}
    for pipeline_id in ("TENANT_ETL", "silver", "gold", "semantic"):
        runs = service.list_runs(pipeline_id=pipeline_id)
        assert runs, f"{pipeline_id} never ran"
        _, _, logs = service.get_run(runs[0].run_id)
        for line in logs:
            if "DBT_CLIENT=" in line.message and "Output captured" not in line.message:
                seen[pipeline_id] = line.message
                break

    assert set(seen) == {"TENANT_ETL", "silver", "gold", "semantic"}
    for pipeline_id, message in seen.items():
        assert "DBT_CLIENT=TENANT_A" in message, f"{pipeline_id} lost the tenant: {message}"
        assert "SHARED=from-env-file" in message, f"{pipeline_id} lost the env_file value: {message}"

    # A mid-chain run keeps everything it needs to be re-run on its own.
    gold_run = service.list_runs(pipeline_id="gold")[0]
    snapshot = service.store.get_run_config(gold_run.run_id)
    assert snapshot["inherited_variables"]["practice"] == "TENANT_A"
    assert snapshot["inherited_env"]["DBT_CLIENT"] == "TENANT_A"

    replay = service.backfill_run(gold_run.run_id, wait=True)
    _, _, replay_logs = service.get_run(replay.run_id)
    assert any("DBT_CLIENT=TENANT_A" in line.message for line in replay_logs)


def test_downstream_run_can_be_retried_without_the_upstream_pipeline(tmp_path: Path) -> None:
    """A failed downstream run replays the variables and env it was launched with."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Downstream Retry Test",
                "workspace: workspace",
                "pipelines:",
                "  upstream:",
                "    variables:",
                "      batch: batch-77",
                "    env:",
                "      BATCH_ENV: env-77",
                "    triggers_on_success:",
                "      - downstream",
                "    tasks:",
                "      emit:",
                "        type: cli",
                "        command: python -c \"print('emitted')\"",
                "  downstream:",
                "    variables:",
                "      batch: unset",
                "    tasks:",
                "      consume:",
                "        type: python",
                "        path: consume.py",
                "        args: ['{batch}']",
            ]
        ),
        files={
            "consume.py": "\n".join(
                [
                    "import os, sys",
                    "print('batch=' + sys.argv[1])",
                    "print('BATCH_ENV=' + os.environ.get('BATCH_ENV', 'missing'))",
                ]
            )
        },
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    service.trigger_pipeline("upstream", wait=True)

    downstream_runs: list = []
    for _ in range(60):
        downstream_runs = service.list_runs(pipeline_id="downstream")
        if downstream_runs and downstream_runs[0].status in {"success", "failed"}:
            break
        time.sleep(0.2)
    assert downstream_runs
    original = downstream_runs[0]

    _, _, first_logs = service.get_run(original.run_id)
    assert any("batch=batch-77" in line.message for line in first_logs)

    # Retrying the downstream run alone must reuse the upstream values.
    retried = service.retry_run(original.run_id, mode="startover", wait=True)
    record, _, retry_logs = service.get_run(retried.run_id)

    assert record.status == "success"
    assert any("batch=batch-77" in line.message for line in retry_logs)
    assert any("BATCH_ENV=env-77" in line.message for line in retry_logs)


def test_backfill_replays_the_original_run_configuration(tmp_path: Path) -> None:
    """Backfilling a run reuses its captured configuration."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Backfill Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      report:",
                "        type: cli",
                "        command: python -c \"print('reported')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    original = service.trigger_pipeline(
        "flow",
        wait=True,
        tenant_id="tenant-a",
        inherited_variables={"season": "q3"},
    )

    snapshot = service.store.get_run_config(original.run_id)
    assert snapshot is not None
    assert snapshot["tenant_id"] == "tenant-a"
    assert snapshot["inherited_variables"] == {"season": "q3"}

    replay = service.backfill_run(original.run_id, wait=True)
    replay_snapshot = service.store.get_run_config(replay.run_id)

    assert service.store.get_run(replay.run_id).status == "success"
    assert replay.tenant_id == "tenant-a"
    assert replay_snapshot["inherited_variables"] == {"season": "q3"}


def test_backfill_schedule_queues_historic_slots(tmp_path: Path) -> None:
    """A schedule window queues one trigger per missed slot."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Schedule Backfill Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    schedule:",
                "      interval_seconds: 3600",
                "    tasks:",
                "      report:",
                "        type: cli",
                "        command: python -c \"print('reported')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    slots = service.backfill_schedule("flow", start=end - timedelta(hours=4), end=end, limit=10)

    assert len(slots) == 4
    assert service.store.count_queue() == 4


def test_prune_removes_old_runs_and_reclaims_space(tmp_path: Path) -> None:
    """Retention pruning deletes history and vacuums the database."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Prune Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      report:",
                "        type: cli",
                "        command: python -c \"print('reported')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    keep = service.trigger_pipeline("flow", wait=True)
    for _ in range(3):
        service.trigger_pipeline("flow", wait=True)

    planned = service.prune(dry_run=True, max_runs_per_pipeline=1, run_retention_days=0, log_retention_days=0)
    assert planned["runs_deleted"] == 3
    assert service.store.get_run(keep.run_id) is not None

    summary = service.prune(max_runs_per_pipeline=1, run_retention_days=0, log_retention_days=0)
    assert summary["runs_deleted"] == 3
    assert len(service.list_runs(pipeline_id="flow")) == 1


def test_metrics_and_diagnostics_endpoints(tmp_path: Path) -> None:
    """The Prometheus and diagnostics endpoints expose live runtime state."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Observability Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      report:",
                "        type: cli",
                "        command: python -c \"print('reported')\"",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "obs.db")
    service.trigger_pipeline("flow", wait=True)

    with TestClient(create_app(str(config_path))) as client:
        metrics = client.get("/metrics")
        diagnostics = client.get("/api/diagnostics")

    assert metrics.status_code == 200
    assert "text/plain" in metrics.headers["content-type"]
    body = metrics.text
    assert "# TYPE piply_runs_total gauge" in body
    assert "piply_scheduler_up" in body
    assert 'piply_queue_size{status="queued"}' in body
    assert "piply_run_duration_seconds_count" in body

    payload = diagnostics.json()
    assert diagnostics.status_code == 200
    assert payload["scheduler"]["state"] in {"running", "stopped", "stale", "crashed"}
    assert "running_tasks" in payload
    assert payload["database"]["size_bytes"] > 0


def test_artifact_download_rejects_paths_outside_the_run(tmp_path: Path) -> None:
    """A download request for a path the run never recorded is refused."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Artifact Guard Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      report:",
                "        type: cli",
                "        command: python -c \"print('reported')\"",
            ]
        ),
    )
    secret = tmp_path / "secret.txt"
    secret.write_text("do not leak", encoding="utf-8")

    service = PipelineService(config_path=config_path, database_path=tmp_path / "guard.db")
    run = service.trigger_pipeline("flow", wait=True)

    with TestClient(create_app(str(config_path))) as client:
        response = client.get(f"/api/runs/{run.run_id}/artifacts/download", params={"path": str(secret)})

    assert response.status_code == 404


def test_runtime_database_setting_accepts_paths_and_postgres_only(tmp_path: Path) -> None:
    """PIPLY_DATABASE is a SQLite path or a PostgreSQL DSN, and says so otherwise.

    Treating an unrecognised URL as a path either raises a confusing filesystem
    error or, on POSIX, silently creates a directory named `mysql:` and starts
    an empty runtime against it.
    """
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Database URL Test",
                "workspace: workspace",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      main:",
                "        type: cli",
                "        command: echo hi",
            ]
        ),
    )

    # Supported: a PostgreSQL DSN selects the external metadata store and is
    # passed through verbatim rather than being resolved as a path.
    for dsn in (
        "postgresql://user:pw@db.internal:5432/piply",
        "postgres://user:pw@db.internal:5432/piply",
        "postgresql+psycopg://user:pw@db.internal:5432/piply",
    ):
        settings = load_settings(config_path, environ={"PIPLY_DATABASE": dsn})
        assert settings.database_dsn == dsn
        assert settings.database_path is None

    # Unsupported server URLs are refused with the reason.
    for url in ("mysql+pymysql://user@host/piply", "mssql+pyodbc://host/piply"):
        try:
            load_settings(config_path, environ={"PIPLY_DATABASE": url})
        except SettingsError as exc:
            assert "does not support" in str(exc)
            assert "sql_sensor" in str(exc)
        else:  # pragma: no cover - the guard must reject these
            raise AssertionError(f"{url} should have been rejected")

    # A sqlite:// URL gets its own message pointing at the plain path.
    try:
        load_settings(config_path, environ={"PIPLY_DATABASE": "sqlite:///runs.db"})
    except SettingsError as exc:
        assert "plain file path" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("sqlite:// URL should have been rejected")

    # Ordinary paths keep working, relative to the config directory, and remain
    # the default when nothing is configured.
    settings = load_settings(config_path, environ={"PIPLY_DATABASE": "state/runs.db"})
    assert settings.database_path == (tmp_path / "state" / "runs.db").resolve()
    assert settings.database_dsn is None

    default = load_settings(config_path, environ={})
    assert default.database_path is None
    assert default.database_dsn is None


def test_sensor_summaries_redact_credentials() -> None:
    """A password in a connection string or URL never reaches the UI or API.

    `summary` is rendered on the Diagnostics page, returned by GET /api/sensors,
    and written into run logs when a sensor fires.
    """
    leaky = [
        SensorDefinition(
            sensor_id="wh",
            sensor_type="sql_sensor",
            title="Warehouse",
            connection="postgresql://piply:s3cret@db.internal:5432/warehouse",
            table="events",
        ),
        SensorDefinition(
            sensor_id="feed",
            sensor_type="api_sensor",
            title="Feed",
            url="https://svc:s3cret@api.example.com/feed",
        ),
    ]
    for sensor in leaky:
        assert "s3cret" not in sensor.summary, sensor.summary
        assert ":***@" in sensor.summary, sensor.summary

    # Sensors without credentials are rendered unchanged.
    plain = SensorDefinition(
        sensor_id="local",
        sensor_type="sql_sensor",
        title="Local",
        connection="sqlite:///app.db",
        table="events",
    )
    assert plain.summary == "sql_sensor sqlite:///app.db:events"


def test_sensor_failures_are_recorded_not_raised(tmp_path: Path) -> None:
    """One broken sensor records its error and leaves the others polling."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Sensor Health Test",
                "workspace: workspace",
                "connections:",
                "  legacy: oracle://user:pw@host/db",
                "pipelines:",
                "  bad_scheme:",
                "    sensors:",
                "      old:",
                "        type: sql_sensor",
                "        connection_ref: legacy",
                "        table: events",
                "        cursor_column: id",
                "    tasks:",
                "      t: {type: cli, command: echo hi}",
                "  missing_dir:",
                "    sensors:",
                "      gone:",
                "        type: file_sensor",
                "        path: no_such_dir",
                "        pattern: '*.csv'",
                "    tasks:",
                "      t: {type: cli, command: echo hi}",
                "  dead_api:",
                "    sensors:",
                "      down:",
                "        type: api_sensor",
                "        url: http://127.0.0.1:9/nope",
                "        expected_status: [200]",
                "    tasks:",
                "      t: {type: cli, command: echo hi}",
            ]
        ),
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    # No exception escapes, and nothing is enqueued from a failed poll.
    assert service.poll_sensors() == 0

    health = {item["sensor_id"]: item for item in service.sensor_health()}
    assert set(health) == {"old", "gone", "down"}
    assert all(item["status"] == "failing" for item in health.values())
    assert "Unsupported sql_sensor connection scheme 'oracle'" in health["old"]["last_error"]
    assert "does not exist" in health["gone"]["last_error"]
    assert health["down"]["last_error"]
    # The failing sensor's credentials are still redacted.
    assert "pw" not in health["old"]["summary"].replace("piply", "")

    diagnostics = service.diagnostics()
    assert diagnostics["sensor_summary"]["failing"] == 3
    assert diagnostics["sensor_summary"]["healthy"] == 0


def test_backup_snapshots_a_live_database(tmp_path: Path) -> None:
    """A backup taken while the runtime is open restores the same history.

    This is the recovery path for a deployment that loses its storage, so the
    snapshot has to be consistent without stopping the server first.
    """
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Backup Test",
                "workspace: workspace",
                "pipelines:",
                "  demo:",
                "    tasks:",
                "      main:",
                "        type: cli",
                "        command: python -c \"print('done')\"",
            ]
        ),
    )
    database_path = tmp_path / "runs.db"
    service = PipelineService(config_path=config_path, database_path=database_path)
    first = service.trigger_pipeline("demo", wait=True)
    second = service.trigger_pipeline("demo", wait=True)

    # Passing a directory produces a timestamped file inside it, creating the
    # directory if needed.
    written = service.store.backup_to(tmp_path / "backups")
    assert written.parent == (tmp_path / "backups").resolve()
    assert written.suffix == ".db"
    assert written.stat().st_size > 0

    # Runs created after the snapshot must not appear in it.
    third = service.trigger_pipeline("demo", wait=True)

    restored = PipelineService(config_path=config_path, database_path=written)
    ids = {run.run_id for run in restored.list_runs(limit=50)}
    assert {first.run_id, second.run_id} <= ids
    assert third.run_id not in ids

    # Task runs and logs travel with the snapshot, not just the run rows.
    record, task_runs, logs = restored.get_run(first.run_id)
    assert record.status == "success"
    assert [task.task_id for task in task_runs] == ["main"]
    assert any("done" in line.message for line in logs)


def test_backup_to_an_explicit_file_path(tmp_path: Path) -> None:
    """A destination with a file extension is used verbatim."""
    config_path = _write(
        tmp_path,
        "\n".join(
            [
                'version: "1"',
                "title: Backup Path Test",
                "workspace: workspace",
                "pipelines:",
                "  demo:",
                "    tasks:",
                "      main: {type: cli, command: echo hi}",
            ]
        ),
    )
    service = PipelineService(config_path=config_path, database_path=tmp_path / "runs.db")
    target = tmp_path / "nested" / "snapshot.db"

    written = service.store.backup_to(target)

    assert written == target.resolve()
    assert written.is_file()


def test_missing_env_file_warns_instead_of_failing_silently(tmp_path: Path) -> None:
    """A declared env_file that does not resolve must be visible, not silent.

    `env_file` resolves against `workspace:`, not the config file. When those
    differ the file loads nothing and the pipeline runs with the variables
    simply absent, which surfaces much later as "my credentials aren't set".
    """
    (tmp_path / "workspace").mkdir(exist_ok=True)
    (tmp_path / ".env").write_text("SHARED=from_env_file\n", encoding="utf-8")
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Env File Warning",
                "workspace: workspace",
                "pipelines:",
                "  demo:",
                "    env_file: .env",
                "    tasks:",
                "      main: {type: cli, command: echo hi}",
            ]
        ),
        encoding="utf-8",
    )

    project = load_project(config_path)
    assert len(project.warnings) == 1
    warning = project.warnings[0]
    assert "env_file '.env' was not found" in warning
    # The message has to name the path it actually looked at, or it does not help.
    assert str(tmp_path / "workspace") in warning
    # Loading still succeeds: an absent env file is legitimate in some environments.
    assert "demo" in project.pipelines

    # Once the file is where the workspace expects it, the warning clears and
    # the values load.
    (tmp_path / "workspace" / ".env").write_text("SHARED=from_env_file\n", encoding="utf-8")
    project = load_project(config_path)
    assert project.warnings == ()
    assert project.pipelines["demo"].tasks["main"].env["SHARED"] == "from_env_file"


def test_env_file_overrides_inline_pipeline_env(tmp_path: Path) -> None:
    """Documented precedence: env_file wins over inline `env:` at pipeline level.

    This surprises people, so it is pinned here: if it ever changes, it is a
    behaviour change that needs a note, not a silent fix.
    """
    (tmp_path / "workspace").mkdir(exist_ok=True)
    (tmp_path / "workspace" / ".env").write_text("SHARED=from_env_file\n", encoding="utf-8")
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Env Precedence",
                "workspace: workspace",
                "defaults:",
                "  env:",
                "    SHARED: from_defaults",
                "pipelines:",
                "  demo:",
                "    env_file: .env",
                "    env:",
                "      SHARED: from_pipeline_env",
                "    tasks:",
                "      plain: {type: cli, command: echo hi}",
                "      overridden:",
                "        type: cli",
                "        command: echo hi",
                "        env:",
                "          SHARED: from_task_env",
            ]
        ),
        encoding="utf-8",
    )

    tasks = load_project(config_path).pipelines["demo"].tasks
    assert tasks["plain"].env["SHARED"] == "from_env_file"
    # Task-level env is the last word, which is how you win against an env file.
    assert tasks["overridden"].env["SHARED"] == "from_task_env"


def test_deployment_merge_semantics_match_the_documentation(tmp_path: Path) -> None:
    """Pin the template/deployment merge rules documented in YAML_SPECIFICATION §8.

    Mappings merge key by key, lists are replaced wholesale, and scalars are
    replaced. People rely on this to override one tenant without restating a
    template, so a change here is a breaking change that needs a doc update.
    """
    (tmp_path / "workspace").mkdir(exist_ok=True)
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Merge Rules",
                "workspace: workspace",
                "pipeline_templates:",
                "  base:",
                "    max_parallel_tasks: 2",
                "    timeout: 1h",
                "    tags: [alpha, beta]",
                "    retry: {attempts: 1, mode: resume, delay_seconds: 7}",
                "    variables: {practice: DEFAULT, shared: from_template}",
                "    env: {SHARED_ENV: tpl, ONLY_TPL: keep}",
                "    notify:",
                "      on_failure: [tpl@example.com]",
                "      on_success: [ok@example.com]",
                "    tasks:",
                "      one: {type: cli, command: echo one, timeout: 5m}",
                "      two: {type: cli, command: echo two, depends_on: [one]}",
                "pipeline_deployments:",
                "  OVERRIDE:",
                "    template: base",
                "    max_parallel_tasks: 8",
                "    timeout: 4h",
                "    tags: [gamma]",
                "    retry: {attempts: 5}",
                "    variables: {practice: TENANT_B}",
                "    env: {SHARED_ENV: dep}",
                "    notify:",
                "      on_failure: [dep@example.com]",
                "    tasks:",
                "      two: {timeout: 30m}",
            ]
        ),
        encoding="utf-8",
    )
    pipeline = load_project(config_path).pipelines["OVERRIDE"]

    # Scalars: the deployment replaces.
    assert pipeline.max_parallel_tasks == 8
    assert pipeline.timeout_seconds == 4 * 3600

    # Mappings: merged key by key, so the template's other entries survive.
    assert pipeline.variables["practice"] == "TENANT_B"
    assert pipeline.variables["shared"] == "from_template"
    assert pipeline.tasks["one"].env["SHARED_ENV"] == "dep"
    assert pipeline.tasks["one"].env["ONLY_TPL"] == "keep"
    assert pipeline.retry_policy.attempts == 5
    assert pipeline.retry_policy.mode == "resume"
    assert pipeline.retry_policy.delay_seconds == 7
    assert pipeline.notify_on_failure == ("dep@example.com",)
    assert pipeline.notify_on_success == ("ok@example.com",)

    # Lists: replaced wholesale. Tags do not accumulate.
    assert pipeline.tags == ("gamma",)

    # Tasks merge per key, so one field changes without restating the task.
    assert pipeline.tasks["two"].timeout_seconds == 30 * 60
    assert pipeline.tasks["two"].command == "echo two"
    assert pipeline.tasks["one"].timeout_seconds == 5 * 60


def test_schedule_merge_lets_cron_win_over_every(tmp_path: Path) -> None:
    """A documented trap: `schedule` merges, so `cron` beats a deployment's `every`.

    The merged mapping holds both keys and the parser prefers `cron`, so the
    deployment silently keeps the template's schedule. Pinned here because the
    failure is invisible — the pipeline simply runs on the wrong cadence.
    """
    (tmp_path / "workspace").mkdir(exist_ok=True)
    config_path = tmp_path / "piply.yaml"

    def build(template_schedule: str, deployment_schedule: str) -> str:
        return "\n".join(
            [
                'version: "1"',
                "title: Schedule Merge",
                "workspace: workspace",
                "pipeline_templates:",
                "  base:",
                f"    schedule: {{{template_schedule}}}",
                "    tasks:",
                "      t: {type: cli, command: echo hi}",
                "pipeline_deployments:",
                "  DEP:",
                "    template: base",
                f"    schedule: {{{deployment_schedule}}}",
            ]
        )

    # Template cron + deployment every: cron wins, the `every` is ignored.
    config_path.write_text(build('cron: "0 3 * * 0"', "every: 5m"), encoding="utf-8")
    assert "Cron" in load_project(config_path).pipelines["DEP"].schedule.describe()

    # The other direction works, which is why this is a trap rather than a rule.
    config_path.write_text(build("every: 15m", 'cron: "0 3 * * 0"'), encoding="utf-8")
    assert "Cron" in load_project(config_path).pipelines["DEP"].schedule.describe()


def test_child_pipeline_keeps_its_own_execution_settings(tmp_path: Path) -> None:
    """A triggered child inherits data, not execution settings.

    A shared downstream pipeline must behave the same whichever tenant fired it,
    so `max_parallel_tasks`, `timeout`, and `retry` stay the child's own.
    """
    (tmp_path / "workspace").mkdir(exist_ok=True)
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Child Inheritance",
                "workspace: workspace",
                "pipelines:",
                "  child:",
                "    max_parallel_tasks: 1",
                "    timeout: 10m",
                "    retry: {attempts: 0}",
                "    variables: {practice: CHILD_DEFAULT, child_only: mine}",
                "    tasks:",
                "      a: {type: cli, command: echo a}",
                "pipeline_templates:",
                "  parent_tpl:",
                "    max_parallel_tasks: 8",
                "    timeout: 4h",
                "    retry: {attempts: 3}",
                "    triggers_on_success: [child]",
                "    tasks:",
                "      go: {type: cli, command: echo parent}",
                "pipeline_deployments:",
                "  BENNETT_PARENT:",
                "    template: parent_tpl",
                "    variables: {practice: BENNETT}",
            ]
        ),
        encoding="utf-8",
    )

    service = PipelineService(config_path=config_path, database_path=tmp_path / "piply.db")
    parent = service.trigger_pipeline("BENNETT_PARENT", wait=True)

    children = []
    for _ in range(80):
        children = service.store.list_child_runs(parent.run_id)
        if children:
            break
        time.sleep(0.25)
    assert children, "the downstream pipeline never ran"

    snapshot = service.store.get_run_config(children[0].run_id)

    # Data crosses the boundary; the parent's value wins over the child's default.
    assert snapshot["inherited_variables"]["practice"] == "BENNETT"

    # Execution settings do not: these are the child's own, not the parent's.
    assert snapshot["settings"]["max_parallel_tasks"] == 1
    assert snapshot["settings"]["timeout_seconds"] == 600
    assert snapshot["settings"]["retry"]["attempts"] == 0


def test_a_task_may_expand_over_fewer_entity_dimensions(tmp_path: Path) -> None:
    """A per-practice login feeding per-practice-per-report extracts.

    Without matching on entity values, every extract would depend on every
    login, so one practice failing would stall all the others — the opposite of
    what entity expansion is for.
    """
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Partial Expansion",
                "workspace: .",
                "entities:",
                "  practice: [alpha, beta]",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      login:",
                "        type: cli",
                "        command: echo login {practice}",
                "      extract:",
                "        type: cli",
                "        entities:",
                "          report: [payment, adjustment]",
                "        command: echo extract {practice} {report}",
                "        depends_on: [login]",
            ]
        ),
        encoding="utf-8",
    )

    pipeline = load_project(config_path).pipelines["flow"]

    assert sorted(pipeline.tasks) == [
        "alpha.adjustment.extract",
        "alpha.login",
        "alpha.payment.extract",
        "beta.adjustment.extract",
        "beta.login",
        "beta.payment.extract",
    ]
    # Each extract waits only for its own practice's login.
    assert list(pipeline.tasks["alpha.payment.extract"].depends_on) == ["alpha.login"]
    assert list(pipeline.tasks["beta.adjustment.extract"].depends_on) == ["beta.login"]


def test_a_task_with_more_dimensions_still_fans_in(tmp_path: Path) -> None:
    """Narrowing only applies one way; a rollup still waits for everything."""
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Fan In",
                "workspace: .",
                "entities:",
                "  practice: [alpha, beta]",
                "  report: [payment, adjustment]",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      extract: {type: cli, command: echo e}",
                "      rollup:",
                "        type: cli",
                "        entities: false",
                "        command: echo r",
                "        depends_on: [extract]",
            ]
        ),
        encoding="utf-8",
    )

    pipeline = load_project(config_path).pipelines["flow"]

    assert len(pipeline.tasks["rollup"].depends_on) == 4
    # And same-dimension tasks still pair up exactly.
    assert list(pipeline.tasks["alpha.payment.extract"].depends_on) == []


def test_entities_list_selects_dimensions_instead_of_adding_them(tmp_path: Path) -> None:
    """Declare shared dimensions once; annotate only the task that differs.

    Repeating `entities: {report: [...]}` on every downstream task is noise and
    drifts. Listing dimension *names* narrows instead, so adding a fourth task
    to the chain needs no entity declaration at all.
    """
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Select",
                "workspace: .",
                "entities:",
                "  practice: [alpha, beta]",
                "  report: [payment, adjustment]",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      login:",
                "        type: cli",
                "        entities: [practice]",
                "        command: echo login {practice}",
                "      extract:",
                "        type: cli",
                "        command: echo extract {practice} {report}",
                "        depends_on: [login]",
                "      load:",
                "        type: cli",
                "        command: echo load {practice} {report}",
                "        depends_on: [extract]",
            ]
        ),
        encoding="utf-8",
    )

    pipeline = load_project(config_path).pipelines["flow"]

    # One login per practice, not one per practice/report combination.
    assert sorted(t for t in pipeline.tasks if t.endswith(".login")) == ["alpha.login", "beta.login"]
    assert len(pipeline.tasks) == 10
    # The chain still pairs up per combination, and back to the right login.
    assert list(pipeline.tasks["alpha.payment.extract"].depends_on) == ["alpha.login"]
    assert list(pipeline.tasks["alpha.payment.load"].depends_on) == ["alpha.payment.extract"]


def test_selecting_an_unknown_entity_is_an_error(tmp_path: Path) -> None:
    """A typo must not silently produce an unexpanded task."""
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Typo",
                "workspace: .",
                "entities:",
                "  practice: [alpha]",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      login:",
                "        type: cli",
                "        entities: [praktice]",
                "        command: echo hi",
            ]
        ),
        encoding="utf-8",
    )

    with pytest.raises(ConfigError, match="selects unknown entity 'praktice'"):
        load_project(config_path)


def test_a_global_entity_that_no_task_uses_is_warned_about(tmp_path: Path) -> None:
    """A top-level `entities:` block expands pipelines that never wanted it.

    The generated tasks are identical apart from their ids, so a cleanup job
    runs three times and a summary email is sent three times without anything
    failing. The warning is the only thing that makes it visible.
    """
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Global",
                "workspace: .",
                "entities:",
                "  practice: [alpha, beta, gamma]",
                "pipelines:",
                "  claim_extract:",
                "    tasks:",
                "      t: {type: cli, command: 'echo extract {practice}'}",
                "  nightly_cleanup:",
                "    tasks:",
                "      t: {type: cli, command: echo pruning}",
            ]
        ),
        encoding="utf-8",
    )

    project = load_project(config_path)

    warnings = [w for w in project.warnings if "nightly_cleanup" in w]
    assert len(warnings) == 1
    assert "expanded 3x" in warnings[0]
    # The pipeline that legitimately uses it is not warned about.
    assert not [w for w in project.warnings if "claim_extract" in w]
    # And the behaviour itself is unchanged, so nothing silently breaks.
    assert len(project.pipelines["nightly_cleanup"].tasks) == 3


PARALLEL_RETRY_CONFIG = "\n".join(
    [
        'version: "1"',
        "title: Parallel retry",
        "workspace: workspace",
        "pipelines:",
        "  parallel_flow:",
        "    parallelizable: true",
        "    max_parallel_tasks: 4",
        "    retry:",
        "      attempts: 1",
        "      delay: 0",
        "MODE_LINE",
        "    tasks:",
        "      fail_fast:",
        "        type: cli",
        '        command: python -c "import sys; sys.exit(7)"',
        "      slow_a:",
        "        type: cli",
        "        command: python -c \"import time; time.sleep(2); print('slow_a done')\"",
        "      slow_b:",
        "        type: cli",
        "        command: python -c \"import time; time.sleep(2); print('slow_b done')\"",
    ]
)


def _parallel_retry_project(tmp_path: Path, *, mode: str | None) -> Path:
    """A pipeline whose failing task runs beside two slow, successful ones."""
    (tmp_path / "workspace").mkdir(exist_ok=True)
    mode_line = f"      mode: {mode}" if mode else ""
    body = PARALLEL_RETRY_CONFIG.replace("MODE_LINE\n", f"{mode_line}\n" if mode_line else "")
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(body.replace("MODE_LINE\n", "").replace("\nMODE_LINE", ""), encoding="utf-8")
    return config_path


def _settled_runs(service: PipelineService, expected: int, timeout: float = 40.0):
    """Wait until `expected` runs exist and none is still going."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        runs = service.list_runs(limit=10)
        if len(runs) >= expected and all(item.status not in {"running", "queued"} for item in runs):
            return sorted(runs, key=lambda item: item.created_at)
        time.sleep(0.2)
    raise AssertionError(f"runs did not settle: {[(r.run_id, r.status) for r in service.list_runs(limit=10)]}")


def test_an_automatic_retry_does_not_repeat_tasks_that_already_succeeded(tmp_path: Path) -> None:
    """The default retry mode must not redo work that passed.

    On a parallel pipeline, one failing task used to drag every sibling through a
    second execution — repeating the long extracts that worked, and any side
    effect they had, purely to retry the one that did not.
    """
    service = PipelineService(
        config_path=_parallel_retry_project(tmp_path, mode=None),
        database_path=tmp_path / "runs.db",
    )

    service.trigger_pipeline("parallel_flow", wait=True)
    first, retry = _settled_runs(service, 2)

    assert retry.trigger == "retry"
    _, retry_tasks, _ = service.get_run(retry.run_id)
    by_id = {item.task_id: item for item in retry_tasks}

    # The successful siblings are carried across, not executed again.
    assert by_id["slow_a"].status == "success"
    assert by_id["slow_b"].status == "success"
    for skipped in ("slow_a", "slow_b"):
        started, finished = by_id[skipped].started_at, by_id[skipped].finished_at
        elapsed = None if not (started and finished) else (finished - started).total_seconds()
        assert elapsed is None or elapsed < 1.5, f"{skipped} was re-executed for {elapsed}s"

    # The failing one is retried, and still fails.
    assert by_id["fail_fast"].status == "failed"
    assert first.status == "failed"


def test_startover_still_re_runs_everything_when_asked_for(tmp_path: Path) -> None:
    """Changing the default must not remove the old behaviour, only stop assuming it."""
    service = PipelineService(
        config_path=_parallel_retry_project(tmp_path, mode="startover"),
        database_path=tmp_path / "runs.db",
    )

    service.trigger_pipeline("parallel_flow", wait=True)
    _, retry = _settled_runs(service, 2)

    _, retry_tasks, _ = service.get_run(retry.run_id)
    by_id = {item.task_id: item for item in retry_tasks}
    for repeated in ("slow_a", "slow_b"):
        started, finished = by_id[repeated].started_at, by_id[repeated].finished_at
        assert started and finished
        assert (finished - started).total_seconds() >= 1.5, f"{repeated} should have been re-executed"


def test_a_retry_never_starts_while_a_sibling_task_is_still_running(tmp_path: Path) -> None:
    """A retry must wait for the whole run, not just the task that failed.

    `fail_fast` fails within milliseconds while two siblings still have seconds
    to go. Starting the retry then would put two copies of the same pipeline on
    the same data. Nothing enforced this before; the ordering held by accident of
    where the retry is enqueued.
    """
    service = PipelineService(
        config_path=_parallel_retry_project(tmp_path, mode=None),
        database_path=tmp_path / "runs.db",
    )

    service.trigger_pipeline("parallel_flow", wait=True)
    first, retry = _settled_runs(service, 2)

    _, first_tasks, _ = service.get_run(first.run_id)
    last_finish = max(item.finished_at for item in first_tasks if item.finished_at)
    retry_start = retry.started_at or retry.created_at

    assert retry_start >= last_finish, (
        f"retry began at {retry_start} but a task of {first.run_id} was still running until {last_finish}"
    )
