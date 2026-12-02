"""Core runtime models shared by the loader, engine, store, and API."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Protocol

from .sql_adapters import mask_connection_secret

RunStatus = Literal["queued", "running", "success", "failed", "skipped", "cancelled", "interrupted", "timed_out"]
TaskStatus = Literal["queued", "running", "success", "failed", "skipped", "cancelled", "interrupted", "timed_out"]
TriggerType = Literal["manual", "schedule", "api", "pipeline", "retry", "sensor", "task"]
TaskType = Literal["python", "cli", "api", "ssh", "email", "webhook", "sql"]
RetryMode = Literal["startover", "resume"]
SensorType = Literal["file_sensor", "sql_sensor", "api_sensor"]
QueueStatus = Literal["queued", "dispatching", "dispatched", "failed"]
UpstreamFailureBehavior = Literal["skip", "fail", "continue"]


class SchedulePlan(Protocol):
    """A schedulable plan exposes current and next execution slots."""

    timezone_name: str

    def describe(self) -> str: ...

    def current_slot(self, now_utc: datetime) -> datetime | None: ...

    def next_after(self, now_utc: datetime) -> datetime | None: ...


@dataclass(slots=True, frozen=True)
class RetryPolicy:
    """RetryPolicy configures automatic retries for a pipeline."""

    attempts: int = 0
    #: `resume` re-runs only what did not succeed. The old default was
    #: `startover`, which re-ran every task including the ones that had already
    #: passed — on a parallel pipeline that means repeating the long extracts
    #: that worked in order to retry the one that did not, and repeating any
    #: side effect they had. Set `mode: startover` explicitly where a partial
    #: run really must be thrown away.
    mode: RetryMode = "resume"
    delay_seconds: int = 0

    @property
    def enabled(self) -> bool:
        """Return whether the retry policy should create automatic retries."""
        return self.attempts > 0

    @property
    def summary(self) -> str:
        """Return a compact UI label for the retry policy."""
        if not self.enabled:
            return "No automatic retry"
        retry_label = "resume from failed tasks" if self.mode == "resume" else "restart full pipeline"
        if self.delay_seconds > 0:
            return f"{self.attempts} retries, {retry_label}, delay {self.delay_seconds}s"
        return f"{self.attempts} retries, {retry_label}"


@dataclass(slots=True)
class SensorDefinition:
    """A sensor watches external state and can enqueue pipeline work when it changes."""

    sensor_id: str
    sensor_type: SensorType
    title: str
    enabled: bool = True
    path: Path | None = None
    path_source: str | None = None
    pattern: str = "*"
    recursive: bool = False
    database: Path | None = None
    connection: str | None = None
    table: str | None = None
    cursor_column: str = "rowid"
    where: str | None = None
    ignore_existing: bool = True
    task_id: str | None = None
    url: str | None = None
    method: str = "GET"
    headers: dict[str, str] = field(default_factory=dict)
    body: str | None = None
    token: str | None = None
    expected_status: tuple[int, ...] = (200, 201, 202, 204)
    cursor_path: str | None = None
    ssh_host: str | None = None
    ssh_user: str | None = None
    ssh_port: int = 22
    ssh_key_file: Path | None = None
    ssh_binary: str = "ssh"
    connect_timeout: int = 8
    remote_path: str | None = None

    @property
    def is_remote(self) -> bool:
        """Return whether this sensor watches a remote SFTP path over SSH."""
        return self.remote_path is not None and self.ssh_host is not None

    @property
    def summary(self) -> str:
        """Return a compact summary used in logs and UI views.

        Credentials embedded in a connection string or URL are redacted, since
        this string reaches the Diagnostics page, the sensor API, and run logs.
        """
        from piply.core.sql_adapters import mask_connection_secret

        if self.sensor_type == "file_sensor":
            if self.is_remote:
                identity = "@".join(part for part in [self.ssh_user, self.ssh_host] if part) or "<missing host>"
                target = f"sftp://{identity}:{self.ssh_port}{self.remote_path or ''}"
            else:
                target = self.path_source or (str(self.path) if self.path is not None else "<missing path>")
            return f"file_sensor {target} [{self.pattern}]"
        if self.sensor_type == "api_sensor":
            return f"api_sensor {self.method.upper()} {mask_connection_secret(self.url) or '<missing url>'}"
        database = mask_connection_secret(self.connection) or (
            str(self.database) if self.database is not None else "<missing database>"
        )
        table = self.table or "<missing table>"
        return f"sql_sensor {database}:{table}"


@dataclass(slots=True)
class TaskDefinition:
    """A task is a single executable unit inside a pipeline."""

    task_id: str
    title: str
    task_type: TaskType
    description: str = ""
    depends_on: tuple[str, ...] = ()
    on_upstream_failure: UpstreamFailureBehavior = "skip"
    enabled: bool = True
    priority: int = 0
    timeout_seconds: int | None = None
    kill_grace_period_seconds: int = 5
    run_if: str | None = None
    #: A best-effort task: its failure does not fail the run. Downstream tasks
    #: still follow their own `on_upstream_failure`, which defaults to skipping.
    allow_failure: bool = False
    #: Alert the pipeline's failure destinations when this task fails but the
    #: run still succeeds — a tolerated failure that nothing else reports.
    alert_on_failure: bool = False
    artifact_paths: tuple[str, ...] = ()
    path: Path | None = None
    python: str | None = None
    call: str | None = None
    args: tuple[object, ...] = ()
    kwargs: dict[str, object] = field(default_factory=dict)
    command: str | None = None
    shell: str | None = None
    template_id: str | None = None
    entity_key: str | None = None
    entity_values: dict[str, str] = field(default_factory=dict)
    cwd: Path | None = None
    env: dict[str, str] = field(default_factory=dict)
    url: str | None = None
    method: str = "GET"
    headers: dict[str, str] = field(default_factory=dict)
    body: str | None = None
    token: str | None = None
    expected_status: tuple[int, ...] = (200, 201, 202, 204)
    host: str | None = None
    user: str | None = None
    port: int = 22
    key_file: Path | None = None
    ssh_binary: str = "ssh"
    connect_timeout: int = 8
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_user: str | None = None
    smtp_password: str | None = None
    email_to: tuple[str, ...] = ()
    email_subject: str | None = None
    email_body: str | None = None
    connection: str | None = None
    query: str | None = None
    variable_templates: dict[str, object] = field(default_factory=dict)

    @property
    def operator_label(self) -> str:
        """Return a short operator name for UI and log labels."""
        if self.task_type == "python" and self.call:
            return "PY CALL"
        return self.task_type.upper()

    @property
    def working_directory(self) -> Path | None:
        """Resolve the working directory used by subprocess-style tasks."""
        if self.cwd is not None:
            return self.cwd
        if self.path is not None:
            return self.path.parent
        return None

    @property
    def command_preview(self) -> str:
        """Return the human-readable command or target for this task."""
        if self.task_type == "python":
            if self.call:
                rendered_args = ", ".join(str(item) for item in self.args)
                rendered_kwargs = ", ".join(f"{key}={value}" for key, value in self.kwargs.items())
                signature = ", ".join(item for item in [rendered_args, rendered_kwargs] if item)
                target = self.call or "<missing callable>"
                return f"python {target}({signature})" if signature else f"python {target}()"
            python_executable = self.python or "python"
            path_text = str(self.path) if self.path else "<missing script>"
            parts = [python_executable, path_text, *(str(item) for item in self.args)]
            return " ".join(parts)
        if self.task_type == "cli":
            if self.command:
                return self.command
            if self.path is not None:
                parts = [str(self.path), *(str(item) for item in self.args)]
                return " ".join(parts)
            return "<missing command>"
        if self.task_type == "api":
            return f"{self.method.upper()} {self.url or '<missing url>'}"
        if self.task_type == "ssh":
            target = "@".join(part for part in [self.user, self.host] if part)
            remote = self.command or "echo piply-ssh-ok"
            return f"ssh {target} {remote}".strip()
        if self.task_type == "email":
            return f"email -> {', '.join(self.email_to)}"
        if self.task_type == "webhook":
            return f"webhook -> {self.url or '<missing url>'}"
        if self.task_type == "sql":
            target = mask_connection_secret(self.connection) or self.connection or "<missing connection>"
            if self.path is not None:
                return f"sql ({target}) <- {self.path}"
            if self.query:
                compact = " ".join(self.query.split())
                if len(compact) > 120:
                    compact = f"{compact[:117]}..."
                return f"sql ({target}) -> {compact}"
            return f"sql ({target}) <missing query>"
        return self.task_id


@dataclass(slots=True)
class PipelineDefinition:
    """A pipeline groups tasks, scheduling rules, and downstream triggers."""

    pipeline_id: str
    title: str
    description: str
    tasks: dict[str, TaskDefinition]
    variables: dict[str, str] = field(default_factory=dict)
    connection: str | None = None
    template_id: str | None = None
    deployment_id: str | None = None
    tags: tuple[str, ...] = ()
    schedule: SchedulePlan | None = None
    enabled: bool = True
    max_concurrent_runs: int = 1
    parallelizable: bool = False
    max_parallel_tasks: int = 4
    timeout_seconds: int | None = None
    triggers_on_success: tuple[str, ...] = ()
    #: Email recipients for run outcomes, delivered through the central SMTP
    #: settings so no pipeline needs its own server configuration.
    notify_on_failure: tuple[str, ...] = ()
    notify_on_success: tuple[str, ...] = ()
    #: Names of `notifications:` destinations or groups, resolved at send time
    #: so a typo is reported against the run rather than blocking the load.
    alert_on_failure: tuple[str, ...] = ()
    alert_on_success: tuple[str, ...] = ()
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    sensors: dict[str, SensorDefinition] = field(default_factory=dict)

    @property
    def task_count(self) -> int:
        """Return the number of configured tasks."""
        return len(self.tasks)

    @property
    def first_task(self) -> TaskDefinition | None:
        """Return the first declared task for summary views."""
        return next(iter(self.tasks.values()), None)

    @property
    def command_preview(self) -> str:
        """Return a compact execution preview for cards and tables."""
        if self.task_count == 0:
            return "No tasks configured"
        if self.task_count == 1 and self.first_task is not None:
            return self.first_task.command_preview
        ordered_ids = list(self.tasks.keys())
        preview = " -> ".join(ordered_ids[:4])
        if len(ordered_ids) > 4:
            preview += " -> ..."
        return f"{self.task_count} tasks | {preview}"

    @property
    def primary_entry(self) -> str:
        """Return the main script or command shown in summary cards."""
        first_task = self.first_task
        if first_task is None:
            return "No tasks configured"
        if first_task.path is not None:
            return str(first_task.path)
        return first_task.command_preview

    @property
    def execution_summary(self) -> str:
        """Return a short human-readable execution strategy label."""
        if self.parallelizable and self.max_parallel_tasks > 1:
            return f"Auto DAG concurrency up to {self.max_parallel_tasks} tasks"
        return "Dependency-aware sequential flow"

    @property
    def execution_mode(self) -> Literal["sequential", "parallel"]:
        """Return the effective execution mode derived from the task graph."""
        if self.parallelizable and self.max_parallel_tasks > 1:
            return "parallel"
        return "sequential"

    @property
    def sensor_count(self) -> int:
        """Return the number of configured sensors for this pipeline."""
        return len(self.sensors)

    def is_schedulable(self) -> bool:
        """Return whether the pipeline can be launched by the scheduler."""
        return self.enabled and self.schedule is not None


@dataclass(slots=True)
class ProjectDefinition:
    """A project is a loaded Piply workspace rooted at one config file."""

    version: str
    title: str
    config_path: Path
    workspace: Path
    default_python: str
    timezone_name: str
    pipelines: dict[str, PipelineDefinition]
    #: Every file that fed this project: the root config plus anything it
    #: included. Reload watches all of them, or editing an included file would
    #: appear to do nothing until the root file happened to change.
    config_sources: tuple[Path, ...] = ()
    #: Declared Teams destinations and groups, shared by every pipeline.
    notifications: Any = None
    #: Non-fatal problems found while loading, surfaced by `validate` and `plan`.
    #: A warning never blocks a run; it exists so a silent misconfiguration is
    #: visible before it produces a confusing failure at 3am.
    warnings: tuple[str, ...] = ()

    @property
    def pipeline_count(self) -> int:
        """Return the number of pipelines in the loaded project."""
        return len(self.pipelines)


@dataclass(slots=True)
class RunRecord:
    """A pipeline run stores lifecycle state, counts, and retry lineage."""

    run_id: str
    pipeline_id: str
    pipeline_title: str
    status: RunStatus
    trigger: TriggerType
    command: str
    primary_entry: str
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    scheduled_for: datetime | None = None
    exit_code: int | None = None
    error: str | None = None
    log_count: int = 0
    task_count: int = 0
    successful_tasks: int = 0
    failed_tasks: int = 0
    skipped_tasks: int = 0
    retry_of: str | None = None
    retry_mode: RetryMode | None = None
    retry_task_id: str | None = None
    parent_run_id: str | None = None
    parent_pipeline_id: str | None = None
    tenant_id: str | None = None
    #: Account that asked for this run; None for scheduler and sensor runs.
    actor: str | None = None
    paused: bool = False

    @property
    def duration_seconds(self) -> float | None:
        """Return the elapsed runtime in seconds when available."""
        if self.started_at is None:
            return None
        end_time = self.finished_at or datetime.now(timezone.utc)
        return max(0.0, (end_time - self.started_at).total_seconds())


@dataclass(slots=True)
class TaskRunRecord:
    """A task run stores per-task state inside one pipeline run."""

    run_id: str
    task_id: str
    title: str
    task_type: str
    status: TaskStatus
    position: int
    command_preview: str
    priority: int = 0
    timeout_seconds: int | None = None
    run_if: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    exit_code: int | None = None
    error: str | None = None
    depends_on: tuple[str, ...] = ()
    log_count: int = 0
    output_type: str | None = None
    output_preview: str | None = None
    output_is_json: bool = False

    @property
    def duration_seconds(self) -> float | None:
        """Return the elapsed task runtime in seconds when available."""
        if self.started_at is None:
            return None
        end_time = self.finished_at or datetime.now(timezone.utc)
        return max(0.0, (end_time - self.started_at).total_seconds())


@dataclass(slots=True)
class LogRecord:
    """A log entry belongs to one run and may also belong to one task."""

    run_id: str
    created_at: datetime
    stream: str
    message: str
    task_id: str | None = None


@dataclass(slots=True)
class TaskOutputRecord:
    """Persisted metadata for a task output captured during a run."""

    run_id: str
    task_id: str
    output_type: str
    preview: str
    is_json: bool
    json_value: str | None
    metadata: dict[str, Any] = field(default_factory=dict)
    size_bytes: int = 0
    created_at: datetime | None = None


@dataclass(slots=True)
class TriggerQueueRecord:
    """One persisted trigger item that is waiting to be dispatched or already consumed."""

    queue_id: int
    pipeline_id: str
    trigger: TriggerType
    status: QueueStatus
    available_at: datetime
    created_at: datetime
    scheduled_for: datetime | None = None
    source_key: str | None = None
    dedupe_key: str | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    dispatched_at: datetime | None = None
    dispatched_run_id: str | None = None
    error: str | None = None


@dataclass(slots=True)
class DashboardStats:
    """DashboardStats aggregates the most important runtime counters."""

    total_pipelines: int
    scheduled_pipelines: int
    total_runs: int
    running_runs: int
    successful_runs: int
    failed_runs: int

    @property
    def success_rate(self) -> float:
        """Return the percentage of completed runs that succeeded."""
        completed = self.successful_runs + self.failed_runs
        if completed == 0:
            return 0.0
        return round((self.successful_runs / completed) * 100, 1)


@dataclass(slots=True)
class PipelineSummary:
    """A pipeline summary is the UI-friendly view of one pipeline."""

    pipeline_id: str
    title: str
    description: str
    enabled: bool
    paused: bool
    schedule_text: str
    next_run_at: datetime | None
    next_run_label: str
    tags: tuple[str, ...]
    primary_entry: str
    command_preview: str
    max_concurrent_runs: int
    execution_mode: Literal["sequential", "parallel"]
    max_parallel_tasks: int
    task_count: int
    trigger_targets: tuple[str, ...]
    timeout_seconds: int | None = None
    triggered_by: tuple[str, ...] = ()
    latest_task_states: dict[str, TaskStatus] = field(default_factory=dict)
    #: Newest first. Rendered as the run-history dots on the pipeline listing.
    recent_runs: tuple[RunRecord, ...] = ()
    last_run: RunRecord | None = None
    active_runs: int = 0
    retry_summary: str = "No automatic retry"
    template_id: str | None = None
    deployment_id: str | None = None
    #: Who hears about this pipeline, after project and file defaults have been
    #: applied. Carried so the listing can show at a glance which pipelines
    #: alert someone — with defaults in play that is no longer obvious from the
    #: pipeline's own YAML.
    alert_on_failure: tuple[str, ...] = ()
    alert_on_success: tuple[str, ...] = ()

    @property
    def alert_summary(self) -> str:
        """A one-line description of who is told, for the listing's tooltip."""
        parts = []
        if self.alert_on_failure:
            parts.append(f"on failure: {', '.join(self.alert_on_failure)}")
        if self.alert_on_success:
            parts.append(f"on success: {', '.join(self.alert_on_success)}")
        return "; ".join(parts)

    @property
    def execution_summary(self) -> str:
        """Return a compact execution label for cards and headers."""
        if self.execution_mode == "parallel":
            return f"Auto DAG concurrency up to {self.max_parallel_tasks} tasks"
        return "Dependency-aware sequential flow"
