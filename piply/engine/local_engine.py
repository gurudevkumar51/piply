"""Local execution engine with sequential and dependency-aware parallel modes."""

from __future__ import annotations

import threading
import traceback
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import suppress

from piply.core.artifacts import collect_task_artifacts
from piply.core.conditions import ConditionError, evaluate_boolean
from piply.core.context import RuntimeTaskContext
from piply.core.graph import topological_order
from piply.core.models import PipelineDefinition, RunRecord, TaskDefinition
from piply.core.store import RunStore

from .base import BaseEngine, CompletionCallback, LogCallback
from .heartbeat import RunHeartbeat
from .task_runner import TaskExecutionResult, TaskRunner, terminate_process_tree


def _task_sort_key(index_by_task_id: dict[str, int], task: TaskDefinition) -> tuple[int, int, str]:
    """Sort runnable tasks by priority while preserving config order as a tie-breaker."""
    return (-task.priority, index_by_task_id.get(task.task_id, 0), task.task_id)


def safe_condition_eval(expression: str, values: dict[str, object]) -> bool:
    """Evaluate a task ``run_if`` condition.

    Delegates to the shared evaluator so ``run_if`` and conditional variables
    accept exactly the same syntax.
    """
    try:
        return evaluate_boolean(expression, values)
    except ConditionError as exc:
        raise ValueError(str(exc)) from exc


class LocalEngine(BaseEngine):
    """Run Piply task graphs with lightweight local workers."""

    def __init__(self, heartbeat_interval_seconds: int = 10) -> None:
        self._threads: dict[str, threading.Thread] = {}
        self._cancel_events: dict[str, threading.Event] = {}
        self._active_processes: dict[str, set[object]] = {}
        self._active_aborts: dict[str, set[Callable[[], None]]] = {}
        self._lock = threading.Lock()
        self.heartbeat_interval_seconds = max(2, heartbeat_interval_seconds)

    def dispatch(
        self,
        pipeline: PipelineDefinition,
        run: RunRecord,
        store: RunStore,
        *,
        wait: bool = False,
        on_log: LogCallback | None = None,
        on_success: CompletionCallback | None = None,
        on_failure: CompletionCallback | None = None,
        initial_task_statuses: dict[str, str] | None = None,
        retry_source_run_id: str | None = None,
        initial_context: dict[str, object] | None = None,
    ) -> None:
        """Execute a pipeline either inline or in a background thread."""
        with self._lock:
            self._cancel_events[run.run_id] = threading.Event()
            self._active_processes[run.run_id] = set()
            self._active_aborts[run.run_id] = set()
        if wait:
            self._execute(
                pipeline,
                run.run_id,
                store,
                on_log=on_log,
                on_success=on_success,
                on_failure=on_failure,
                initial_task_statuses=initial_task_statuses or {},
                retry_source_run_id=retry_source_run_id,
                initial_context=initial_context or {},
            )
            return

        thread = threading.Thread(
            target=self._execute,
            args=(pipeline, run.run_id, store),
            kwargs={
                "on_log": on_log,
                "on_success": on_success,
                "on_failure": on_failure,
                "initial_task_statuses": initial_task_statuses or {},
                "retry_source_run_id": retry_source_run_id,
                "initial_context": initial_context or {},
            },
            daemon=True,
            name=f"piply-run-{run.run_id}",
        )
        with self._lock:
            self._threads[run.run_id] = thread
        thread.start()

    def _execute(
        self,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        *,
        on_log: LogCallback | None = None,
        on_success: CompletionCallback | None = None,
        on_failure: CompletionCallback | None = None,
        initial_task_statuses: dict[str, str],
        retry_source_run_id: str | None,
        initial_context: dict[str, object],
    ) -> None:
        """Execute the full pipeline lifecycle for one run."""
        cancel_event = self._cancel_events.get(run_id) or threading.Event()
        context = RuntimeTaskContext(initial_context)
        runner = TaskRunner(
            store=store,
            run_id=run_id,
            on_log=on_log,
            is_cancelled=cancel_event.is_set,
            register_process=lambda process: self._register_process(run_id, process),
            unregister_process=lambda process: self._unregister_process(run_id, process),
            register_abort=lambda callback: self._register_abort(run_id, callback),
            unregister_abort=lambda callback: self._unregister_abort(run_id, callback),
            context=context,
        )
        heartbeat = RunHeartbeat(store, run_id, self.heartbeat_interval_seconds)
        store.mark_running(run_id)
        heartbeat.start()
        runner.emit(f"Starting pipeline {pipeline.pipeline_id}")
        runner.emit(f"Flow: {pipeline.command_preview}")
        runner.emit(f"Execution mode: {pipeline.execution_summary}")
        if retry_source_run_id is not None:
            runner.emit(f"Retry source run: {retry_source_run_id}")

        task_statuses = dict(initial_task_statuses)
        for task_id in pipeline.tasks:
            if task_statuses.get(task_id) == "success":
                runner.emit(
                    "Skipping execution because this task succeeded in the selected retry source.",
                    task_id=task_id,
                )

        first_error: str | None = None
        pipeline_timed_out = threading.Event()
        pipeline_watchdog = self._start_pipeline_watchdog(
            pipeline,
            runner,
            cancel_event,
            pipeline_timed_out,
        )

        try:
            if pipeline.execution_mode == "parallel" and pipeline.max_parallel_tasks > 1:
                first_error = self._execute_parallel(
                    pipeline,
                    run_id,
                    store,
                    runner,
                    context,
                    task_statuses,
                    cancel_event,
                )
            else:
                first_error = self._execute_sequential(
                    pipeline,
                    run_id,
                    store,
                    runner,
                    context,
                    task_statuses,
                    cancel_event,
                )

            # A task marked `allow_failure` is best-effort: it still records its
            # own failure, and downstream tasks still follow their own
            # `on_upstream_failure`, but it does not decide the run's status.
            def _decides_run_status(task_id: str) -> bool:
                task = pipeline.tasks.get(task_id)
                return task is None or not task.allow_failure

            failed_tasks = [
                task_id
                for task_id, status in task_statuses.items()
                if status in {"failed", "timed_out"} and _decides_run_status(task_id)
            ]
            timed_out_tasks = [
                task_id
                for task_id, status in task_statuses.items()
                if status == "timed_out" and _decides_run_status(task_id)
            ]
            if pipeline_timed_out.is_set():
                timeout_error = f"Pipeline timed out after {pipeline.timeout_seconds} seconds."
                self._mark_pending_tasks_timed_out(pipeline, run_id, store, runner, task_statuses)
                store.finish_run(run_id, status="timed_out", exit_code=1, error=first_error or timeout_error)
                final_run = store.get_run(run_id)
                if final_run is not None and on_failure is not None:
                    on_failure(pipeline, final_run)
            elif cancel_event.is_set():
                self._mark_pending_tasks_cancelled(pipeline, run_id, store, runner, task_statuses)
                store.finish_run(
                    run_id,
                    status="cancelled",
                    exit_code=None,
                    error="Run cancelled by user.",
                )
            elif failed_tasks:
                run_status = "timed_out" if timed_out_tasks else "failed"
                store.finish_run(run_id, status=run_status, exit_code=1, error=first_error)
                final_run = store.get_run(run_id)
                if final_run is not None and on_failure is not None:
                    on_failure(pipeline, final_run)
            else:
                store.finish_run(run_id, status="success", exit_code=0)
                runner.emit("Pipeline completed successfully.")
                final_run = store.get_run(run_id)
                if final_run is not None and on_success is not None:
                    on_success(pipeline, final_run)
        except KeyboardInterrupt:
            cancel_event.set()
            runner.emit("Pipeline interrupted by shutdown signal.")
            self.cancel(run_id)
            store.interrupt_run(
                run_id,
                reason="Run interrupted by shutdown signal.",
                queued_reason="Task did not start before the run was interrupted by shutdown signal.",
            )
            raise
        except Exception as exc:  # pragma: no cover - defensive path
            runner.emit(traceback.format_exc().rstrip())
            store.finish_run(run_id, status="failed", exit_code=1, error=str(exc))
        finally:
            if pipeline_watchdog is not None:
                pipeline_watchdog.cancel()
            heartbeat.stop()
            with self._lock:
                self._threads.pop(run_id, None)
                self._cancel_events.pop(run_id, None)
                self._active_processes.pop(run_id, None)
                self._active_aborts.pop(run_id, None)

    def _start_pipeline_watchdog(
        self,
        pipeline: PipelineDefinition,
        runner: TaskRunner,
        cancel_event: threading.Event,
        timed_out_flag: threading.Event,
    ) -> threading.Timer | None:
        """Arm a timer that cancels the run when the pipeline-level timeout elapses."""
        if pipeline.timeout_seconds is None:
            return None

        def _on_timeout() -> None:
            if cancel_event.is_set():
                return
            timed_out_flag.set()
            runner.emit(f"Pipeline timed out after {pipeline.timeout_seconds} seconds; stopping remaining work.")
            cancel_event.set()

        timer = threading.Timer(pipeline.timeout_seconds, _on_timeout)
        timer.daemon = True
        timer.start()
        return timer

    def _execute_sequential(
        self,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
        task_statuses: dict[str, str],
        cancel_event: threading.Event,
    ) -> str | None:
        """Execute tasks one at a time in topological order."""
        first_error: str | None = None
        pending = {task_id for task_id in pipeline.tasks if task_id not in task_statuses}
        index_by_task_id = {task.task_id: index for index, task in enumerate(topological_order(pipeline))}
        while pending:
            if cancel_event.is_set():
                break
            if self._run_paused(store, run_id):
                cancel_event.wait(0.1)
                continue
            ready = [
                pipeline.tasks[task_id]
                for task_id in pending
                if all(dependency in task_statuses for dependency in pipeline.tasks[task_id].depends_on)
            ]
            if not ready:
                break
            task = sorted(ready, key=lambda item: _task_sort_key(index_by_task_id, item))[0]
            pending.remove(task.task_id)
            result = self._run_or_skip_task(task, pipeline, run_id, store, runner, context, task_statuses)
            if result.status == "failed" and first_error is None:
                first_error = result.error or f"Task {task.task_id} failed"
            if result.status == "timed_out" and first_error is None:
                first_error = result.error or f"Task {task.task_id} timed out"
        return first_error

    def _execute_parallel(
        self,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
        task_statuses: dict[str, str],
        cancel_event: threading.Event,
    ) -> str | None:
        """Execute ready tasks concurrently while respecting dependencies."""
        first_error: str | None = None
        pending = {task_id for task_id in pipeline.tasks if task_id not in task_statuses}
        in_flight: dict[Future[TaskExecutionResult], TaskDefinition] = {}
        index_by_task_id = {task.task_id: index for index, task in enumerate(topological_order(pipeline))}

        executor = ThreadPoolExecutor(max_workers=pipeline.max_parallel_tasks)
        try:
            while pending or in_flight:
                if cancel_event.is_set():
                    for task_id in list(pending):
                        result = self._cancel_task(
                            pipeline.tasks[task_id],
                            run_id,
                            store,
                            runner,
                            "Task cancelled before execution because the pipeline was cancelled.",
                        )
                        task_statuses[task_id] = result.status
                        pending.remove(task_id)
                    if not in_flight:
                        break

                scheduled_this_round = False

                available_slots = max(0, pipeline.max_parallel_tasks - len(in_flight))
                ready_tasks = [
                    pipeline.tasks[task_id]
                    for task_id in pending
                    if all(dependency in task_statuses for dependency in pipeline.tasks[task_id].depends_on)
                ]
                for task in sorted(ready_tasks, key=lambda item: _task_sort_key(index_by_task_id, item)):
                    if available_slots <= 0:
                        break
                    if cancel_event.is_set():
                        break
                    if self._run_paused(store, run_id):
                        break

                    pending.remove(task.task_id)
                    scheduled_this_round = True

                    dependency_statuses = [task_statuses[item] for item in task.depends_on]
                    condition_result = self._evaluate_run_if(task, pipeline, run_id, store, runner, context)
                    if condition_result is not None:
                        result = condition_result
                        task_statuses[task.task_id] = result.status
                        if result.status == "failed" and first_error is None:
                            first_error = result.error or f"Task {task.task_id} failed"
                        continue
                    if not task.enabled:
                        result = self._skip_task(
                            task,
                            run_id,
                            store,
                            runner,
                            "Task disabled in config.",
                        )
                        task_statuses[task.task_id] = result.status
                        continue

                    if any(status != "success" for status in dependency_statuses):
                        result = self._handle_upstream_failure(
                            task,
                            run_id,
                            store,
                            runner,
                            dependency_statuses,
                        )
                        if result is not None:
                            task_statuses[task.task_id] = result.status
                            if result.status == "failed" and first_error is None:
                                first_error = result.error or f"Task {task.task_id} failed"
                            continue

                    in_flight[executor.submit(self._execute_task, task, pipeline, run_id, store, runner, context)] = (
                        task
                    )
                    available_slots -= 1

                if not in_flight and not scheduled_this_round:
                    # Resume can race the pause check above; ready work is not completion.
                    if pending and ready_tasks and not cancel_event.is_set():
                        cancel_event.wait(0.1)
                        continue
                    break

                if not in_flight:
                    continue

                done, _ = wait(list(in_flight.keys()), timeout=0.1, return_when=FIRST_COMPLETED)
                for future in done:
                    task = in_flight.pop(future)
                    result = future.result()
                    store.finish_task_run(
                        run_id,
                        task.task_id,
                        status=result.status,
                        exit_code=result.exit_code,
                        error=result.error,
                    )
                    task_statuses[task.task_id] = result.status
                    self._capture_successful_output(task, run_id, store, runner, context, result)
                    if result.status == "failed" and first_error is None:
                        first_error = result.error or f"Task {task.task_id} failed"
                    if result.status == "timed_out" and first_error is None:
                        first_error = result.error or f"Task {task.task_id} timed out"
                if cancel_event.is_set() and not in_flight:
                    break
                if cancel_event.is_set() and all(not future.done() for future in in_flight):
                    # Wait briefly for killed subprocess workers to finish draining logs,
                    # then detach any remaining blocked worker threads cleanly.
                    extra_done, _ = wait(list(in_flight.keys()), timeout=0.3, return_when=FIRST_COMPLETED)
                    for future in extra_done:
                        task = in_flight.pop(future)
                        result = future.result()
                        store.finish_task_run(
                            run_id,
                            task.task_id,
                            status=result.status,
                            exit_code=result.exit_code,
                            error=result.error,
                        )
                        task_statuses[task.task_id] = result.status
                    if cancel_event.is_set():
                        break
        finally:
            executor.shutdown(wait=not cancel_event.is_set(), cancel_futures=cancel_event.is_set())

        return first_error

    def _run_or_skip_task(
        self,
        task: TaskDefinition,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
        task_statuses: dict[str, str],
    ) -> TaskExecutionResult:
        """Run one task in sequential mode or mark it skipped."""
        dependency_statuses = [task_statuses.get(item) for item in task.depends_on]
        condition_result = self._evaluate_run_if(task, pipeline, run_id, store, runner, context)
        if condition_result is not None:
            task_statuses[task.task_id] = condition_result.status
            return condition_result
        if not task.enabled:
            result = self._skip_task(task, run_id, store, runner, "Task disabled in config.")
            task_statuses[task.task_id] = result.status
            return result

        if any(status != "success" for status in dependency_statuses):
            result = self._handle_upstream_failure(
                task,
                run_id,
                store,
                runner,
                dependency_statuses,
            )
            if result is not None:
                task_statuses[task.task_id] = result.status
                return result

        result = self._execute_task(task, pipeline, run_id, store, runner, context)
        store.finish_task_run(
            run_id,
            task.task_id,
            status=result.status,
            exit_code=result.exit_code,
            error=result.error,
        )
        task_statuses[task.task_id] = result.status
        self._capture_successful_output(task, run_id, store, runner, context, result)
        return result

    def _handle_upstream_failure(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        dependency_statuses: list[str | None],
    ) -> TaskExecutionResult | None:
        """Apply task-level upstream failure behavior, preserving skip by default."""
        failed_text = ", ".join(str(status) for status in dependency_statuses if status != "success")
        if task.on_upstream_failure == "continue":
            runner.emit(
                f"Continuing despite upstream status: {failed_text}.",
                task_id=task.task_id,
            )
            return None
        if task.on_upstream_failure == "fail":
            return self._fail_task(
                task,
                run_id,
                store,
                runner,
                "Failed because one or more upstream tasks did not succeed.",
            )
        return self._skip_task(
            task,
            run_id,
            store,
            runner,
            "Skipped because one or more upstream tasks did not succeed.",
        )

    def _skip_task(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        reason: str,
    ) -> TaskExecutionResult:
        """Persist a skipped task and emit its reason once."""
        runner.emit(reason, task_id=task.task_id)
        store.finish_task_run(run_id, task.task_id, status="skipped", error=reason)
        return TaskExecutionResult(status="skipped", error=reason)

    def _fail_task(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        reason: str,
    ) -> TaskExecutionResult:
        """Persist a dependency-induced task failure and emit its reason."""
        runner.emit(reason, task_id=task.task_id)
        store.finish_task_run(run_id, task.task_id, status="failed", exit_code=1, error=reason)
        return TaskExecutionResult(status="failed", exit_code=1, error=reason)

    def _capture_successful_output(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
        result: TaskExecutionResult,
    ) -> None:
        """Store successful task output in the runtime context and persisted metadata."""
        if result.status != "success":
            return
        context.set_task_output(task.task_id, result.output)
        if task.template_id and task.entity_key:
            context.set_mapped_task_output(task.template_id, task.entity_key, result.output)
        output_record = store.record_task_output(run_id, task.task_id, result.output)
        if output_record.preview:
            runner.emit(f"Output captured: {output_record.preview}", task_id=task.task_id)
        self._capture_artifacts(task, run_id, store, runner)

    def _capture_artifacts(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
    ) -> None:
        """Record the files a task declared as artifacts so the UI can browse them."""
        if not task.artifact_paths:
            return
        artifacts = collect_task_artifacts(task.task_id, task.artifact_paths, task.working_directory)
        if not artifacts:
            runner.emit(
                f"No files matched the declared artifacts: {', '.join(task.artifact_paths)}",
                task_id=task.task_id,
            )
            return
        store.record_task_artifacts(run_id, task.task_id, [item.as_dict() for item in artifacts])
        runner.emit(
            f"Captured {len(artifacts)} artifact(s): {', '.join(item.name for item in artifacts[:5])}"
            + (" ..." if len(artifacts) > 5 else ""),
            task_id=task.task_id,
        )

    def _cancel_task(
        self,
        task: TaskDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        reason: str,
    ) -> TaskExecutionResult:
        """Persist a cancelled task and emit its reason once."""
        runner.emit(reason, task_id=task.task_id)
        store.finish_task_run(run_id, task.task_id, status="cancelled", error=reason)
        return TaskExecutionResult(status="cancelled", error=reason)

    def _execute_task(
        self,
        task: TaskDefinition,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
    ) -> TaskExecutionResult:
        """Execute one task through the shared TaskRunner."""
        cancel_event = self._cancel_events.get(run_id) or threading.Event()
        # A task can have been submitted just before pause. The atomic claim
        # prevents it from starting until the persisted gate is open again.
        while not store.mark_task_running(run_id, task.task_id):
            run = store.get_run(run_id)
            if cancel_event.is_set() or run is None or run.status not in {"queued", "running"}:
                return TaskExecutionResult(status="cancelled", exit_code=None, error="Run cancelled before task start.")
            if not run.paused:
                task_run = next((item for item in store.list_task_runs(run_id) if item.task_id == task.task_id), None)
                if task_run is None or task_run.status != "queued":
                    if task_run is not None and task_run.status in {
                        "success",
                        "failed",
                        "timed_out",
                        "interrupted",
                        "skipped",
                    }:
                        runner.emit(
                            f"Task skipped execution because status was already marked '{task_run.status}'.",
                            task_id=task.task_id,
                        )
                        return TaskExecutionResult(
                            status=task_run.status,
                            exit_code=task_run.exit_code,
                            error=task_run.error,
                        )
                    return TaskExecutionResult(status="cancelled", exit_code=None, error="Task is no longer queued.")
                # Resume may have opened the gate between the failed claim and
                # this read. Retry the claim rather than discarding queued work.
                continue
            cancel_event.wait(0.1)
        runner.emit(f"Running task {task.task_id} ({task.operator_label})", task_id=task.task_id)
        runner.emit(f"Plan: {task.command_preview}", task_id=task.task_id)
        task_context = RuntimeTaskContext(self._context_for_task(task, pipeline, context))
        return runner.for_context(task_context).run(task)

    @staticmethod
    def _run_paused(store: RunStore, run_id: str) -> bool:
        run = store.get_run(run_id)
        return run is not None and run.status in {"queued", "running"} and run.paused

    def _evaluate_run_if(
        self,
        task: TaskDefinition,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        context: RuntimeTaskContext,
    ) -> TaskExecutionResult | None:
        """Return a skip/failure result when a task-level condition blocks execution."""
        if not task.run_if:
            return None
        task_context = self._context_for_task(task, pipeline, context)
        try:
            should_run = safe_condition_eval(task.run_if, task_context)
        except ValueError as exc:
            return self._fail_task(task, run_id, store, runner, str(exc))
        if should_run:
            return None
        return self._skip_task(task, run_id, store, runner, f"Skipped because run_if evaluated false: {task.run_if}")

    def _context_for_task(
        self,
        task: TaskDefinition,
        pipeline: PipelineDefinition,
        context: RuntimeTaskContext,
    ) -> dict[str, object]:
        """Build a task-local context with entity variables and dependency aliases."""
        task_context = context.snapshot()
        task_context["runtime_task_id"] = task.task_id
        if task.template_id is not None:
            task_context["template_task_id"] = task.template_id
        if task.entity_key is not None:
            task_context["entity_key"] = task.entity_key
            task_context["entities"] = dict(task.entity_values)
            task_context.update(task.entity_values)

        for dependency_id in task.depends_on:
            dependency = pipeline.tasks.get(dependency_id)
            if dependency is None or dependency.template_id is None:
                continue
            if dependency_id not in task_context:
                continue
            if task.entity_key is not None and dependency.entity_key != task.entity_key:
                continue
            task_context[dependency.template_id] = task_context[dependency_id]
        return task_context

    def _mark_pending_tasks_timed_out(
        self,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        task_statuses: dict[str, str],
    ) -> None:
        """Mark tasks that never finished as timed out after a pipeline timeout."""
        reason = f"Task stopped because the pipeline timed out after {pipeline.timeout_seconds} seconds."
        for task in pipeline.tasks.values():
            if task_statuses.get(task.task_id) in {None, "queued", "running", "cancelled"}:
                runner.emit(reason, task_id=task.task_id)
                task_statuses[task.task_id] = "timed_out"
        store.mark_unfinished_tasks_timed_out(run_id, reason)

    def _mark_pending_tasks_cancelled(
        self,
        pipeline: PipelineDefinition,
        run_id: str,
        store: RunStore,
        runner: TaskRunner,
        task_statuses: dict[str, str],
    ) -> None:
        """Mark any not-yet-finished tasks as cancelled after a run cancellation."""
        persisted = {item.task_id: item.status for item in store.list_task_runs(run_id)}
        for task in pipeline.tasks.values():
            if task.task_id not in task_statuses:
                if persisted.get(task.task_id) not in {None, "queued", "running"}:
                    task_statuses[task.task_id] = str(persisted[task.task_id])
                    continue
                result = self._cancel_task(
                    task,
                    run_id,
                    store,
                    runner,
                    "Task cancelled because the pipeline was cancelled.",
                )
                task_statuses[task.task_id] = result.status

    def _register_process(self, run_id: str, process: object) -> None:
        """Track one active subprocess for later cancellation."""
        with self._lock:
            self._active_processes.setdefault(run_id, set()).add(process)

    def _unregister_process(self, run_id: str, process: object) -> None:
        """Stop tracking a subprocess after it exits."""
        with self._lock:
            self._active_processes.setdefault(run_id, set()).discard(process)

    def _register_abort(self, run_id: str, callback: Callable[[], None]) -> None:
        """Track one active connection/IO abort callback for immediate cancellation."""
        with self._lock:
            self._active_aborts.setdefault(run_id, set()).add(callback)

    def _unregister_abort(self, run_id: str, callback: Callable[[], None]) -> None:
        """Stop tracking an abort callback after its call completes."""
        with self._lock:
            self._active_aborts.setdefault(run_id, set()).discard(callback)

    def cancel(self, run_id: str) -> bool:
        """Request immediate cancellation for one running pipeline."""
        with self._lock:
            cancel_event = self._cancel_events.get(run_id)
            processes = list(self._active_processes.get(run_id, set()))
            aborts = list(self._active_aborts.get(run_id, set()))
        if cancel_event is None:
            return False

        cancel_event.set()
        for callback in aborts:
            with suppress(Exception):
                callback()
        for process in processes:
            try:
                if hasattr(process, "poll"):
                    # The whole tree: tasks run through subprocesses/shells, so
                    # signalling only the root process leaves real work running.
                    terminate_process_tree(process)
            except Exception:  # noqa: BLE001 - one stubborn process must not stop the rest
                continue
        return True
