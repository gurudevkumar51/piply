"""TaskRunner executes one task at a time using lightweight operators."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
import json
import logging
import os
import queue
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

from piply.core.context import RuntimeTaskContext
from piply.core.models import TaskDefinition
from piply.core.sql_adapters import execute_sql_script, mask_connection_secret, redact_connection_text
from piply.core.store import RunStore

_PYTHON_WORKER_PATH = Path(__file__).resolve().with_name("_python_worker.py")

#: Per-thread capture buffers, consulted by the proxy installed on `sys.stdout`
#: and `sys.stderr` while any Python task is running.
_capture_bindings = threading.local()

#: Guards installing and removing the proxy. `_capture_users` counts the threads
#: currently capturing, so the last one out restores the real streams.
_capture_lock = threading.Lock()
_capture_users = 0
_captured_streams: tuple[object, object] | None = None


class _ThreadRoutedStream:
    """Writes to the calling thread's capture buffer, or the real stream.

    `contextlib.redirect_stdout` swaps the process-global `sys.stdout`, which is
    wrong as soon as two Python tasks run at once: their enter/exit order
    interleaves, so one task's output is recorded against another task's log and
    the real stream is never put back. Routing per thread keeps each task's
    output its own, and leaves anything else printing in the process — uvicorn's
    logs, say — going where it always did.
    """

    def __init__(self, slot: str, real_stream) -> None:
        self._slot = slot
        self._real_stream = real_stream

    def _target(self):
        return getattr(_capture_bindings, self._slot, None) or self._real_stream

    def write(self, text: str) -> int:
        return self._target().write(text)

    def writelines(self, lines) -> None:
        self._target().writelines(lines)

    def flush(self) -> None:
        target = self._target()
        # Flushing a StringIO is a no-op; only the real stream needs it.
        if target is self._real_stream:
            self._real_stream.flush()

    def writable(self) -> bool:
        return True

    def __getattr__(self, name: str):
        # `encoding`, `fileno`, `buffer`, and friends belong to the real stream.
        return getattr(self._real_stream, name)


#: Stream handlers retargeted at the proxy, and the stream each one had before.
_retargeted_handlers: list[tuple[logging.StreamHandler, object]] = []


def _existing_stream_handlers():
    """Yield every `StreamHandler` currently attached anywhere."""
    loggers = [logging.getLogger()]
    loggers.extend(item for item in logging.Logger.manager.loggerDict.values() if isinstance(item, logging.Logger))
    for logger in loggers:
        for handler in list(logger.handlers):
            if isinstance(handler, logging.StreamHandler):
                yield handler


def _retarget_log_handlers(replaced: tuple[object, object], proxies: tuple[object, object]) -> None:
    """Point existing log handlers at the proxy for the duration of a task.

    Redirecting `sys.stdout` alone is not enough for real code. A
    `StreamHandler` resolves `sys.stderr` when it is **constructed** and keeps a
    direct reference, so a module that calls `logging.basicConfig()` at import
    time — which is how most production code is written — writes straight past
    the proxy and its output never reaches the run log.

    Handlers created *after* this point need no help: they resolve `sys.stderr`
    while the proxy is installed. Nothing is added to the root logger, because a
    root handler would make a later `logging.basicConfig()` silently do nothing.
    """
    old_stdout, old_stderr = replaced
    new_stdout, new_stderr = proxies
    for handler in _existing_stream_handlers():
        stream = getattr(handler, "stream", None)
        if stream is old_stderr:
            _retargeted_handlers.append((handler, handler.setStream(new_stderr)))
        elif stream is old_stdout:
            _retargeted_handlers.append((handler, handler.setStream(new_stdout)))


def _restore_log_handlers() -> None:
    """Give every retargeted handler its original stream back."""
    while _retargeted_handlers:
        handler, original = _retargeted_handlers.pop()
        handler.setStream(original)


def _acquire_routing() -> None:
    """Install the routing proxy, if this is the first capture in flight."""
    global _capture_users, _captured_streams

    with _capture_lock:
        if _capture_users == 0:
            # Remember exactly what was replaced. Restoring `sys.__stdout__`
            # instead would fight pytest and anything else that legitimately
            # wraps the stream.
            _captured_streams = (sys.stdout, sys.stderr)
            proxies = (
                _ThreadRoutedStream("stdout", sys.stdout),
                _ThreadRoutedStream("stderr", sys.stderr),
            )
            _retarget_log_handlers(_captured_streams, proxies)
            sys.stdout, sys.stderr = proxies
        _capture_users += 1


def _release_routing() -> None:
    """Put the real streams back, once the last capture has finished."""
    global _capture_users, _captured_streams

    with _capture_lock:
        _capture_users -= 1
        if _capture_users == 0 and _captured_streams is not None:
            _restore_log_handlers()
            sys.stdout, sys.stderr = _captured_streams
            _captured_streams = None


#: Piply's own package root, used to trim its frames off a task traceback.
_PACKAGE_ROOT = str(Path(__file__).resolve().parents[1])


def _task_traceback(exc: BaseException) -> str:
    """Format a task's traceback without Piply's own call frames.

    The first frames are always `task_runner` dispatching into the callable.
    They are noise to someone debugging their own extraction, and they push the
    line that actually matters off the top of the panel.
    """
    frames = exc.__traceback__
    while frames is not None:
        filename = frames.tb_frame.f_code.co_filename
        try:
            inside_piply = str(Path(filename).resolve()).startswith(_PACKAGE_ROOT)
        except OSError:  # pragma: no cover - unresolvable path, keep the frame
            inside_piply = False
        if not inside_piply:
            break
        frames = frames.tb_next
    # A failure entirely inside Piply keeps its full traceback; trimming it to
    # nothing would hide a real bug in the runner.
    return "".join(traceback.format_exception(type(exc), exc, frames or exc.__traceback__)).rstrip()


def terminate_process_tree(process, *, force: bool = False) -> None:
    """Stop a process and everything it started.

    `Popen.terminate()` signals only the direct child. CLI tasks run through a
    shell by default, so terminating it leaves the real work running — and the
    orphan keeps the stdout pipe open, so the runner waits for output that never
    ends and the run never leaves `running`. Cancelling then appears to do
    nothing at all.
    """
    if process.poll() is not None:
        return
    if os.name == "nt":
        # Windows has no process groups to signal, and taskkill is always
        # forceful, so the graceful/forceful distinction does not apply here.
        subprocess.run(
            ["taskkill", "/T", "/F", "/PID", str(process.pid)],
            capture_output=True,
            check=False,
        )
        return
    try:
        os.killpg(os.getpgid(process.pid), signal.SIGKILL if force else signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        # No process group — fall back to the child alone rather than give up.
        process.kill() if force else process.terminate()


def _describe_exception(exc: BaseException) -> str:
    """Return a one-line summary that names the exception type.

    Several common exceptions stringify to something meaningless on their own:
    `KeyError` gives just the key, `IndexError` gives just the index. Prefixing
    the class name is the difference between `'pre-flight'` and
    `KeyError: 'pre-flight'`.
    """
    detail = str(exc).strip()
    name = type(exc).__name__
    return f"{name}: {detail}" if detail else name


class _StreamingLogSink:
    """Emits each complete line as the task prints it, rather than at the end.

    A long extraction that buffered its output until the task finished looked
    identical to one that had hung: nothing to watch, no way to tell progress
    from a stall. Subprocess tasks have always streamed line by line; this gives
    Python callables the same behaviour.
    """

    def __init__(self, on_line: Callable[[str], None]) -> None:
        self._on_line = on_line
        self._pending = ""
        self._lock = threading.Lock()
        self._closed = False

    def write(self, text: str) -> int:
        if not text:
            return 0
        with self._lock:
            if self._closed:
                return len(text)
            self._pending += text
            lines = self._pending.split("\n")
            self._pending = lines.pop()
        for line in lines:
            self._on_line(line.rstrip("\r"))
        return len(text)

    def writelines(self, lines) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        """No-op: lines are emitted as they complete, not on flush."""

    def writable(self) -> bool:
        return True

    def close(self) -> None:
        """Emit any trailing line that never ended in a newline, and stop.

        Closing matters for a timed-out task: the thread cannot be killed, so
        without this it would keep writing log lines against a task that has
        already been reported as finished.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            trailing, self._pending = self._pending, ""
        if trailing:
            self._on_line(trailing.rstrip("\r"))


class _OutputCapture:
    """One task's claim on `print` output, released exactly once.

    Used as a context manager on the thread running the task. A timed-out task
    is abandoned on a daemon thread that cannot be killed, so `release` may also
    be called from the waiting thread to stop that thread holding the process's
    streams hostage; whichever happens second does nothing.
    """

    def __init__(self, stdout_buffer, stderr_buffer) -> None:
        self._buffers = (stdout_buffer, stderr_buffer)
        self._lock = threading.Lock()
        self._holding = False

    def __enter__(self) -> _OutputCapture:
        _acquire_routing()
        with self._lock:
            self._holding = True
        _capture_bindings.stdout, _capture_bindings.stderr = self._buffers
        return self

    def __exit__(self, *_exc_info) -> None:
        # Only the running thread can clear its own bindings. An abandoned
        # thread keeps writing into a buffer nobody reads, which is what we want.
        _capture_bindings.stdout = None
        _capture_bindings.stderr = None
        self.release()

    def release(self) -> None:
        """Give up this task's claim. Safe to call twice, or from any thread."""
        with self._lock:
            if not self._holding:
                return
            self._holding = False
        _release_routing()


@dataclass(slots=True)
class TaskExecutionResult:
    """TaskExecutionResult captures the final status of one task invocation."""

    status: str
    exit_code: int | None = None
    error: str | None = None
    output: object | None = None


class TaskRunner:
    """TaskRunner owns operator execution and raw log emission for one run."""

    def __init__(
        self,
        *,
        store: RunStore,
        run_id: str,
        on_log: Callable[[str], None] | None = None,
        is_cancelled: Callable[[], bool] | None = None,
        register_process: Callable[[subprocess.Popen], None] | None = None,
        unregister_process: Callable[[subprocess.Popen], None] | None = None,
        register_abort: Callable[[Callable[[], None]], None] | None = None,
        unregister_abort: Callable[[Callable[[], None]], None] | None = None,
        context: RuntimeTaskContext | None = None,
    ) -> None:
        self.store = store
        self.run_id = run_id
        self.on_log = on_log
        self.is_cancelled = is_cancelled
        self.register_process = register_process
        self.unregister_process = unregister_process
        self.register_abort = register_abort
        self.unregister_abort = unregister_abort
        self.context = context if context is not None else RuntimeTaskContext()

    def run(self, task: TaskDefinition) -> TaskExecutionResult:
        """Dispatch one task to the correct lightweight operator."""
        if self.is_cancelled and self.is_cancelled():
            self.emit("Task cancelled before execution started.", task_id=task.task_id)
            return TaskExecutionResult(status="cancelled")

        if task.task_type == "python":
            if task.call:
                return self._run_python_call_task(task)

            command = [
                task.python or "python",
                str(task.path),
                *(str(item) for item in task.args),
            ]
            return self._run_subprocess(
                command=command,
                cwd=task.working_directory,
                env=task.env,
                task_id=task.task_id,
                timeout_seconds=task.timeout_seconds,
                kill_grace_period_seconds=task.kill_grace_period_seconds,
            )

        if task.task_type == "cli":
            if task.command is None and task.path is not None:
                return self._run_cli_path_task(task)
            command, use_shell = self._build_cli_command(task)
            return self._run_subprocess(
                command=command,
                cwd=task.working_directory,
                env=task.env,
                task_id=task.task_id,
                shell=use_shell,
                timeout_seconds=task.timeout_seconds,
                kill_grace_period_seconds=task.kill_grace_period_seconds,
            )

        if task.task_type == "api" or task.task_type == "webhook":
            return self._run_api_task(task)

        if task.task_type == "email":
            return self._run_email_task(task)

        if task.task_type == "ssh":
            return self._run_ssh_task(task)

        if task.task_type == "sql":
            return self._run_sql_task(task)

        return TaskExecutionResult(status="failed", error=f"Unsupported task type {task.task_type}")

    def emit(self, message: str, *, task_id: str | None = None) -> None:
        """Append a raw log line and optionally echo it to the caller."""
        if not message:
            return
        self.store.append_log(self.run_id, message, task_id=task_id)
        if self.on_log:
            prefix = f"[{task_id}] " if task_id else ""
            # A caller echoing a captured line must not capture its own echo.
            bindings = (getattr(_capture_bindings, "stdout", None), getattr(_capture_bindings, "stderr", None))
            _capture_bindings.stdout = _capture_bindings.stderr = None
            try:
                self.on_log(f"{prefix}{message}")
            finally:
                _capture_bindings.stdout, _capture_bindings.stderr = bindings

    def for_context(self, context: RuntimeTaskContext) -> TaskRunner:
        """Return a runner sharing process/log wiring with a task-specific context."""
        return TaskRunner(
            store=self.store,
            run_id=self.run_id,
            on_log=self.on_log,
            is_cancelled=self.is_cancelled,
            register_process=self.register_process,
            unregister_process=self.unregister_process,
            register_abort=self.register_abort,
            unregister_abort=self.unregister_abort,
            context=context,
        )

    def _run_subprocess(
        self,
        *,
        command: list[str] | str,
        cwd,
        env: dict[str, str],
        task_id: str,
        shell: bool = False,
        timeout_seconds: int | None = None,
        kill_grace_period_seconds: int = 5,
        emit_result_summary: bool = True,
    ) -> TaskExecutionResult:
        """Run a local process and stream its merged stdout/stderr."""
        environment = os.environ.copy()
        environment.update(env)
        environment.setdefault("PYTHONUNBUFFERED", "1")
        context_json = self.context.to_env_json()
        if context_json is not None:
            environment["PIPLY_CONTEXT_JSON"] = context_json
        environment["PIPLY_RUN_ID"] = self.run_id
        environment["PIPLY_TASK_ID"] = task_id

        try:
            output_lines: list[str] = []
            output_size = 0
            timed_out = False
            process = subprocess.Popen(
                command,
                cwd=None if cwd is None else str(cwd),
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                shell=shell,
                # Its own session on POSIX, so the whole tree can be signalled.
                start_new_session=os.name != "nt",
            )
            if self.register_process is not None:
                self.register_process(process)
            assert process.stdout is not None

            line_queue: queue.Queue[str] = queue.Queue()
            reader_done = threading.Event()
            stdout_stream = process.stdout

            def _read_output() -> None:
                try:
                    for item in stdout_stream:
                        line_queue.put(item)
                except (ValueError, OSError):  # pragma: no cover - stream closed during kill
                    pass
                finally:
                    reader_done.set()

            reader = threading.Thread(target=_read_output, daemon=True)
            reader.start()
            deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds

            def _drain_queue() -> None:
                nonlocal output_size
                while True:
                    try:
                        line = line_queue.get_nowait()
                    except queue.Empty:
                        return
                    stripped_line = line.rstrip()
                    if output_size < 262_144:
                        output_lines.append(stripped_line)
                        output_size += len(stripped_line.encode("utf-8")) + 1
                    self.emit(stripped_line, task_id=task_id)

            cancelling = False
            cancel_deadline: float | None = None
            while True:
                _drain_queue()

                if self.is_cancelled and self.is_cancelled() and process.poll() is None:
                    if not cancelling:
                        self.emit("Cancelling: stopping the task process tree.", task_id=task_id)
                        terminate_process_tree(process)
                        cancelling = True
                        cancel_deadline = time.monotonic() + min(1.5, max(0.2, float(kill_grace_period_seconds)))
                    elif cancel_deadline is not None and time.monotonic() >= cancel_deadline:
                        self.emit("Task did not exit after cancel signal; killing process tree.", task_id=task_id)
                        terminate_process_tree(process, force=True)
                        cancel_deadline = None
                        break
                if deadline is not None and time.monotonic() >= deadline and process.poll() is None:
                    timed_out = True
                    self.emit(
                        f"Task timed out after {timeout_seconds} seconds; terminating process.",
                        task_id=task_id,
                    )
                    terminate_process_tree(process)
                    try:
                        process.wait(timeout=kill_grace_period_seconds)
                    except subprocess.TimeoutExpired:
                        self.emit(
                            f"Task did not stop within the {kill_grace_period_seconds}s kill grace period; killing it.",
                            task_id=task_id,
                        )
                        terminate_process_tree(process, force=True)
                    break
                if process.poll() is not None and ((reader_done.is_set() and line_queue.empty()) or cancelling):
                    break
                time.sleep(0.02)

            if cancelling and process.poll() is None:
                with suppress(OSError):
                    process.stdout.close()
                with suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=1.0)
                reader.join(timeout=0.5)
            else:
                reader.join(timeout=1)
            _drain_queue()

            exit_code = process.poll()
            if exit_code is None and not cancelling:
                exit_code = process.wait()
            if timed_out:
                message = f"Task timed out after {timeout_seconds} seconds."
                return TaskExecutionResult(status="timed_out", exit_code=exit_code, error=message)
            if self.is_cancelled and self.is_cancelled():
                self.emit("Task cancelled.", task_id=task_id)
                return TaskExecutionResult(status="cancelled")
            if exit_code == 0:
                if emit_result_summary:
                    self.emit("Task completed successfully.", task_id=task_id)
                return TaskExecutionResult(
                    status="success",
                    exit_code=exit_code,
                    output="\n".join(output_lines),
                )

            message = f"Process exited with code {exit_code}."
            if emit_result_summary:
                self.emit(message, task_id=task_id)
            return TaskExecutionResult(status="failed", exit_code=exit_code, error=message)
        except FileNotFoundError as exc:
            message = str(exc)
            self.emit(message, task_id=task_id)
            return TaskExecutionResult(status="failed", error=message)
        finally:
            if "process" in locals() and self.unregister_process is not None:
                self.unregister_process(process)

    def _build_cli_command(self, task: TaskDefinition) -> tuple[list[str] | str, bool]:
        """Build a CLI command, optionally using a named shell instead of the platform default."""
        command = task.command or ""
        if not task.shell:
            return command, True

        shell_name = task.shell.strip()
        shell_binary = Path(shell_name).name.lower()
        if shell_binary in {"bash", "bash.exe", "sh", "sh.exe", "zsh", "zsh.exe"}:
            return [shell_name, "-lc", command], False
        if shell_binary in {"powershell", "powershell.exe", "pwsh", "pwsh.exe"}:
            return [shell_name, "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", command], False
        if shell_binary in {"cmd", "cmd.exe"}:
            return ["cmd.exe", "/d", "/s", "/c", command], False
        return [shell_name, "-lc", command], False

    def _run_cli_path_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Run a configured CLI path, including Windows batch files."""
        assert task.path is not None
        suffix = task.path.suffix.lower()
        if suffix in {".bat", ".cmd"}:
            command = [
                "cmd.exe",
                "/c",
                str(task.path),
                *(str(item) for item in task.args),
            ]
        elif suffix == ".ps1":
            command = [
                "powershell",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(task.path),
                *(str(item) for item in task.args),
            ]
        else:
            command = [str(task.path), *(str(item) for item in task.args)]
        return self._run_subprocess(
            command=command,
            cwd=task.working_directory,
            env=task.env,
            task_id=task.task_id,
            timeout_seconds=task.timeout_seconds,
            kill_grace_period_seconds=task.kill_grace_period_seconds,
        )

    def _load_callable(self, task: TaskDefinition):
        """Resolve a callable from a module reference or a file path reference."""
        if task.call is None:
            raise ValueError("Missing callable reference.")

        if "::" in task.call:
            raw_path, callable_name = task.call.split("::", 1)
            module_path = Path(raw_path)
            module_name = f"piply_call_{task.task_id}_{abs(hash(module_path))}"
            spec = importlib.util.spec_from_file_location(module_name, module_path)
            if spec is None or spec.loader is None:
                raise ImportError(f"Could not import callable module from {module_path}")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        else:
            module_name, callable_name = task.call.rsplit(":", 1)
            search_path_added = False
            working_directory = task.working_directory
            if working_directory is not None and str(working_directory) not in sys.path:
                sys.path.insert(0, str(working_directory))
                search_path_added = True
            try:
                module = importlib.import_module(module_name)
            finally:
                if search_path_added and sys.path and sys.path[0] == str(working_directory):
                    sys.path.pop(0)

        callable_object = module
        for attribute_name in callable_name.split("."):
            callable_object = getattr(callable_object, attribute_name)
        return callable_object

    def _call_with_timeout(self, callable_object, task: TaskDefinition, stdout_buffer, stderr_buffer):
        """Invoke a callable, raising TimeoutError when the task timeout elapses.

        Python threads cannot be force-killed, so an over-running callable is
        abandoned on a daemon thread while the task itself is marked timed out.

        Output capture is bound here rather than by the caller because it is
        thread-scoped: with a timeout the callable runs on a worker thread, and a
        binding made on the calling thread would not reach it.
        """
        capture = _OutputCapture(stdout_buffer, stderr_buffer)
        if task.timeout_seconds is None:
            with capture:
                return self._invoke_callable(callable_object, task)

        box: dict[str, object] = {}

        def _invoke() -> None:
            try:
                with capture:
                    box["value"] = self._invoke_callable(callable_object, task)
            except BaseException as exc:  # noqa: BLE001 - re-raised on the calling thread
                box["error"] = exc

        worker = threading.Thread(target=_invoke, daemon=True, name=f"piply-call-{task.task_id}")
        worker.start()
        worker.join(timeout=task.timeout_seconds)
        if worker.is_alive():
            # The thread cannot be killed, so drop its claim on the process
            # streams rather than let a runaway task hold them indefinitely.
            capture.release()
            raise TimeoutError(f"Task timed out after {task.timeout_seconds} seconds.")
        error = box.get("error")
        if isinstance(error, BaseException):
            raise error
        return box.get("value")

    def _run_python_call_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Run one Python callable in an isolated, killable worker subprocess."""
        if task.call is None:
            message = "Missing callable reference."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        with tempfile.TemporaryDirectory(prefix="piply_pycall_") as temp_dir:
            temp_root = Path(temp_dir)
            spec_path = temp_root / "spec.json"
            result_path = temp_root / "result.json"
            spec = {
                "call": task.call,
                "task_id": task.task_id,
                "working_directory": None if task.working_directory is None else str(task.working_directory),
                "args": [item for item in task.args],
                "kwargs": dict(task.kwargs),
                "context": self.context.json_safe_snapshot(),
                "package_root": _PACKAGE_ROOT,
            }
            spec_path.write_text(json.dumps(spec, ensure_ascii=False, default=str), encoding="utf-8")

            command = [
                task.python or sys.executable,
                "-u",
                str(_PYTHON_WORKER_PATH),
                str(spec_path),
                str(result_path),
            ]
            sub_result = self._run_subprocess(
                command=command,
                cwd=task.working_directory,
                env=task.env,
                task_id=task.task_id,
                timeout_seconds=task.timeout_seconds,
                kill_grace_period_seconds=task.kill_grace_period_seconds,
                emit_result_summary=False,
            )
            if sub_result.status in {"cancelled", "timed_out"}:
                return sub_result

            if not result_path.exists():
                message = sub_result.error or "Python callable exited without returning a result."
                self.emit(message, task_id=task.task_id)
                return TaskExecutionResult(status="failed", exit_code=sub_result.exit_code, error=message)

            payload = json.loads(result_path.read_text(encoding="utf-8"))
            if not payload.get("ok"):
                trace = str(payload.get("traceback") or "").strip()
                message = str(payload.get("error") or "Python callable failed.")
                if trace:
                    self.emit(trace, task_id=task.task_id)
                else:
                    self.emit(message, task_id=task.task_id)
                return TaskExecutionResult(status="failed", error=message)

            result = payload.get("output") if payload.get("has_output") else None
            if payload.get("has_output"):
                if isinstance(result, dict | list | tuple | int | float | bool):
                    rendered = json.dumps(result, default=str)
                else:
                    rendered = str(result)
                self.emit(f"Return value: {rendered}", task_id=task.task_id)

            self.emit("Task completed successfully.", task_id=task.task_id)
            return TaskExecutionResult(status="success", exit_code=0, output=result)

    def _invoke_callable(self, callable_object, task: TaskDefinition):
        """Invoke a Python callable, injecting context only when it explicitly asks."""
        kwargs = dict(task.kwargs)
        try:
            signature = inspect.signature(callable_object)
        except (TypeError, ValueError):
            return callable_object(*task.args, **kwargs)

        parameter = signature.parameters.get("context")
        if parameter is not None and "context" not in kwargs:
            positional_names = [
                name
                for name, candidate in signature.parameters.items()
                if candidate.kind
                in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
            ]
            if "context" not in positional_names[: len(task.args)]:
                kwargs["context"] = self.context.snapshot()
        return callable_object(*task.args, **kwargs)

    def _run_cancellable_call(
        self,
        worker_fn: Callable[[], object],
        *,
        task_id: str,
        timeout_seconds: int | None,
        on_abort: Callable[[], None] | None = None,
    ) -> tuple[str, object | None, BaseException | None]:
        """Run a blocking callable in a daemon thread while polling for cancellation/timeout."""
        box: dict[str, object] = {}

        def _invoke() -> None:
            try:
                box["value"] = worker_fn()
            except BaseException as exc:  # noqa: BLE001 - propagated to caller
                box["error"] = exc

        if on_abort is not None and self.register_abort is not None:
            self.register_abort(on_abort)
        try:
            worker = threading.Thread(target=_invoke, daemon=True, name=f"piply-call-{task_id}")
            worker.start()
            deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds

            while worker.is_alive():
                if self.is_cancelled and self.is_cancelled():
                    if on_abort is not None:
                        with suppress(Exception):
                            on_abort()
                    worker.join(timeout=0.3)
                    return "cancelled", None, None
                if deadline is not None and time.monotonic() >= deadline:
                    if on_abort is not None:
                        with suppress(Exception):
                            on_abort()
                    worker.join(timeout=0.3)
                    return "timed_out", None, None
                worker.join(timeout=0.1)

            if self.is_cancelled and self.is_cancelled():
                return "cancelled", None, None
            error = box.get("error")
            if isinstance(error, BaseException):
                return "error", None, error
            return "ok", box.get("value"), None
        finally:
            if on_abort is not None and self.unregister_abort is not None:
                self.unregister_abort(on_abort)

    def _run_api_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Run one API task using urllib and optional bearer auth."""
        headers = dict(task.headers)
        if task.token and "Authorization" not in headers:
            headers["Authorization"] = f"Bearer {task.token}"
        if task.body is not None and "Content-Type" not in headers:
            headers["Content-Type"] = "application/json"

        body = task.body.encode("utf-8") if task.body is not None else None
        request = urllib.request.Request(
            url=task.url or "",
            data=body,
            headers=headers,
            method=task.method.upper(),
        )

        active_response: dict[str, object | None] = {"resp": None}

        def _abort() -> None:
            resp = active_response.get("resp")
            if resp is not None:
                with suppress(Exception):
                    resp.close()  # type: ignore[attr-defined]

        def _do_request():
            with urllib.request.urlopen(request, timeout=task.timeout_seconds or task.connect_timeout) as response:
                active_response["resp"] = response
                payload = response.read().decode("utf-8", errors="replace")
                status_code = response.getcode()
                return status_code, payload

        outcome, result, error = self._run_cancellable_call(
            _do_request,
            task_id=task.task_id,
            timeout_seconds=task.timeout_seconds,
            on_abort=_abort,
        )
        if outcome == "cancelled":
            self.emit("Task cancelled.", task_id=task.task_id)
            return TaskExecutionResult(status="cancelled")
        if outcome == "timed_out":
            message = f"Task timed out after {task.timeout_seconds} seconds."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="timed_out", exit_code=None, error=message)
        if isinstance(error, urllib.error.HTTPError):
            body_text = error.read().decode("utf-8", errors="replace")
            message = f"HTTPError {error.code}: {body_text[:400]}"
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", exit_code=error.code, error=message)
        if isinstance(error, urllib.error.URLError):
            message = f"Request failed: {error.reason}"
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)
        if isinstance(error, BaseException):
            message = f"Request failed: {error}"
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        assert isinstance(result, tuple)
        status_code, payload = result
        preview = payload[:400] if payload else "<empty>"
        self.emit(f"Response {status_code}: {preview}", task_id=task.task_id)
        if status_code not in task.expected_status:
            message = f"Unexpected status {status_code}. Expected one of {task.expected_status}."
            return TaskExecutionResult(status="failed", error=message)
        return TaskExecutionResult(status="success", exit_code=status_code, output=payload)

    def _run_email_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Send one email, using central SMTP settings unless the task overrides them."""
        from piply.core.mailer import build_message, load_smtp_settings, resolve_for_task, send_message

        if not task.email_to:
            message = "No recipients specified for email task."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        settings = resolve_for_task(load_smtp_settings(self.store), task)
        if not settings.configured:
            message = "No SMTP server is configured. Set one under Settings, or give this task its own smtp_host."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        subject = task.email_subject or "Piply Notification"
        outcome, _, error = self._run_cancellable_call(
            lambda: send_message(
                settings,
                build_message(settings, to=list(task.email_to), subject=subject, body=task.email_body or ""),
            ),
            task_id=task.task_id,
            timeout_seconds=task.timeout_seconds,
        )
        if outcome == "cancelled":
            self.emit("Task cancelled.", task_id=task.task_id)
            return TaskExecutionResult(status="cancelled")
        if outcome == "timed_out":
            message = f"Task timed out after {task.timeout_seconds} seconds."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="timed_out", exit_code=None, error=message)
        if isinstance(error, BaseException):
            message = f"Failed to send email: {error}"
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        self.emit(f"Email sent to {', '.join(task.email_to)} via {settings.host}.", task_id=task.task_id)
        return TaskExecutionResult(
            status="success",
            exit_code=0,
            output={"to": list(task.email_to), "subject": subject, "smtp_host": settings.host},
        )

    def _run_ssh_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Run one remote SSH command or connectivity probe."""
        target = f"{task.user}@{task.host}" if task.user else str(task.host)
        remote_command = task.command or "echo piply-ssh-ok"
        command = [
            task.ssh_binary,
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={task.connect_timeout}",
            "-p",
            str(task.port),
        ]
        if task.key_file is not None:
            command.extend(["-i", str(task.key_file)])
        command.extend([target, remote_command])

        return self._run_subprocess(
            command=command,
            cwd=task.working_directory,
            env=task.env,
            task_id=task.task_id,
            timeout_seconds=task.timeout_seconds,
            kill_grace_period_seconds=task.kill_grace_period_seconds,
        )

    def _interrupt_sql_connection(self, connection: object | None) -> None:
        """Best-effort abort for an active database connection during timeout or cancellation."""
        if connection is None:
            return
        if isinstance(connection, sqlite3.Connection):
            try:
                connection.interrupt()
            except Exception:
                pass
            return
        cancel = getattr(connection, "cancel", None)
        if callable(cancel):
            try:
                cancel()
            except Exception:
                pass
        try:
            connection.close()  # type: ignore[attr-defined]
        except Exception:
            pass

    def _run_sql_task(self, task: TaskDefinition) -> TaskExecutionResult:
        """Execute an inline SQL query or SQL file inside a task transaction."""
        if not task.connection:
            message = "SQL task has no resolved database connection."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        try:
            if task.path is not None:
                sql_text = task.path.read_text(encoding="utf-8")
            else:
                sql_text = task.query or ""
        except OSError as exc:
            message = redact_connection_text(f"Could not read sql_file '{task.path}': {exc}", task.connection)
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        target_label = mask_connection_secret(task.connection) or task.connection
        self.emit(f"Executing SQL against {target_label}", task_id=task.task_id)

        conn_lock = threading.Lock()
        active_conn: dict[str, object | None] = {"conn": None}

        def _track_conn(conn: object) -> None:
            with conn_lock:
                active_conn["conn"] = conn

        def _abort_sql() -> None:
            with conn_lock:
                self._interrupt_sql_connection(active_conn["conn"])

        outcome, summary, error = self._run_cancellable_call(
            lambda: execute_sql_script(
                task.connection,  # type: ignore[arg-type]
                sql_text,
                is_cancelled=self.is_cancelled,
                on_connection_open=_track_conn,
            ),
            task_id=task.task_id,
            timeout_seconds=task.timeout_seconds,
            on_abort=_abort_sql,
        )
        if outcome == "cancelled":
            self.emit("Task cancelled.", task_id=task.task_id)
            return TaskExecutionResult(status="cancelled")
        if outcome == "timed_out":
            message = f"Task timed out after {task.timeout_seconds} seconds."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="timed_out", exit_code=None, error=message)

        if isinstance(error, InterruptedError):
            self.emit("Task cancelled.", task_id=task.task_id)
            return TaskExecutionResult(status="cancelled")
        if isinstance(error, BaseException):
            message = redact_connection_text(_describe_exception(error), task.connection)
            self.emit(redact_connection_text(_task_traceback(error), task.connection), task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        if not isinstance(summary, dict):
            message = "SQL task completed without a result summary."
            self.emit(message, task_id=task.task_id)
            return TaskExecutionResult(status="failed", error=message)

        statements = summary.get("statements_executed", 0)
        row_count = summary.get("row_count", 0)
        columns = summary.get("columns") or []
        rows = summary.get("rows") or []
        truncated = bool(summary.get("truncated"))
        self.emit(
            f"SQL completed cleanly ({statements} statement(s), row_count={row_count}).",
            task_id=task.task_id,
        )
        if columns:
            self.emit(f"Columns ({len(columns)}): {', '.join(str(col) for col in columns)}", task_id=task.task_id)
        if rows:
            preview_lines = json.dumps(rows[:10], ensure_ascii=False)
            self.emit(f"Sample rows ({len(rows)} returned): {preview_lines}", task_id=task.task_id)
        if truncated:
            self.emit("Result rows truncated to preview limit.", task_id=task.task_id)
        return TaskExecutionResult(status="success", exit_code=0, output=summary)
