"""Standalone stdlib-only worker entry point for running Python callables in killable subprocesses."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
import json
import sys
import traceback
from pathlib import Path

_PACKAGE_ROOT = str(Path(__file__).resolve().parents[1])


def _describe_exception(exc: BaseException) -> str:
    detail = str(exc).strip()
    name = type(exc).__name__
    return f"{name}: {detail}" if detail else name


def _trimmed_traceback(exc: BaseException, package_root: str) -> str:
    frames = exc.__traceback__
    while frames is not None:
        filename = frames.tb_frame.f_code.co_filename
        try:
            inside_piply = str(Path(filename).resolve()).startswith(package_root)
        except OSError:
            inside_piply = False
        if not inside_piply:
            break
        frames = frames.tb_next
    return "".join(traceback.format_exception(type(exc), exc, frames or exc.__traceback__)).rstrip()


def _load_callable(call: str, task_id: str, working_directory: str | None):
    if "::" in call:
        raw_path, callable_name = call.split("::", 1)
        module_path = Path(raw_path)
        module_name = f"piply_call_{task_id}_{abs(hash(module_path))}"
        spec = importlib.util.spec_from_file_location(module_name, module_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Could not import callable module from {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    else:
        module_name, callable_name = call.rsplit(":", 1)
        search_path_added = False
        if working_directory is not None and working_directory not in sys.path:
            sys.path.insert(0, working_directory)
            search_path_added = True
        try:
            module = importlib.import_module(module_name)
        finally:
            if search_path_added and sys.path and sys.path[0] == working_directory:
                sys.path.pop(0)

    callable_object = module
    for attribute_name in callable_name.split("."):
        callable_object = getattr(callable_object, attribute_name)
    return callable_object


def _invoke_callable(callable_object, args: list[object], kwargs: dict[str, object], context: dict[str, object]):
    call_kwargs = dict(kwargs)
    try:
        signature = inspect.signature(callable_object)
    except (TypeError, ValueError):
        return callable_object(*args, **call_kwargs)

    parameter = signature.parameters.get("context")
    if parameter is not None and "context" not in call_kwargs:
        positional_names = [
            name
            for name, candidate in signature.parameters.items()
            if candidate.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
        ]
        if "context" not in positional_names[: len(args)]:
            call_kwargs["context"] = context
    return callable_object(*args, **call_kwargs)


def main() -> int:
    engine_dir = str(Path(__file__).resolve().parent)
    if sys.path and sys.path[0] == engine_dir:
        sys.path.pop(0)

    spec_path = Path(sys.argv[1])
    result_path = Path(sys.argv[2])
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    package_root = str(spec.get("package_root") or _PACKAGE_ROOT)

    try:
        callable_object = _load_callable(
            str(spec["call"]),
            str(spec["task_id"]),
            spec.get("working_directory"),
        )
        result = _invoke_callable(
            callable_object,
            list(spec.get("args") or []),
            dict(spec.get("kwargs") or {}),
            dict(spec.get("context") or {}),
        )
    except BaseException as exc:
        sys.stdout.flush()
        sys.stderr.flush()
        payload = {
            "ok": False,
            "error": _describe_exception(exc),
            "traceback": _trimmed_traceback(exc, package_root),
        }
        result_path.write_text(json.dumps(payload), encoding="utf-8")
        return 1

    sys.stdout.flush()
    sys.stderr.flush()
    has_output = result is not None
    serialized_output = None
    output_is_json = False
    if has_output:
        try:
            json.dumps(result)
            serialized_output = result
            output_is_json = True
        except (TypeError, ValueError):
            serialized_output = str(result)
            output_is_json = False

    payload = {
        "ok": True,
        "has_output": has_output,
        "output": serialized_output,
        "output_is_json": output_is_json,
    }
    result_path.write_text(json.dumps(payload), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
