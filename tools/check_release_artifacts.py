"""Verify release archives against current source and reject accidental data."""

from __future__ import annotations

import argparse
import configparser
import hashlib
import json
import tarfile
import zipfile
from email.parser import BytesParser
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10
    import tomli as tomllib


def _project_version(root: Path) -> str:
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    return str(data["project"]["version"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    version = _project_version(root)
    dist_info_dir = f"mr_piply-{version}.dist-info"
    wheels = list(args.directory.glob(f"mr_piply-{version}-*.whl"))
    sources = list(args.directory.glob(f"mr_piply-{version}.tar.gz"))
    assert len(wheels) == len(sources) == 1, "Expected exactly one wheel and source archive."
    expected = [
        path
        for path in (root / "piply").rglob("*")
        if path.is_file() and "__pycache__" not in path.parts and path.suffix not in {".pyc", ".pyo"}
    ]
    with zipfile.ZipFile(wheels[0]) as wheel:
        names = wheel.namelist()
        assert all(name.startswith(("piply/", f"{dist_info_dir}/")) for name in names), names
        for path in expected:
            name = path.relative_to(root).as_posix()
            assert wheel.read(name) == path.read_bytes(), f"Missing/stale wheel file: {name}"
        metadata = BytesParser().parsebytes(wheel.read(f"{dist_info_dir}/METADATA"))
        assert metadata["Name"] == "mr-piply" and metadata["Version"] == version
        assert metadata["Requires-Python"] == ">=3.10"
        runtime = [value for value in metadata.get_all("Requires-Dist") if ";" not in value]
        assert len(runtime) == 8, runtime
        assert any(
            value.startswith("tzdata>=2024.1;") and 'sys_platform == "win32"' in value
            for value in metadata.get_all("Requires-Dist")
        ), "Windows timezone data must be installed with the wheel."
        entry_points = configparser.ConfigParser()
        entry_points.read_string(wheel.read(f"{dist_info_dir}/entry_points.txt").decode())
        assert entry_points["console_scripts"]["piply"] == "piply.cli.main:app"
    with tarfile.open(sources[0], "r:gz") as source:
        names = source.getnames()
        forbidden = {".env", ".git", ".piply", "__pycache__", ".pytest_cache"}
        for name in names:
            parts = Path(name).parts
            assert not forbidden.intersection(parts), f"Private/generated path in source archive: {name}"
            assert Path(name).suffix not in {".db", ".sqlite", ".sqlite3", ".pyc", ".pyo"}, name
        docs = list((root / "docs").rglob("*.md")) + list(root.glob("*.md"))
        workflows = list((root / ".gitea" / "workflows").glob("*.yml"))
        checks = expected + docs + workflows + list((root / "tools").glob("*.py")) + list((root / "tests").glob("*.py"))
        for path in checks:
            name = f"mr_piply-{version}/" + path.relative_to(root).as_posix()
            with source.extractfile(name) as file:
                assert file.read() == path.read_bytes(), f"Missing/stale source file: {name}"
    print(
        json.dumps(
            {
                "result": "passed",
                "wheel_files": len(expected),
                "documentation_files": len(docs),
                "workflow_files": len(workflows),
                "artifacts": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in wheels + sources},
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
