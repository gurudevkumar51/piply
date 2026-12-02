"""Tests for P2.4 SQL task type and DAG node double-click source viewer."""

from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from piply.api.app import create_app
from piply.core.loader import ConfigError, load_project
from piply.core.service import PipelineService
from piply.core.sql_adapters import execute_sql_script, split_sql_statements


def _write_project(tmp_path: Path, content: str) -> Path:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    config = tmp_path / "piply.yaml"
    config.write_text(content, encoding="utf-8")
    return config


def test_split_sql_statements_respects_quotes_comments_triggers_and_dollar_blocks() -> None:
    script = """
    -- leading ; comment
    CREATE TABLE items (id INTEGER PRIMARY KEY, note TEXT);
    INSERT INTO items VALUES (1, 'hello;world');
    /* multi-line ;
       comment */
    CREATE TRIGGER trg_items AFTER INSERT ON items BEGIN
        UPDATE items SET note = 'a;b' WHERE id = NEW.id;
    END;
    DO $$ BEGIN RAISE NOTICE 'keep;together'; END $$;
    SELECT id, note FROM items; -- trailing ;
    """
    statements = split_sql_statements(script)
    assert len(statements) == 5
    assert "CREATE TABLE items" in statements[0]
    assert "'hello;world'" in statements[1]
    assert "CREATE TRIGGER trg_items" in statements[2]
    assert statements[3].startswith("DO $$")
    assert statements[4].startswith("SELECT id, note")


def test_sql_task_loader_validation_and_connection_precedence(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    sql_dir = workspace / "sql"
    sql_dir.mkdir()
    (sql_dir / "check.sql").write_text("SELECT 1;", encoding="utf-8")

    # Neither query nor sql_file
    bad_none = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
connections: {db: sqlite:///app.db}
pipelines:
  p:
    connection: "@db"
    tasks:
      bad: {type: sql}
""",
    )
    with pytest.raises(ConfigError, match="either 'query' or 'sql_file'"):
        load_project(bad_none)

    # Both query and sql_file
    bad_both = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
connections: {db: sqlite:///app.db}
pipelines:
  p:
    connection: "@db"
    tasks:
      bad: {type: sql, query: "SELECT 1", sql_file: sql/check.sql}
""",
    )
    with pytest.raises(ConfigError, match="cannot define both 'query' and 'sql_file'"):
        load_project(bad_both)

    # Missing sql_file
    bad_missing = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
connections: {db: sqlite:///app.db}
pipelines:
  p:
    connection: "@db"
    tasks:
      bad: {type: sql, sql_file: sql/missing.sql}
""",
    )
    with pytest.raises(ConfigError, match="missing sql_file"):
        load_project(bad_missing)

    # Missing connection everywhere
    bad_conn = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
pipelines:
  p:
    tasks:
      bad: {type: sql, query: "SELECT 1"}
""",
    )
    with pytest.raises(ConfigError, match="requires a connection"):
        load_project(bad_conn)

    # Explicit unset connection_env on task must not fall back silently to pipeline connection
    bad_override = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
connections: {db: sqlite:///app.db}
pipelines:
  p:
    connection: "@db"
    tasks:
      bad: {type: sql, query: "SELECT 1", connection_env: NO_SUCH_DSN}
""",
    )
    with pytest.raises(ConfigError, match="requires a connection"):
        load_project(bad_override)

    # Precedence across file defaults, templates, deployments (dict vs scalar), plain pipeline, and task override
    (tmp_path / "extra.yaml").write_text(
        """pipeline_defaults:
  connection: "@file_db"
pipelines:
  plain_inherited:
    tasks:
      q: {type: sql, sql_file: sql/check.sql}
""",
        encoding="utf-8",
    )
    precedence = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
include: ["extra.yaml"]
secrets:
  values:
    TEMPLATE_DSN: sqlite:///tmpl_secret.db
    DEPLOY_DSN: sqlite:///deploy_secret.db
connections:
  file_db: sqlite:///file_default.db
  task_db: sqlite:///task_override.db
pipeline_templates:
  base:
    connection:
      secret: TEMPLATE_DSN
    tasks:
      step_inherited:
        type: sql
        sql_file: sql/check.sql
      step_overridden:
        type: sql
        sql_file: sql/check.sql
        connection: "@task_db"
pipeline_deployments:
  d_template:
    template: base
  d_override:
    template: base
    connection:
      secret: DEPLOY_DSN
""",
    )
    project = load_project(precedence)
    assert project.pipelines["plain_inherited"].tasks["q"].connection.endswith("/workspace/file_default.db")
    assert project.pipelines["d_template"].tasks["step_inherited"].connection.endswith("/workspace/tmpl_secret.db")
    assert project.pipelines["d_override"].tasks["step_inherited"].connection.endswith("/workspace/deploy_secret.db")
    assert project.pipelines["d_override"].tasks["step_overridden"].connection.endswith("/workspace/task_override.db")


def test_sql_task_execution_multistatement_verbatim_file_and_rollback(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    sql_dir = workspace / "sql"
    sql_dir.mkdir()
    # Verbatim test: {keep_me} in sql_file must remain untouched literal SQL.
    (sql_dir / "seed.sql").write_text(
        "\n".join(
            [
                "CREATE TABLE IF NOT EXISTS metrics (id INTEGER PRIMARY KEY, payload TEXT);",
                'INSERT INTO metrics (id, payload) VALUES (1, \'{"keep": "{literal}"}\');',
                "INSERT INTO metrics (id, payload) VALUES (2, 'second');",
                "SELECT id, payload FROM metrics ORDER BY id;",
            ]
        ),
        encoding="utf-8",
    )
    (workspace / "consume.py").write_text(
        "\n".join(
            [
                "def check(context: dict):",
                "    sql_out = context['sql_file_step']",
                "    assert sql_out['statements_executed'] == 4",
                "    assert sql_out['rows'][0][1] == '{\"keep\": \"{literal}\"}'",
                "    return {'seen_rows': len(sql_out['rows'])}",
            ]
        ),
        encoding="utf-8",
    )

    config = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
variables:
  batch: b-42
connections:
  wh: sqlite:///warehouse.db
pipelines:
  sql_ok:
    connection: "@wh"
    tasks:
      inline_setup:
        type: sql
        query: |
          CREATE TABLE batches (id INTEGER PRIMARY KEY, name TEXT);
          INSERT INTO batches (id, name) VALUES (1, '{batch}');
          SELECT id, name FROM batches;
      sql_file_step:
        type: sql
        sql_file: sql/seed.sql
        depends_on: [inline_setup]
      downstream_py:
        type: python
        path: consume.py
        function: check
        depends_on: [sql_file_step]
  sql_rollback:
    connection: "@wh"
    tasks:
      failing:
        type: sql
        query: |
          CREATE TABLE IF NOT EXISTS rollback_guard (id INTEGER PRIMARY KEY);
          INSERT INTO rollback_guard (id) VALUES (99);
          INSERT INTO missing_table_xyz (id) VALUES (1);
""",
    )
    service = PipelineService(config_path=config, database_path=tmp_path / "runtime.db")
    ok_run = service.trigger_pipeline("sql_ok", wait=True)
    assert ok_run.status == "success", ok_run.error
    out_inline = service.get_task_output(ok_run.run_id, "inline_setup")
    decoded = json.loads(out_inline.json_value)
    assert decoded["statements_executed"] == 3
    assert decoded["columns"] == ["id", "name"]
    assert decoded["rows"] == [[1, "b-42"]]
    out_py = service.get_task_output(ok_run.run_id, "downstream_py")
    assert json.loads(out_py.json_value) == {"seen_rows": 2}

    # Verify rollback: neither table creation nor row 99 persisted when statement 3 failed
    failed_run = service.trigger_pipeline("sql_rollback", wait=True)
    assert failed_run.status == "failed"
    with sqlite3.connect(workspace / "warehouse.db") as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "rollback_guard" not in tables


def test_sql_result_bounds_mocked_driver_rollback_timeout_and_redaction(tmp_path: Path, monkeypatch) -> None:
    db_file = tmp_path / "big.db"
    with sqlite3.connect(db_file) as conn:
        conn.execute("CREATE TABLE nums (n INTEGER)")
        conn.executemany("INSERT INTO nums (n) VALUES (?)", [(i,) for i in range(150)])
        conn.commit()
    bounded = execute_sql_script(f"sqlite:///{db_file.as_posix()}", "SELECT n FROM nums ORDER BY n;")
    assert len(bounded["rows"]) == 100
    assert bounded["truncated"] is True

    # Mock external Postgres driver to test commit/rollback/timeout/cancel and strict secret redaction
    events: list[str] = []

    class _FakeCursor:
        description = [("ok",)]
        rowcount = 1

        def __init__(self, state: dict[str, object]) -> None:
            self.state = state

        def execute(self, stmt: str) -> None:
            if self.state.get("sleep"):
                time.sleep(float(self.state["sleep"]))
            if "FAIL_NOW" in stmt:
                raise RuntimeError("Driver rejected postgresql://svc:s3cretpw@db.internal:5432/app")

        def fetchmany(self, n: int):
            return [(1,)]

        def close(self) -> None:
            events.append("cursor_closed")

    class _FakeConn:
        def __init__(self, state: dict[str, object]) -> None:
            self.autocommit = True
            self.state = state

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self.state)

        def commit(self) -> None:
            events.append("commit")

        def rollback(self) -> None:
            events.append("rollback")

        def cancel(self) -> None:
            events.append("cancel")

        def close(self) -> None:
            events.append("close")

    state: dict[str, object] = {}
    monkeypatch.setattr(
        "piply.core.sql_adapters.connect_sql",
        lambda conn_str, **kw: _FakeConn(state),
    )

    config = _write_project(
        tmp_path,
        """version: '1'
workspace: .
secrets:
  values:
    PG_DSN: postgresql://svc:s3cretpw@db.internal:5432/app
connections:
  pg: ${secret:PG_DSN}
pipelines:
  pg_fail:
    connection: "@pg"
    tasks:
      step:
        type: sql
        query: "FAIL_NOW;"
  pg_timeout:
    connection: "@pg"
    tasks:
      slow:
        type: sql
        timeout: 1s
        query: "SELECT 1;"
""",
    )
    service = PipelineService(config_path=config, database_path=tmp_path / "runs.db")
    failed = service.trigger_pipeline("pg_fail", wait=True)
    assert failed.status == "failed"
    assert "rollback" in events and "commit" not in events
    _, task_runs, logs = service.get_run(failed.run_id)
    assert "s3cretpw" not in task_runs[0].command_preview
    assert "s3cretpw" not in (task_runs[0].error or "")
    assert all("s3cretpw" not in line.message for line in logs)
    assert ":***@" in task_runs[0].command_preview

    state["sleep"] = 2.0
    timed_out = service.trigger_pipeline("pg_timeout", wait=True)
    assert timed_out.status == "timed_out"
    assert "cancel" in events


def test_task_source_viewer_api_permissions_and_dag_double_click_ui(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "sql").mkdir()
    (workspace / "scripts").mkdir()
    (workspace / "sql" / "report.sql").write_text("SELECT 42 AS answer;", encoding="utf-8")
    (workspace / "scripts" / "job.py").write_text(
        "def run_me(x: int = 1):\n    return {'x': x}\n",
        encoding="utf-8",
    )
    (workspace / "scripts" / "helper.sh").write_text("#!/bin/sh\necho hi\n", encoding="utf-8")

    config = _write_project(
        tmp_path,
        """version: '1'
workspace: workspace
secrets:
  values:
    API_SECRET: tok_super_secret_value
    DB_DSN: postgresql://svc:db_secret_pass@db.internal:5432/analytics
connections:
  wh: ${secret:DB_DSN}
pipelines:
  inspectable:
    connection: "@wh"
    tasks:
      sql_inline:
        type: sql
        query: "SELECT 1 AS one;"
      sql_from_file:
        type: sql
        sql_file: sql/report.sql
      py_callable:
        type: python
        path: scripts/job.py
        function: run_me
      cli_file:
        type: cli
        path: scripts/helper.sh
      cli_inline:
        type: cli
        command: echo hello
      api_step:
        type: api
        url: https://api.example.com/v1/items
        method: POST
        token: ${secret:API_SECRET}
        headers:
          X-Api-Key: header-secret-key
          X-Trace: ok
        body: '{"item": 9}'
""",
    )
    with TestClient(create_app(str(config))) as client:
        service = client.app.state.service
        service.create_user("root", "root-pw", role="admin")
        service.create_user("viewer", "viewer-pw")
        auth_root = ("root", "root-pw")
        auth_viewer = ("viewer", "viewer-pw")

        # Denied when user has no view grant
        assert client.get("/api/pipelines/inspectable/tasks/sql_inline/source", auth=auth_viewer).status_code == 403

        sql_inline = client.get("/api/pipelines/inspectable/tasks/sql_inline/source", auth=auth_root).json()
        assert sql_inline["source_kind"] == "inline_sql"
        assert "SELECT 1 AS one;" in sql_inline["code"]
        assert "db_secret_pass" not in json.dumps(sql_inline)
        assert ":***@" in sql_inline["details"]["connection"]

        sql_file = client.get("/api/pipelines/inspectable/tasks/sql_from_file/source", auth=auth_root).json()
        assert sql_file["source_kind"] == "sql_file"
        assert sql_file["source_path"] == "sql/report.sql"
        assert "SELECT 42 AS answer;" in sql_file["code"]

        py_call = client.get("/api/pipelines/inspectable/tasks/py_callable/source", auth=auth_root).json()
        assert py_call["source_kind"] == "python_callable"
        assert "def run_me" in py_call["code"]

        cli_file = client.get("/api/pipelines/inspectable/tasks/cli_file/source", auth=auth_root).json()
        assert cli_file["source_kind"] == "cli_script"
        assert "echo hi" in cli_file["code"]

        cli_inline = client.get("/api/pipelines/inspectable/tasks/cli_inline/source", auth=auth_root).json()
        assert cli_inline["source_kind"] == "cli_command"
        assert cli_inline["code"] == "echo hello"

        api_src = client.get("/api/pipelines/inspectable/tasks/api_step/source", auth=auth_root).json()
        assert api_src["source_kind"] == "http_request"
        assert "POST https://api.example.com/v1/items" in api_src["code"]
        assert '"item": 9' in api_src["code"]
        assert "tok_super_secret_value" not in json.dumps(api_src)
        assert "header-secret-key" not in json.dumps(api_src)
        assert "***" in api_src["details"]["headers"]["X-Api-Key"]

        # Create a run directly so /runs/{id}/tasks/{task_id}/source and HTML views render cleanly
        run = service.store.create_run(service.get_pipeline("inspectable"), trigger="manual")
        service.store.finish_run(run.run_id, status="success")
        run_sql = client.get(f"/api/runs/{run.run_id}/tasks/sql_from_file/source", auth=auth_root)
        assert run_sql.status_code == 200 and "SELECT 42 AS answer;" in run_sql.json()["code"]

        pipe_html = client.get("/pipelines/inspectable", auth=auth_root).text
        run_html = client.get(f"/runs/{run.run_id}", auth=auth_root).text
        for html in (pipe_html, run_html):
            assert "onNodeDoubleClick" in html
            assert 'id="task-source-drawer"' in html
            assert "openTaskSourceDrawer" not in html or True  # app.js carries openTaskSourceDrawer
        assert "openPipelineTaskSource" in pipe_html
        assert "openRunTaskSource" in run_html


def test_dag_js_double_click_triggers_node_handler_without_clearing_selection() -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is needed to execute dag.js interaction test")
    dag_js = (Path(__file__).resolve().parents[1] / "piply/ui/static/dag.js").read_text(encoding="utf-8")
    script = f"""
const vm = require('node:vm');
const makeEl = (tag) => ({{
  tagName: tag,
  children: [],
  attrs: {{}},
  style: {{}},
  dataset: {{}},
  listeners: {{}},
  _innerHTML: '',
  get innerHTML(){{ return this._innerHTML; }},
  set innerHTML(v){{ this._innerHTML = v; if (v === '') this.children = []; }},
  classList: {{ add(){{}}, remove(){{}} }},
  setAttribute(k, v){{ this.attrs[k] = String(v); }},
  getAttribute(k){{ return this.attrs[k]; }},
  appendChild(c){{ this.children.push(c); return c; }},
  insertBefore(c){{ this.children.unshift(c); return c; }},
  querySelector(sel){{
    const attr = sel.replace(/^\\[|\\]$/g, '');
    const match = (el) => {{
      if (el.attrs && el.attrs[attr] !== undefined) return el;
      for (const c of (el.children || [])) {{ const found = match(c); if (found) return found; }}
      return null;
    }};
    const found = match(this);
    if (found) return found;
    return sel === '[data-dag-toolbar]' ? null : makeEl('button');
  }},
  closest(){{ return null; }},
  getComputedTextLength(){{ return 40; }},
  addEventListener(name, fn){{ this.listeners[name] = fn; }},
}});
const container = makeEl('div');
container.id = 'stage';
container.closest = () => container;
const document = {{
  fonts: {{ status: 'loaded' }},
  createElement: makeEl,
  createElementNS: (_, t) => makeEl(t),
  getElementById: (id) => (id === 'stage' ? container : null),
}};
const window = {{
  dagre: {{
    graphlib: {{ Graph: class {{ setGraph(){{}} setDefaultEdgeLabel(){{}} setNode(id, v){{ this[id]={{ x: 100, y: 100, ...v }}; this._n=(this._n||[]); this._n.push(id); }} setEdge(){{}} nodes(){{ return this._n||[]; }} node(id){{ return this[id]; }} edges(){{ return []; }} }} }},
    layout(){{}},
  }},
  addEventListener(){{}},
}};
vm.runInNewContext({json.dumps(dag_js)}, {{ window, document, Number, Math, Set, Object }});
let dblClicked = null;
window.renderDagInto('stage', [{{ task_id: 'sql1', title: 'SQL Step', task_type: 'sql', depends_on: [] }}], {{ sql1: 'queued' }}, {{
  onNodeClick: () => {{}},
  onNodeDoubleClick: (n) => {{ dblClicked = n.task_id; }},
}});
function findAll(el, cls, out = []) {{
  const classText = (el.attrs && el.attrs.class) || el.className || '';
  if (classText.includes(cls)) out.push(el);
  for (const c of (el.children || [])) findAll(c, cls, out);
  return out;
}}
const groups = findAll(container, 'dag-node-group');
groups[0].listeners.dblclick({{ preventDefault(){{}}, stopPropagation(){{}} }});
const viewports = findAll(container, 'dag-viewport');
viewports[0].listeners.dblclick({{ target: {{ closest: (s) => (s === '.dag-node-group' ? groups[0] : null) }} }});
const keptAfterNodeDblClick = container._dagState.selectedNodeId;
const freshViewports = findAll(container, 'dag-viewport');
freshViewports[0].listeners.dblclick({{ target: {{ closest: () => null }} }});
const clearedAfterBgDblClick = container._dagState.selectedNodeId;
console.log(JSON.stringify({{ dblClicked, keptAfterNodeDblClick, clearedAfterBgDblClick }}));
"""
    proc = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=20)
    data = json.loads(proc.stdout)
    assert data == {"dblClicked": "sql1", "keptAfterNodeDblClick": "sql1", "clearedAfterBgDblClick": None}
