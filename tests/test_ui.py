"""Smoke tests for the server-rendered UI pages and their new payloads."""

from __future__ import annotations

import re
import time
from pathlib import Path

from fastapi.testclient import TestClient

from piply.api.app import create_app
from piply.core.service import PipelineService

DEPLOYMENT_CONFIG = "\n".join(
    [
        'version: "1"',
        "title: UI Test",
        "workspace: workspace",
        "pipeline_templates:",
        "  tenant_ingest:",
        "    description: Shared ingest template deployed per tenant.",
        "    env:",
        "      STAGE: production",
        "    triggers_on_success:",
        "      - tenant_report",
        "    tasks:",
        "      ingest:",
        "        type: cli",
        "        priority: high",
        "        timeout: 5m",
        "        command: python -c \"print('ingest {tenant}')\"",
        "pipeline_deployments:",
        "  acme_ingest:",
        "    template: tenant_ingest",
        "    tenant: acme",
        "  globex_ingest:",
        "    template: tenant_ingest",
        "    tenant: globex",
        "pipelines:",
        "  tenant_report:",
        "    tasks:",
        "      report:",
        "        type: cli",
        "        command: python -c \"print('report')\"",
    ]
)


def _project(tmp_path: Path, config_text: str = DEPLOYMENT_CONFIG) -> Path:
    """Write a workspace and config for the UI tests."""
    (tmp_path / "workspace").mkdir(exist_ok=True)
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(config_text, encoding="utf-8")
    return config_path


def test_every_ui_page_renders(tmp_path: Path) -> None:
    """Each navigable page returns HTML without a template error."""
    config_path = _project(tmp_path)
    service = PipelineService(config_path=config_path)
    run = service.trigger_pipeline("acme_ingest", wait=True)

    with TestClient(create_app(str(config_path))) as client:
        pages = [
            "/",
            "/pipelines",
            "/pipelines/acme_ingest",
            "/runs",
            f"/runs/{run.run_id}",
            "/execution-matrix",
            "/logs",
            "/diagnostics",
            "/settings",
        ]
        for page in pages:
            response = client.get(page)
            assert response.status_code == 200, f"{page} returned {response.status_code}"
            assert "text/html" in response.headers["content-type"], page


def test_pipelines_page_groups_deployments_of_one_template(tmp_path: Path, monkeypatch) -> None:
    """Deployments of a shared template are grouped rather than listed alphabetically."""
    config_path = _project(tmp_path)
    # A configured database, as any install has after first-run setup; without
    # one an empty install is redirected to the setup page instead.
    monkeypatch.setenv("PIPLY_DATABASE", str(tmp_path / "piply.db"))
    PipelineService(config_path=config_path)

    with TestClient(create_app(str(config_path))) as client:
        body = client.get("/pipelines").text

    assert "Template: tenant_ingest" in body
    assert '"group_id": "template:tenant_ingest"' in body
    # Sorting and filtering controls the requirement asked for.
    assert 'data-sort="next"' in body
    assert 'data-filter="running"' in body


def test_run_detail_exposes_downstream_pipeline_status(tmp_path: Path) -> None:
    """A run shows the downstream pipeline it triggered, with a link to that run."""
    config_path = _project(tmp_path)
    service = PipelineService(config_path=config_path)
    parent = service.trigger_pipeline("acme_ingest", wait=True)

    for _ in range(60):
        if service.list_runs(pipeline_id="tenant_report"):
            break
        time.sleep(0.2)

    with TestClient(create_app(str(config_path))) as client:
        payload = client.get(f"/api/runs/{parent.run_id}").json()
        page = client.get(f"/runs/{parent.run_id}").text

    downstream = payload["downstream"]
    assert len(downstream) == 1
    assert downstream[0]["pipeline_id"] == "tenant_report"
    assert downstream[0]["run_id"] is not None
    assert "Downstream pipelines" in page

    with TestClient(create_app(str(config_path))) as client:
        child = client.get(f"/api/runs/{downstream[0]['run_id']}").json()
    assert child["upstream"]["run_id"] == parent.run_id


def test_deployment_inherits_template_settings_and_variables(tmp_path: Path) -> None:
    """A deployment picks up the template's env, tasks, policies, and its own tenant."""
    config_path = _project(tmp_path)
    service = PipelineService(config_path=config_path)

    acme = service.get_pipeline("acme_ingest")
    globex = service.get_pipeline("globex_ingest")

    assert acme.template_id == "tenant_ingest"
    assert acme.deployment_id == "acme_ingest"
    assert acme.variables["tenant"] == "acme"
    assert globex.variables["tenant"] == "globex"
    assert acme.tasks["ingest"].env["STAGE"] == "production"
    assert acme.tasks["ingest"].priority == 1
    assert acme.tasks["ingest"].timeout_seconds == 300
    assert acme.triggers_on_success == ("tenant_report",)

    # The tenant variable is interpolated into each deployment's command.
    assert "ingest acme" in acme.tasks["ingest"].command_preview
    assert "ingest globex" in globex.tasks["ingest"].command_preview


def test_preview_endpoint_backs_the_execution_preview_ui(tmp_path: Path) -> None:
    """The preview drawer's endpoint returns stages, variables, and commands."""
    config_path = _project(tmp_path)
    PipelineService(config_path=config_path)

    with TestClient(create_app(str(config_path))) as client:
        response = client.post("/api/pipelines/acme_ingest/preview", json={})

    payload = response.json()
    assert response.status_code == 200
    assert payload["deployment_id"] == "acme_ingest"
    assert payload["variables"]["tenant"] == "acme"
    assert payload["stages"] == [["ingest"]]
    assert payload["tasks"][0]["priority"] == 1
    assert "ingest acme" in payload["tasks"][0]["command"]


RUN_HISTORY_CONFIG = "\n".join(
    [
        'version: "1"',
        "title: Run History Test",
        "workspace: workspace",
        "pipelines:",
        "  ok_flow:",
        "    tasks:",
        "      main: {type: cli, command: python -c \"print('ok')\"}",
        "  failing_flow:",
        "    tasks:",
        '      main: {type: cli, command: python -c "import sys; sys.exit(3)"}',
        "  never_run:",
        "    tasks:",
        "      main: {type: cli, command: echo hi}",
    ]
)


def test_recent_runs_are_capped_and_newest_first(tmp_path: Path) -> None:
    """Each pipeline carries its last N runs, newest first, in one query."""
    config_path = _project(tmp_path, RUN_HISTORY_CONFIG)
    service = PipelineService(config_path=config_path)

    created = [service.trigger_pipeline("ok_flow", wait=True).run_id for _ in range(7)]
    service.trigger_pipeline("failing_flow", wait=True)

    summaries = {item.pipeline_id: item for item in service.list_pipelines()}

    # Capped at the configured history count, newest first.
    history = summaries["ok_flow"].recent_runs
    assert len(history) == service.settings.pipeline_run_history_count == 5
    assert [run.run_id for run in history] == list(reversed(created))[:5]

    # The newest of those is also the summary's last_run, from the same query.
    assert summaries["ok_flow"].last_run is not None
    assert summaries["ok_flow"].last_run.run_id == history[0].run_id

    # Status travels with each dot, so colour comes from real data.
    assert {run.status for run in history} == {"success"}
    assert summaries["failing_flow"].recent_runs[0].status == "failed"

    # A pipeline that has never run gets an empty history rather than an error.
    assert summaries["never_run"].recent_runs == ()
    assert summaries["never_run"].last_run is None


def test_run_history_does_not_add_queries_per_pipeline(tmp_path: Path) -> None:
    """The listing query count stays constant as pipelines are added.

    The dots come from the same windowed query that supplies the latest run, so
    showing five runs each must not reintroduce an N+1.
    """
    import threading
    from contextlib import contextmanager

    import piply.core.store as store_mod

    def count_queries(pipeline_count: int) -> int:
        body = ['version: "1"', "title: Scaling Test", "workspace: workspace", "pipelines:"]
        for index in range(pipeline_count):
            body += [f"  flow_{index}:", "    tasks:", "      main: {type: cli, command: echo hi}"]
        project = tmp_path / f"p{pipeline_count}"
        project.mkdir()
        (project / "workspace").mkdir()
        config_path = project / "piply.yaml"
        config_path.write_text("\n".join(body), encoding="utf-8")

        service = PipelineService(config_path=config_path)
        for index in range(pipeline_count):
            service.trigger_pipeline(f"flow_{index}", wait=True)

        statements: list[str] = []
        original = store_mod.RunStore._connect
        # `_connect` is patched on the class, so every RunStore in the process is
        # counted — including a scheduler thread left running by another test.
        # Only this thread's queries are the ones under measurement.
        counting_thread = threading.get_ident()

        @contextmanager
        def counting(self):
            with original(self) as connection:
                real = connection.execute

                def wrapped(sql, parameters=()):
                    if threading.get_ident() == counting_thread:
                        statements.append(sql)
                    return real(sql, parameters)

                connection.execute = wrapped  # type: ignore[method-assign]
                yield connection

        store_mod.RunStore._connect = counting
        try:
            summaries = service.list_pipelines()
        finally:
            store_mod.RunStore._connect = original

        assert len(summaries) == pipeline_count
        assert all(item.recent_runs for item in summaries)
        return len(statements)

    small = count_queries(2)
    large = count_queries(10)

    # Five times the pipelines, the same number of queries.
    assert small == large, f"{small} queries for 2 pipelines, {large} for 10"


def test_pipelines_page_renders_clickable_run_dots(tmp_path: Path) -> None:
    """Every dot is a link to its own run page."""
    config_path = _project(tmp_path, RUN_HISTORY_CONFIG)
    service = PipelineService(config_path=config_path)
    passing = [service.trigger_pipeline("ok_flow", wait=True).run_id for _ in range(2)]
    failing = service.trigger_pipeline("failing_flow", wait=True).run_id

    with TestClient(create_app(str(config_path))) as client:
        body = client.get("/pipelines").text
        payload = client.get("/api/pipelines").json()

    # The template ships the run history and the renderer that draws it.
    assert "renderRunHistory" in body
    assert 'class="run-dot' in body
    assert "/runs/${escapeHtml(run.run_id)}" in body
    for run_id in [*passing, failing]:
        assert run_id in body, f"{run_id} missing from the page payload"

    # The API exposes the same history, with the status each dot is coloured by.
    by_id = {item["pipeline_id"]: item for item in payload}
    assert [item["id"] for item in by_id["ok_flow"]["recent_runs"]] == list(reversed(passing))
    assert by_id["failing_flow"]["recent_runs"][0]["status"] == "failed"
    assert by_id["never_run"]["recent_runs"] == []


def _css_rule(selector: str) -> str:
    """The declarations of the first `selector { ... }` block in the stylesheet."""
    css = (Path(__file__).resolve().parents[1] / "piply/ui/static/styles.css").read_text(encoding="utf-8")
    match = re.search(r"(?<![\w.-])" + re.escape(selector) + r"\s*\{([^}]*)\}", css)
    assert match, f"{selector} not found in styles.css"
    return match.group(1)


def test_the_run_dot_tooltip_is_not_clipped_by_its_own_table() -> None:
    """The tooltip must escape the table and point away from the label it explains.

    Two separate things once broke it, and both are invisible in the markup. The
    table clipped its children, so the tooltip was cut off on the first and last
    rows — the two most likely to be hovered. And it was anchored above the dot,
    which is exactly where that row's own "LAST 5 RUNS" label sits.
    """
    table = _css_rule(".pipeline-table")
    tip = _css_rule(".run-dot-tip")

    # `overflow: hidden` on the container clips the tooltip regardless of z-index.
    assert "overflow" not in table, f"overflow on .pipeline-table clips the tooltip: {table!r}"
    # The end rows carry the radius instead, or the hover tint bleeds past the corners.
    assert "border-top-left-radius" in _css_rule(".pipeline-row:first-child")
    assert "border-bottom-left-radius" in _css_rule(".pipeline-row:last-child")

    # Anchored below the dot, not above it.
    assert "top:" in tip and "bottom:" not in tip, f"tooltip should hang below the dot: {tip!r}"
    # It overhangs the next row, so it must render over it and stay click-through.
    assert "pointer-events: none" in tip
    assert "z-index" in tip


def test_pipeline_groups_are_collapsible(tmp_path: Path, monkeypatch) -> None:
    """Template groups can be collapsed, and the choice survives a re-render.

    With one template deployed per tenant a group holds a row per tenant, so the
    page becomes a wall of near-identical entries. The page ships the pieces that
    make collapsing work: a per-group toggle, bulk controls, persisted state, and
    a summary that stays readable once the rows are hidden.
    """
    config_path = _project(tmp_path)
    monkeypatch.setenv("PIPLY_DATABASE", str(tmp_path / "piply.db"))
    PipelineService(config_path=config_path)

    with TestClient(create_app(str(config_path))) as client:
        body = client.get("/pipelines").text

    # Each group renders a real button, so it is keyboard reachable.
    assert "togglePipelineGroup(" in body
    assert 'class="collapse-toggle"' in body
    assert 'data-group-id="' in body
    assert "collapsible-body" in body

    # Bulk controls, and the storage key that makes the choice persist.
    assert "setAllPipelineGroups(true)" in body
    assert "setAllPipelineGroups(false)" in body
    assert "piply.collapsedPipelineGroups" in body

    # A collapsed group still reports what is inside it.
    assert "groupSummary(" in body
    assert "group-stat" in body

    # Searching must force groups open, or a match hides behind a collapsed header.
    assert "!needle && collapsedPipelineGroups.has(groupId)" in body


def test_dag_labels_are_measured_and_shortened(tmp_path: Path) -> None:
    """Long entity task names must not spill outside their node box.

    SVG text neither wraps nor clips, so `payer_claim_status_dashboard / Extract`
    used to paint straight across the node border and over the edges. The fix has
    three parts and all three matter, so all three are pinned here.
    """
    config_path = _project(tmp_path)
    PipelineService(config_path=config_path)

    with TestClient(create_app(str(config_path))) as client:
        script = client.get("/static/dag.js").text

    # 1. Labels are measured and shortened to the node's width.
    assert "function shortenLabel" in script
    assert "getComputedTextLength" in script

    # 2. Measuring before the web font loads produces labels that fit the
    #    fallback metrics and overflow once IBM Plex Mono arrives.
    assert "document.fonts.ready.then(fitAll)" in script

    # 3. Identifiers differ at both ends, so the middle is dropped and the full
    #    value stays reachable on hover.
    assert '"middle"' in script
    assert 'createElementNS("http://www.w3.org/2000/svg", "title")' in script

    # An entity task's id restates its title, so it is dropped rather than
    # shown twice in shortened form.
    assert "titleRestatesId" in script


def test_runs_page_offers_logs_from_the_status_and_a_rerun_action(tmp_path: Path) -> None:
    """Answering "why did that fail?" should not cost you the list you were on.

    The status opens the run's logs in place, and a finished run can be started
    again without first navigating into it.
    """
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Runs Page",
                "workspace: .",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      t: {type: cli, command: echo hi}",
            ]
        ),
        encoding="utf-8",
    )

    # No explicit database: the shared fixture points both this service and the
    # app at the same one, so the run is visible to the page.
    service = PipelineService(config_path=config_path)
    run = service.trigger_pipeline("flow", wait=True)

    with TestClient(create_app(str(config_path))) as client:
        page = client.get("/runs")
        assert page.status_code == 200
        # The status is a control, not just a label.
        assert f"openRunLogs('{run.run_id}'" in page.text
        # A finished run can be started again from the list.
        assert f"rerunRun('{run.run_id}'" in page.text
        assert 'id="run-logs-drawer"' in page.text

        # The endpoints those controls call actually work.
        logs = client.get(f"/api/runs/{run.run_id}/logs")
        assert logs.status_code == 200

        again = client.post(f"/api/runs/{run.run_id}/retry", json={"mode": "startover"})
        assert again.status_code == 200
        assert again.json()["id"] != run.run_id


def test_the_task_focus_panel_can_be_closed(tmp_path: Path) -> None:
    """Opening the panel from a node click needs a way back to a full-width graph."""
    config_path = tmp_path / "piply.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1"',
                "title: Focus",
                "workspace: .",
                "pipelines:",
                "  flow:",
                "    tasks:",
                "      extract: {type: cli, command: echo hi}",
                "      load: {type: cli, command: echo bye, depends_on: [extract]}",
            ]
        ),
        encoding="utf-8",
    )

    service = PipelineService(config_path=config_path)
    run = service.trigger_pipeline("flow", wait=True)

    with TestClient(create_app(str(config_path))) as client:
        run_page = client.get(f"/runs/{run.run_id}").text
        pipeline_page = client.get("/pipelines/flow").text

    for page, closer in ((run_page, "closeTaskFocus"), (pipeline_page, "closePipelineFocus")):
        # A visible control on the panel itself, not only in the toolbar.
        assert f'onclick="{closer}()"' in page
        assert f"function {closer}()" in page
        # Escape closes it, but only once any drawer on top has been dismissed.
        assert 'if (event.key !== "Escape")' in page


TAGGED_CONFIG = "\n".join(
    [
        'version: "1"',
        "title: Tagged",
        "workspace: workspace",
        "pipeline_defaults:",
        "  tags: [billing]",
        "pipelines:",
        "  claims_extract:",
        "    tags: [nightly]",
        "    tasks:",
        "      t: {type: cli, command: echo claims}",
        "  reports_build:",
        "    tasks:",
        "      t: {type: cli, command: echo reports}",
    ]
)


def test_runs_can_be_filtered_by_tag(tmp_path: Path) -> None:
    """A tag names a set of pipelines, so it must filter runs as well as pipelines.

    Resolved to pipeline ids and pushed into the query rather than filtered
    afterwards, or `limit` would count rows that are then discarded and a page
    of 100 could show three.
    """
    config_path = _project(tmp_path, TAGGED_CONFIG)
    service = PipelineService(config_path=config_path)
    claims = service.trigger_pipeline("claims_extract", wait=True).run_id
    reports = service.trigger_pipeline("reports_build", wait=True).run_id

    with TestClient(create_app(str(config_path))) as client:
        both = client.get("/runs?tag=billing").text
        only_claims = client.get("/runs?tag=nightly").text
        nothing = client.get("/runs?tag=does_not_exist").text
        unfiltered = client.get("/runs").text

    # The file-level tag covers both pipelines.
    assert claims in both and reports in both
    # The pipeline's own tag covers only itself.
    assert claims in only_claims and reports not in only_claims
    # An unknown tag means nothing matches, never "no filter".
    assert claims not in nothing and reports not in nothing
    assert claims in unfiltered and reports in unfiltered


def test_a_tag_and_a_pipeline_filter_combine(tmp_path: Path) -> None:
    """Two filters narrow together; a contradiction returns nothing."""
    config_path = _project(tmp_path, TAGGED_CONFIG)
    service = PipelineService(config_path=config_path)
    claims = service.trigger_pipeline("claims_extract", wait=True).run_id
    reports = service.trigger_pipeline("reports_build", wait=True).run_id

    with TestClient(create_app(str(config_path))) as client:
        agreeing = client.get("/runs?tag=billing&pipeline_id=claims_extract").text
        contradictory = client.get("/runs?tag=nightly&pipeline_id=reports_build").text

    assert claims in agreeing and reports not in agreeing
    assert claims not in contradictory and reports not in contradictory


def test_the_tag_filter_is_offered_only_when_tags_exist(tmp_path: Path) -> None:
    """An always-empty dropdown is clutter on a project that does not use tags."""
    plain = tmp_path / "plain"
    plain.mkdir()
    with TestClient(create_app(str(_project(tmp_path, TAGGED_CONFIG)))) as client:
        tagged = client.get("/runs").text
    with TestClient(create_app(str(_project(plain, RUN_HISTORY_CONFIG)))) as client:
        untagged = client.get("/runs").text

    assert 'name="tag"' in tagged
    assert ">billing<" in tagged and ">nightly<" in tagged
    assert 'name="tag"' not in untagged


def test_the_pipelines_page_ships_a_clickable_tag_filter(tmp_path: Path) -> None:
    """Tags were searchable as free text only, which cannot match exactly."""
    with TestClient(create_app(str(_project(tmp_path, TAGGED_CONFIG)))) as client:
        body = client.get("/pipelines").text

    assert "togglePipelineTag" in body
    assert "matchesTag" in body
    # And a visible way to remove the filter once it is on.
    assert "clearPipelineTag" in body


def test_a_pipeline_that_alerts_someone_is_marked_on_the_listing(tmp_path: Path) -> None:
    """With defaults in play, a pipeline's own YAML no longer says who it tells.

    `notifications.defaults` and a file's `pipeline_defaults` both add
    destinations from outside the pipeline block, so the listing has to show the
    resolved answer or there is no way to see it without reading three files.
    """
    config = "\n".join(
        [
            'version: "1"',
            "title: Bells",
            "workspace: workspace",
            "notifications:",
            "  teams:",
            "    oncall: {type: channel, webhook: 'https://example.invalid/hook'}",
            "  defaults:",
            "    on_failure: [oncall]",
            "pipelines:",
            "  inherits_default:",
            "    tasks:",
            "      t: {type: cli, command: echo hi}",
            "  opted_out:",
            "    notifications: false",
            "    tasks:",
            "      t: {type: cli, command: echo hi}",
        ]
    )
    config_path = _project(tmp_path, config)
    service = PipelineService(config_path=config_path)

    summaries = {item.pipeline_id: item for item in service.list_pipelines()}
    assert summaries["inherits_default"].alert_summary == "on failure: oncall"
    assert summaries["opted_out"].alert_summary == ""

    with TestClient(create_app(str(config_path))) as client:
        body = client.get("/pipelines").text
        payload = client.get("/api/pipelines").json()

    # The bell and its tooltip are rendered from this field.
    assert "notify-pill" in body
    by_id = {item["pipeline_id"]: item for item in payload}
    assert by_id["inherits_default"]["alert_summary"] == "on failure: oncall"
    assert by_id["opted_out"]["alert_summary"] == ""


def test_the_runs_list_refreshes_itself(tmp_path: Path) -> None:
    """A running pipeline must show up without the user reloading the page.

    The refresh re-fetches this same server-rendered page and swaps the table,
    so there is exactly one renderer rather than a JS copy of every row.
    """
    with TestClient(create_app(str(_project(tmp_path, RUN_HISTORY_CONFIG)))) as client:
        body = client.get("/runs").text

    assert 'id="runs-listing"' in body
    assert "refreshRunsList" in body
    # It must not fight the user: no swap while a drawer is open or a filter is focused.
    assert "runsRefreshBlocked" in body
    assert "visibilitychange" in body


def _first_inline_script(html: str) -> str:
    """Return the body of the first inline <script> block in a template."""
    match = re.search(r"<script>(.*?)</script>", html, re.DOTALL)
    assert match, "base.html has no inline script block"
    return match.group(1)


def test_a_script_failure_is_shown_rather_than_left_blank(tmp_path: Path) -> None:
    """A page that cannot run its JavaScript must say so.

    The pipeline list and the run graph are drawn by JavaScript into an element
    the server leaves empty, while their headings come from Jinja. When a script
    fails, the page reads "5 pipelines" above nothing at all — which is what a
    fresh install looked like on a browser that could not parse it.
    """
    with TestClient(create_app(str(_project(tmp_path)))) as client:
        body = client.get("/pipelines").text

    assert "script-error-banner" in body
    # Both ways a script can fail to run must be covered.
    assert "Could not load a required script" in body, "a 404 on app.js is not reported"
    assert 'window.addEventListener("error"' in body


def test_the_script_error_handler_runs_on_an_old_browser() -> None:
    """The reporter must not need the syntax it exists to report on.

    A SyntaxError aborts its whole <script> block before any line in it runs, so
    the handler cannot live in the same block as the code it guards, and it
    cannot use syntax that same browser would choke on. Written in ES5 on
    purpose; this test is what keeps it that way.
    """
    base = (Path(__file__).resolve().parents[1] / "piply/ui/templates/base.html").read_text(encoding="utf-8")
    handler = _first_inline_script(base)

    assert "script-error-banner" in handler, "the error handler is not the first inline script"

    modern = {
        "optional chaining (?.)": r"\?\.",
        "nullish coalescing (??)": r"\?\?",
        "arrow function (=>)": r"=>",
        "template literal (`)": r"`",
        "let/const": r"\b(?:let|const)\s",
        "replaceAll": r"\.replaceAll\(",
    }
    found = [name for name, pattern in modern.items() if re.search(pattern, handler)]
    assert not found, f"the error handler uses syntax an old browser cannot parse: {found}"


def test_the_healthy_pages_do_not_show_the_error_banner(tmp_path: Path) -> None:
    """The banner is inserted by script, never rendered into the markup."""
    with TestClient(create_app(str(_project(tmp_path)))) as client:
        for page in ("/", "/pipelines", "/runs"):
            body = client.get(page).text
            assert 'class="script-error-banner"' not in body, f"{page} ships a visible banner"


def test_run_detail_includes_last_5_task_durations_and_context_menu(tmp_path: Path) -> None:
    """Task focus exposes the last 5 run durations of the selected task plus right-click menu wiring."""
    config_path = _project(tmp_path, RUN_HISTORY_CONFIG)
    service = PipelineService(config_path=config_path)
    run_ids = [service.trigger_pipeline("ok_flow", wait=True).run_id for _ in range(7)]

    with TestClient(create_app(str(config_path))) as client:
        latest = run_ids[-1]
        api_payload = client.get(f"/api/runs/{latest}").json()
        page_html = client.get(f"/runs/{latest}").text
        pipeline_html = client.get("/pipelines/ok_flow").text
        pipelines_html = client.get("/pipelines").text
        pipelines_api = client.get("/api/pipelines").json()

    history = api_payload["task_history"]["main"]
    assert len(history) == 5
    assert [entry["run_id"] for entry in history] == list(reversed(run_ids[:-1]))[:5]
    assert all(entry["duration_seconds"] is not None for entry in history)
    assert all(entry["status"] == "success" for entry in history)

    assert "Last 5 runs" in page_html
    assert "onNodeContextMenu" in page_html
    assert "onNodeContextMenu" in pipeline_html
    assert "refreshPipelineListing" in pipelines_html
    assert "normalizePipelinePayload" in pipelines_html
    by_id = {item["pipeline_id"]: item for item in pipelines_api}
    assert "group_id" in by_id["ok_flow"]
    assert "triggered_by" in by_id["ok_flow"]


def test_dag_js_context_menu_fires_without_clearing_selection(tmp_path: Path) -> None:
    """Right-clicking a DAG node triggers onNodeContextMenu and keeps node selected."""
    import json
    import shutil
    import subprocess

    import pytest

    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to test dag.js")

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
let captured = null;
window.renderDagInto('stage', [{{ task_id: 'step_a', title: 'Step A', task_type: 'cli', depends_on: [] }}], {{ step_a: 'failed' }}, {{
  onNodeClick: () => {{}},
  onNodeContextMenu: (n, meta) => {{ captured = {{ task_id: n.task_id, x: meta.clientX, y: meta.clientY }}; }},
}});
function findAll(el, cls, out = []) {{
  const classText = (el.attrs && el.attrs.class) || el.className || '';
  if (classText.includes(cls)) out.push(el);
  for (const c of (el.children || [])) findAll(c, cls, out);
  return out;
}}
const groups = findAll(container, 'dag-node-group');
groups[0].listeners.contextmenu({{ preventDefault(){{}}, stopPropagation(){{}}, clientX: 240, clientY: 180 }});
console.log(JSON.stringify({{ captured, selected: container._dagState.selectedNodeId }}));
"""
    proc = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=20)
    assert json.loads(proc.stdout) == {
        "captured": {"task_id": "step_a", "x": 240, "y": 180},
        "selected": "step_a",
    }


def test_app_js_context_menu_items_and_viewport_clamping() -> None:
    """buildTaskContextMenuItems renders all 4 options (single + downstream) with accurate labels/disabled states."""
    import json
    import shutil
    import subprocess

    import pytest

    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to test app.js")

    app_js = (Path(__file__).resolve().parents[1] / "piply/ui/static/app.js").read_text(encoding="utf-8")
    script = f"""
const vm = require('node:vm');
const created = [];
const makeEl = (tag) => ({{
  tagName: tag,
  id: '',
  className: '',
  children: [],
  attrs: {{}},
  style: {{}},
  textContent: '',
  disabled: false,
  hidden: false,
  listeners: {{}},
  _innerHTML: '',
  get innerHTML(){{ return this._innerHTML; }},
  set innerHTML(v){{ this._innerHTML = v; if (v === '') this.children = []; }},
  setAttribute(k, v){{ this.attrs[k] = String(v); }},
  appendChild(c){{ this.children.push(c); return c; }},
  getBoundingClientRect(){{ return {{ width: 240, height: 220 }}; }},
  addEventListener(n, fn){{ this.listeners[n] = fn; }},
  closest(){{ return null; }},
}});
const body = makeEl('body');
body.appendChild = (c) => {{ created.push(c); return c; }};
const document = {{
  body,
  createElement: makeEl,
  getElementById: (id) => created.find((el) => el.id === id) || null,
  addEventListener(){{}},
  querySelectorAll(){{ return []; }},
}};
const window = {{ innerWidth: 400, innerHeight: 300, addEventListener(){{}} }};
vm.runInNewContext({json.dumps(app_js)}, {{
  window, document, navigator: {{}}, fetch: async () => ({{ ok: true, json: async () => ({{}}) }}),
  URLSearchParams, Number, Math, String, Array, Boolean, JSON,
}});
const failedItems = window.buildTaskContextMenuItems({{
  pipelineId: 'dag', taskId: 'step_b', status: 'failed', runId: 'r1', runStatus: 'failed',
  allowMarkStatus: true, onShowSource: () => {{}},
}});
window.openDagContextMenu({{ clientX: 390, clientY: 290 }}, 'Step B', 'step_b', failedItems);
const menu = created[0];
const buttons = menu.children.filter((c) => c.tagName === 'button').map((b) => ({{
  label: b.textContent, disabled: Boolean(b.disabled),
}}));
const queuedNoRun = window.buildTaskContextMenuItems({{
  pipelineId: 'dag', taskId: 'step_a', status: 'queued', runId: null, runStatus: null,
  allowMarkStatus: false, onShowSource: () => {{}},
}}).filter((i) => !i.divider).map((i) => ({{ label: i.label, disabled: Boolean(i.disabled) }}));
const runningItems = window.buildTaskContextMenuItems({{
  pipelineId: 'dag', taskId: 'step_a', status: 'running', runId: 'r2', runStatus: 'running',
  allowMarkStatus: false, onShowSource: () => {{}},
}}).filter((i) => !i.divider).map((i) => ({{ label: i.label, disabled: Boolean(i.disabled) }}));
const closed = window.closeDagContextMenu();
console.log(JSON.stringify({{ buttons, left: menu.style.left, top: menu.style.top, queuedNoRun, runningItems, closed }}));
"""
    proc = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, timeout=20)
    data = json.loads(proc.stdout)
    assert data["buttons"] == [
        {"label": "Show task source", "disabled": False},
        {"label": "Re-Run", "disabled": False},
        {"label": "Re-Run With Downstream", "disabled": False},
        {"label": "Mark success", "disabled": False},
        {"label": "Mark failed", "disabled": True},
    ]
    assert data["left"] == "152px"
    assert data["top"] == "72px"
    assert data["queuedNoRun"] == [
        {"label": "Show task source", "disabled": False},
        {"label": "Run", "disabled": False},
        {"label": "Run With Downstream", "disabled": False},
        {"label": "Mark success", "disabled": True},
        {"label": "Mark failed", "disabled": True},
    ]
    assert data["runningItems"] == [
        {"label": "Show task source", "disabled": False},
        {"label": "Run", "disabled": True},
        {"label": "Run With Downstream", "disabled": True},
        {"label": "Mark success", "disabled": True},
        {"label": "Mark failed", "disabled": True},
    ]
    assert data["closed"] is True
