# Piply YAML Specification

This reference describes the v0.3.4 candidate. Run pause/resume and audit history
are runtime controls, not new YAML keys. `max_concurrent_runs` is enforced when
reserving a new run. See the [release assessment](RELEASE_CHECK.md) for remaining
PostgreSQL and supported-platform sign-off.

This is the complete reference for `piply.yaml`. Every key is optional unless
marked **required**. Validate any config with:

```bash
piply validate --config piply.yaml
```

Preview what a config would actually execute, without running it:

```bash
piply plan --config piply.yaml
```

## Looking for an explanation rather than a key?

This page **enumerates**; the guides **teach**. If you are learning a topic
rather than looking up a default, start here instead:

| Topic | Guide | Reference section below |
| --- | --- | --- |
| Pipelines, schedules, retries | [Pipelines](PIPELINES.md) | [§4](#4-pipeline-keys), [§5](#5-schedules) |
| Task types and failure behaviour | [Tasks](TASKS.md) | [§6](#6-tasks) |
| `{name}` and its scopes | [Variables](VARIABLES.md) | [§2](#2-interpolation), [§3](#3-top-level-keys) |
| `${NAME}` and `PIPLY_*` | [Environment Variables](ENVIRONMENT.md) | [§10](#10-environment-variables) |
| Many tenants, one shape | [Templates and Deployments](TEMPLATES_AND_DEPLOYMENTS.md) | [§8](#8-templates-and-deployments) |
| Alerts | [Notifications](NOTIFICATIONS.md) | [§13](#13-notifications) |
| Sensors | [Sensors](SENSORS.md) | [§7](#7-sensors) |

Full map: [documentation index](README.md).

---

## 1. Document Structure

```yaml
version: "1"                  # document version, informational
title: My Workspace           # shown in the UI header
workspace: .                  # root for relative script and artifact paths
timezone: UTC                 # default timezone for all schedules

defaults: {}                  # project-wide defaults
variables: {}                 # reusable {name} values
secrets: {}                   # secret backend configuration
connections: {}               # reusable SQL connection strings
entities: {}                  # project-wide entity expansion

pipelines: {}                 # simple mode: runnable pipelines
pipeline_templates: {}        # advanced mode: reusable definitions
pipeline_deployments: {}      # advanced mode: concrete instances
```

A config must define at least one of `pipelines` or `pipeline_deployments`.
`jobs` is accepted as a legacy alias for `pipelines`.

---

## 2. Interpolation

Three substitution forms are supported everywhere a string is accepted.

| Form | Source | Example |
| --- | --- | --- |
| `{name}` | `variables`, `entities`, deployment values | `python {scripts_dir}/run.py` |
| `$NAME`, `${NAME}`, `%NAME%` | OS environment and `.env` | `${DATABASE_URL}` |
| `${secret:NAME}` | configured secret backend | `${secret:WAREHOUSE_DSN}` |

Unresolved `{name}` placeholders are left as-is rather than being blanked, so a
missing variable is visible in the command preview and reported by `piply plan`.

`run_if` is the one exception: its `{name}` placeholders are resolved at
execution time, not load time, so values are substituted as quoted literals.

### Conditional values

A `variables` value may choose between two options. This is the same tiny
evaluator that powers `run_if` — not an expression language.

```yaml
variables:
  stage: dev

  # Inline ternary
  active_browser: true if stage == "dev" else false
  headless: false if stage == "dev" else true

  # Explicit mapping. Preferred for anything non-trivial: it cannot be
  # confused with prose, and it reads better in review.
  workers:
    if: stage == "prod"
    then: 8
    else: 2
```

**What a condition can see**, in order of precedence: variables defined earlier
in the same block, then pipeline and deployment variables, then `.env` values
and environment variables. `env` is a built-in that falls back to `PIPLY_ENV`
when nothing else defines it, so `env == "dev"` works without declaring it.

**Supported**: literals, names, `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`,
`not in`, `and`, `or`, `not`, list literals, and `A if C else B`.

**Not supported**: function calls, attribute access, arithmetic, comprehensions,
lambdas, imports. Anything else raises a `ConfigError` at load time rather than
silently producing a wrong value.

**Type handling.** Config values are strings, so comparisons are
YAML-friendly: `"true" == true` holds, `"8" > 3` holds, and `true`/`false`/
`null` may be written in YAML's lower case. The result is stored as a string,
so `true` becomes `"true"`.

**Prose is safe.** A value is only treated as a condition when it parses as a
ternary. `message: run if you can else walk` stays a literal string.

**Quoting the inline form.** A ternary whose first operand is a quoted string
has to be quoted *as a whole*, because YAML otherwise reads the opening quote as
the start of the value and fails on the rest of the line:

```yaml
# Wrong — YAML error pointing at the line above, which is confusing
share: "/mnt/237share/inbound" if env == "prod" else "dev_inbox"

# Right — the whole expression is one string
share: '"/mnt/237share/inbound" if env == "prod" else "dev_inbox"'

# Better — the mapping form has no quoting trap at all
share:
  if: env == "prod"
  then: /mnt/237share/inbound
  else: dev_inbox
```

Ordering matters, exactly as it already does for `{placeholder}` interpolation:
a condition can only see variables declared above it.

---

## 3. Top-Level Keys

### `include`

Splits the config across several files. Only the **root** file may use it.

```yaml
# piply.yaml — project settings and the deployment inventory stay here
version: "1"
title: Claims Platform
workspace: .
include:
  - piply_pipe.yaml
  - piply_alert.yaml
  - config/templates/*.yaml       # globs are resolved next to piply.yaml
```

Purely additive: a config with no `include:` behaves exactly as it always has.

**Merging rules**

| Situation | Result |
| --- | --- |
| `pipelines:` in two files | Merged — that is the point |
| Different *blocks* of one pipeline (tasks here, sensors there) | Merged |
| The *same block* of one pipeline in two files | **Error**, naming both files |
| Any top-level key in two files | **Error**, naming both files |
| A pattern matching no files | **Error** — a silent no-match looks like the pipelines vanished |
| `include:` inside an included file | **Error** — one level keeps merge order obvious |

There is deliberately no last-wins. Silently preferring one file would mean
editing a pipeline and watching nothing change.

### `pipeline_defaults` — settings for one file

Splitting the config per team or tenant means every pipeline in a file usually
shares its tags and its on-call channel. State them once, at the top of the file:

```yaml
# claims/piply_claims.yaml
pipeline_defaults:
  tags: [claims, prod]
  variables:
    source_system: ECW
    batch_size: 500
  notifications:
    on_failure: [claims_oncall]

pipelines:
  claim_extract:
    tasks:
      extract: { type: cli, command: "./pull.sh {source_system} {batch_size}" }
  claim_load: { ... }
```

| Key | Applies to | Merge rule |
| --- | --- | --- |
| `tags` | `pipelines:` and `pipeline_deployments:` in that file | **Added to** each pipeline's own tags |
| `variables` | Same | **Overridden by** the pipeline's own, per name |
| `notifications` | Same | **Replaced** by the pipeline's own, per outcome |

Tags add because a tag is a label — "this lives in the claims file" stays true
whatever else the pipeline calls itself. Variables and destinations override, so
a pipeline can still say something different from its file.

Precedence for both is **pipeline → file → project**.

#### Where to declare a variable

| Scope | Declare it in | Visible to |
| --- | --- | --- |
| **Global** | top-level `variables:` in `piply.yaml` | Every pipeline in the project |
| **One file** | `pipeline_defaults.variables` in that file | Only pipelines declared in that file |
| **One pipeline** | `variables:` on the pipeline | That pipeline |

This is the point of the file scope: a top-level `variables:` block **merges
across every file**, so two teams cannot both define `batch_size` — the second
one is a duplicate-key error. Inside `pipeline_defaults` the name is private to
the file, so `claims.yaml` and `reports.yaml` can each have their own:

```yaml
# claims/piply_claims.yaml          # reports/piply_reports.yaml
pipeline_defaults:                  pipeline_defaults:
  variables:                          variables:
    batch_size: 500                     batch_size: 50
```

Each layer sees the one above it, so a file variable can interpolate a project
one (`label: "{stage}-claims"`). A name that is not defined in scope is left in
place verbatim rather than emptied, so a typo is visible in the command preview
instead of silently producing an empty string.

`pipeline_templates:` are deliberately **not** covered: a template is not
runnable, and its deployments usually live in another file, so applying a file's
defaults to both would apply them twice. Tag the deployments instead.

A `pipeline_defaults` block in a file that declares no pipelines or deployments
is an **error** — silently doing nothing looks exactly like the tags failing to
appear.

Filenames never matter — only the keys inside them. Giving every tenant its own
folder is a supported layout, so this is fine:

```
piply.yaml                        include: ["*/piply_template.yaml"]
ecw/piply_template.yaml           pipeline_templates: {ECW_Extraction: ...}
athena/piply_template.yaml        pipeline_templates: {ATHENA_Extraction: ...}
```

The two files share a name and do not conflict. What *would* conflict is
defining `ECW_Extraction` in both; the error then names each file by its path
relative to the project, so you can tell them apart.

Blocks whose *members* may be spread across files: `pipelines`, `jobs`,
`pipeline_templates`, `pipeline_deployments`, `notifications`, `connections`,
`entities`, `variables`, `defaults`, `secrets`. Anywhere else, the same key in
two files is a conflict.

Every included file is watched for changes, so editing one takes effect without
a restart, exactly as editing `piply.yaml` does.

**A suggested layout**

```
piply.yaml          project settings + all deployments   (stable)
piply_pipe.yaml     pipeline definitions                 (changes often)
piply_sensor.yaml   sensors that trigger them            (occasionally)
piply_alert.yaml    notification destinations            (rarely)
```

A pipeline's blocks may come from different files, so `piply_sensor.yaml` can
attach sensors to a pipeline whose tasks live in `piply_pipe.yaml`:

```yaml
# piply_pipe.yaml
pipelines:
  ingest_files:
    tasks:
      load: {type: cli, command: python load.py}
```
```yaml
# piply_sensor.yaml
pipelines:
  ingest_files:
    sensors:
      inbox: {type: file_sensor, path: /mnt/237share/inbound, pattern: "*.csv"}
```

Edit history decided that split: across 35 commits, `pipelines` was touched
alone 12 times and deployments only 4. The churn belongs in its own file; the
stable inventory belongs in the master.

### `notifications`

Declares reusable destinations. See section 13 for the full reference.

```yaml
notifications:
  teams:
    production_alerts:
      type: channel               # channel | chat
      webhook: ${TEAMS_PROD_WEBHOOK}
  groups:
    critical: [production_alerts]
```

### `defaults`

```yaml
defaults:
  python: python                # interpreter for python script tasks
  timezone: Europe/Berlin
  variables:                    # merged under the root `variables`
    region: eu
  env:                          # env applied to every task
    PIPLY_ENV: development
```

### `variables`

```yaml
variables:
  scripts_dir: pipelines
  batch_id: demo-batch
  archive_dir: "{scripts_dir}/archive"   # earlier variables are usable later
```

### `secrets`

```yaml
secrets:
  backend: env                  # env | file
  prefix: PIPLY_SECRET_         # env backend: strip this prefix
  path: .secrets.env            # file backend: KEY=VALUE file
```

Referenced as `${secret:NAME}`.

### `connections`

```yaml
connections:
  local_sensor_db: sqlite:///sensor_demo.db
  warehouse: ${secret:WAREHOUSE_DSN}
```

Referenced from a `sql_sensor`, pipeline default, or `type: sql` task as
`connection: "@warehouse"` or `connection_ref: warehouse`. Connections resolve
using task override → pipeline/deployment → template → `pipeline_defaults`.

### `entities`

```yaml
entities:
  report: [payment, adjustment, refund]
  region:
    - eu
    - us
```

Entities expand a single task definition into one runtime task per value. A task
declared as `extract` with `entities: {report: [...]}` produces runtime task ids
of the form `payment.extract`, `adjustment.extract`, and so on. Set
`entities: false` on a task to opt it out of expansion.

#### Where to declare them

Declare entities on the **pipeline or template that uses them**, not at project
level.

A top-level `entities:` block applies to *every* pipeline in the project,
including ones that never mention the variable. Those pipelines are still
expanded — so a nightly cleanup job beside one entity-driven pipeline runs its
prune three times, and a summary email is sent three times. The generated tasks
are identical apart from their ids, so nothing fails and nobody notices.

```yaml
# Avoid: applies to everything, including pipelines that do not want it
entities:
  practice: [alpha, beta, gamma]

# Prefer: scoped to the pipeline that actually expands
pipelines:
  claim_extract:
    entities:
      practice: [alpha, beta, gamma]

# Or scoped to a template, so every deployment of it inherits and nothing else does
pipeline_templates:
  scrape:
    entities:
      report: [payment, adjustment]
```

`piply validate` warns when a project-level entity expands a pipeline whose
tasks never use it:

```
! Pipeline 'nightly_cleanup' is expanded 3x by the project-level entity
  'practice', but no task uses {practice}. That runs identical tasks 3 times.
```

A top-level block is only appropriate when **every** pipeline in the project
genuinely expands over that dimension. If even one does not, scope it down or
set `entities: false` on the exception.

#### Two or more entity sets

Declaring two entities expands the **cross product** — one runtime task per
combination:

```yaml
entities:
  practice: [alpha, beta]
  report: [payment, adjustment, refund]
```

```
alpha.payment.extract     beta.payment.extract
alpha.adjustment.extract  beta.adjustment.extract
alpha.refund.extract      beta.refund.extract
```

The runtime id is the entity values in declaration order, then the task id. Both
values are available to the task as `{practice}` and `{report}`.

**Dependencies pair up per combination.** This is the part worth knowing:

| Dependency | Behaviour |
| --- | --- |
| Expanded → expanded | Pairs **within the same combination**. `alpha.payment.transform` waits only for `alpha.payment.extract` |
| `entities: false` → expanded | **Fans in**. One `summarise` waits for *every* generated task |

So each practice/report lane is independent. One failing does not stall the
others:

```
alpha.payment.extract      failed
alpha.payment.transform    skipped     <- only this lane
alpha.refund.extract       success
beta.payment.extract       success
beta.refund.extract        success
summarise                  skipped     <- fan-in: one lane failed
```

A fan-in task is skipped when any dependency did not succeed. If the summary
should still run, opt out of that rule:

```yaml
      summarise:
        entities: false
        on_upstream_failure: continue   # runs even when a lane failed
        depends_on: [transform]
```

The run is still reported as `failed`, which is correct — something did fail.

**Watch the multiplication.** Two sets multiply, they do not add: 29 practices
× 8 reports × 2 tasks is 464 runtime tasks in a single run. That loads in about
a tenth of a second and the DAG page handles it, but it is one run that fails as
a unit. If practices genuinely need to succeed or fail independently, prefer one
pipeline per practice — [templates and
deployments](#8-templates-and-deployments) exist for exactly that — and keep
entity expansion for the dimension that belongs inside one run.

#### Entities per deployment

A deployment may declare its own `entities:`, which is how one template serves
tenants that do not all process the same things:

```yaml
pipeline_templates:
  scrape:
    entities:
      report: [payment, adjustment]    # scoped to this template's deployments
    tasks:
      extract: {type: cli, command: "scrape --tenant {tenant} --report {report}"}

pipeline_deployments:
  alpha_scrape:
    template: scrape
    variables: {tenant: alpha}         # inherits payment + adjustment

  beta_scrape:
    template: scrape
    variables: {tenant: beta}
    entities:
      report: [refund]                 # replaces: beta only does refunds

  gamma_scrape:
    template: scrape
    variables: {tenant: gamma}
    entities:
      region: [eu, us]                 # adds a dimension: report x region
```

This follows the ordinary [deployment merge rules](#8-templates-and-deployments)
— **mappings merge, lists replace** — applied per dimension:

| Deployment declares | Result |
| --- | --- |
| Nothing | Inherits the project entities |
| The **same** dimension | That list **replaces** the inherited one |
| A **different** dimension | **Added**, so the two multiply |

The example above produces:

```
alpha_scrape   payment.extract, adjustment.extract
beta_scrape    refund.extract
gamma_scrape   payment.eu.extract, payment.us.extract,
               adjustment.eu.extract, adjustment.us.extract
```

Because each deployment is its own pipeline, this is also the answer when
practices must succeed or fail independently: one deployment per practice, with
entity expansion handling only the dimensions that belong inside a single run.

#### Expanding over only some dimensions

A task can expand over *fewer* dimensions than the tasks depending on it. Declare
every dimension once, then **list the names** a task should use — a list selects
dimensions, where a mapping declares new ones:

```yaml
entities:
  practice: [alpha, beta]
  report: [payment, adjustment]    # declared once, for the whole pipeline

pipelines:
  flow:
    tasks:
      login:
        type: cli
        entities: [practice]       # narrowed: one login per practice
        command: playwright-login --practice {practice}
      extract:
        type: cli                  # no entities key -> practice x report
        command: scrape --practice {practice} --report {report}
        depends_on: [login]
      load:
        type: cli                  # nothing to declare here either
        command: load --practice {practice} --report {report}
        depends_on: [extract]
```

Annotating the **exception** rather than the rule is what makes this scale:
adding a fourth task to the chain needs no entity declaration at all. Selecting
a name that was never declared is an error, so a typo cannot quietly produce an
unexpanded task.

The mapping form still works and *adds* a dimension, which is the right choice
when the extra values belong to one task rather than the pipeline:

```yaml
      extract:
        entities:
          report: [payment, adjustment]   # merged: practice x report
```

```
alpha.login -> alpha.payment.extract      beta.login -> beta.payment.extract
            -> alpha.adjustment.extract               -> beta.adjustment.extract
```

Each extract waits **only for its own practice's login**. Dependencies are
matched on entity *values*, so a task depends on the one instance whose entity
values it shares — regardless of which order the dimensions were declared in.

That matters for isolation. `alpha.login` failing skips alpha's two extracts and
leaves beta running:

```
alpha.login                failed
alpha.payment.extract      skipped
alpha.adjustment.extract   skipped
beta.login                 success
beta.payment.extract       success
beta.adjustment.extract    success
```

This is the natural shape for a per-tenant browser session, an authentication
step, or any setup that is shared by several reports within one practice but
must not be shared *across* practices.

Narrowing applies in one direction only. A task with **more** dimensions than
its dependency picks the matching instance; a task with fewer — or with
`entities: false` — still fans in and waits for all of them. If a dependency
could match more than one instance, Piply falls back to fanning in rather than
guessing.

#### Entity priority

A trailing `*` run on an entity value raises the priority of every task
generated for it. More stars means sooner.

```yaml
entities:
  report:
    - payment*        # priority 1
    - adjustment**    # priority 2 -> runs first
    - refund          # priority 0
```

The stars are stripped from the value, so the task still receives
`report=payment` and the runtime id is still `payment.extract`. The entity
priority is *added* to whatever the task template declares, so
`extract**` with `adjustment**` gives that task priority 4.

Stars on two different entity sets add together too: `beta**` with `payment*`
gives `beta.payment.extract` priority 3.

Dependency order still wins: a high-priority entity task waits for its
dependencies like any other. Equal priorities may run in any order.

To use a value that genuinely ends in an asterisk, use the mapping form, which
never strips:

```yaml
entities:
  code:
    - {id: wildcard, value: "SELECT *"}
```

Priority ordering is visible in `piply plan` and on the DAG nodes.

---

## 4. Pipeline Keys

```yaml
pipelines:
  extract_flow:
    title: Extract Flow                  # display name
    description: Loads and validates.    # shown in the UI
    enabled: true                        # false hides it from the scheduler;
                                         # accepts a conditional, see section 3
    tags: [ingest, tier1]                # added to any `pipeline_defaults.tags`;
                                         # click one on the pipelines page to
                                         # filter, or use ?tag= on /runs
    connection: "@warehouse"             # default DB connection inherited by SQL tasks
    timezone: UTC                        # overrides the project timezone

    schedule:                            # see section 5
      every: 15m

    notifications:                       # Teams alerts, see section 13
      on_failure: [production_alerts]
      on_success: [data_engineering]

    variables:                           # merged over project variables
      batch_id: nightly

    env:                                 # applied to every task in the pipeline
      STAGE: production
    env_file: .env.production            # single extra env file
    env_files: [.env.shared]             # several extra env files

    execution: parallel                  # or sequential, or a worker count
    max_parallel_tasks: 4
    max_concurrent_runs: 1

    timeout: 30m                         # pipeline-level execution timeout

    retry:
      attempts: 2
      mode: resume                       # resume (default) | startover
      delay_seconds: 10

    triggers_on_success:
      - report_flow

    notify:                              # email on run outcome, see Notifications below
      on_failure: [oncall@example.com]
      on_success: [team@example.com]

    entities: {}                         # pipeline-scoped entity expansion
    sensors: {}                          # see section 7
    tasks: {}                            # required, see section 6
```

### Concurrency

| Key | Meaning |
| --- | --- |
| `execution: sequential` | one task at a time, dependency order |
| `execution: parallel` | run every ready task, up to `max_parallel_tasks` |
| `execution: 8` | shorthand for `max_parallel_tasks: 8` |
| `max_concurrent_runs` | how many runs of this pipeline may overlap |

`max_concurrent_runs` defaults to 1 and includes queued/running records and
paused runs. Direct starts, selected-task runs, retries, chains and single-run
backfills reject excess launches (API 409, CLI exit 1); they do not wait for a
slot. Automatic triggers remain queued, preserving their payload and dispatch
order. The limit is per pipeline id across a shared store, not per tenant or task.

Parallel execution is only used when the DAG actually branches; a purely linear
pipeline runs sequentially regardless of the setting.

### Pipeline timeout

`timeout` (alias `timeout_seconds`) bounds the whole run. When it elapses the
engine cancels in-flight tasks, marks every unfinished task `timed_out`, and
finishes the run as `timed_out`.

---

## 5. Schedules

Cron defaults to UTC unless overridden by project, pipeline, or schedule
timezone. It requires IANA timezone data: Windows installs include `tzdata`;
minimal POSIX images must supply an OS database or install `tzdata` explicitly.

```yaml
schedule: "0 6 * * *"            # cron shorthand

schedule:                        # cron with an explicit timezone
  cron: "0 6 * * *"
  timezone: America/New_York

schedule:                        # fixed interval
  every: 15m                     # s, m, h, d suffixes

schedule:
  interval_seconds: 900
```

Missed slots are backfilled automatically through the durable trigger queue, so
a scheduler that was offline catches up on restart rather than skipping work.

---

## 6. Tasks

Every pipeline needs a non-empty `tasks` mapping.

### Keys shared by all task types

```yaml
tasks:
  build_report:
    type: python                 # python | cli | sql | api | webhook | email | ssh
    title: Build Report
    description: Renders the daily report.
    enabled: true

    depends_on: [extract, validate]
    on_upstream_failure: skip    # skip | fail | continue

    allow_failure: false         # true = best-effort; its failure does not fail the run
    alert_on_failure: false      # true = alert even when the run stays green

    priority: high               # see below

    timeout: 5m                  # task execution timeout
    kill_grace_period: 5         # seconds between terminate and kill

    run_if: "{report} == 'payment'"

    artifacts:
      - "out/*.csv"
      - "out/manifest.json"

    env:
      REPORT_MODE: full
    cwd: .
```

#### `priority`

Controls which *runnable* task the scheduler picks first. Dependency order
always wins: a high-priority task still waits for its dependencies.

Priority selects ready tasks for available slots in each scheduling round.
It does not serialize workers or guarantee start-log/completion order when
multiple selected tasks run concurrently. Set `max_parallel_tasks: 1` or use
dependencies for strict execution order.

| Form | Value |
| --- | --- |
| `priority: 5` | explicit integer, higher runs first |
| `priority: "***"` | star shorthand, one star per level (`***` = 3) |
| `priority: lowest \| low \| normal \| high \| higher \| highest \| critical` | named levels (-2, -1, 0, 1, 2, 3, 5) |
| task id suffix `extract***:` | same as `priority: 3` on a task named `extract` |

The id-suffix form is normalised before anything else runs, so dependencies,
entity expansion, and the UI all use the clean name:

```yaml
tasks:
  extract***:                  # -> task "extract", priority 3
    type: python
    path: jobs/extract.py
  transform**:                 # -> task "transform", priority 2
    type: python
    path: jobs/transform.py
  validate*:                   # -> task "validate", priority 1
    type: cli
    depends_on: [extract]      # references the normalised id
    command: python validate.py
```

An explicit `priority:` key wins over the suffix. Ties fall back to declaration
order, so an unprioritised pipeline behaves exactly as before.

#### `timeout` and `kill_grace_period`

`timeout` accepts seconds or a duration string (`30`, `30s`, `5m`, `1h`,
`500ms`). When it elapses:

1. the reason is written to the task log,
2. the process is sent a terminate signal,
3. after `kill_grace_period` seconds (default `5`) it is killed,
4. the task ends as `timed_out` and the run ends as `timed_out`.

For `api` and `webhook` tasks the timeout is applied as the HTTP timeout. For
`python` callable tasks the call runs on a worker thread; Python cannot force a
thread to stop, so the task is marked `timed_out` and the abandoned thread is
left as a daemon.

#### `run_if`

A deliberately small conditional, not an expression language. Supported:
literals, `{placeholders}`, `==`, `!=`, `in`, `not in`, `and`, `or`, `not`, and
list/tuple literals. Anything else raises and fails the task loudly.

```yaml
run_if: "{report} == 'payment'"
run_if: "{environment} in ['staging', 'production']"
run_if: "{tenant} != 'demo' and {enabled} == 'true'"
```

A false condition marks the task `skipped`; the run can still succeed.

#### `artifacts`

Glob patterns, relative to the task working directory, describing the files the
task produces. After a successful task Piply records each match's path, size,
and mtime. Files are never copied; the browser and `piply artifacts` read them
from disk.

### `type: python`

Two shapes are supported.

```yaml
# 1. Run a script as a subprocess
extract:
  type: python
  path: pipelines/extract.py
  python: python3.12
  args: ["--records", "120"]

# 2. Import and call a function in-process
transform:
  type: python
  path: pipelines/extract.py
  function: transform_data
  kwargs:
    records: 120
```

`module: package.module` plus `function:` also works, as does
`call: package.module:function` or `call: /path/to/file.py::function`.

A callable that declares a `context` parameter receives the run context, which
contains upstream task outputs keyed by task id.

### `type: cli`

```yaml
validate:
  type: cli
  command: python {scripts_dir}/validate.py {batch_id}
  cwd: .
  shell: bash            # optional: bash, sh, zsh, powershell, pwsh, cmd
```

`path:` may be used instead of `command:`; `.bat`, `.cmd`, and `.ps1` files are
launched with the correct interpreter automatically.

### `type: sql`

```yaml
connections:
  warehouse: ${secret:WAREHOUSE_DSN}
  analytics: sqlite:///analytics.db

pipelines:
  warehouse_sync:
    connection: "@warehouse"             # pipeline/template/deployment default
    tasks:
      stage_rows:
        type: sql
        query: |
          CREATE TABLE IF NOT EXISTS stg_batch (batch_id TEXT);
          INSERT INTO stg_batch (batch_id) VALUES ('{batch_id}');
          SELECT COUNT(*) AS row_count FROM stg_batch;
      rollup:
        type: sql
        sql_file: sql/rollup.sql         # workspace-relative, executed verbatim
        connection: "@analytics"         # overrides pipeline connection
        depends_on: [stage_rows]
```

Rules and guarantees:

- Define **exactly one** of inline `query` or workspace-relative `sql_file`;
  defining neither, both, or a missing `sql_file` fails validation before a run
  starts.
- Multi-statement SQL runs inside a single task transaction (commits only on full
  success; rolls back on any statement failure, timeout, or cancellation).
- Inline `query` renders `{var}` and `${env}` substitutions normally; `sql_file`
  content executes verbatim so literal SQL braces remain untouched.
- Read queries store a bounded summary (`statements_executed`, `row_count`,
  `columns`, and up to 100 sample rows). Credentials are masked in previews,
  logs, errors, and source inspections.

### `type: api` / `type: webhook`

```yaml
ping:
  type: api
  url: https://example.com/api/ping
  method: GET
  headers:
    X-Trace: piply
  body: '{"event":"piply"}'
  token: ${secret:API_TOKEN}
  expected_status: [200, 204]
  timeout: 30s
```

`webhook` is the same operator with `POST` as the default method.

### `type: email`

```yaml
notify:
  type: email
  smtp_host: ${SMTP_HOST}
  smtp_port: 587
  smtp_user: ${SMTP_USER}
  smtp_password: ${SMTP_PASSWORD}
  to: [team@example.com]
  subject: "Batch {batch_id} finished"
  body: The nightly batch completed.
```

### `type: ssh`

```yaml
remote_check:
  type: ssh
  host: build-01.internal
  user: ${SSH_USER}
  port: 22
  key_file: ~/.ssh/id_ed25519
  command: systemctl is-active piply
  connect_timeout: 8
  ssh_binary: ssh            # override when ssh is not on PATH
```

Piply shells out to the local `ssh` client rather than bundling an SSH library,
so authentication is whatever your `ssh` config already does. `BatchMode=yes` is
always passed, meaning a key that needs an interactive passphrase will fail
rather than hang.

---

### Notifications

`notify` emails the listed addresses when a run finishes. Delivery uses the
**central SMTP settings**, so a pipeline only says *who* to tell, never *how* to
reach a mail server.

```yaml
# Shorthand: a bare list means "on failure", which is what people want.
notify: [oncall@example.com]

# Explicit
notify:
  on_failure: [oncall@example.com, sre@example.com]
  on_success: [team@example.com]
```

A delivery failure is written to the run log and never changes the run's status.
If no SMTP server is configured, the run log says so and the run still succeeds.

See [Notifications](NOTIFICATIONS.md) for the Teams channel and for what
happens when delivery fails.

Configure the server once under **Settings → Email (SMTP)**, or with
environment variables:

| Variable | Meaning |
| --- | --- |
| `PIPLY_SMTP_HOST` | server hostname; setting it is what enables sending |
| `PIPLY_SMTP_PORT` | default `587` |
| `PIPLY_SMTP_USERNAME` | login user |
| `PIPLY_SMTP_PASSWORD` | login password |
| `PIPLY_SMTP_FROM_ADDRESS` | From header; defaults to the username |
| `PIPLY_SMTP_USE_TLS` | STARTTLS, default `true` |
| `PIPLY_SMTP_USE_SSL` | implicit SSL, default `false` |
| `PIPLY_SMTP_TIMEOUT_SECONDS` | default `30` |

Environment variables take precedence over the stored settings, so the password
never has to be written to the database. The stored password is write-only: it
is never returned by the API nor rendered in the UI.

The same configuration backs `type: email` tasks. A task that sets its own
`smtp_host` still uses that instead, so existing per-pipeline SMTP blocks keep
working:

```yaml
tasks:
  # Uses the central settings.
  notify_ops:
    type: email
    to: [ops@example.com]
    subject: "Batch {batch_id} finished"
    body: All good.

  # Overrides them for this task only.
  notify_vendor:
    type: email
    smtp_host: vendor-relay.example.com
    smtp_port: 25
    to: [vendor@example.com]
    subject: Handoff complete
```

> **Behaviour change:** `smtp_host` previously defaulted to `localhost`. It now
> defaults to unset so the central settings apply. A task that genuinely wants a
> local mail server should say `smtp_host: localhost` explicitly.

---

## 7. Sensors

This section is the key reference. For how polling, cursors, and dedupe
actually behave — and the one thing sensors deliberately do not do — see the
[Sensors guide](SENSORS.md).

Sensors poll external state and enqueue a pipeline trigger when it changes.

```yaml
sensors:
  inbox_files:
    type: file_sensor
    path: sensor_inbox            # or sftp://user@host/path
    pattern: "*.csv"
    recursive: false
    ignore_existing: true
    task_id: inspect_event        # optional: run one task instead of the pipeline

  inbound_rows:
    type: sql_sensor
    connection_ref: local_sensor_db
    table: inbound_events
    cursor_column: id
    where: "processed = 0"
    ignore_existing: true

  external_api:
    type: api_sensor
    url: https://example.com/api/events
    method: GET
    cursor_path: version
    expected_status: [200]
    ignore_existing: true
```

Every poll updates the sensor's health record. Failures do not raise: the error
is stored, surfaced on the Diagnostics page and `GET /api/sensors`, and exported
as the `piply_sensor_health` metric, while the other sensors keep polling.

---

## 8. Templates And Deployments

Use these when one workflow must run once per tenant, region, or environment.

```yaml
pipeline_templates:
  tenant_ingest:
    description: Shared ingest workflow.
    schedule:
      cron: "0 * * * *"
    env:
      STAGE: production
    retry:
      attempts: 2
      mode: resume
    triggers_on_success:
      - tenant_report
    tasks:
      ingest:
        type: cli
        priority: high
        timeout: 5m
        command: python ingest.py --tenant {tenant}

pipeline_deployments:
  acme_ingest:
    template: tenant_ingest
    tenant: acme
    variables:
      region: eu
    schedule:
      cron: "15 * * * *"        # overrides the template schedule

  globex_ingest:
    template: tenant_ingest
    tenant: globex
    environment: staging
```

### Which keys go where

**Every key from [§4 Pipeline Keys](#4-pipeline-keys) is valid in both places.**
A template is a pipeline definition; a deployment is the same definition with
overrides. There is no key that only a template may set.

So the question is not *whether* `max_parallel_tasks` works in a deployment —
it does — but where it belongs:

| Put it on the **template** | Put it on the **deployment** |
| --- | --- |
| The same for every tenant | Different per tenant |
| `tasks`, `entities`, `retry`, `timeout` | `variables` (the tenant's values) |
| `max_parallel_tasks`, `execution` | `schedule` (staggering tenants apart) |
| `env` shared by all tenants | `tenant` / `environment` |
| `triggers_on_success` | Any of the left column, when one tenant differs |

```yaml
pipeline_templates:
  tenant_ingest:
    max_parallel_tasks: 2          # every tenant gets 2 workers...
    timeout: 1h
    tasks: {...}

pipeline_deployments:
  acme_ingest:
    template: tenant_ingest
    variables: {tenant: acme}

  bigcorp_ingest:
    template: tenant_ingest
    variables: {tenant: bigcorp}
    max_parallel_tasks: 8          # ...except this one, which is much larger
    timeout: 4h
```

Set a value on the template when it is a property of *the work*, and on the
deployment when it is a property of *this tenant*. When both set it, the
deployment wins.

### How the merge works

A deployment is **deep-merged** over its template. That matters, because
mappings and lists behave differently:

| Key shape | Behaviour | Example |
| --- | --- | --- |
| Scalar (`timeout`, `max_parallel_tasks`, `description`) | Deployment replaces | `8` replaces `2` |
| Mapping (`variables`, `env`, `retry`, `notify`) | **Merged key by key** | Deployment adds or replaces individual entries; the rest survive |
| List (`tags`, `triggers_on_success`) | **Replaced wholesale** | `tags: [gamma]` discards the template's tags — it does not append |

Verified behaviour, given a template with
`variables: {practice: DEFAULT, shared: from_template}` and a deployment with
`variables: {practice: TENANT_B}`:

```
practice = TENANT_B        # deployment wins
shared   = from_template   # survives the merge
```

The same applies to `retry`: a deployment setting only `attempts: 5` keeps the
template's `mode` and `delay_seconds`.

> ⚠️ **A `schedule` mapping merges, and `cron` always wins over `every`.**
> If the template uses `cron:` and a deployment sets `every: 5m`, the merged
> mapping holds *both* keys and the parser picks `cron` — so the deployment
> runs on the template's cron and the `every` is silently ignored. Going the
> other way works: `every:` on the template, `cron:` on the deployment.
>
> To switch a deployment from cron to an interval, change the template or give
> that deployment its own entry under `pipelines:`.

### Deployment-only keys

Four keys mean something only on a deployment:

| Key | Effect |
| --- | --- |
| `template` | **Required.** Names the template to expand. Aliased as `pipeline_template` |
| `tenant` / `tenant_id` | Populates both the `{tenant}` and `{tenant_id}` variables |
| `environment` | Populates `{environment}` |

`tenant: ACME` is shorthand — it produces
`variables: {tenant: ACME, tenant_id: ACME}`. Use it when your tasks interpolate
`{tenant}`; use an explicit `variables:` block when they interpolate something
else, such as `{practice}`.

### Other rules

- Deployment ids become ordinary pipeline ids everywhere: CLI, API, UI, and DAG.
- Entity expansion still applies inside a deployed template.
- A deployment id may not collide with a `pipelines:` id — that is an error, not
  an override.
- A template with no deployment is never runnable. Templates do not appear in
  the pipeline list on their own.

Run `piply plan` after any change here. It prints each deployment's resolved
variables and fully interpolated commands, which is the fastest way to confirm a
merge did what you expected.

See [MIGRATION.md](MIGRATION.md) for moving an existing config onto templates.

---

## 9. Downstream Inheritance

When a pipeline lists `triggers_on_success`, the child run inherits **data**
from the parent but keeps **its own execution settings**. The distinction is the
thing to remember:

| | Inherited from the parent | Kept from the child's own definition |
| --- | --- | --- |
| **Data** | `variables`, `env`, task outputs, `tenant_id`, `parent` | — |
| **Execution** | — | `max_parallel_tasks`, `execution`, `timeout`, `retry`, `max_concurrent_runs`, `schedule`, `notify`, `sensors`, `tasks` |

### What the child receives

- the parent's resolved **variables** — including any the parent's *deployment*
  supplied, and any it inherited from *its* own parent,
- the parent pipeline's shared **env** values,
- every JSON-serialisable upstream task **output**, under both the task id and
  the `upstream` key,
- the upstream `tenant_id`,
- a `parent` entry with the upstream run and pipeline id.

Parent variables **override** the child's own defaults for that run. A child
declaring `practice: CHILD_DEFAULT`, triggered by a deployment with
`practice: BENNETT`, runs with `BENNETT`. Child variables the parent does not
define survive untouched.

### What the child does *not* inherit

Execution settings are **not** inherited. A child with `max_parallel_tasks: 1`
triggered by a parent with `max_parallel_tasks: 8` still runs one task at a
time; the same applies to `timeout` and `retry`.

This is deliberate: those settings describe how *that* pipeline should run, and
a shared downstream pipeline triggered by eight different tenants would
otherwise behave differently depending on which tenant happened to fire it.

To make a downstream stage behave differently per tenant, give it its own
deployment rather than relying on inheritance — see
the [Roadmap](ROADMAP.md) on concurrency pools for the related bottleneck.

### It propagates through the whole chain

`Deployment → A → B → C` passes variables the whole way down. `C` sees the
deployment's values even though it is two hops away.

### A manual run has no parent

Running a child directly uses its own variables and top-level defaults instead.
When that leaves a `{placeholder}` unresolved, Piply asks for the values rather
than running the command literally — see
[UI Guide](UI_GUIDE.md#missing-runtime-values) and `piply run --var`.

### Everything is snapshotted

All of the above is stored on the child run as a configuration snapshot, so that
run can later be retried, resumed, or backfilled on its own — the upstream
pipeline does not need to run again.

---

## 10. Environment Variables

Runtime behaviour is configured through the environment or a `.env` file next to
the config.

| Variable | Default | Purpose |
| --- | --- | --- |
| `PIPLY_CONFIG` | discovered | path to `piply.yaml` |
| `PIPLY_DATABASE` | `<config>/.piply/piply.db` | SQLite file path, or a PostgreSQL DSN, see §11 |
| `PIPLY_DEFAULT_MAX_PARALLEL_TASKS` | `4` | default worker count |
| `PIPLY_STALE_RUN_TIMEOUT_SECONDS` | `3600` | heartbeat age before a run is interrupted |
| `PIPLY_HEARTBEAT_INTERVAL_SECONDS` | `10` | run heartbeat cadence |
| `PIPLY_SCHEDULER_POLL_INTERVAL_SECONDS` | `10` | scheduler tick interval |
| `PIPLY_RECONCILE_INTERVAL_SECONDS` | `15` | cooldown between full stale-run scans |
| `PIPLY_QUEUE_DISPATCH_BATCH_SIZE` | `100` | trigger queue batch size |
| `PIPLY_QUEUE_DISPATCH_STALE_SECONDS` | `300` | requeue abandoned dispatches after |
| `PIPLY_UPCOMING_RUN_PREVIEW_COUNT` | `8` | upcoming slots shown in the UI |
| `PIPLY_PIPELINE_RUN_HISTORY_COUNT` | `5` | run-history dots per pipeline row, max 20 |
| `PIPLY_RETENTION_RUN_DAYS` | `30` | `piply prune` run and audit age limit |
| `PIPLY_RETENTION_LOG_DAYS` | `14` | `piply prune` log age limit |
| `PIPLY_RETENTION_MAX_RUNS_PER_PIPELINE` | `200` | `piply prune` per-pipeline cap |
| `PIPLY_ARTIFACTS_DIR` | unset | extra allowed root for artifact downloads |
| `PIPLY_METRICS_ENABLED` | `true` | serve `GET /metrics` |
| `PIPLY_SMTP_*` | unset | central SMTP, see Notifications above |
| `PIPLY_ADMIN_USERNAME` | `admin` | bootstrapped admin username |
| `PIPLY_ADMIN_PASSWORD` | generated | bootstrapped admin password |
| `PIPLY_SCHEDULER_ENABLED` | `true` | `false` serves the UI and manual runs but fires no schedule or sensor |
| `PIPLY_SESSION_SECRET` | generated | session cookie signing key |
| `PIPLY_BASE_URL` | unset | public URL, used to link Teams alerts back to the run page |
| `PIPLY_AUTH_ENABLED` | `false` | require authentication |
| `PIPLY_AUTH_USERNAME` / `PIPLY_AUTH_PASSWORD` | unset | UI basic auth |
| `PIPLY_API_TOKEN` | unset | API and `/metrics` bearer token |

Setting a username/password pair or an API token enables auth implicitly.

`PIPLY_AUTH_PASSWORD`, `PIPLY_API_TOKEN`, and `PIPLY_ADMIN_PASSWORD` each also
accept a `_FILE` variant that reads the value from a mounted file, which is the
better choice on a server. The file wins when both are set.

### Task environment precedence

The environment a task receives is layered. **Later wins:**

1. `defaults.env` — project-wide
2. pipeline `env:`
3. pipeline `env_file:` / `env_files:`
4. task `env:`
5. the process environment, for any name not set above

Two consequences worth knowing:

- **`env_file` overrides inline pipeline `env:`.** To make an inline value win,
  set it on the *task* rather than the pipeline.
- **`env_file` paths resolve against `workspace:`, not the config file.** A file
  that does not resolve loads nothing rather than raising, because an absent env
  file is legitimate in some environments. `piply validate` and `piply plan`
  warn and name the path they looked at.

---

## 11. Runtime Storage And External Databases

Two different things get called "the database". They are unrelated: the store
Piply keeps its *own* state in, and the databases *your* pipelines read from.

> This section covers the configuration keys. For the full picture — choosing a
> backend, migrating an existing install, the Docker volume setup, and a
> column-by-column schema reference — see [Metadata Store](DATABASE.md).

### Piply's own runtime store

Runs, task runs, logs, task outputs, artifact records, the trigger queue, sensor
cursors, and scheduler metadata live in the metadata store. Two backends are
supported, selected by `PIPLY_DATABASE`.

| `PIPLY_DATABASE` | Backend | Driver |
| --- | --- | --- |
| unset | SQLite at `<config-dir>/.piply/piply.db` | built in |
| a file path, e.g. `/var/lib/piply/piply.db` | SQLite | built in |
| `postgresql://user:pass@host:5432/piply` | PostgreSQL | `psycopg` |

**SQLite is the default and needs no configuration.** It is the right choice for
a single node: zero setup, one file to back up, and WAL mode handles the
concurrency Piply generates.

**PostgreSQL is opt-in**, for deployments that already run a managed database
and would rather keep runtime state there than on a local volume:

```bash
pip install "mr-piply[postgres]"       # or: pip install psycopg
export PIPLY_DATABASE="postgresql://piply:secret@db.internal:5432/piply"
piply start
```

```
Runtime database: postgresql://piply:***@db.internal:5432/piply  (PostgreSQL)
```

The schema is created on first connect and migrated forward on every start, the
same as SQLite. Nothing else in a config changes; pipelines, sensors, and tasks
are unaffected by the choice of backend.

Accepted DSN spellings: `postgresql://`, `postgres://`, `postgresql+psycopg://`,
`postgresql+psycopg2://`. SQLAlchemy-style driver suffixes are stripped before
the DSN reaches the driver. Any other scheme is rejected at startup with the
reason.

To use a non-default schema, pass it in the DSN:

```bash
PIPLY_DATABASE="postgresql://piply:secret@db:5432/app?options=-csearch_path%3Dpiply"
```

#### What differs between the two backends

| | SQLite | PostgreSQL |
| --- | --- | --- |
| Setup | none | server, database, and a driver |
| `piply backup` / `restore` | supported | use `pg_dump` / `pg_restore` |
| `piply prune` | deletes and runs `VACUUM` | deletes; autovacuum reclaims space |
| Database size in diagnostics | file size | reported as 0, not Piply's to measure |
| Survives a container redeploy | only on a mounted volume | yes, it is outside the container |

Everything else — run history, retries, recovery, metrics, the UI — behaves
identically. The behaviour suite is run against both backends.

#### Still one instance at a time

A PostgreSQL store does **not** yet enable running several Piply instances
against one database. Ownership is tracked per process and writes are serialised
in-process, so run exactly one instance per database either way. Multi-instance
work is a proposal, not a feature — see
[FUTURE_FEATURES.md §4.1](FUTURE_FEATURES.md).

#### Migrating an existing SQLite store

There is no automatic import. The pragmatic options are:

1. **Start fresh.** Point `PIPLY_DATABASE` at PostgreSQL and let the new store
   build itself. History stays in the old file if you keep it.
2. **Keep the old file for reference.** Run `piply backup /backups` before
   switching, so the previous history remains readable by pointing a throwaway
   `PIPLY_DATABASE` back at the snapshot.

Configuration, pipelines, and schedules need no changes; only the run history
lives in the store.

### Docker and other ephemeral filesystems

The default location is next to your config. **In a container that is inside the
image's writable layer, which is destroyed every time the container is
replaced.** A redeploy then silently starts with an empty runtime.

`piply start` prints the path it will use, so this is visible on first boot:

```
Using config: /app/piply.yaml
Runtime database: /app/.piply/piply.db  (default location; set PIPLY_DATABASE to move it)
```

The fix is a volume plus an explicit `PIPLY_DATABASE` outside the app directory:

```yaml
services:
  piply:
    image: my-org/piply-project:latest
    environment:
      PIPLY_DATABASE: /var/lib/piply/piply.db
      PIPLY_ARTIFACTS_DIR: /var/lib/piply-artifacts
    volumes:
      - piply-state:/var/lib/piply
      - piply-artifacts:/var/lib/piply-artifacts

volumes:
  piply-state:
  piply-artifacts:
```

If the image runs as a non-root user, create and chown those directories in the
`Dockerfile` **before** declaring the volume. Docker seeds a fresh named volume
from the image path including its ownership; if the path does not exist in the
image the volume is created root-owned and the app cannot write to it:

```dockerfile
RUN mkdir -p /var/lib/piply /var/lib/piply-artifacts     && chown --recursive appuser:appuser /var/lib/piply /var/lib/piply-artifacts
USER appuser
VOLUME ["/var/lib/piply", "/var/lib/piply-artifacts"]
```

Artifacts are recorded by path rather than copied into the database, so if any
task declares `artifacts:` those files need a durable location too.

### Backup and restore

```bash
piply backup /backups                    # timestamped file in that directory
piply backup /backups/before-deploy.db   # explicit filename
piply restore /backups/before-deploy.db
```

`backup` uses SQLite's online backup API, so it is safe against a running server
and a database with an active WAL; there is no need to stop the scheduler.
`restore` replaces the database and keeps the displaced file alongside it as
`piply.db.replaced`. Stop the server before restoring, since a running scheduler
holds handles to the file it is about to lose.

A backup before each deploy is a cheap safety net even once volumes are in
place:

```bash
piply backup /backups && docker compose up -d
```

### Your databases — reached from sensors and tasks

`sql_sensor` connects to external databases directly:

```yaml
connections:
  warehouse: ${secret:WAREHOUSE_DSN}
  reporting: postgresql://piply:${PGPASSWORD}@db.internal:5432/reporting
  local: sqlite:///app.db

pipelines:
  on_new_claims:
    sensors:
      claims:
        type: sql_sensor
        connection_ref: warehouse
        table: claims
        cursor_column: claim_id
    tasks:
      process:
        type: cli
        command: python process_claims.py
```

| Scheme | Driver |
| --- | --- |
| `sqlite`, `sqlite3`, `sqlite+pysqlite` | built in |
| `postgres`, `postgresql`, `postgresql+psycopg` | `psycopg`, falling back to `psycopg2` |
| `postgresql+psycopg2` | `psycopg2` |
| `mysql`, `mysql+pymysql`, `mariadb`, `mariadb+pymysql` | `pymysql` |
| `mysql+mysqlconnector` | `mysql-connector-python` |
| `mssql`, `mssql+pyodbc`, `sqlserver`, `odbc` | `pyodbc` |

Drivers are imported lazily and are **not** Piply dependencies. Install only
what you use:

```bash
pip install psycopg      # PostgreSQL
pip install pymysql      # MySQL / MariaDB
pip install pyodbc       # SQL Server
```

A missing driver or unsupported scheme marks that sensor `failing` with the
reason, visible on the Diagnostics page and at `GET /api/sensors`. It does not
crash the scheduler or affect other sensors.

Relative `sqlite:///` paths resolve against the workspace. Passwords are
redacted wherever a sensor is displayed or logged.

For everything other than sensing, connect from inside the task — that is where
your existing client, pooling, and migrations already live:

```yaml
secrets:
  backend: env

pipelines:
  warehouse_load:
    env:
      DATABASE_URL: ${secret:WAREHOUSE_DSN}
    tasks:
      load:
        type: python
        path: jobs/load.py        # reads os.environ["DATABASE_URL"]
```

---

### `allow_failure` — a task that is allowed to fail

By default **any** failed task fails its run. `on_upstream_failure` decides what
*downstream* tasks do about it; it does not change the run's status.

`allow_failure: true` marks a task best-effort. It still runs, still records its
own `failed` status and exit code, and downstream tasks still follow their own
`on_upstream_failure` (which defaults to skipping) — but the run finishes
`success`.

```yaml
tasks:
  optional_sync:
    type: cli
    command: ./sync.sh
    allow_failure: true       # a warehouse refresh that is nice to have
    alert_on_failure: true    # ...but somebody should still hear about it

  main_load:
    type: cli
    command: ./load.sh
    depends_on: [optional_sync]
    on_upstream_failure: continue   # run even though the sync failed
```

Without `alert_on_failure`, a tolerated failure is silent by design — that is
the point of tolerating it. See [NOTIFICATIONS.md](NOTIFICATIONS.md).

| You want | Set |
| --- | --- |
| Downstream to run anyway, run still fails | `on_upstream_failure: continue` |
| Run to stay green, downstream skipped | `allow_failure: true` |
| Both | Both keys |

## 12. Aliases And Legacy Keys

Every key below is accepted by the loader. They exist for backward
compatibility or convenience; the preferred spelling is on the left.

### Task keys

| Preferred | Also accepted | Notes |
| --- | --- | --- |
| `timeout` | `timeout_seconds` | identical behaviour |
| `kill_grace_period` | `kill_grace_period_seconds` | identical behaviour |
| `artifacts` | `artifact_paths` | identical behaviour |
| `path` | `script` | script path for `python` and `cli` tasks |
| `call` | `callable` | `module:function` or `/path.py::function` |
| `title` | `name` | display name |
| `type: python` | `type: python_call` | the two python shapes were merged |
| `on_upstream_failure: fail` | `fail_if_upstream_failed: true` | boolean form |
| `on_upstream_failure: continue` | `continue_if_upstream_failed: true` | boolean form |

Setting both boolean flags on one task is a config error. Mixing a boolean flag
with `on_upstream_failure` is allowed; the boolean wins.

### Pipeline keys

| Preferred | Also accepted | Notes |
| --- | --- | --- |
| `timeout` | `timeout_seconds` | identical behaviour |
| `title` | `name` | display name |
| `tasks` | `entrypoint` / `script` | see below |

A pipeline with no `tasks` mapping but an `entrypoint` or `script` key is
loaded as a single-task pipeline named `main`. This is the pre-multi-task
config shape and is kept working, not recommended for new configs:

```yaml
# Legacy single-task form
pipelines:
  nightly:
    script: jobs/run.py
    args: ["--full"]
    working_dir: .

# Equivalent modern form
pipelines:
  nightly:
    tasks:
      main:
        type: python
        path: jobs/run.py
        args: ["--full"]
        cwd: .
```

`entrypoint` accepts `path`, `python`, `args`, `cwd`, and `env` sub-keys.
`working_dir` is the legacy spelling of `cwd`.

### Root keys

| Preferred | Also accepted |
| --- | --- |
| `pipelines` | `jobs` |
| `template` (in a deployment) | `pipeline_template` |

### Sensor keys

| Preferred | Also accepted | Notes |
| --- | --- | --- |
| `connection` | `database_url`, `dsn` | inline connection string |
| `connection_ref` | `connection_name`, `connection_id` | name from root `connections` |
| — | `connection_env` | read the connection string from this env var |
| `url` | `endpoint` | api_sensor target |
| `title` | `name` | display name |
| `path` | `database` | sqlite file for a `sql_sensor` |

`ssh_binary` is also available on a remote `file_sensor`, with the same meaning
as on an `ssh` task.

Four ways to point a `sql_sensor` at the same database:

```yaml
connections:
  warehouse: ${secret:WAREHOUSE_DSN}

sensors:
  a: {type: sql_sensor, table: events, connection_ref: warehouse}
  b: {type: sql_sensor, table: events, connection: "@warehouse"}
  c: {type: sql_sensor, table: events, connection: "postgresql://..."}
  d: {type: sql_sensor, table: events, connection_env: WAREHOUSE_DSN}
```

---

## 13. Notifications

Two independent channels. **Email** uses `notify:` with the central SMTP
settings; **Microsoft Teams** uses `notifications:` with webhooks. Neither can
change a run's status.

Full guide, including how to get a webhook URL and what happens when delivery
fails: **[Notifications](NOTIFICATIONS.md)**.

### `notifications` (project level)

```yaml
notifications:
  teams:
    production_alerts:
      type: channel                     # channel | chat, default channel
      webhook: ${TEAMS_PROD_WEBHOOK}    # required, must resolve to https://
      timeout_seconds: 10               # optional, default 10, must be > 0
  groups:
    critical: [production_alerts]       # reusable bundles of destinations
  defaults:                             # applied to every pipeline
    on_failure: [critical]
    on_success: [data_engineering]      # omit to alert only on failure
```

| Key | Default | Purpose |
| --- | --- | --- |
| `teams.<name>.type` | `channel` | `channel` or `chat` |
| `teams.<name>.webhook` | *required* | Incoming webhook URL |
| `teams.<name>.timeout_seconds` | `10` | Per-request timeout |
| `teams.<name>.format` | guessed | `adaptive` (Power Automate) or `messagecard` (legacy connector) |
| `groups.<name>` | — | List of destination names |
| `defaults.on_failure` | — | Destinations for every pipeline that declares none |
| `defaults.on_success` | — | Same, for successful runs |

`defaults` removes the need for a `notifications:` block on each pipeline. A
name that does not exist is a **load error**, not a send-time one — a typo here
would otherwise break alerting for every pipeline at once.

An unresolved `${VAR}` is a **warning**, not an error, and the destination is
skipped at send time. A webhook URL is a credential — keep it in the
environment or a `secrets:` file, never in YAML.

### `notifications` (pipeline level)

```yaml
pipelines:
  claim_pipeline:
    notifications:
      on_failure: [production_alerts, data_engineering]
      on_success: [data_engineering]
```

A bare list means **on failure**: `notifications: [critical]`. Group names work
anywhere a destination name does, and a destination named twice is notified
once.

Where `notifications.defaults` is set, a pipeline overrides it **per outcome**:
naming `on_failure` replaces the default for failures and leaves successes
inherited. The override replaces rather than merges, so a pipeline can narrow
who is paged — to alert the default *and* someone else, list both.

| Pipeline writes | Result |
| --- | --- |
| nothing | Inherits both defaults |
| `on_failure: [x]` | `x` on failure; the default `on_success` still applies |
| `on_success: []` | Successes silenced; the default `on_failure` still applies |
| `notifications: false` | Opts out of the defaults entirely — alerts nobody |

### `notify` (pipeline level, email)

```yaml
notify: [oncall@example.com]            # bare list means on failure

notify:
  on_failure: [oncall@example.com]
  on_success: [team@example.com]
```

Delivery uses the central SMTP settings, so a pipeline only lists *who* to tell.

---

## 14. Status Values

| Run status | Meaning |
| --- | --- |
| `queued` | created, not started |
| `running` | executing |
| `success` | every task finished acceptably |
| `failed` | at least one task failed |
| `timed_out` | a task or the pipeline exceeded its timeout |
| `cancelled` | cancelled by a user |
| `interrupted` | the owning process stopped before the run finished |

Task statuses are the same set plus `skipped` (disabled, false `run_if`, or an
unsuccessful dependency).
