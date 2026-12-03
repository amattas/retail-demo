# Deployment framework

## Current order

The supported deploy orchestrator is `retail-setup deploy`.

```mermaid
flowchart LR
    Resolve[Resolve manifest profile]
    Preflight[Validate profile preflight]
    Config[Generate environment config]
    TF[Terraform init/apply or resolve existing outputs]
    StageInfra[Stage infrastructure without Reporting]
    PublishInfra[Publish infrastructure]
    KQL[Build and execute ordered KQL script]
    Setup[Wait for setup-pipeline]
    RequiredML[Wait for ml-required + validator]
    StageReporting[Stage Reporting]
    PublishReporting[Publish Reporting]
    ExtendedML[Run selected post-Reporting ML]
    RefreshSQL[Synchronize Lakehouse SQL endpoint metadata]
    Validate[Validate publication]
    Ontology[Create or validate ontology]
    Agents[Publish Data Agents]
    TaskFlow[Deploy and read back complete task flow]
    FinalVerify[Verify complete readiness]

    Resolve --> Preflight --> Config --> TF --> StageInfra --> PublishInfra --> KQL
    KQL --> Setup --> RequiredML --> StageReporting --> PublishReporting
    PublishReporting --> ExtendedML --> RefreshSQL --> Validate --> Ontology
    Ontology --> Agents --> TaskFlow --> FinalVerify
```

Local and live preflight run before Terraform destroy/apply, item publication,
or KQL changes. Local preflight validates source and state contracts.
The orchestrator invokes it with `--source-only` to check
committed notebook inputs before rendering; it does not require a prior
rendered output set. Explicit rendered-output validation resolves
`utility/out/<env>/`, not the shared legacy output directory.
Live preflight uses documented Fabric APIs to validate tenant
switches and capacity state, size/tier (SKU), region, and Spark sizing.

Deployment passes `--resume-capacity` to live preflight. Its active-capacity
fast path is read-only; paused capacity may be resumed through Azure Resource
Manager after resolving the configured capacity name. An explicit
`workspace.capacity_resource_id` bypasses discovery. Otherwise, the configured
subscription is searched, or all accessible subscriptions owned by the
configured tenant are enumerated. All pages and subscription ownership must
be validated, and exactly one capacity name match must remain. An inaccessible
page or subscription cannot be skipped to produce an apparently unique match.
Only `Microsoft.Fabric/capacities` F-SKU resources in `Paused` or `Suspended`
are resumed, with API version `2023-11-01`. Identity/name/subscription
mismatches, inactive trial/Premium capacities, and ambiguous Fabric lookup
results fail before the resume request. Fabric `Inactive` alone is not proof
of an ARM paused state.

Resume uses a separate ARM token for the configured tenant/authentication
mode, submits at most one POST, honors asynchronous operation headers and
`Retry-After`, and polls resource and Fabric states with a bounded wait.
HTTP 429 GET responses honor `Retry-After` within that deadline, including
discovery and operation polling. POST retries are not introduced by throttling.
Lost POST responses and conflicts trigger state reads, not blind repeat
mutations. Polling URLs must remain on the trusted HTTPS ARM host.
Resuming restarts billing; no scale, assignment, creation, or later automatic
pause is performed. Default wait is 600 seconds. Standalone live preflight
without the flag, deploy dry runs, and readiness remain nonmutating.
`deploy --resume` reexecutes live preflight even when the prior run recorded it
as successful, while retaining completed setup/ML steps.
Before publication, target-access validation also proves that captured
workspace IDs match managed state and resolve to the configured live workspace
for the deployment operator.

The CLI saves `terraform.tfplan` and validates its JSON resource changes before
apply confirmation. Review that file with `terraform show`; the plan guard
captures its subprocess output rather than displaying a human-readable diff.
Apply consumes that exact saved plan
with `-auto-approve`; it does not recalculate an unreviewed plan. Deletion or
replacement of `fabric_workspace`, `fabric_lakehouse`, or `fabric_eventhouse`
fails the normal plan guard. Intentional destructive changes require the
explicit `--recreate` workflow, including its destroy confirmation.

### Custom business layouts

When the environment selects a custom store type (`custom-<slug>`), the plan
adds `upload-custom-dictionaries` after the infrastructure publication and
before the setup pipeline. Report-staging `build_artifacts` runs receive
`--customization <spec>`. Theming is applied to staged copies only and never
changes source files. `retail_setup.customization.theme.derive_theme` turns
the saved palette into tokens, adjusting lightness until text pairs meet WCAG
AA (accent and muted text ≥ 4.5:1, headings ≥ 7:1 on white).

| Surface | Mechanism |
| --- | --- |
| Main Power BI report | Every hex literal, including colors inside the theme's embedded SVG page wallpaper, is remapped through `fabric/powerbi/theme-color-roles.json`; the registered custom theme gets brand `dataColors`; page headers are branded (below) |
| Connected twins report | Same remap and header branding, plus a registered `BrandTheme.json` custom theme; page backgrounds take a light brand tint |
| Fabric Apps | `--cp-*` CSS overrides appended to the staged `main.css`, a branded `<title>`, `VITE_BRAND_NAME` so in-app titles read "<Business> <App>", and the logo as staged `src/assets/brand-logo.svg`, which the app bundles for the sidebar and sign-in page when present |
| Plan sheets | Canvas wallpaper tinted with the brand surface color |

Page headers are the `*_header` textboxes. Their title loses the trailing
"— SmartRetail Live" or "— retail-twins" suffix. With a logo, the spec's
`logo.svg` is registered as the `BrandLogo.svg` image resource and an image
visual (`<header>_brand_logo`) fills the left of the header: as tall as the
header, about 56 px of logo height, 56-180 px wide and at most a quarter of the
header, scaled to fit. The title moves right by that width plus 16 px. Without
a logo, the title starts with the business name in the brand accent color and a
muted separator ("Kroger · Executive Cockpit"). Either way, a title whose
estimated width no longer fits on one line is shrunk to fit, down to 14 pt.
`build_artifacts --customization` reads `logo.svg` beside the spec and
`deploy_twins`/`deploy_fabric_app` read it from the environment's customization
folder; each verifies the recorded SHA-256 first.

The Fabric Apps' stores and products follow every layout, preset or custom.
`deploy_fabric_app` writes the environment's catalog
(`retail_setup.app_catalog`) to each staged app's `src/data/catalog.json`,
which the app bundles in place of its built-in sample. The catalog is built
from the same `generation/dimension_rows.py` code and the parameters the setup
notebooks receive (store type, store count, seed, and the preset or
materialized custom dictionaries; other settings at their defaults), without
Spark. It holds the first 10 `dim_stores` rows and about 36 `dim_products`
SKUs (every weighted department, then more for heavier departments, best
sellers first) with their exact `ID`, names, brand, company, department, sale
price and cost. A Spark test checks it against `generate_dimensions`.

The role map assigns each report color a role (`accent`, `secondary`,
`heading`, `muted`, `border`, `surface`, `data_1`-`data_8`), a tint of a role
(`accent~0.86` is the accent blended 86% toward white; used for wallpaper and
page backgrounds), or `fixed`
(canvas white, black text, good/warning/bad status colors, and the wallpaper's
alpha mask). A report color
without a role fails staging, and
`tests/deploy/test_customization_theming.py` fails when a report gains an
unmapped color. Base Microsoft themes are not modified. Real-time dashboards
are design-only query catalogs and are not themed.

## Command modes

| Mode | Exact behavior |
| --- | --- |
| `--dry-run` | Validates existing configuration and the Terraform/Python authentication boundary, then prints the plan without subprocess execution or live target access. With `--skip-terraform`, it also validates captured outputs. |
| `--yes` | Pre-confirms gated Terraform steps and existing-workspace handling; it never skips required pipeline gates. |
| `--skip-terraform` | Omits Terraform only after captured outputs match the selected environment, workspace, resource names, and non-placeholder IDs. |
| `--resume` | Reuses a compatible incomplete journal's contiguous `SUCCEEDED` prefix, then retries from the first other state. |
| `--recreate` | Deletes the Terraform-managed workspace (Fabric deletes its items with it), polls Fabric until the workspace name is absent (bounded at 180 seconds), then applies and publishes. |

The recreate destroy first removes the Lakehouse, Eventhouse, Spark pool,
Spark settings, and role assignments from Terraform state, and then destroys
only `fabric_workspace.main`. Destroying those items one by one fails once
other items depend on them. For example, Fabric refuses to delete an
Eventhouse referenced by the ontology, Operations Agent, querysets, or
shortcuts. Deleting the workspace removes everything at once. When the
workspace is reused through `existing_workspace_id`, Terraform doesn't own it,
so the managed items are destroyed individually as before. Terraform runs with
`-input=false`.

`--recreate` and `--skip-terraform` are mutually exclusive. A normal
interactive run detects an existing workspace by display name and offers
update-in-place or recreate. `--yes` skips that prompt.

`--resume` cannot be combined with `--dry-run` or `--recreate`. The environment,
targets, profile, manifest hash, ordered step IDs, and content/command
fingerprint must match. The fingerprint covers deployment sources, selected
configuration, dictionary files, and ordered commands. Legacy journals without
the required plan/fingerprint fields are rejected; compatibility is never
assumed. Failed, degraded, skipped, or pending steps do not
extend the reusable prefix. Completed runs cannot be resumed. An interrupted
recreate preserves its prior recreate target identity only when every prior
step through `deletion-wait` succeeded. An unfinished destructive phase refuses
automatic resume; explicit operator review and restart are required.

Pipeline gates persist one bounded evidence document immediately after a
successful submission and before polling. The document contains only exact
workspace/pipeline/run correlation, `Location`, status, and timestamps. A
compatible `RUNNING` gate is resumed by polling that exact `Location`; the
orchestrator never submits a replacement. Completed evidence is adopted,
active evidence remains awaited, and terminal failure remains failure.
Monitor timeout is a resumable local outcome and does not cancel or classify
the remote Fabric run as failed. Ambiguous POST outcomes reconcile only one
exact-pipeline run in the request window; zero or multiple candidates fail
closed.

Before retrying a pending apply, resume regenerates and checks the saved plan.
Before retrying a pending item-publication phase, it rebuilds that phase's
staging, including post-ontology artifacts. A successful build record does not
prove that temporary local files remain intact. Resume is not a substitute
for live target validation or readiness evidence.

### Operator recovery

When deploy runs interactively (a terminal or the setup interface) without
`--yes`, a failed step asks what to do next. Steps already running continue
while the question is open; no new step starts until it's answered.

| Step | Choices |
| --- | --- |
| Required | **Retry**, **Skip**, or **Stop** |
| Optional | **Retry**, **Continue**, or **Stop** |

- **Retry** returns the step to `PENDING` and schedules it again.
- **Skip** records the step as `SKIPPED`. Every step that depends on it,
  directly or through another blocked step, is then skipped with `blocked_by`
  naming the steps it was waiting for. The setup interface shows those steps
  as **not runnable** (`BLOCKED`). Steps that don't depend on the skipped step
  still run.
- **Continue** keeps the optional failure, which leaves the run `DEGRADED`.
- **Stop** lets running steps finish, starts nothing new, marks every pending
  step skipped, and exits with code `5`.

Retry is withheld for a pipeline gate whose evidence can't be read or whose
recorded Fabric run hasn't reached a terminal status (`Failed`, `Cancelled`,
`Deduped`, or `Skipped`), because retrying could submit a second run while the
first is still active. A skipped required step makes the journal `FAILED`, and
deploy exits with code `6`. Use `--resume` to run the skipped and blocked steps
after fixing the cause. Under `--yes`, or without an interactive terminal,
nothing is asked: a failed required step blocks its dependents, independent
steps still run, and deploy exits with the failed step's code.

## Workspace-scoped environments

`configure` derives one environment key from the Fabric workspace name. It
lowercases the name, converts punctuation and spaces to hyphens, and omits a
leading `retail-demo-` prefix. For example, `retail-demo-alice` becomes
`alice`.

Each key owns one ignored target overlay and one ignored generated directory.
The overlay contains operator-specific tenant, capacity, workspace, and
optional existing-item identifiers. The tracked `deploy.yml` contains shared
defaults only. After Terraform, `fabric-cicd` targets the validated workspace
ID rather than resolving a potentially duplicate display name.

## Generated files

| Path | Role | Tracked |
| --- | --- | --- |
| `deploy/config/environments/<env>.yml` | Workspace-specific target overlay | No |
| `utility/config/environments/<env>.yaml` | Environment-specific generation settings; legacy `utility/config.yaml` is a read fallback | No |
| `utility/out/<env>/` | Rendered notebooks and render manifest | No |
| `deploy/.generated/<env>/terraform.tfvars` | Terraform input rendered from merged YAML | No |
| `deploy/.generated/<env>/terraform.tfplan` | Saved, guarded Terraform plan applied after confirmation | No |
| `deploy/.generated/<env>/terraform.tfstate` | Local Terraform backend state | No |
| `deploy/.generated/<env>/.terraform/` | Terraform backend and provider data | No |
| `deploy/.generated/<env>/fabric-cicd/config.yml` | Publication environment and item scope | No |
| `deploy/.generated/<env>/fabric-cicd/parameter.yml` | Workspace, item, OneLake, KQL, and agent rewrites | No |
| `deploy/.generated/<env>/terraform-output.json` | Captured live identifiers | No |
| `deploy/.generated/<env>/database.kql` | Combined ordered KQL script | No |
| `deploy/.generated/<env>/capacity-sizing.json` | Fresh, non-secret live capacity evidence and derived custom Spark pool bounds | No |
| `deploy/.generated/<env>/deploy-run.json` | Atomic step/status journal for the latest deploy run | No |
| `deploy/.generated/<env>/run-history/<hashed-run-id>.json` | Prior journal archived before a different new/resumed run replaces the latest journal | No |
| `deploy/.generated/<env>/pipeline-evidence/<step-id>.json` | Bounded exact pipeline item/run/Location/status evidence used for reattachment | No |
| `deploy/.generated/<env>/artifact-inventory-<phase>.json` | Validated manifest/profile/count/folder inventory for one publication phase | No |
| `deploy/.generated/<env>/readiness-report.json` | Redacted profile-aware live evidence | No |
| `deploy/.generated/<env>/workspace/` | Staged Fabric items for every publication phase | No |

Terraform receives an environment-specific `TF_DATA_DIR` and local backend
path. Parallel Terraform operations therefore cannot select or mutate another
workspace's state. The orchestrator also isolates generation configuration,
rendered output, and staging, including post-ontology staging, by environment.
Do not run concurrent deploys against the same environment; different local
paths are not a distributed lock on a shared Fabric target. Lower-level build
helpers may retain legacy defaults, so use the orchestrator for isolation.
The supported state path is a local backend; remote-backend coordination and
distributed serialization across separate pipelines/manual writers remain
external design and validation gates.

A legacy `deploy/terraform/terraform.tfstate` with no environment-local state
fails preflight. The operator must verify its workspace ownership and move it
to exactly one `deploy/.generated/<env>/terraform.tfstate` path.

If environment-local state exists, preflight reconciles its profile, resource,
and target-output signals with `terraform-output.json`. Missing profile
evidence, missing captures, or stale identities fail closed even when the state
currently has no managed instances. A downgrade that would remove a
profile-controlled Eventhouse or custom Spark pool requires explicit
`--recreate`; absent evidence never authorizes deletion.

For custom-pool profiles, live preflight derives sizing from the resolved
capacity SKU before Terraform configuration generation. Supported SKUs are
`F<n>` and `FTL<n>`. Base Spark capacity is 2 vCores per CU; the framework
reserves 25%, divides the remaining vCores across the root notebook producers
in `ml-required.DataPipeline`, and uses 8-vCore Medium nodes. Per-session
maximum nodes are
`floor(floor(CU * 2 * 0.75) / (producer_count * 8))`, clamped to 2–16; the
minimum is 2. A capacity that cannot provide a driver plus executor to every
producer fails closed. Burst capacity is excluded from the calculation.

Config generation validates the evidence environment, configured capacity
identity, SKU arithmetic, producer count, integer bounds, and deployment-run
freshness. The journal stores the stable sizing identity. A resumed run
regenerates and replans when sizing changes before apply; sizing drift after a
successful apply requires a new plan and cannot be adopted by resume. Starter
pool profiles do not require or consume capacity evidence.

## Authentication boundary

Azure CLI mode is shared by the Python clients and Fabric Terraform provider.
The CLI tenant is validated before mutation, and Terraform receives an
explicit `tenant_id`.

Azure PowerShell mode applies only to Python Fabric clients. Terraform
apply/destroy is rejected before command execution unless exactly one
provider-supported service-principal secret/certificate, OIDC, or
managed-identity credential is configured. Otherwise the operator must use
validated prior outputs with `--skip-terraform`. In this mode the provider's
Azure CLI fallback is disabled, preventing an unrelated CLI context from being
used silently; conflicting provider tenant variables are rejected.

## Manifest authority and executable profiles

`contracts/retail-demo.json` defines stable asset IDs/descriptions, support
metadata, dependencies, profile-to-existing-asset/group selection, expected
publication counts/folders, canonical commands/prerequisites, and readiness
expectations. Physical item and schema definitions remain in `deploy/config/deploy.yml`,
`deploy/scripts/build_artifacts.py`, and the source folders. Manifest source
pointers are validated rather than used to duplicate physical schemas.

Resolution computes dependency closure and rejects unknown, cyclic, or
unclassified selected assets. Pipeline selection is exact and independent of
notebook references. All profiles exclude the destructive `reset` group.

| Profile | Assets | Groups | Pipelines | KQL scripts | Publication behavior |
| --- | ---: | --- | ---: | ---: | --- |
| `core` (explicit selection) | 1 | `setup` | 0 | 0 | Lakehouse shell and eleven rendered historical setup notebooks; no Eventhouse, Reporting, ML, stream, preview, task flow, or custom pool |
| `standard` | 8 | `setup`, `core`, `stream`, `ml-required` | 5 | 6 | Supported real-time/streaming plus fail-closed required ML/Reporting path; starter pool and no preview features |
| `full-demo` (manifest default for every entry point) | 14 | standard groups plus `ml-optional`, `ml-experimental`, `ontology`, `utility` | 7 | 6 | Required Reporting gate plus post-Reporting extended ML and advanced/preview features except reset |

The exact initial infrastructure/Reporting counts are `5+0`, `30+2`, and `40+2`
respectively. They and the workspace-folder sets are validated while staging;
every staged `.platform` description is projected from the selected manifest
asset. See the canonical
[workspace inventory](../../../../guides/workspace-inventory.md).
Checked-in Data Agent `.platform` files may retain nonempty agent-specific
summaries distinguishing semantic-model and ontology scope. This source
metadata exception does not change staging's manifest-description projection
or exact description contracts for other artifact types.
The prior `IMP-008` profile blockers are removed because the required path is
now executable and fail-closed. Full-demo checks Ontology/Data Agent tenant
switches with the admin tenant-settings API and validates the selected
capacity with the capacities API. Settings changes remain administrator-owned
because Fabric publishes no tenant-settings update API.

The manifest marks `full-demo` as the default, so the guided wrappers,
`scripts/setup.py`, and direct `retail-setup` commands all deploy it unless
`core` or `standard` is selected explicitly. Configuration enables the
connected twins report and the native Operations Agent by default for any
Reporting profile; native Planning stays excluded unless `include_plan` is
set. The operations-only publication step is non-required, so a Fabric
rejection of the agent degrades the deployment instead of failing it.

Committed schedules stay disabled in source. Deployment configuration
(`schedules`) switches them on when staging pipeline definitions, and readiness
compares live schedules with that configured state. `daily_maintenance` defaults
on; `streaming_data_load` defaults to `stream.start_after_deploy`, so a started
stream is always moved to Silver before Eventhouse retention purges it. `stream.start_after_deploy` (default
off) submits one `stream-events` run after readiness and never duplicates an
active run. Dashboard templates
and rule definitions remain manual sources even though full-demo classifies
them in its logical inventory.

## Two-phase Reporting publication

For `standard` and `full-demo`, the orchestrator:

1. stages and publishes infrastructure, notebooks, experiments, and pipelines
   without the `Reports` and `Semantic Models` folders;
2. waits for `setup-pipeline` to complete;
3. starts `ml-required`; Gold (`setup-11`) and four producers run first,
   segmentation and churn run once that wave finishes, and the validator
   joins all seven successful activities before the pipeline can complete;
4. stages and publishes the semantic model and report only after status
   `Completed`;
5. runs any selected optional/experimental pipelines after Reporting;
6. synchronizes Lakehouse SQL endpoint metadata so newly written tables become
   visible to SQL and Power BI clients.

`setup-pipeline`, `ml-required`, `ml-optional`, and `ml-experimental` each
declare `concurrency: 1` to prevent overlapping duplicate runs. The
required-ML producers and `setup-11` retry once after 10 minutes: each is an
idempotent overwrite that holds its writer lock in `ag._job_locks`, and the
wait lets a crashed attempt's 15-minute lease expire. Activity retries stay
inside the same pipeline run, so the deploy still adopts and awaits that one
run. `15-validate-required-ml-contract` keeps a bounded retry of two attempts
at 120-second intervals and a one-hour timeout.

The required pipeline's final activity is
`15-validate-required-ml-contract`. A missing, empty, schema-incompatible,
duplicate, invalid, or temporally incomplete required output fails the
pipeline. Skipped, failed, cancelled, deduplicated, timed-out, or unknown run
states all fail closed and leave Reporting unpublished. Optional and
experimental failures mark the journal `DEGRADED` but do not retract required
Reporting.

Phased Reporting profiles reject `deployment.unpublish_skip: false`.
Unpublishing from a partial infrastructure or Reporting stage could otherwise
delete healthy items absent from that stage. This setting is a configuration
safety check, not permission to skip the required publication gates.

SQL endpoint metadata synchronization is also optional at the step level. A
failure marks the journal `DEGRADED`; the later readiness check still fails
closed if any required Reporting table is unavailable.

## Workspace folder mapping

| Asset | Workspace location |
| --- | --- |
| All notebooks, including setup, stream, ML and case preparation | `Notebooks` |
| All Data Pipelines, including `setup-pipeline` | `Pipelines` |
| Reports, including connected twins | `Reports` |
| Semantic models | `Semantic Models` |
| ML experiment shells | `ML Experiments` |
| Data Agents (post-ontology only) | `Data Agents` |
| Lakehouses | `Lakehouses` |
| Eventhouses | `Eventhouses` |
| Bundled KQL querysets | `KQL Querysets` |
| Ontologies | `Ontologies` |
| Independently movable graph models | `Graph Models` |
| Fabric Apps | `Fabric Apps` |
| Independently movable SQL databases | `SQL Databases` |
| Operations Agents and Plans, when published | `Operations Agents`, `Plans` |

`deploy/scripts/workspace_folders.py` owns the shared object-type policy.
Staging uses that policy, and the final deploy step reconciles native and
Terraform-created items against the live folder inventory. Standalone
publishers also reconcile after success. Those publishers run in parallel, so
each reconciliation holds the per-environment
`deploy/.generated/<env>/.workspace-folders.lock` file lock. Two publishers
therefore never create the same folder or move the same item at once. If
creating a folder still returns `409 Conflict` (for example, a folder created
in the portal meanwhile), the folder list is reread and the existing top-level
folder is used. Moves preserve item IDs and
task-flow bindings; they do not run notebooks or change data. Only empty
retired `Setup`, `Streaming`, `Reporting`, and `ML` folders are removed.

Fabric requires managed child items to move with their parent. SQL endpoints
therefore remain beside their Lakehouse, SQL database, or Fabric App; KQL
databases remain beside their Eventhouse. Any additional children returned by
the move API stay with their parent. They are reported as managed exceptions,
not moved independently.

Terraform owns Eventhouse/KQL database resources. The staging process does not
publish `.platform`-only Eventhouse shells. The reset notebook has a physical
source but no automatic profile stages it.

## Item types

The resolver derives `item_types_in_scope` from the selected assets:

- `core`: `Lakehouse`, `Notebook`
- `standard`: core plus `SemanticModel`, `Report`, `KQLQueryset`,
  `DataPipeline`, and `MLExperiment`
- `full-demo`: standard plus `DataAgent`

The configured broad list is an available-type allowlist, not an instruction to
publish every type. A selected type absent from that allowlist fails
resolution.

## Parameter rewrites

Generated `parameter.yml` rules rewrite:

- OneLake and Direct Lake source identifiers;
- KQL database item IDs and query URIs;
- semantic-model connection IDs where configured;
- Data Agent workspace, semantic-model, and ontology item IDs.

Pipeline staging replaces same-workspace notebook references with each
notebook's deterministic logical ID and the default-workspace sentinel.
`fabric-cicd` resolves those values natively during publication, avoiding
generated per-notebook parameter rules.

Bulk publish is not enabled by default because the upstream bulk import API
remains experimental. Since `fabric-cicd` 1.4.0, bulk mode also resolves dynamic
replacement variables (such as the Data Agents' `$items.Ontology.<name>.$id`),
so that is no longer a blocker; enabling it would still need a live full-demo
post-ontology proof.

## KQL application

`deploy/scripts/apply_kql.py` concatenates only the ordered KQL files selected
by the profile into one outer database-script payload and can execute it
against the resolved KQL database with the Kusto Python SDK. Executing KQL
without an environment/profile inventory is unsupported. Core selects no KQL.

The required target is the configured KQL database, not a hard-coded default.
The current topology uses the default database created with the Eventhouse and
therefore requires the same display name. Artifact staging rewrites only the
known shortcut, ontology, stream, and queryset target names in generated
copies. Both credential modes receive the configured tenant. Live Azure
PowerShell and renamed-target verification are tracked by
[IMP-001](../../../requirements/modules/deployment/backlog.md#imp-001).

## Task flow and ontology timing

The orchestrator supplies Terraform output to task-flow deployment, so the
workspace, Lakehouse, Eventhouse, and KQL database bind by resolved ID.
Published items not owned by Terraform still bind by type and display name.
`--workspace <name-or-id>` remains an alternative target, but deployment still
requires matching `--environment` and `--profile full-demo`; unscoped legacy
task-flow deployment fails.

Ontology creation is separate from `setup-pipeline` and the required Reporting
gate, but it completes automatically later in the same `full-demo` deploy.
The orchestrator starts the deployed `30-create-ontology` notebook on every
full-demo deployment. The notebook updates an existing ontology in place or
creates it when absent, requires the derived-graph definition rebuild to
succeed, and then the orchestrator waits for both terminal notebook success
and exactly one stable ontology item.

The next phase publishes both Data Agents and deploys the source-controlled
task flow. Before mutation, source coverage must include every selected
full-demo artifact. After mutation, the metadata service is read back and all
14 tasks, 60 item bindings, and 14 edges must match exactly.

The recovery command reruns the same idempotent phase:

```powershell
retail-setup post-ontology --env <env>
```

This command creates the ontology when absent, rejects duplicate ontology
items, stages and publishes Data Agents, deploys and reads back the task flow,
and runs complete readiness verification.

Task-flow deployment fails before publication when any selected reference is
unresolved; it never publishes a silently partial graph. Normal full-demo
deployment and the recovery command use the same completion path.

Task-flow publication currently relies on Fabric/Power BI metadata behavior
that is not a stable public source-control item contract.

## Failure semantics

- Required initial plan and ontology/task-flow completion commands fail their
  respective run.
- Blockers, missing selected sources, invalid pipeline references, disabled
  tenant switches, unsuitable capacities, and unsafe profile downgrades fail
  before mutation.
- For gated profiles, setup and required ML are mandatory exact-run terminal
  gates. `--yes` suppresses prompts but never skips either gate.
- Post-Reporting optional/experimental ML failures are recorded and execution
  continues.
- The orchestrator executes an explicit dependency graph with separate resource
  limits: one Spark-heavy step and up to four non-Spark/API steps by default.
  Required failures prevent descendants from starting; optional failures do
  not cancel independent siblings. Final task-flow publication, folder
  reconciliation, and readiness wait for every selected branch to become
  terminal.
- SQL endpoint metadata synchronization failures are recorded as optional
  degradation. Required-table visibility is checked again by readiness.
- Recreate polls every visible Fabric workspace page and fails closed on timeout
  or malformed pagination before Terraform apply.
- `deploy-run.json` records `PENDING`, `RUNNING`, `SUCCEEDED`, `DEGRADED`,
  `SKIPPED`, and `FAILED` step states plus overall `RUNNING`, `SUCCEEDED`,
  `DEGRADED`, or `FAILED`. It stores no raw command output, environment
  variables, tokens, or tenant identifiers and redacts credential-like
  exception text.
- Before a new or resumed run replaces the latest journal, the prior journal
  is atomically archived under `run-history/`, using the SHA-256 hash of its
  run ID as the filename. Latest-journal replacement happens only after that
  archive write succeeds. In-run status updates do not create history copies.
  Archive and latest files are separately atomic, not a distributed transaction.
- Local deployment validation checks generated files only; it does not query
  live item, binding, run, or data readiness.

An overall `DEGRADED` result means the required workspace is usable, but one or
more optional capabilities have failed or unknown evidence. Operators inspect
the linked readiness report before presenting those optional capabilities.
`FAILED` means a required capability is not ready.

Standard and full-demo run the profile-aware live verifier after their
pipeline gates. Full-demo verification runs after automatic ontology,
Data Agent, and exact task-flow completion. Verification is read-only: it does
not trigger a second pipeline. Required failed/unknown evidence fails deployment; optional
failed/unknown evidence marks the journal and linked readiness report
`DEGRADED`. Operators may explicitly trigger the profile's post-publish
pipeline only with `retail-setup verify --env <env> --run-pipeline`.

The verifier, report, and local contracts are implemented. Historical
full-demo evidence predates these changes. Fresh readiness-consistency and
remote smoke tests remain open, along with recent manual-stream evidence under
[IMP-013](../../../requirements/modules/operations/backlog.md#imp-013).

## Evidence

- `utility/src/retail_setup/cli/main.py`
- `deploy/scripts/build_artifacts.py`
- `deploy/scripts/deploy_config.py`
- `deploy/scripts/apply_kql.py`
- `deploy/scripts/taskflow.py`
- `deploy/scripts/run_pipeline.py`
- `deploy/scripts/fabric_runtime.py`
- `deploy/scripts/verify_readiness.py`
- `tests/deploy/`
