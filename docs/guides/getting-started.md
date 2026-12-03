# Getting started

Follow this guide to deploy the demo, generate historical Lakehouse data,
and optionally run a bounded Eventhouse stream. It is written for first-time
operators, entry-level developers, and business analysts working with a
technical partner.

You do not need to know every Fabric term before starting. The
[plain-language glossary](glossary.md) explains the products, data layers, and
deployment terms used in this guide.

For deployment modes, generated files, reruns, existing workspaces, and
recovery, use the [deployment guide](deployment.md).

!!! tip "How to read the command examples"

    Replace values inside angle brackets, such as `<env>` or `<tenant-id>`,
    with values from your environment. In PowerShell, a backtick at the end of
    a line continues the same command. In macOS/Linux examples, a backslash
    performs the same job.

!!! warning "Cost and destructive operations"

    Deployment creates or updates Microsoft Fabric items and can consume
    capacity. `--recreate` destroys the selected workspace and every item in it.
    Use a dedicated demo workspace, confirm the tenant and workspace name, and
    review the dry-run plan before applying changes.

## What the supported path creates

Every entry point deploys the complete `full-demo` profile by default:
Eventhouse for live events, automated pipelines, required and extended
machine-learning outputs, the Power BI semantic model and report, the connected
twins report, Ontology, Data Agents, task flow, and the native Operations
Agent. After live tenant and capacity checks pass, the deployment creates or
validates the ontology and publishes those items automatically. Native
Planning stays excluded because it needs fixed credentials and starts billing
that cannot be cancelled. No profile deploys the destructive reset notebook or
starts the long-running stream automatically.

`standard` (no preview features) and `core` (Lakehouse and the eleven historical
setup notebooks only) are reduced inventories that you must select explicitly
with `--profile`. See the
[canonical workspace and profile inventory](workspace-inventory.md).

## 1. Check prerequisites

| Requirement | Why it is needed | Quick check |
| --- | --- | --- |
| Git | Clone the repository and resolve a dictionary revision | `git --version` |
| Python 3.11 or later | Run the bootstrap and `retail-setup` | `python --version` |
| Terraform 1.8 or later, below 2.0 | Provision or resolve Fabric resources | `terraform version` |
| Azure CLI | Required by the guided bootstrap and the default auth mode | `az version` |
| Fabric tenant and active capacity | Host the workspace, Spark, Eventhouse, and Power BI items | Confirm in the Fabric portal |
| Operator permissions | Create or update the workspace and its items, use the capacity, apply KQL, and start pipelines | Confirm with the tenant or capacity administrator |

The Windows and macOS/Linux wrappers can prepare Python and offer to install
Git, Terraform, and Azure CLI with a detected package manager. Install them
manually when the package manager cannot provide a supported package.

The lower-level deploy framework supports Azure PowerShell authentication for
Python Fabric clients, not for the Terraform provider. Use validated
`--skip-terraform` outputs or configure a provider-supported credential. The
guided bootstrap still checks for Azure CLI, so use the
[manual deployment path](deployment.md#authentication) for an Azure
PowerShell-only workstation.

### Capacity and Spark choice

The committed default disables the custom Spark pool. `core` and `standard`
use the workspace starter pool; `full-demo` selects the custom pool defined
in source. Before deployment, live preflight confirms that the capacity is active and large enough
for the requested Spark workers. The current full-demo minimum is F64.
Reporting profiles require at least 18 months of history so that the report and
machine-learning examples have enough seasonal context. Start with a small
store count, measure one setup run, and increase the size only when the
capacity has room.

## 2. Clone the repository

Clone the `1.4.0` release tag, or
[download the 1.4.0 archive](https://github.com/amattas/retail-demo/archive/refs/tags/1.4.0.zip)
and extract it. Do not deploy from `main`; it carries unreleased changes.

=== "Windows PowerShell"

    ```powershell
    git clone --branch 1.4.0 https://github.com/amattas/retail-demo.git
    Set-Location retail-demo
    ```

=== "macOS or Linux"

    ```bash
    git clone --branch 1.4.0 https://github.com/amattas/retail-demo.git
    cd retail-demo
    ```

Use a clean clone or review existing local deployment configuration before
continuing. Workspace-specific target values are stored in ignored local
environment files.

## 3. Choose a setup path

### Guided bootstrap

Use this path for a first deployment.

=== "Windows PowerShell"

    ```powershell
    .\scripts\setup.ps1 --workspace-name retail-demo-alice
    ```

=== "macOS or Linux"

    ```bash
    ./scripts/setup.sh --workspace-name retail-demo-alice
    ```

The wrapper performs these steps:

1. Activates the `retail-demo` Conda environment, creating it with Python 3.13
   if needed. Without Conda, it uses `.venv` in the repository with an
   installed Python 3.11+. If neither is available on Windows, it installs
   Miniforge and creates the Conda environment.
2. Checks Git, Terraform, and Azure CLI.
3. Installs `retail-setup`, version-locked Fabric libraries such as
   `azure-identity`, `azure-kusto-data`, and `fabric-cicd`, plus the SQL
   connectivity package supported by the operating system. The complete pinned
   package list is in `utility/requirements-deploy.txt`.
4. Collects the configuration: on the configuration page in the interface
   described below, or through prompts in plain mode.
5. Renders twelve workspace-specific notebooks: setup 01–11 plus
   `stream-events.ipynb`.
6. Deploys, if you chose it on the configuration page (the default) or passed
   `--deploy`. In plain mode, setup asks first.

On an interactive terminal, the full-screen setup interface opens as soon as
its own small package set (Textual, from the same hashed lock) is installed.
Only the Python environment, the tool check, and any tool installation run
before it in plain output.

The interface has two panes. The left column lists the setup phases and their
subtasks, with each one's status and duration. The right column streams the
live output. Step 3 runs there first. When the packages are installed, a
configuration page opens. It has:

- fields for the workspace, tenant, capacity, and item names, filled in from
  the workspace's saved settings;
- a profile picker that shows each profile's description;
- fields for the data volume, with a live record-count estimate;
- an **After configuration** choice: **Deploy to Microsoft Fabric** (the
  default) or **Stop after rendering notebooks**.

The Start button (**Configure and deploy** or **Configure only**) stays
disabled while any value is invalid or the settings combination is known to
fail a deployment. For example, a profile with required ML needs at least 18
months of history, and very large store and month counts can exceed Fabric's
12-hour notebook limit. Each problem is listed with what to change. Warnings,
such as a volume that may be slow on a small capacity, are shown in yellow and
don't block. When deploying, every deploy-plan step is
listed under **Deploy** as soon as the configuration is written. Approvals,
such as resetting an existing workspace or applying Terraform changes, open in
dialog boxes. Press `↑`/`↓` to show one step's output, `F` to switch between
that step and all output, and `Q` to quit.
The complete log is saved to `deploy/.generated/<env>/setup-<timestamp>.log`;
the live-output pane shows the path along its bottom edge. The log includes
everything from the pane, including output from before the configuration page.
Add `--plain` for line-by-line output. Setup uses plain output automatically
when the terminal isn't interactive.

If a step fails, it's marked in the left column, and its output stays
available: select it with `↑`/`↓`. A failed optional step doesn't stop the
rest of the deployment; a failed required step stops the steps that depend on
it. After fixing the cause, continue the deployment with
`retail-setup deploy --env <env> --resume` from the same Python environment, or
run setup again. Quitting with `Q` asks for confirmation, stops the running
command, and leaves any Fabric jobs that already started running.

On Windows and Linux, the locked dependency set includes `mssql-python` for
live Lakehouse freshness verification. If Microsoft ODBC Driver 17 or 18 is
already installed, readiness uses it. On macOS, install Microsoft ODBC Driver
17 or 18 separately.

To proceed directly to the deploy phase after configuration:

=== "Windows PowerShell"

    ```powershell
    .\scripts\setup.ps1 --workspace-name retail-demo-alice --deploy
    ```

=== "macOS or Linux"

    ```bash
    ./scripts/setup.sh --workspace-name retail-demo-alice --deploy
    ```

Useful bootstrap flags:

| Flag | Behavior |
| --- | --- |
| `--workspace-name <name>` | Names the Fabric workspace and derives its local environment key. In the interface, it pre-fills the configuration page. |
| `--profile <name>` | Selects `core`, `standard`, or `full-demo`; guided wrappers default to `full-demo`. |
| `--deploy` | Runs deploy after configure and render. |
| `--yes` | Accepts defaults without asking: skips the configuration page and pre-confirms gated deploy steps such as Terraform apply. |
| `--dry-run` | Previews setup-engine commands; the wrapper may still prepare or activate Python first. |
| `--skip-prereqs` | Skips package-manager installation of Git, Terraform, and Azure CLI. |
| `--verbose` | Shows full package-install output; commands are printed in either mode. |
| `--plain` | Uses line-by-line output instead of the full-screen setup interface. |
| `--recreate` | Deploys in destructive clean-slate mode. |

### Manually managed Python environment

Use this path when you want to run each command explicitly.

=== "Windows PowerShell"

    ```powershell
    py -3.11 -m venv .venv
    .\.venv\Scripts\Activate.ps1
    python -m pip install --require-hashes -r .\utility\requirements-deploy.txt
    python -m pip install --no-deps -e .\utility
    ```

=== "macOS or Linux"

    ```bash
    python3 -m venv .venv
    source .venv/bin/activate
    python -m pip install --require-hashes -r ./utility/requirements-deploy.txt
    python -m pip install --no-deps -e ./utility
    ```

## 4. Configure the target and data volume

Interactive configuration:

```powershell
retail-setup configure --workspace-name retail-demo-alice
```

Review these choices:

| Choice | Guidance |
| --- | --- |
| Workspace/environment | Use a dedicated workspace. The normalized workspace name becomes its local environment key; `retail-demo-alice` becomes `alice`. |
| Tenant | Use the Microsoft Entra tenant, or organization directory, that contains the Fabric capacity. |
| Capacity | The capacity supplies the computing resources for notebooks, pipelines, queries, and reports. It must be active and usable by the deploy operator. |
| Lakehouse | The Lakehouse stores historical and analytical tables. Keep the default name unless you are deliberately updating every checked-in reference. |
| Eventhouse and KQL database | Eventhouse stores optional live events, and KQL (Kusto Query Language) queries them. Use the same display name for both in this demo. |
| Profile and Spark pool | `core` and `standard` use the starter pool. `full-demo` validates and selects the custom pool. |
| Store type | `supercenter`, `grocery`, `hardware`, or `luxury`, or `custom` for a layout built for a business you name (see [Custom business layouts](#custom-business-layouts-preview)). The store type sets store traffic, hours, formats and online volume (see below). |
| History | `--months` defines a range ending yesterday. Reporting profiles use at least 18 months by default. |
| Store count and seed | Control scale and deterministic reproduction. |

The CLI shows an estimated record count before writing configuration.

Store types differ in how busy and how long their stores are open. Volumes are
per store at an average traffic multiplier; the generator varies each store
around them:

| Store type | Receipts per store-day | Average ticket | Opening hours | Store formats | Online orders |
| --- | --- | --- | --- | --- | --- |
| `supercenter` | 400 | $85 | 6-22, 7-23, or 24h | hypermarket, superstore, standard | 12% of orders |
| `grocery` | 280 | $55 | 6-22, 7-22, or 7-23 | superstore, standard, neighborhood, express | 15% |
| `hardware` | 180 | $95 | 6-21, 7-21, or 7-22 | superstore, standard, neighborhood | 20% |
| `luxury` | 40 | $3,000 | 10-19, 10-20, or 11-19 | boutique | 25% |

A custom layout takes its traffic from its average ticket, its hours from its
hourly traffic curve, and its online share and zones from its profile. If its
department weights would make most baskets a single big-ticket item (for example,
appliances weighted like a share of revenue), setup rebalances them toward
cheaper departments until the average ticket buys about two items, so
market-basket ML has product pairs to learn from.

Holidays and weather move daily traffic the same way in history and the live
stream. Each store type follows a US holiday calendar for its kind of store:

| Store type | Holiday behavior |
| --- | --- |
| `supercenter` (general merchandise) | Black Friday more than doubles traffic; closed on Thanksgiving and Christmas |
| `grocery` | Busiest the day before Thanksgiving and on July 3; open on Thanksgiving, closed on Christmas |
| `hardware` | Spring lift: Easter Saturday, Memorial Day weekend, Mother's and Father's Day; closed on Thanksgiving and Christmas |
| `luxury` | Valentine's Day, Black Friday and Christmas Eve lifts; closed on Thanksgiving and Christmas |

A custom layout counts as a grocer when most of its department weight is food,
as a home-improvement store when hardware, tools, building or garden
departments carry 40% of it, and as luxury when its average ticket is $500 or
more; anything else follows the general merchandise calendar. Online orders
peak on Cyber Monday and Black Friday. Weather is local and persists for
several days; snow-belt winters and southern storm seasons move traffic most.

Non-interactive example:

=== "Windows PowerShell"

    ```powershell
    retail-setup configure `
      --tenant-id 00000000-0000-0000-0000-000000000000 `
      --workspace-name retail-demo-alice `
      --capacity-name my-fabric-capacity `
      --lakehouse-name retail_lakehouse `
      --eventhouse-name retail_eventhouse `
      --kql-database-name retail_eventhouse `
      --store-type supercenter `
      --months 18 `
      --store-count 10 `
      --seed 42
    ```

=== "macOS or Linux"

    ```bash
    retail-setup configure \
      --tenant-id 00000000-0000-0000-0000-000000000000 \
      --workspace-name retail-demo-alice \
      --capacity-name my-fabric-capacity \
      --lakehouse-name retail_lakehouse \
      --eventhouse-name retail_eventhouse \
      --kql-database-name retail_eventhouse \
      --store-type supercenter \
      --months 18 \
      --store-count 10 \
      --seed 42
    ```

Configuration writes:

| Path | Purpose | Git status |
| --- | --- | --- |
| `deploy/config/deploy.yml` | Shared deployment defaults | Tracked |
| `deploy/config/environments/<env>.yml` | Workspace target overlay | Ignored |
| `utility/config/environments/<env>.yaml` | Environment-specific generation settings; legacy `utility/config.yaml` is a read fallback | Ignored |
| `utility/config/environments/<env>.customization/` | Custom business layout (`customization.json`) and its generated dictionaries | Ignored |

`configure` prints the derived environment key. Keep the local overlay out of
source control, and never add credentials or bearer tokens to configuration.

### Custom business layouts (preview)

Custom business layouts are a preview feature. Instead of a preset, you can
build the demo around a business you name, such as Kroger, Walgreens, or Home
Depot. GitHub Copilot drafts the layout **once**:

- departments, traffic and basket behavior, and price bands that match what the
  business sells
- fictional brands and product titles, lightly varied from the real ones (for
  example `Krogan Select` or `Huskee Tools`)
- a brand-inspired color palette
- the business's current logo, picked from Wikimedia Commons search results

You review a preview (palette, logo, departments, brands, sample products) and accept
it or ask for another draft. The accepted layout is saved per environment, and
every later step uses it without calling Copilot again:

- setup notebooks generate data from its products, brands, and profile
- the Power BI report, connected twins report, Fabric Apps, and planning sheets
  use its colors, including report page backgrounds
- report page headers show the logo, or the business name in the brand color
  when there is no logo; Fabric Apps show the logo in the sidebar and on the
  sign-in page, and their titles carry the business name
- the Fabric Apps list the layout's own stores and products, with the same IDs
  and names as the Lakehouse (presets get theirs too)

In the setup interface, choose **Custom business… (preview, needs GitHub Copilot)** under
**Store type**, enter the name, and select **Generate**. From the CLI:

```powershell
retail-setup customize --env alice --business "Kroger"
retail-setup configure --workspace-name alice --store-type custom-kroger
```

`configure --business "Kroger"` does both steps in one command. Use
`customize --regenerate` for a new draft, or `customize --from-spec <file>` to
reuse a saved `customization.json` without Copilot. Use
`customize --logo-file <file.svg>` to supply your own logo, or `--no-logo` to
show the business name only.

Requirements and limits:

- **GitHub Copilot is required for this option only.** You need a GitHub
  account with Copilot access, signed in through `gh auth login` (or a
  `GH_TOKEN`). Without one, choose a preset store type; nothing else in the demo
  uses Copilot.
- The installer does not install the GitHub Copilot SDK. It is installed from
  the hash-locked `utility/requirements-customize.txt` (same pins as the deploy
  lock, plus the SDK) the first time you generate a layout, after you confirm.
  Saved layouts and `--from-spec` never need it.
- Only the business name and the preset layouts are sent to Copilot.
- Generation takes about one to three minutes. Copilot output is validated; a
  draft that reuses a real brand name unchanged or breaks a data rule is sent
  back for correction, and generation fails after two repair attempts.
- Brand colors are adjusted for readable contrast. Status colors (good, warning,
  bad) keep their standard meaning.
- Logos come only from Wikimedia Commons, as SVG files. Copilot may choose only
  a file that its Commons search returned, and former logos are rejected. The
  file is sanitized (scripts, external links, and active content removed) and
  saved as `logo.svg` beside the layout, with its SHA-256 recorded in
  `customization.json`. Some businesses have no current logo on Commons (Kroger,
  for example, only has retired ones); their reports and apps show the name
  instead. Logos are trademarks of their owners. They are used only to brand
  your demo deployment and are never committed.
- Real-time dashboards are not themed; they are not deployed by this demo.

## 5. Render the notebooks

```powershell
retail-setup render --env alice
```

The command validates all substitutions before writing:

1. `setup-01-seed-dictionaries.ipynb`
2. `setup-02-generate-dimensions.ipynb`
3. `setup-03-generate-sales.ipynb`
4. `setup-04-generate-online-orders.ipynb`
5. `setup-05-generate-marketing.ipynb`
6. `setup-06-generate-returns-and-promotions.ipynb`
7. `setup-07-generate-store-activity.ipynb`
8. `setup-08-generate-inventory.ipynb`
9. `setup-09-attribute-marketing.ipynb`
10. `setup-10-publish-silver.ipynb`
11. `setup-11-build-gold.ipynb`
12. `stream-events.ipynb`

Output is written to `utility/out/<env>/`. The eleven setup notebooks are the
historical path. In `setup-pipeline`, notebooks 02 (dimension validation), 03,
04, and 05 run in parallel after 01. Notebooks 06, 07, and 08 run in parallel
after 03; 09 waits for 03 to 06. Each notebook runs its own stages concurrently
and passes outputs to later notebooks as `gen__*` tables in the Silver staging
schema.

Setup 10 checks invariants and publishes Silver atomically once 02 to 09
succeed. Setup 11 builds Gold inside `ml-required`, alongside model training,
because both read only Silver. The optional stream notebook is deployed
separately.

Rendering also records the configured history end date. During deployment, the
artifact builder uses that date to set the Power BI report's saved date filters
to the latest generated month, so the report opens on a period present in
that deployment's data.

## 6. Preview and deploy

Always preview the command plan:

```powershell
retail-setup deploy --env alice --dry-run
```

The dry run validates existing configuration and the Terraform authentication
boundary, but does not authenticate, contact Fabric, run Terraform, or prove
that the target exists. With `--skip-terraform`, it also validates the captured
outputs. Confirm the environment, workspace, Terraform variable file, notebook
groups, auth mode, and KQL target in the printed plan.

Run an interactive deployment:

```powershell
retail-setup deploy --env alice
```

Or pre-confirm the Terraform apply gate:

```powershell
retail-setup deploy --env alice --yes
```

For `core`, `--yes` only pre-confirms the Terraform apply gate; setup remains
an operator-run notebook sequence. For Reporting profiles, deployment still
runs and waits for the required setup and ML gates. `--yes` never bypasses
those gates.

See [Deployment](deployment.md) before using `--skip-terraform`, `--recreate`,
an existing workspace, Azure PowerShell authentication, or repeated
environment deployments.

## 7. Generate historical data

Choose one path.

### Core historical path

In the Fabric workspace, run setup notebooks 01 through 11 in order. This is
the smallest supported path and creates:

- **Silver (`ag`)**: cleaned, typed historical data, including seven descriptive
  dimensions, twenty business facts, and setup-run metadata. Timestamps are
  UTC; each store's time zone is in `dim_stores`.
- **Gold (`au`)**: ten business-ready summary tables used for analysis.

The names `ag` and `au` are the short schema identifiers used throughout this
demo. See [Data-layer terms](glossary.md#data-layer-terms) for more detail.

### Reporting profiles

`retail-setup deploy` automatically waits for `setup-pipeline` and
`ml-required` when `standard` or `full-demo` is selected. The required ML
validator must succeed before the semantic model and report publish. Use at
least 18 months of configured history. For `full-demo`, deployment then creates
or validates `RetailOntology_AutoGen`, publishes both Data Agents, writes the
complete workspace task flow, and verifies the persisted graph before
reporting success.

You can retry setup deliberately from the repository:

```powershell
python -m deploy.scripts.run_pipeline `
  --environment alice `
  --pipeline setup-pipeline `
  --auth-mode azure_cli `
  --wait
```

Monitor the exact Fabric run and retain its run ID.

## 8. Validate the selected workspace

Before using the demo:

1. Confirm the profile-selected inventory exists in the intended workspace.
   `core` includes a Lakehouse but excludes Eventhouse, KQL, ML, and Reporting.
2. Confirm setup notebooks or `setup-pipeline` completed successfully.
3. Confirm the `ag` and `au` schemas and expected tables are populated.
4. Inspect `setup_run_log`, the metadata table written by setup, and retain the
   successful run identifier.
5. For `standard` or `full-demo`, confirm the KQL database contains the selected
   tables, functions, mappings, and materialized views.
6. For a Reporting profile, confirm the semantic model is bound to the intended
   Lakehouse before opening the report.
7. Skip ML, ontology, agent, dashboard, or rule features that have not passed
   their separate readiness checks.

Local `validate_deployment.py` output validates generated files, not live
workspace usability. Run `retail-setup verify --env alice` after the
selected workloads, and use the [operations guide](operations.md) for evidence
and recovery.

## 9. Start an optional bounded stream

This step requires the `standard` or `full-demo` profile. The `core` profile
does not deploy Eventhouse or the stream notebook.

Open the deployed `stream-events` notebook in Fabric. Find the cell labeled
**Parameters**, change the values there, and then select **Run all**. Use a
bounded first run:

```python
source_rows_per_second = 0
sink = "eventhouse"
run_seconds = 180
kusto_uri = ""
kql_database = "retail_eventhouse"
```

`source_rows_per_second = 0` derives the stream's rate from your store count
and the historical volume, so the live data continues the history. Live store
events follow each store's local opening hours; set `volume_scale` (for
example `5.0`) for a busier short run.

!!! warning "Do not leave the first run unbounded"

    The source default is `run_seconds = 0`, which runs until manually
    stopped. Set a positive value such as `180` for the first run so
    that the notebook stops after three minutes.

Leaving `kusto_uri` blank makes the notebook resolve the KQL Query URI by
database display name in the current workspace. A bounded run groups
generated events every 10 seconds (a live run every 60 seconds,
`trigger_seconds`) and writes them directly to Eventhouse through the Fabric
Spark Kusto connector. It does not require Kafka, Event Hubs, or a
Fabric Eventstream.

Eventhouse receives data asynchronously, so the last event may appear shortly
after the notebook stops. Wait briefly, then verify recent rows with this KQL
(Kusto Query Language) query:

```kql
receipt_created
| where ingest_timestamp > ago(10m)
| summarize rows = count(), latest = max(ingest_timestamp)
```

`ingest_timestamp` is the time Eventhouse received the event. It is the best
field for checking whether the stream is currently arriving; the business
event time can be slightly earlier.

Proceed to incremental Silver and Gold transforms only after Eventhouse
shortcuts, source tables, and watermarks are ready.

## Next steps

- [Deployment](deployment.md): update, recreate, or troubleshoot the workspace.
- [Workspace and profile inventory](workspace-inventory.md): check exact
  counts, folders, support, and manual boundaries.
- [Deployed walkthrough](deployed-walkthrough.md): tour the deployed assets.
- [Presenter demo](demo-script.md): prepare a presentation with checked evidence.
- [Operations](operations.md): monitor freshness and recover failures.
- [Security controls](../design/security/controls.md): review the shared-demo
  baseline.
