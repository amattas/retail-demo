# Retail Operations (Fabric Apps examples)

One Rayfin SDK codebase that ships as **two standalone Fabric Apps**. Each
build contains one app, selected by `VITE_APP_VARIANT`:

| Fabric App item | Variant | Pages (routes) |
| --- | --- | --- |
| `retail-approvals` (titled **Merchandising & Replenishment**) | `merchandising` | **Merchandising** (`/merchandising`): store, category, supplier, search and period filters; sales, gross profit, in-stock rate and attention KPIs; a this-period versus previous-period trend (in-stock %, sales or gross profit; daily, weekly or 4-weekly); a sortable item table with days of cover, stock status, CSV export, and a **Propose** action per item. Filter combinations can be saved as private views. **Replenishment approvals** (`/approvals`): submit draft replenishment proposals and approve or reject other planners' proposals, with pending/decided queues and append-only decisions. |
| `retail-promotions` | `promotions` | **Promotion studio** (`/promotions`): choose a product, store, dates, discount and assumed unit uplift to see promoted price, revenue, gross profit, discount investment and the uplift needed to break even. Scenarios are saved privately and compared side by side. |

Merchandising and approvals share one item and database, so a planner can raise
a replenishment proposal straight from an item. **Propose** pre-fills the form
from the item's sample evidence: across all stores it starts with the store
that has the least days of cover (a filtered store is used as-is), proposes
enough units for 14 days of the period's average daily sales, and writes the
on-hand units, days of cover, and in-stock rate into the rationale. Changing
the store redrafts both; the planner can edit them before submitting. The
proposal then waits in **Replenishment approvals** for a different reviewer.

The combined app keeps the `retail-approvals` item name because that item has
held the proposals and decisions since the first deployment; its data carries
over. Workspaces deployed before the merge also have a `retail-merchandising`
item; the deploy step reports it as retired and leaves it for you to delete
(only its private saved views are lost).

Without `VITE_APP_VARIANT` (local development and the design preview), one
build contains every page side by side. Each deployed app stands alone, with
its own sign-in, item, and app-managed SQL database; the two apps do not link
to or depend on each other. The deployed bundle reads `rayfin.config.json`,
which `rayfin up` writes for each item, so the same source serves both apps.

Both apps deploy the same four-entity data model for simplicity; each app uses
only its own tables.

The approvals app moves the decision demo's draft approvals into durable,
identity-bound storage. It addresses the gaps tracked by `THREAT-009` and
`SEC-012`:

| Local `app/` demo today | This Fabric App |
| --- | --- |
| Local proposal records in `proposals_store.json` | SQL database in Fabric, managed by the app |
| No per-user identity; approval is a button | Fabric SSO (Microsoft Entra ID); the reviewer is the signed-in caller |
| Best-effort Eventhouse telemetry | Append-only `ApprovalDecision` rows: Data API Builder grants only `read` and `create`, with no update or delete |

Proposals are synthetic drafts. Nothing is ordered, and no ERP or Plan
writeback exists.

## Store and product catalog

The stores and products the apps list follow the deployment's layout: a
preset (supercenter, grocery, hardware, luxury) or a custom business from
`retail-setup customize`. At deploy time, `deploy_fabric_app.py` builds the
environment's catalog with `retail_setup.app_catalog` and writes it to
`src/data/catalog.json` in each staged copy (the source tree has none; the file
is gitignored). The catalog holds:

- **Stores:** the first 10 `ag.dim_stores` rows by ID, with their `ID`,
  `StoreNumber`, a name built from the store's city and state, and
  `daily_traffic_multiplier`.
- **Products:** about 36 `ag.dim_products` SKUs with their exact `ID`,
  `ProductName`, `Brand`, `Company` (shown as the supplier), `Department`
  (the app's category filter), sale price and cost. Every department with
  sales weight is included; the rest of the slots go to the departments with
  the most weight, best sellers first.

The catalog is computed from the same generation code and parameters the
setup notebooks use (seed, store type, store count, dictionaries), without
Spark, so proposals and promotion scenarios store IDs and names that match the
Lakehouse dimensions. An environment without a generation config fails the
deploy step rather than shipping sample data.

The daily figures (units, sales, in-stock rate, on-hand stock) are still
deterministic simulations seeded by product and store, scaled by each
product's expected daily units and each store's traffic. The apps do not read
the Lakehouse, change prices, or place orders. Saved records keep
`source_mode = 'sample-catalog'`, the data model's only value.

Without a bundled catalog (`npm run dev:preview` and the tests), the apps
show a small neutral **sample catalog** from `src/data/merchandising.ts`:
16 "Sample" products in three sample stores. A malformed bundled catalog
stops the app with an error instead of falling back to the sample.

## Data model and authorization

`rayfin/data/` defines four entities. `src/__tests__/permissions.test.ts`
compiles them to Data API Builder permissions and checks the result:

- **`ReplenishmentProposal`:** any signed-in user can read. Create requires
  `@claims.sub eq @item.created_by`, so a user can submit only as themselves.
- **`ApprovalDecision`:** any signed-in user can read. Create requires
  `@claims.sub eq @item.reviewer_id`. There are no update or delete grants,
  so a decision cannot be edited or erased through the API.
- **`MerchandisingView`** and **`PromotionScenario`:** private workspace
  records. Read, create and delete all require
  `@claims.sub eq @item.owner_id`, so users see and remove only their own
  saved views and scenarios. There is no update grant; load a record, change
  it, and save a new one.

`src/services/approvals.ts` adds the workflow rules:

- the submitter cannot decide their own proposal (separation of duties);
- a rejection needs a comment;
- the earliest decision wins.

**Limitation:** these workflow rules run in the client. Row policies compare
claims to the row being written; they cannot join to another entity, and
`decided_at` is client-supplied. A user calling the GraphQL API directly could
therefore approve their own proposal or record a second, backdated decision
that the UI would treat as the earliest. Enforcing these rules server-side
needs a Rayfin Function that sets the timestamp and checks the proposal.
Treat this as a demo spike, not a production control.

## Local development

```powershell
npm ci
npm test            # workflow rules, generated permissions, auth provider
npx tsc -b          # type-check the app and data model
npm run dev         # local backend (Docker) with mock sign-in
npm run dev:preview # UI-only design preview: sample catalog and seeded data, no backend or sign-in
```

## Deploy and live test

`retail-setup deploy` runs this deployment automatically for Reporting
profiles, through the non-required `deploy-fabric-app` step
(`deploy/scripts/deploy_fabric_app.py`). That step needs Node.js 20+. It stages
each app under `deploy/.generated/<env>/fabric-apps/<folder>/` (`approvals`
and `promotions`) with its own `rayfin.yml` identity and deployment registry,
builds it with its `VITE_APP_VARIANT`, and deploys a new app a second time in
the same run once its own sign-in origin is known. Each staged copy gets the
environment's `src/data/catalog.json` (and, for custom layouts, the brand logo
and theme) before it is built. Merchandising &
Replenishment adopts the `retail-approvals` item first deployed from this
folder, so its data is kept.

Prerequisites:
- a tenant admin has enabled **Fabric Apps (preview)**;
- the capacity is in a [supported region](https://learn.microsoft.com/fabric/admin/region-availability);
- you can sign in to the demo tenant.

To deploy only the apps:

```powershell
npx rayfin login --tenant <tenant-id>
python -m deploy.scripts.deploy_fabric_app --environment <env> --dry-run
python -m deploy.scripts.deploy_fabric_app --environment <env>
```

### Live acceptance checklist

These checks need two signed-in users and have not been run yet
(`REQ-MLAI-005`):

1. Open the app URL from the item properties and confirm Fabric SSO sign-in.
2. As user A, submit a proposal. Confirm that the UI blocks A from deciding
   it.
3. As user B, who needs **Run and interact** permission, approve it with a
   comment. Confirm that the status, reviewer and comment show for both
   users.
4. In the child SQL database, query `ReplenishmentProposal` and
   `ApprovalDecision`. Confirm that `created_by` and `reviewer_id` equal each
   caller's subject claim.
5. Negative API checks against the app's `/api/graphql` endpoint with user
   B's session: an update or delete of a decision is denied, and creating a
   decision with someone else's `reviewer_id` is denied.
6. Known gap to confirm: user A can create a decision on their own proposal
   through GraphQL and can backdate `decided_at`. If confirmed, add a Rayfin
   Function that sets the timestamp server-side and checks the proposal's
   creator, and remove the client `create` grant on `ApprovalDecision`.
7. Optional: add a semantic-model connector (`npx rayfin connector add --type
   fabric-semanticmodel`) to show `stockout_risk` context beside each
   proposal.

Record the outcome in the ML and AI backlog and the traceability ledger.
