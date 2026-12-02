# ML, ontology, and agent contracts

## Pipeline sequence

The deployment separates data setup, required Reporting dependencies, and
extended ML:

1. `setup-pipeline` runs setup notebooks 01 through 11.
2. `ml-required` runs in two waves to avoid oversubscribing the shared Spark
   pool: Gold (`setup-11`), demand forecast (06), market-basket mining (07),
   promotion/elasticity analysis (10) and stockout (12) first; customer
   segmentation (08) and churn (09) once that wave finishes. Producers retry
   once and hold a writer lock on their output (`ag._job_locks`).
3. `15-validate-required-ml-contract` runs only after all six producers
   succeed, and validates all six required output tables.
4. Reporting can publish only after that exact pipeline run reaches terminal
   `Completed`.
5. `full-demo` runs `ml-optional` (notebooks 11 and 13) and `ml-experimental`
   (notebook 14, which consumes `price_elasticity` produced by the required
   run) after Reporting.

Optional or experimental failure cannot block required Reporting. Ontology
creation is a separate preview phase after Reporting and extended ML, but
full-demo executes it automatically. The task-flow metadata mirrors the
runtime order as `Required ML Reporting Gate` -> `Reporting` ->
`Post-Reporting Extended ML`.

## ML contracts

The repository includes demand forecast, market-basket, customer segmentation,
churn, promotion effectiveness, journey, stockout, delivery, and dynamic
pricing notebooks.

`contracts/retail-demo.json` records typed support tiers and one contract for
each of their 14 outputs:

| Tier | Outputs |
| --- | --- |
| Required | `demand_forecast`, `customer_segments`, `churn_predictions`, `stockout_risk`, `product_recommendations`, `price_elasticity` |
| Optional promoted | `product_associations`, `journey_patterns`, `zone_transitions`, `zone_dwell_stats`, `dwell_predictions` |
| Experimental | `promotion_lift`, `pricing_constraints`, `pricing_recommendations` |

Every contract identifies its producer and source tables, exact output schema
and grain, as-of and lineage fields, intended use, and limitations. Producer
notebooks declare the same schema and validate types and non-null constraints
immediately before writing that exact physical target. Required contracts
additionally reference the active Tabular Model Definition Language (TMDL)
projection and the runtime validator.
These checks keep the manifest aligned with the physical schema.

For all six required outputs, `generated_at` is the true Gold publication
timestamp and `model_run_id` identifies that generation. Source/business
cutoffs remain separate lineage: `source_as_of` for demand, `segmented_at` for
segments, `prediction_date` for churn, and `predicted_at` plus
`inventory_as_of` for stockout. `product_recommendations` and
`price_elasticity` carry the same `generated_at`, `model_run_id`, and
`schema_version` lineage columns as the original four; their business as-of
remains `computed_at`. Readiness orders and ages `generated_at` from
the same row as a nonblank run ID; it never treats a business as-of date as a
generation timestamp. The optional `product_associations` output follows the
same rule: `computed_at` is its source as-of (the latest Silver receipt) and
its freshness is aged from `generated_at`, the run's publication time.

The Reporting gate requires nonempty results from market-basket mining and
promotion/elasticity analysis, alongside demand, segmentation, churn, and
stockout outputs. This includes `product_recommendations` and
`price_elasticity` in the required tier.

The runtime validator creates no tables. It rejects missing/empty required
outputs, incompatible columns or types, null/duplicate grain keys, invalid
probabilities or bounds, NaN or infinity in any floating output, missing
as-of/lineage, and incomplete forecast horizons. It also rejects:

- a table whose source as-of column (`SOURCE_AS_OF_COLUMNS`) holds more than
  one value, outputs whose source as-of values differ by more than
  `MAX_AS_OF_SKEW_HOURS` (default 6), and any source as-of that is ahead of the
  current Silver as-of or behind it by more than `MAX_SOURCE_LAG_HOURS`
  (default 24);
- store, product and customer keys missing from `dim_stores`, `dim_products`
  or `dim_customers` (`FOREIGN_KEYS`);
- category values outside `ALLOWED_CATEGORY_VALUES`, which include every
  literal the semantic model's measures filter on (`HIGH` stockout risk,
  `High`/`Very High` churn, `Highly Elastic`/`Inelastic` SKUs);
- a demand `mape` at or above `MAX_FORECAST_MAPE` (default 1.0, the error of
  forecasting zero). Demand is the only required output that records a quality
  metric in its table; the other producers log theirs to MLflow.

`tests/scripts/test_ml_required_logic_imp008.py` checks the category values
against the producers and the TMDL measures. Repository validation parses
the validator's required grain, as-of, lineage, probability, and horizon rules
and compares them exactly with the manifest.

Optional outputs may be empty when the business preconditions for a result do
not exist. For example, sparse baskets can produce no association rules, and a
delivery run can have no currently open arrivals to score. In those cases the
producer overwrites the target with an empty table that still has the exact
contract schema. Readiness accepts that empty snapshot only when the owning
optional pipeline has exact, recent terminal-success evidence.

Demand evaluation freezes store/product eligibility at the training cutoff;
current production inference selects its cohort independently. Churn and
stockout partition on label-availability dates and purge 90-day and three-day
forward-label horizons, respectively.

### Shared source as-of

Every required producer anchors on the same source as-of time: the latest
`event_ts` in Silver `fact_receipts`. Each reads only source rows at or before
it, so the six outputs describe one snapshot of Silver even when the stream
adds rows between producers.

Demand counts `SALE` receipts only (returns never net units sold) and anchors
on the last complete day, the day before the as-of date. The partial as-of day
is not used for training, testing or the inference lags, and forecasts start
on the as-of date, so `forecast_date - to_date(source_as_of)` runs from 0 to
`forecast_horizon_days - 1`. A day with no receipts at all in the source (the
gap between the end of history and a later live stream) is a source gap, not
zero demand: the dense calendar flags it, gives it the combination's mean
observed demand for the lag and rolling features only, and never uses it as a
training label, calibration or test actual, or for eligibility.

Stockout scores current positions rolled forward to the as-of time. Each
store/product keeps its last ledger balance (`inventory_as_of` is when that
balance was recorded), while its demand windows end at the as-of time. A slow
mover's months-old snapshot is therefore scored on today's demand, not the
demand around its last ledger change. Ledger rows after the as-of time, such
as scheduled deliveries, are ignored.

Segmentation and churn count every purchase of a known customer: store `SALE`
receipts and online orders (`fact_online_order_headers`). Returns and
anonymous purchases (null `customer_id`) never count. Segmentation produces
one row per customer with at least one purchase. Churn scores a customer at a
snapshot only when they purchased in the feature window before it, so
never-active and long-lapsed customers are neither trivial training examples
nor published predictions; an online order in the forward window keeps a
customer active. Churn aggregates purchases to customer-days first and pairs
each day only with the snapshots whose feature or label window contains it,
so its work grows with activity rather than with customers times snapshots.

### Stockout inventory semantics

The inventory ledger retains signed balances; a deficit is not a negative
number of available units. Notebook 12 selects the latest inventory event
per store/product/day, then derives model `current_inventory` as
`max(balance, 0)` for known balances. Both training and current inference use
that same snapshot function, so derived `days_of_inventory` and inventory
ratios remain nonnegative. This does not rewrite the underlying ledger.

Unknown balances remain null, and the producer rejects any null inventory
balance before training. A null must never be converted to zero by Spark's
`greatest` null-skipping behavior. Notebook 15 continues to reject negative
inventory/demand/coverage, invalid classes/horizons/ranks, and inconsistent
as-of timestamps. Its stockout error reports per-rule violation counts.
`utility/tests/generation/test_stockout_contract_runtime.py` executes the
producer feature functions and the downstream domain validator together.

### Stockout model

Stockouts are rare (about 0.4% of store/product days stock out within the
three-day horizon), and most of the risk sits in the few low-stock positions.
Notebook 12 therefore fits a Spark `LogisticRegression` on the physical driver
of a stockout: log-scaled current stock, demand velocity, and stock cover over
the horizon (current stock divided by expected horizon demand, capped at 999),
plus demand trend and day of week. Day of month and week of year are excluded
because, with about a year of history, they identify individual dates rather
than a repeatable pattern. The held-out isotonic calibrator is unchanged.

The earlier depth-5 gradient-boosted ensemble memorized the few low-stock
examples and calendar dates. Against observed history it scored a one-unit
position at about 20% when roughly 60% stocked out within three days. On the
same held-out window the logistic model is calibrated in every stock band and
ranks better (AUC about 0.98 versus 0.93).

Churn retains hidden nullable `is_churned_actual` solely as a deprecated
compatibility projection and always writes it as null. All formerly exposed
required columns remain present, so a failed required-ML gate can leave the
previous Reporting artifact query-compatible while Reporting publication stays
blocked.

Optional and experimental corrections are also contract-bound:

- recommendation support, confidence, and lift come from one singleton-pair
  market-basket rule counted over every `SALE` basket, single-item baskets
  included, so support and lift are relative to all baskets. A rule needs at
  least `MIN_PAIR_BASKETS` (default 20) co-purchases, `MIN_CONFIDENCE`
  (default 0.05) and lift above `MIN_LIFT` (default 1.0); each product keeps
  its `MAX_RULES_PER_PRODUCT` (default 5) best rules by lift. The generator's
  complementary products (`baskets.with_complements`) are what these rules
  recover. Above `MAX_PAIR_BASKETS` (default 2,000,000) baskets, pairs are
  counted on a deterministic hash sample of baskets. When no pair meets the
  thresholds, the producer instead uses the pairs bought together in at least
  `FALLBACK_MIN_PAIR_BASKETS` (default 2) baskets with the same definitions,
  and MLflow records `rule_source` (`cooccurrence` or
  `cooccurrence_fallback`). Required recommendations still
  need multi-item baskets. `configure`, the setup interface's configuration
  page, and `render` therefore reject a store type whose calibrated basket
  averages less than 0.1 extra items, for profiles with required ML. Every
  shipped store type passes; `utility/tests/test_estimate.py` keeps it that way.
  Luxury's target was raised from $1,450, which was below the cost of one item
  and made every receipt single-line, to $3,000;
- promotion prices use net extended cents per unit and comparisons include only
  episodes with complete baseline and post windows inside each store's observed
  receipt range;
- delivery training uses matched `cusn` Bronze lifecycle events (`cusn` is the
  Lakehouse schema that exposes Eventhouse tables as read-only shortcuts),
  partitions on
  departure-time label availability with a purge, and scores only unmatched
  arrivals with arrival-known features; missing training sources fail, while
  no inference-ready arrivals publish an empty contract-valid snapshot;
- pricing uses a non-null no-estimate evidence sentinel, advances cooldown state
  only for accepted price changes, and applies the log-log quantity response
  `(new_price / old_price) ** elasticity - 1`;
- `price_elasticity` regresses each product's daily share of its department's
  units on its shelf price (`unit_cents`, the day's price from the generator's
  price schedule) with the share of its lines on promotion as a control, so
  traffic, seasonality and discounts don't pose as price response. Only a
  significantly negative slope (|t| >= 1.96) gets status
  `VALID_OBSERVATIONAL_ESTIMATE` and an elasticity category; others are
  `NOT_SIGNIFICANT`, `NON_NEGATIVE_ESTIMATE`, `INSUFFICIENT_PRICE_VARIATION`
  or `INSUFFICIENT_SAMPLE`, categorized `Insufficient Evidence`.
  `analysis_design` is `SYNTHETIC_OBSERVATIONAL_LOG_LOG_OLS_PROMO_CONTROLLED`:
  the estimates recover the generator's demand response
  (`retail_setup.generation.pricing`), not real shopper behavior. Notebook 14
  applies elasticity only to valid estimates whose interval lies below -1, tags
  those recommendations `SYNTHETIC_ELASTICITY`, and still appends `PENDING`
  rows to `pricing_recommendation_created` for human approval.

## Semantic-model dependency

The active semantic model currently references six ML output tables:

- `churn_predictions`
- `customer_segments`
- `demand_forecast`
- `stockout_risk`
- `product_recommendations`
- `price_elasticity`

`core` does not publish ML or Reporting. `standard` and `full-demo` use the
required runtime gate; a skipped, failed, cancelled, deduplicated, or unknown
run status performs no Reporting publication and records a journal failure.
On an upgrade, an already deployed report is left in place rather than replaced
with an artifact built against an unvalidated schema.

## Ontology

`30-create-ontology.ipynb`:

- discovers the current workspace and source items;
- represents the same entities, keys and relationships as the deploy builder
  (`tests/deploy/test_ontology_model.py` resolves the notebook's column
  candidates against the contracts and compares);
- binds Lakehouse tables only; its prepared Eventhouse time-series bindings
  stay off (`ENABLE_EVENTHOUSE_BINDINGS = False`) while the deploy builder's
  event backing tables are disabled, so the ontology is historical-only;
- prefers update-in-place for an existing ontology;
- falls back to delete/recreate with polling and retry behavior when needed.

Ontology creation is not part of the required ML pipeline. Full-demo runs it
automatically after Reporting and extended ML, but only after live
tenant/capacity preflight passes. `post-ontology` reruns this phase for
recovery.

The Fabric ontology public definition `EntityTypeProperty` schema doesn't
currently expose field descriptions. After creating or updating the public
definition, the deployment notebook uses the same Digital Operations authoring
API as the Fabric UI to apply descriptions to every regular and time-series
property, then reads the entity types back and fails if any description wasn't
persisted.

Descriptions come from source metadata when available, otherwise from
deterministic field context. The notebook identity obtains a Power BI token,
exchanges it for a Digital Operations workload token, and sends credentials only
to HTTPS service URLs whose hosts end in `.analysis.windows.net` or
`.pbidedicated.windows.net`; any other Fabric-returned URL fails the run. The
apply-and-verify sequence retries up to five times only for HTTP 404, 409,
429, 500, 502, 503, or 504; other failures fail immediately.

### New-experience (TMDL) publisher

The notebook above publishes the old entity-type JSON format, which Fabric
retires on Jan 31, 2027 (`ENH-010`). `deploy/scripts/deploy_ontology.py`
publishes the replacement definition. Full-demo deployment runs it as the
non-required `publish-ontology-tmdl` step, after `ensure-ontology` and before
the Data Agents are published. A failure keeps the existing ontology and
degrades the run instead of failing it. Once the ontology is in TMDL format,
`ensure_ontology` no longer runs the legacy notebook, so the migration is not
reverted. Live acceptance is still pending.

`deploy/scripts/_ontology_model.py` renders the definition deterministically
from the physical contracts, not from runtime inspection:

- Silver tables come from `utility/src/retail_setup/generation/schemas.py`,
  Gold ML outputs from `ml_contracts` in `contracts/retail-demo.json`, and
  Bronze event tables from `fabric/kql_database/01-create-tables.kql`.
- All tables are DirectLake partitions behind one `Sql.Database` expression
  for the Lakehouse SQL analytics endpoint, in schemas `ag`, `au`, and `cusn`.
  Each partition also carries the `ONT_*` annotations (workspace, Lakehouse
  item ID/name/kind, SQL endpoint, pin time) that Fabric uses to identify the
  backing item. Without them Data Agents can't resolve the ontology's
  underlying source. The publisher fails if readback drops them.
  Eventhouse time series would bind through the Bronze `cusn` shortcuts, but
  `deploy_ontology._ENABLE_EVENT_BACKING_TABLES` is `False` because the
  current service rejects multiple anonymous `additionalBackingTable`
  declarations, so the published ontology is historical-only.
- The model has the same 13 entities and 17 relationship names as the
  notebook; two of the relationships use junction tables. `Promotion` is
  keyed on `trace_id` (unique per `receipt_id_ext`, `promo_code`) and
  `StockoutRisk` on `risk_id` (`store_id:product_id:forecast_horizon_days`),
  not the per-run `ranking`. Both join columns of every relationship must have
  the same type; Truck has no DistributionCenter relationship because
  `dim_trucks.DCID` is a nullable double and `dim_distribution_centers.ID` is
  int64. Keys and
  properties use `snake_case` column names, and time-series properties are
  named `<event_table>_<column>` and ordered by `ingest_timestamp`.
- TOM relationships that `retail_model` marks inactive are also inactive
  here. Each event table has exactly one active outgoing relationship, so
  the TOM graph has no ambiguous active paths.
- Descriptions are native `///` comments, so the authoring-API workaround
  and its token exchange are unnecessary in this path.
- Lineage tags are UUIDv5 values of stable element names, so updates replace
  elements in place.
- Semantic-model DAX measures are **not** published as metrics. TMDL cannot
  express `projected` metrics, and the definition does not duplicate DAX as
  explicit metrics.

Publication behavior:

| Existing item | Action |
| --- | --- |
| None | Create `RetailOntology_AutoGen` |
| TMDL format (`.platform` `config.version` `2.0`) | `updateDefinition` in place |
| Old format (`definition.json` or `EntityTypes/` parts) | Create and verify `RetailOntology_AutoGen_tmdl`, then delete the old item and rename the staged item; a failed staging readback leaves the old item intact |

Platform constraints that shape this design:

- An ontology-derived graph no longer loads instance data by default;
  materialization is an explicit step, and no automation API for it is known
  yet (`ENH-010`).
- Every ontology read, including UI, MCP, and agent reads, is metered as
  Ontology Discovery capacity. Readiness keeps to one definition read.
- Service-principal access to the ontology MCP is unsupported, and preview
  tool names may change.
- The new experience has no Activator integration; `fabric/rules/` stays a
  separate manual asset.
- Inheritance (`baseEntityType`), `redefines`, and reusable properties may not
  be enabled in every tenant, so the definition does not use them.

Readback must be in TMDL format and contain every generated table, entity,
and rule part. The service elides defaults, so readback compares element
sets rather than text. Evidence is written to
`deploy/.generated/<env>/ontology-report.json`. Run
`python -m deploy.scripts.deploy_ontology --render <dir>` to inspect the
definition without service calls.

### Business rules

`deploy/scripts/_ontology_rules.py` publishes nine natural-language rules
(`ENH-011`): minimum margin, MSRP ceiling, price-change cadence, aged-inventory
markdown, pricing approval, return window, stockout definition and risk
bands, replenishment policy, and churn definition. Each numeric value is
checked against the code that enforces it by
`tests/deploy/test_ontology_rules.py`. Rules are guidance only; ontology does
not execute them. Agents read them with the ontology MCP `list_ontology_rules`
tool.

## Data Agents

Source-controlled Data Agent definitions require target-specific rebinding.
They are staged after ontology creation in the same `full-demo` deployment.
That completion phase rewrites:

- `workspaceId`
- semantic-model `artifactId`
- ontology `artifactId`

Current semantic-model draft and published datasource snapshots select every
`retail_model` table, column, and measure (the data is synthetic) and include
`dataSourceInstructions` and `userDescription`; `.platform` descriptions
distinguish semantic-model and ontology scope. The ontology agent binds the
TMDL ontology as an ontology-as-context source
(`ontologies/RetailOntology_AutoGen/ontology.json`, schema
`dataAgent/definition/ontology/1.0.0`). That schema has no datasource
instructions, so every ontology entity type is selected and the stage
`aiInstructions` carry the answer rules. Both agents' instructions keep
individual customers' names, addresses, phone numbers, and loyalty-card values
out of answers. The legacy
`ontology-<name>/datasource.json` binding fails against TMDL ontologies.
The committed draft and published snapshots are generated, not exported by
hand: `deploy/scripts/agent_snapshots.py` rebuilds the semantic-model agent's
`datasource.json` from the `retail_model` TMDL (every table, column and
measure, hidden ones included, keyed by lineage tag, in TMDL order, all
selected) and the ontology agent's `ontology.json` element descriptions from
`_ontology_model.build_definition`. Instance fields (artifact and workspace
IDs, instructions) are kept from the committed files. Run
`python -m deploy.scripts.agent_snapshots` after a model or ontology change;
`--check` reports drift without writing, and
`tests/test_ancillary_fabric_assets.py` runs it in CI. Source schema
validation and
matching local draft/published snapshots do not prove remote publication,
permissions, or behavior. Rebind and verify the deployed agents in Fabric.
Mandatory per-agent governance metadata remains outside the default release;
richer persona-specific instructions and approved-question packs remain
optional under `ENH-003`.

## Preview and support boundary

Ontology and related capabilities require explicit tenant capability checks.
Semantic-model agents and ontology agents are separate features; failure or
unavailability of one must not be presented as failure of the other.
