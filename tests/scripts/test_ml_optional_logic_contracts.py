from __future__ import annotations

import ast
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK_DIR = REPO_ROOT / "fabric" / "lakehouse"
NOTEBOOKS = {
    "market_basket": "07-ml-market-basket.ipynb",
    "promotion": "10-ml-promotion-effectiveness.ipynb",
    "journey": "11-ml-journey-analysis.ipynb",
    "delivery": "13-ml-delivery-prediction.ipynb",
    "pricing": "14-ml-dynamic-pricing.ipynb",
}


def _notebook(name: str) -> dict[str, object]:
    return json.loads((NOTEBOOK_DIR / NOTEBOOKS[name]).read_text(encoding="utf-8"))


def _source(name: str) -> str:
    notebook = _notebook(name)
    return "\n".join(
        "".join(cell.get("source", []))
        for cell in notebook["cells"]
        if cell.get("cell_type") == "code"
    )


def _literal_assignment(source: str, name: str) -> object:
    tree = ast.parse(source)
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        if any(isinstance(target, ast.Name) and target.id == name for target in targets):
            return ast.literal_eval(node.value)
    raise AssertionError(f"Assignment {name!r} not found")


def _load_function(source: str, name: str):
    tree = ast.parse(source)
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == name
    )
    namespace: dict[str, object] = {}
    exec(compile(ast.Module(body=[function], type_ignores=[]), "<notebook-helper>", "exec"), namespace)
    return namespace[name]


def test_optional_ml_notebooks_are_valid_json_and_python() -> None:
    for notebook_name, filename in NOTEBOOKS.items():
        notebook = _notebook(notebook_name)
        assert notebook["nbformat"] == 4, filename
        for index, cell in enumerate(notebook["cells"]):
            if cell.get("cell_type") == "code":
                compile(
                    "".join(cell.get("source", [])),
                    f"{filename}:cell-{index}",
                    "exec",
                )


def test_market_basket_counts_pairs_over_all_sale_baskets() -> None:
    source = _source("market_basket")

    assert "canonicalize_itemset(F.collect_set(\"product_id\"))" in source
    # Single-item baskets stay in the denominator; nothing pre-filters to
    # popular products or multi-item baskets.
    assert "TOP_PRODUCTS" not in source
    assert "FPGrowth" not in source
    assert ".filter(F.size(F.col(\"items\")) > 1)\n" not in source
    assert "cooccurrence_rules(baskets, total_baskets, MIN_PAIR_BASKETS)" in source
    assert 'MIN_PAIR_BASKETS = int(get_env("MIN_PAIR_BASKETS", default="20"))' in source
    assert 'F.lit(source_as_of).cast("timestamp")' in source
    assert "recommendations_table, recommendations_count = save_gold(" in source


def test_market_basket_associations_record_their_publication_time() -> None:
    """Readiness ages product_associations from its as_of_column against the run.

    computed_at holds the source as-of (the latest Silver receipt), which always
    predates the run, so freshness must use the publication time instead.
    """

    source = _source("market_basket")
    fields = [name for name, _, _ in _literal_assignment(source, "ML_OUTPUT_CONTRACTS")[
        "product_associations"
    ]]
    manifest = json.loads((REPO_ROOT / "contracts" / "retail-demo.json").read_text("utf-8"))
    contract = next(
        item for item in manifest["ml_contracts"]
        if item["output"]["table"] == "product_associations"
    )

    assert fields[-2:] == ["computed_at", "generated_at"]
    assert contract["output"]["as_of_column"] == "generated_at"
    assert ').withColumn("generated_at", F.current_timestamp())' in source


def test_market_basket_falls_back_to_observed_pairs_when_thresholds_yield_no_rules() -> None:
    source = _source("market_basket")

    assert (
        "fallback_rules = cooccurrence_rules(baskets, total_baskets, "
        "FALLBACK_MIN_PAIR_BASKETS)"
    ) in source
    assert 'RULE_SOURCE = "cooccurrence_fallback"' in source
    assert '"rule_source": RULE_SOURCE,' in source


def test_promotion_logic_uses_exact_grain_calendar_and_correct_ols_se() -> None:
    source = _source("promotion")
    episode_key_cols = _literal_assignment(source, "episode_key_cols")
    contracts = _literal_assignment(source, "ML_OUTPUT_CONTRACTS")
    promotion_fields = {
        name: data_type
        for name, data_type, _ in contracts["promotion_lift"]
    }

    assert episode_key_cols == [
        "store_id",
        "promo_code",
        "discount_type",
        "promo_episode_id",
        "product_id",
    ]
    assert 'F.col("promo.line_num") == F.col("sales.line_num")' in source
    assert 'F.col("promo.store_id") == F.col("sales.store_id")' in source
    assert "F.explode(F.sequence(" in source
    assert 'F.count(F.lit(1)).alias(f"{prefix}_calendar_days")' in source
    assert promotion_fields["promo_episode_id"] == "string"
    assert (
        'F.col("ext_cents").cast("double")\n'
        '            / (F.col("quantity").cast("double") * F.lit(100.0))'
        in source
    )
    assert '"baseline_start_date") >= F.col("first_observed_date")' in source
    assert '"post_promo_end_date") <= F.col("last_observed_date")' in source
    assert "excluded_incomplete_periods" in source
    # Elasticity: shelf price per line, a promotion control, a significance gate.
    assert '(F.col("unit_cents").cast("double") / F.lit(100.0)).alias("shelf_price")' in source
    assert 'F.sqrt((F.col("sse") / dof) * variance_factor)' in source
    assert '"NOT_SIGNIFICANT"' in source
    assert "OBSERVATIONAL_CALENDAR_COMPARISON" in source
    assert "observed_promo_lift_pct" in source
    assert "incremental_lift_pct" not in source
    assert "cannibalization_pct" not in source
    assert "roi_category" not in source


def test_journey_receipts_require_resolved_identity_and_single_assignment() -> None:
    source = _source("journey")

    assert 'CUSTOMERS_TABLE = get_env("CUSTOMERS_TABLE", default="dim_customers")' in source
    assert '"BLEId", "CustomerBLEId", "customer_ble_id"' in source
    assert 'F.col("paths.customer_id") == F.col("receipts.customer_id")' in source
    assert 'F.col("paths.store_id") == F.col("receipts.store_id")' in source
    assert 'Window.partitionBy("receipt_id_ext").orderBy(' in source
    assert 'F.col("receipt_assignment_rank") == 1' in source
    assert "unmatched_identity_count" in source
    assert "Customer identifiers may not align across sources" not in source


def test_delivery_logic_is_chronological_calibrated_and_inference_only() -> None:
    source = _source("delivery")
    output_cols = set(_literal_assignment(source, "inference_output_cols"))

    assert "randomSplit" not in source
    assert 'BRONZE_SCHEMA = get_env("BRONZE_SCHEMA", default="cusn")' in source
    assert "read_bronze(TRUCK_ARRIVED_TABLE)" in source
    assert "silver_exists(TRUCK_MOVES_TABLE)" in source
    assert 'F.col("status") == "COMPLETED"' in source
    assert "read_bronze(TRUCK_DEPARTED_TABLE)" in source
    assert "FACT_TRUCK_MOVES_TABLE" not in source
    assert (
        'F.col("history.history_available_ts") < F.col("target.arrived_ts")'
        not in source
    )
    assert "def build_asof_history_stats(" in source
    assert "target_rows\n        .unionByName(history_rows)" in source
    assert "Window.partitionBy(*key_columns)" in source
    assert '.withColumn("_event_priority", F.lit(0))' in source
    assert '.withColumn("_event_priority", F.lit(1))' in source
    assert '["location_type", "location_id"]' in source
    assert '["arrival_hour"]' in source
    assert 'Window.orderBy(F.col("label_available_ts")' in source
    assert "timedelta(hours=SPLIT_PURGE_HOURS)" in source
    assert "df_calibration_pred = model_point.transform(df_calibration)" in source
    assert "calibration_residuals_df = df_calibration_pred.select(" in source
    assert 'how="left_anti"' in source
    assert {"departed_ts", "dwell_minutes", "prediction_error"}.isdisjoint(output_cols)
    assert {
        "shipment_id",
        "arrived_ts",
        "predicted_dwell_minutes",
        "lower_bound_minutes",
        "upper_bound_minutes",
    }.issubset(output_cols)
    assert source.index("if inference_ready_count == 0:") < source.index(
        'save_gold(df_predictions, OUTPUT_TABLE)'
    )
    assert "empty contract-valid prediction snapshot" in source


def test_delivery_split_helper_is_deterministic() -> None:
    split = _load_function(_source("delivery"), "chronological_split_boundaries")

    assert split(10, 0.2, 0.2) == (6, 8)
    assert split(3, 0.1, 0.2) == (1, 2)


def test_dynamic_pricing_propagates_evidence_without_numeric_confidence() -> None:
    promotion_source = _source("promotion")
    pricing_source = _source("pricing")
    required_evidence = _literal_assignment(
        pricing_source, "required_elasticity_evidence_columns"
    )

    assert required_evidence <= {
        "product_id",
        "elasticity_coefficient",
        "elasticity_category",
        "confidence_interval_lower",
        "confidence_interval_upper",
        "standard_error",
        "r_squared",
        "n_observations",
        "elasticity_evidence_status",
        "analysis_design",
    }
    assert all(f'"{column}"' in promotion_source for column in required_evidence)
    assert "10-ml-promotion-effectiveness.ipynb" in pricing_source
    assert "EXPERIMENTAL_NOT_FOR_AUTOMATED_PRICING" in pricing_source
    design = 'ELASTICITY_ANALYSIS_DESIGN = "SYNTHETIC_OBSERVATIONAL_LOG_LOG_OLS_PROMO_CONTROLLED"'
    assert design in promotion_source and design in pricing_source
    assert '(F.col("upstream_evidence_status") == "VALID_OBSERVATIONAL_ESTIMATE")' in pricing_source
    assert 'F.lit("SYNTHETIC_ELASTICITY")' in pricing_source
    assert "elasticity_evidence_valid" in pricing_source
    assert "elasticity_standard_error" in pricing_source
    assert "elasticity_r_squared" in pricing_source
    assert 'F.lit("NO_ELASTICITY_ESTIMATE")' in pricing_source
    assert (
        'F.when(F.col("accepted_price_change"), F.col("recommendation_ts"))'
        in pricing_source
    )
    assert '.otherwise(F.col("previous_effective_price_change_ts"))' in pricing_source
    assert ").localCheckpoint(eager=True)" in pricing_source
    assert (
        'F.col("recommended_price") / F.col("SalePrice"),\n'
        '                F.col("elasticity_coefficient"),\n'
        '            ) - F.lit(1.0)'
        in pricing_source
    )
    assert 'F.lit(None).cast("double").alias("ml_confidence")' in pricing_source
    assert "confidence_score" not in pricing_source
    assert "confidence_level" not in pricing_source
    assert "F.lit(0.85)" not in pricing_source
    assert "F.lit(0.60)" not in pricing_source
    assert "F.lit(0.35)" not in pricing_source
