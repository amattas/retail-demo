from datetime import date

import pytest
from pyspark.sql import functions as F

from retail_setup.config.generation import GenerationConfig
from retail_setup.generation import runtime
from retail_setup.generation.dimension_rows import derive_seed
from retail_setup.generation.runtime import shuffle_partitions_for, store_day_grid


def test_shuffle_partitions_scale_with_line_volume():
    def partitions(stores: int, end: date) -> int:
        cfg = GenerationConfig(start_date=date(2025, 1, 1), end_date=end, store_count=stores)
        return shuffle_partitions_for(cfg, basket_lambda=12.0)

    # Small demos keep Spark's default; full demo (200 stores x 3 years, ~1B
    # lines) gets ~1M lines per partition, in multiples of 64; cap holds.
    assert partitions(5, date(2025, 1, 31)) == 200
    assert partitions(200, date(2027, 12, 31)) == 1088
    assert partitions(2000, date(2034, 12, 31)) == 8192


def test_derive_seed_deterministic_and_distinct():
    a = derive_seed(42, "receipts", 7, date(2025, 3, 1))
    b = derive_seed(42, "receipts", 7, date(2025, 3, 1))
    c = derive_seed(42, "receipts", 8, date(2025, 3, 1))
    d = derive_seed(43, "receipts", 7, date(2025, 3, 1))
    assert a == b
    assert len({a, c, d}) == 3
    assert 0 <= a < 2**31  # numpy-seedable


def test_store_day_grid(spark):
    grid = store_day_grid(
        spark,
        store_ids=[1, 2],
        start=date(2025, 1, 1),
        end=date(2025, 1, 3),
        global_seed=42,
        section="receipts",
    )
    rows = grid.collect()
    assert len(rows) == 6  # 2 stores x 3 days
    cols = set(grid.columns)
    assert {"store_id", "day"} <= cols
    assert "partition_seed" not in cols


def test_store_day_grid_builds_dates_with_spark_range(spark):
    grid = store_day_grid(
        spark,
        store_ids=[1, 2],
        start=date(2025, 1, 1),
        end=date(2025, 1, 3),
        global_seed=42,
        section="receipts",
    )
    plan = grid._jdf.queryExecution().logical().toString()
    assert "Range" in plan


def test_fixed_width_decimal_pads_without_truncating(spark):
    formatter = getattr(runtime, "fixed_width_decimal", None)
    assert formatter is not None
    value = spark.range(1).select(formatter(F.lit(7), 3, "sample_id").alias("formatted")).first()[0]
    assert value == "007"


def test_fixed_width_decimal_fails_on_overflow(spark):
    formatter = getattr(runtime, "fixed_width_decimal", None)
    assert formatter is not None
    overflow = spark.range(1).select(formatter(F.lit(1000), 3, "sample_id").alias("formatted"))
    with pytest.raises(Exception) as exc_info:
        overflow.collect()
    assert "sample_id exceeds 3 digits" in str(exc_info.value)


def test_minimum_width_decimal_never_truncates(spark):
    formatter = getattr(runtime, "minimum_width_decimal", None)
    assert formatter is not None
    values = (
        spark.range(1)
        .select(
            formatter(F.lit(7), 3).alias("padded"),
            formatter(F.lit(1000), 3).alias("overflow"),
        )
        .first()
    )
    assert values.padded == "007"
    assert values.overflow == "1000"


def test_seeded_draws_uniform_properties(spark):
    from pyspark.sql import functions as F
    from retail_setup.generation.runtime import seeded_draws

    d = seeded_draws(seed=42)
    df = spark.range(2000).withColumn("u", d.u(["id"], "test"))
    row = df.agg(F.min("u"), F.max("u"), F.avg("u")).first()
    assert 0.0 <= row[0] and row[1] < 1.0
    assert 0.4 < row[2] < 0.6
    # different salt -> different values; same salt -> identical
    df2 = df.withColumn("u2", d.u(["id"], "other")).withColumn("u3", d.u(["id"], "test"))
    assert df2.filter("u = u3").count() == 2000
    assert df2.filter("u = u2").count() < 100


def test_seeded_draws_seed_sensitivity(spark):
    from retail_setup.generation.runtime import seeded_draws

    a = seeded_draws(seed=1)
    b = seeded_draws(seed=2)
    df = spark.range(100)
    da = [r[0] for r in df.select(a.u(["id"], "s")).collect()]
    db = [r[0] for r in df.select(b.u(["id"], "s")).collect()]
    assert da != db


def test_pick_by_weights(spark):
    from retail_setup.generation.runtime import seeded_draws

    d = seeded_draws(seed=42)
    df = spark.range(5000).withColumn(
        "pick", d.pick_by_weights(["id"], "p", [("A", 0.7), ("B", 0.2), ("C", 0.1)])
    )
    counts = {r["pick"]: r["count"] for r in df.groupBy("pick").count().collect()}
    assert 0.6 < counts["A"] / 5000 < 0.8
    assert set(counts) == {"A", "B", "C"}


def test_legacy_index_deterministic_and_distinct(spark):
    from retail_setup.generation.runtime import legacy_index

    df = spark.createDataFrame([(f"K{i}",) for i in range(500)], "k string")
    out = df.withColumn("idx", legacy_index("k"))
    rows = out.collect()
    assert len({r.idx for r in rows}) == 500  # distinct for distinct keys
    assert all(r.idx >= 0 for r in rows)
    again = {r.k: r.idx for r in df.withColumn("idx", legacy_index("k")).collect()}
    assert all(again[r.k] == r.idx for r in rows)  # stable
