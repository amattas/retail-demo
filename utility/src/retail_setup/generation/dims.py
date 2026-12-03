"""Dimension generation using bounded driver metadata and Spark-native rows.

Geography, DC, store and product rows come from ``dimension_rows`` (plain
Python, so the Fabric app catalog builds the same rows without Spark); this
module adds store time zones, the truck fleet, customers and ``dim_date``.
Column names/types from schemas.TABLES, which the TMDL contract test guards.
"""

from datetime import date

import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from retail_setup.config.generation import GenerationConfig
from retail_setup.dictionaries.loader import DictionarySet
from retail_setup.generation.customers import store_picker, with_home_store
from retail_setup.generation.dimension_rows import (
    DIMENSION_SEED_DAY,
    build_dimension_rows,
    derive_seed,
)
from retail_setup.generation.network import (
    assign_dcs,
    fleet_sizes,
    plan_routes,
    pool_size,
    routes_per_dc,
)
from retail_setup.generation.runtime import (
    date_grid,
    fixed_width_decimal,
    minimum_width_decimal,
    seeded_draws,
)
from retail_setup.generation.schemas import spark_schema
from retail_setup.generation.timezones import state_time_zone
from retail_setup.generation.vocabulary import ad_id_column, ble_id_column


def generate_dimensions(
    spark: SparkSession, dicts: DictionarySet, cfg: GenerationConfig
) -> dict[str, DataFrame]:
    rows = build_dimension_rows(dicts, cfg)
    geos = rows.geographies
    dc_geo_idx = rows.dc_geography_indices
    store_geo_indices = rows.store_geography_indices
    out: dict[str, DataFrame] = {}
    out["dim_geographies"] = spark.createDataFrame(
        rows.geography_rows, spark_schema("dim_geographies")
    )
    out["dim_distribution_centers"] = spark.createDataFrame(
        rows.dc_rows, spark_schema("dim_distribution_centers")
    )
    store_rows = [
        (*row, state_time_zone(geos[gi].State))
        for row, gi in zip(rows.store_rows, store_geo_indices, strict=True)
    ]
    out["dim_stores"] = spark.createDataFrame(store_rows, spark_schema("dim_stores"))

    # --- trucks: each DC runs one truck per daily delivery route over the
    #     stores it serves (network.assign_dcs / plan_routes, the routing the
    #     inventory chain and the live stream use), plus a shared pool with no
    #     DC (DCID NULL) for overflow loads; 40% are refrigerated.
    dc_sites = [
        (i + 1, geos[int(dc_geo_idx[i])].State, geos[int(dc_geo_idx[i])].Region)
        for i in range(cfg.dc_count)
    ]
    store_dc = assign_dcs(
        [(sid, geos[gi].State, geos[gi].Region) for sid, gi in enumerate(store_geo_indices, 1)],
        dc_sites,
    )
    routes = plan_routes(
        cfg.seed,
        store_dc,
        {row[0]: row[9] for row in store_rows},
    )
    fleets = fleet_sizes(routes_per_dc(routes), range(1, cfg.dc_count + 1))
    truck_dcs: list[float | None] = [float(dc) for dc, size in fleets.items() for _ in range(size)]
    truck_dcs += [None] * pool_size(len(truck_dcs))
    # The first trucks take the main generator's draws made between stores and
    # products (dimension_rows); any further trucks draw from their own generator.
    legacy = rows.legacy_truck_refrigerated
    extra = np.random.default_rng(derive_seed(cfg.seed, "trucks", 0, DIMENSION_SEED_DAY))
    truck_rows = []
    for tid, dcid in enumerate(truck_dcs, start=1):
        plate = f"TRK{tid:04d}{chr(65 + tid % 26)}"
        refrig = legacy[tid - 1] if tid <= len(legacy) else bool(extra.random() < 0.4)
        truck_rows.append((tid, plate, refrig, dcid))
    out["dim_trucks"] = spark.createDataFrame(truck_rows, spark_schema("dim_trucks"))

    # --- customers; use Spark range + deterministic hashes so customer scale
    #     does not materialize one Python tuple per customer on the driver.
    #     Each customer has a home store, drawn by store traffic, and lives in
    #     its geography (generation.customers).
    first = [n.Name for n in dicts.first_names]
    last = [n.Name for n in dicts.last_names]
    customer_draws = seeded_draws(cfg.seed)
    picker = store_picker([(row[0], row[8]) for row in store_rows])
    customers = with_home_store(
        cfg.seed,
        spark.range(1, cfg.customer_count + 1).select(F.col("id").cast("long").alias("ID")),
        picker,
    )
    first_names = F.array(*[F.lit(str(name)) for name in first])
    last_names = F.array(*[F.lit(str(name)) for name in last])
    store_geographies = F.array(*[F.lit(index + 1).cast("long") for index in store_geo_indices])
    geography = F.element_at(store_geographies, F.col("HomeStoreID").cast("int"))

    street_names = F.array(
        *[F.lit(name) for name in ["Main", "Oak", "Maple", "Market", "Commerce", "Liberty"]]
    )
    street_types = F.array(*[F.lit(name) for name in ["St", "Ave", "Blvd", "Rd"]])
    first_index = (customer_draws.h64(["ID"], "customer-first") % F.lit(len(first)) + 1).cast(
        "long"
    )
    last_index = (customer_draws.h64(["ID"], "customer-last") % F.lit(len(last)) + 1).cast("long")
    street_number = (customer_draws.h64(["ID"], "customer-street-number") % F.lit(9900) + 100).cast(
        "long"
    )
    street_name = F.element_at(
        street_names,
        (customer_draws.h64(["ID"], "customer-street-name") % F.lit(6) + 1).cast("int"),
    )
    street_type = F.element_at(
        street_types,
        (customer_draws.h64(["ID"], "customer-street-type") % F.lit(4) + 1).cast("int"),
    )
    loyalty_suffix = (customer_draws.h64(["ID"], "customer-loyalty") % F.lit(1000)).cast("long")
    phone_exchange = (
        customer_draws.h64(["ID"], "customer-phone-exchange") % F.lit(799) + 200
    ).cast("long")
    phone_line = (customer_draws.h64(["ID"], "customer-phone-line") % F.lit(8999) + 1000).cast(
        "long"
    )

    customers = customers.select(
        "ID",
        F.element_at(first_names, first_index.cast("int")).alias("FirstName"),
        F.element_at(last_names, last_index.cast("int")).alias("LastName"),
        F.format_string("%d %s %s", street_number, street_name, street_type).alias("Address"),
        geography.alias("GeographyID"),
        F.concat(
            F.lit("LC"),
            minimum_width_decimal(F.col("ID"), 6),
            fixed_width_decimal(loyalty_suffix, 3, "loyalty suffix"),
        ).alias("LoyaltyCard"),
        F.format_string("555-%03d-%04d", phone_exchange, phone_line).alias("Phone"),
        ble_id_column(F.col("ID")).alias("BLEId"),
        ad_id_column(F.col("ID")).alias("AdId"),
        "HomeStoreID",
    )
    out["dim_customers"] = customers.select(
        *[field.name for field in spark_schema("dim_customers").fields]
    )

    out["dim_products"] = spark.createDataFrame(rows.product_rows, spark_schema("dim_products"))
    return out


def generate_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    """The calendar dimension (ISO weeks; fiscal years start in July).

    ``day_of_week`` and ``week_of_year`` follow ISO 8601: Monday is day 1 and
    week 1 holds the year's first Thursday, so the first days of January can
    fall in week 52 or 53 of the previous ISO year. ``fiscal_year`` runs July
    to June and is labelled by the calendar year it starts in (July 2025 to
    June 2026 is fiscal year 2025).
    """
    dates = date_grid(spark, start, end, "date")
    month = F.month("date")
    iso_day = F.pmod(F.dayofweek("date") + F.lit(5), F.lit(7)) + F.lit(1)
    week_of_year = F.weekofyear("date")
    return dates.select(
        F.date_format("date", "yyyyMMdd").cast("long").alias("date_key"),
        "date",
        F.year("date").cast("long").alias("year"),
        F.quarter("date").cast("long").alias("quarter"),
        month.cast("long").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").cast("long").alias("day"),
        iso_day.cast("long").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        week_of_year.cast("long").alias("week_of_year"),
        F.when(iso_day >= 6, 1).otherwise(0).cast("long").alias("is_weekend"),
        F.when(month >= 7, F.year("date"))
        .otherwise(F.year("date") - 1)
        .cast("long")
        .alias("fiscal_year"),
        (F.floor(F.pmod(month - F.lit(7), F.lit(12)) / F.lit(3)) + F.lit(1))
        .cast("long")
        .alias("fiscal_quarter"),
    )
