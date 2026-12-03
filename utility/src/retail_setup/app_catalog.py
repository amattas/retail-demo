"""The Fabric apps' store and product catalog, built from the deployment's layout.

The Merchandising & Replenishment and Promotion Studio apps list stores and
products and save their IDs and names in proposals and scenarios. Deploy
staging (``deploy/scripts/deploy_fabric_app.py``) bundles this catalog into
each app as ``src/data/catalog.json``, so the apps show the environment's own
layout (a preset or a custom business) and reference real ``ag.dim_stores`` and
``ag.dim_products`` rows.

The rows come from :func:`generation.dimension_rows.build_dimension_rows`, the
code the setup notebooks run, with the configuration the notebooks rebuild
from their rendered parameters (:func:`rendered_config`). No Spark is needed.

The catalog is a representative subset, not the whole assortment:

- **Products.** Up to ``max_products`` SKUs. Every department with sales weight
  gets at least one; the rest go to departments by ``department_weights``
  (D'Hondt). Within a department the most popular base products win, one SKU
  each (its best-selling brand variant).
- **Popularity** is the generator's expectation: a SKU's share of its
  department's lines is proportional to ``SalePrice ** -1.15``
  (``behavior.retail_catalog``; the per-SKU lognormal factor averages 1).
  ``dailyUnits`` is a typical store's expected units a day: transactions per
  store-day times calibrated basket lines times the department's weight
  share times that share, plus repeat units (``estimate.repeat_share``).
- **Stores.** The first ``max_stores`` stores by ID. ``traffic`` is the store's
  ``daily_traffic_multiplier``.
- **Availability** (the app's simulated in-stock percentage) is a stable
  86-99 drawn from the seed and product ID.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from retail_setup.config.generation import (
    GenerationConfig,
    load_generation_config,
    resolve_generation_config_path,
)
from retail_setup.customization.store import active_dictionary_root
from retail_setup.dictionaries.loader import DictionarySet, load_dictionaries
from retail_setup.generation.dimension_rows import build_dimension_rows
from retail_setup.generation.estimate import calibrated_basket_mean, repeat_share

SCHEMA_VERSION = 1
MAX_PRODUCTS = 36
MAX_STORES = 10
# behavior.retail_catalog: popularity ~ SalePrice ** -1.15 within a department.
POPULARITY_PRICE_EXPONENT = 1.15
_AVAILABILITY = (86, 99)

# dim_products column positions (schemas.TABLES["dim_products"]).
_ID, _NAME, _BRAND, _COMPANY, _DEPARTMENT, _CATEGORY, _SUBCATEGORY, _COST, _MSRP, _SALE = range(10)
# dim_stores column positions (without the trailing TimeZone).
_STORE_ID, _STORE_NUMBER, _TRAFFIC = 0, 1, 8


def rendered_config(config: GenerationConfig) -> GenerationConfig:
    """``config`` as the setup notebooks rebuild it from their rendered parameters.

    ``retail-setup render`` passes the store type, dates, store count and seed;
    every other setting (DC count, brands per product, transactions per
    store-day) takes its default there, so it does here too.
    """
    return GenerationConfig.model_validate(
        {
            "store_type": config.store_type,
            "start_date": config.start_date,
            "end_date": config.end_date,
            "anchor_date": config.anchor_date,
            "store_count": config.store_count,
            "seed": config.seed,
            "silver_db": config.silver_db,
            "gold_db": config.gold_db,
            "dictionary_root": config.dictionary_root,
        }
    )


def _dhondt(weights: dict[str, float], capacity: dict[str, int], seats: int) -> dict[str, int]:
    """Seats per department: one each by weight, then D'Hondt up to each capacity."""
    order = sorted(weights, key=lambda name: (-weights[name], name))
    alloc = {name: 0 for name in order}
    for name in order[:seats]:
        alloc[name] = 1
    remaining = seats - sum(alloc.values())
    while remaining > 0:
        open_ = [name for name in order if alloc[name] < capacity[name]]
        if not open_:
            break
        best = max(open_, key=lambda name: (weights[name] / (alloc[name] + 1), -order.index(name)))
        alloc[best] += 1
        remaining -= 1
    return alloc


def _availability(seed: int, product_id: int) -> int:
    digest = hashlib.sha256(f"{seed}|app-availability|{product_id}".encode()).digest()
    low, high = _AVAILABILITY
    return low + int.from_bytes(digest[:4], "big") % (high - low + 1)


def _store_name(city: str, state: str, number: str) -> str:
    return f"{city}, {state} ({number})"


def build_app_catalog(
    dicts: DictionarySet,
    cfg: GenerationConfig,
    *,
    max_products: int = MAX_PRODUCTS,
    max_stores: int = MAX_STORES,
) -> dict[str, Any]:
    """The app catalog (``catalog.json``) for ``cfg``'s dimensions."""
    rows = build_dimension_rows(dicts, cfg)
    products: Sequence[tuple] = rows.product_rows

    # Expected popularity within each department, over every SKU.
    popularity = [float(row[_SALE]) ** -POPULARITY_PRICE_EXPONENT for row in products]
    department_total: dict[str, float] = {}
    for row, weight in zip(products, popularity, strict=True):
        department_total[row[_DEPARTMENT]] = department_total.get(row[_DEPARTMENT], 0.0) + weight
    weights = {
        name: float(dicts.profile.department_weights.get(name, 0.0)) for name in department_total
    }
    if not any(weight > 0 for weight in weights.values()):
        weights = dict.fromkeys(department_total, 1.0)
    weights = {name: weight for name, weight in weights.items() if weight > 0}
    weight_total = sum(weights.values())
    lines_per_day = cfg.transactions_per_store_day * (
        calibrated_basket_mean(cfg) or dicts.profile.basket_lambda
    )

    def daily_units(index: int) -> float:
        row = products[index]
        department = row[_DEPARTMENT]
        share = weights[department] / weight_total
        within = popularity[index] / department_total[department]
        return lines_per_day * share * within / (1.0 - repeat_share(department))

    # One SKU per base product: its best-selling brand variant.
    best: dict[int, int] = {}
    for index, base in enumerate(rows.product_bases):
        if products[index][_DEPARTMENT] not in weights:
            continue
        current = best.get(base)
        if current is None or popularity[index] > popularity[current]:
            best[base] = index
    by_department: dict[str, list[int]] = {}
    for index in best.values():
        by_department.setdefault(products[index][_DEPARTMENT], []).append(index)
    for indices in by_department.values():
        indices.sort(key=lambda i: (-popularity[i], products[i][_ID]))
    seats = _dhondt(
        {name: weights[name] for name in by_department},
        {name: len(indices) for name, indices in by_department.items()},
        max_products,
    )
    department_order = sorted(by_department, key=lambda name: (-weights[name], name))
    chosen = [index for name in department_order for index in by_department[name][: seats[name]]]

    catalog_products = []
    for index in chosen:
        row = products[index]
        catalog_products.append(
            {
                "id": int(row[_ID]),
                "name": row[_NAME],
                "brand": row[_BRAND],
                "supplier": row[_COMPANY],
                "department": row[_DEPARTMENT],
                "category": row[_CATEGORY],
                "subcategory": row[_SUBCATEGORY],
                "priceCents": round(float(row[_SALE]) * 100),
                "costCents": round(float(row[_COST]) * 100),
                "dailyUnits": max(1, round(daily_units(index))),
                "availability": _availability(cfg.seed, int(row[_ID])),
            }
        )
    stores = []
    for row, geography in zip(
        rows.store_rows[:max_stores], rows.store_geography_indices, strict=False
    ):
        place = rows.geographies[geography]
        stores.append(
            {
                "id": int(row[_STORE_ID]),
                "code": row[_STORE_NUMBER],
                "name": _store_name(place.City, place.State, row[_STORE_NUMBER]),
                "traffic": float(row[_TRAFFIC]),
            }
        )
    return {
        "schema_version": SCHEMA_VERSION,
        "store_type": cfg.store_type,
        "display_name": dicts.profile.display_name,
        "seed": cfg.seed,
        "store_count": cfg.store_count,
        "product_count": len(products),
        "stores": stores,
        "products": catalog_products,
    }


def environment_app_catalog(repo_root: Path, env: str) -> dict[str, Any]:
    """The app catalog for environment ``env``'s generation config and layout.

    Raises ValueError when the environment has no generation config.
    """
    path = resolve_generation_config_path(repo_root, env)
    if not path.is_file():
        raise ValueError(
            f"No generation config for environment {env!r}; run `retail-setup configure` "
            "so the Fabric apps can show its stores and products."
        )
    config = rendered_config(
        load_generation_config(path, dictionary_root=active_dictionary_root(repo_root, env))
    )
    dicts = load_dictionaries(config.resolved_dictionary_root, config.store_type)
    return build_app_catalog(dicts, config)
