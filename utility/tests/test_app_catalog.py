"""The Fabric apps' catalog follows the deployment's layout (retail_setup.app_catalog)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
import yaml
from tests.customization_helpers import make_draft, make_spec

from retail_setup.app_catalog import (
    MAX_PRODUCTS,
    build_app_catalog,
    environment_app_catalog,
    rendered_config,
)
from retail_setup.config.generation import GenerationConfig
from retail_setup.customization.store import customization_dir, materialize, save_spec
from retail_setup.dictionaries.loader import load_dictionaries
from retail_setup.generation.dimension_rows import build_dimension_rows

GROCERY_DEPARTMENTS = {"Fresh", "Grocery", "Pantry"}


def _config(store_type: str, *, root: Path | None = None, **overrides) -> GenerationConfig:
    values = {"store_count": 3, "seed": 67, **overrides}
    return GenerationConfig(
        store_type=store_type,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 6, 30),
        dictionary_root=str(root) if root else None,
        **values,
    )


def _catalog(store_type: str, *, root: Path | None = None, **overrides):
    cfg = _config(store_type, root=root, **overrides)
    dicts = load_dictionaries(cfg.resolved_dictionary_root, store_type)
    return build_app_catalog(dicts, cfg), dicts, cfg


def _hardware_spec():
    """A home-improvement custom layout (the grocery fixture with other departments)."""

    nouns = {
        "Tools": ["Hammer", "Wrench", "Pliers", "Saw", "Drill", "Level", "Chisel", "Clamp"],
        "Paint": ["Primer", "Roller", "Brush", "Tape", "Stain", "Sealer", "Tray", "Caulk"],
        "Lumber": ["Stud", "Plank", "Board", "Post", "Beam", "Rail", "Joist", "Panel"],
    }
    draft = make_draft().model_dump()
    for department, (name, words) in zip(draft["departments"], nouns.items(), strict=True):
        department["name"] = name
        department["taxability"] = "TAXABLE"
        category = department["categories"][0]
        category.update(category=f"{name} Basics", refrigerated=False)
        category["subcategories"][0].update(
            name=f"{name} Staples",
            nouns=words,
            modifiers=[
                "Pro",
                "Heavy",
                "Compact",
                "Steel",
                "Classic",
                "Value",
                "Premium",
                "Mini",
                "Bulk",
            ],
        )
    brands = [
        {"brand": brand, "department": department}
        for department, pair in {
            "Tools": ["Ironclad Works", "Forge Line"],
            "Paint": ["Brushfield", "Covermark"],
            "Lumber": ["Timberstead", "Grainwood"],
        }.items()
        for brand in pair
    ]
    profile = {**draft["profile"], "basket_lambda": 4.5, "avg_ticket_target": 90.0}
    return make_spec(departments=draft["departments"], brands=brands, profile=profile)


@pytest.mark.parametrize(
    ("store_type", "expected"),
    [
        ("hardware", {"Tools", "Building Materials", "Paint & Supplies"}),
        ("luxury", {"Apparel", "Jewelry & Watches", "Footwear"}),
        ("grocery", {"Fresh", "Grocery", "Household & Personal Care"}),
    ],
)
def test_preset_catalog_lists_its_own_departments(store_type, expected):
    catalog, dicts, _ = _catalog(store_type)
    departments = {item["department"] for item in catalog["products"]}

    assert expected <= departments
    # Every department with sales weight is represented; nothing from another layout.
    assert departments == set(dicts.profile.department_weights)
    if store_type != "grocery":
        assert not departments & GROCERY_DEPARTMENTS
    assert catalog["store_type"] == store_type
    assert 30 <= len(catalog["products"]) <= MAX_PRODUCTS


def test_catalog_ids_names_and_prices_are_the_dimension_rows():
    catalog, dicts, cfg = _catalog("hardware")
    rows = build_dimension_rows(dicts, cfg)
    products = {row[0]: row for row in rows.product_rows}

    for item in catalog["products"]:
        row = products[item["id"]]
        assert (item["name"], item["brand"], item["supplier"]) == row[1:4]
        assert (item["department"], item["category"], item["subcategory"]) == row[4:7]
        assert item["priceCents"] == round(row[9] * 100)
        assert item["costCents"] == round(row[7] * 100) < item["priceCents"]
        assert item["dailyUnits"] >= 1 and 86 <= item["availability"] <= 99
    assert [store["id"] for store in catalog["stores"]] == [1, 2, 3]
    for store, row, geography in zip(
        catalog["stores"], rows.store_rows, rows.store_geography_indices, strict=True
    ):
        place = rows.geographies[geography]
        assert store["code"] == row[1]
        assert store["name"] == f"{place.City}, {place.State} ({row[1]})"
        assert store["traffic"] == row[8]
    # One SKU per base product, best sellers (lowest price) first in a department.
    bases = [rows.product_bases[item["id"] - 1] for item in catalog["products"]]
    assert len(bases) == len(set(bases))
    tools = [item["priceCents"] for item in catalog["products"] if item["department"] == "Tools"]
    assert tools == sorted(tools)


def test_heavier_departments_get_more_products():
    catalog, dicts, _ = _catalog("supercenter")
    count = {name: 0 for name in dicts.profile.department_weights}
    for item in catalog["products"]:
        count[item["department"]] += 1

    assert len(catalog["products"]) == MAX_PRODUCTS
    assert min(count.values()) >= 1
    assert count["Grocery"] == max(count.values()) > count["Automotive"]


def test_catalog_is_deterministic_and_follows_the_seed():
    first, _, _ = _catalog("hardware")
    again, _, _ = _catalog("hardware")
    other, _, _ = _catalog("hardware", seed=68)

    assert first == again
    assert first["products"] != other["products"]


def test_stores_are_capped_and_named_uniquely():
    catalog, _, _ = _catalog("supercenter", store_count=40)

    assert [store["id"] for store in catalog["stores"]] == list(range(1, 11))
    assert len({store["name"] for store in catalog["stores"]}) == 10
    assert catalog["store_count"] == 40


def test_custom_layout_catalog_uses_its_own_departments_and_brands(tmp_path):
    spec = _hardware_spec()
    root = materialize(spec, tmp_path)
    catalog, _, _ = _catalog(spec.store_type, root=root)

    assert {item["department"] for item in catalog["products"]} == {"Tools", "Paint", "Lumber"}
    assert {item["brand"] for item in catalog["products"]} <= {
        "Ironclad Works",
        "Forge Line",
        "Brushfield",
        "Covermark",
        "Timberstead",
        "Grainwood",
    }
    assert catalog["display_name"] == "Northwind Market"


def test_rendered_config_keeps_only_what_the_notebooks_receive():
    cfg = _config("hardware", dc_count=5, brands_per_product=1, transactions_per_store_day=99)
    rendered = rendered_config(cfg)

    assert (rendered.seed, rendered.store_count, rendered.store_type) == (67, 3, "hardware")
    assert rendered.dc_count == 1 and rendered.brands_per_product == 3
    assert rendered.transactions_per_store_day != 99


def _write_env(repo: Path, env: str, data: dict) -> None:
    path = repo / "utility" / "config" / "environments" / f"{env}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


def test_environment_catalog_resolves_presets_and_custom_layouts(tmp_path):
    with pytest.raises(ValueError, match="retail-setup configure"):
        environment_app_catalog(tmp_path, "dev")

    # Overrides the notebooks never receive do not change the catalog.
    _write_env(
        tmp_path,
        "dev",
        {
            "store_type": "hardware",
            "months": 3,
            "store_count": 3,
            "seed": 67,
            "brands_per_product": 1,
        },
    )
    preset = environment_app_catalog(tmp_path, "dev")
    expected, _, _ = _catalog("hardware")
    assert preset["products"] == expected["products"]
    assert preset["stores"] == expected["stores"]

    spec = _hardware_spec()
    save_spec(spec, customization_dir(tmp_path, "dev"))
    _write_env(
        tmp_path, "dev", {"store_type": spec.store_type, "months": 3, "store_count": 3, "seed": 67}
    )
    custom = environment_app_catalog(tmp_path, "dev")
    assert custom["store_type"] == spec.store_type
    assert {item["department"] for item in custom["products"]} == {"Tools", "Paint", "Lumber"}
