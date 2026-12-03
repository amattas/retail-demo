#!/usr/bin/env python
"""Build the committed setup notebooks from python cell-marker templates.

Templates under ``utility/notebooks/templates/`` are plain python files split
into cells by ``# %% [markdown]`` / ``# %%`` markers (jupytext-light, parsed
here directly — no jupytext dependency). A ``# %% [engine]`` marker cell is
replaced with the generated engine cell: the ``retail_setup`` module sources
concatenated in dependency order with intra-package imports stripped (the
concatenation IS the package, one flat namespace).

Output is nbformat-4 (minor 5) JSON with a python3 kernelspec, written with a
stable key order and a trailing newline so rebuilds are byte-identical.

Usage:
    python scripts/build_notebooks.py [--output-dir DIR] [--check]

``--check`` rebuilds into a temp dir and byte-diffs against the committed
notebooks in ``utility/notebooks/``; exits 1 listing any drifted files.

The build also refreshes the shared cells of the hand-authored Lakehouse
notebooks listed in ``LAKEHOUSE_SHARED_CELLS`` (``fabric/lakehouse/``), and
``--check`` reports them when they differ from their package module.
"""

import argparse
import json
import re
import sys
import tempfile
from pathlib import Path

UTILITY = Path(__file__).resolve().parents[1]
SRC = UTILITY / "src" / "retail_setup"
TEMPLATES = UTILITY / "notebooks" / "templates"
NOTEBOOKS_DIR = UTILITY / "notebooks"

# Module concatenation order — dependencies before dependents.
ENGINE_MODULES = [
    "dictionaries/models.py",
    "dictionaries/loader.py",
    "config/generation.py",
    "generation/schemas.py",
    "generation/price_points.py",
    "generation/dimension_rows.py",
    "generation/runtime.py",
    "generation/vocabulary.py",
    "generation/calibration.py",
    "generation/timezones.py",
    "generation/stream_calendar.py",
    "generation/pricing.py",
    "generation/behavior.py",
    "generation/customers.py",
    "generation/baskets.py",
    "generation/traffic.py",
    "generation/inventory_policy.py",
    "generation/incidents.py",
    "generation/network.py",
    "generation/dims.py",
    "generation/receipts.py",
    "generation/returns.py",
    "generation/dc_supply.py",
    "generation/fulfillment.py",
    "generation/store_activity.py",
    "generation/online_orders.py",
    "generation/promotions.py",
    "generation/marketing.py",
    "generation/attribution.py",
    "generation/sensors.py",
    "generation/inventory_balances.py",
    "generation/inventory.py",
    "generation/gold_rules.py",
    "generation/gold.py",
    "generation/job_locks.py",
    "generation/invariants.py",
    "generation/handoff.py",
    "generation/engine.py",
    "generation/publication.py",
    "generation/writer.py",
]

# engine.py imports sibling modules under aliases (``from retail_setup.generation
# import dims as dims_mod, inventory, ...``). After import stripping the cell is
# one flat namespace, so module-qualified calls must become bare names.
ENGINE_ALIASES = [
    "dims_mod",
    "receipts_mod",
    "returns_mod",
    "online_orders",
    "promotions",
    "marketing",
    "attribution",
    "store_activity",
    "sensors",
    "inventory",
]

# Generation notebooks share one template; each runs its slice of the engine's
# stage graph (``STAGES``). Title and summary are injected at build time.
STAGE_TEMPLATE = "driver-03-stage.py"
STAGE_NOTEBOOK_TEXT = {
    "setup-03-generate-sales": (
        "Setup 03 — Generate sales",
        "Builds candidate in-store receipts and resolves them against the causal "
        "inventory policy (fulfillment), with each DC's stock, supplier lead times and "
        "logistics incidents; ship-from-DC online lines from setup-04 draw on DC stock. "
        "Every receipt-dependent notebook waits for this one.",
    ),
    "setup-04-generate-online-orders": (
        "Setup 04 — Generate online orders",
        "Builds online order headers, lines, and payments. Needs only dimensions; "
        "setup-03 waits for it because ship-from-DC lines draw on DC stock.",
    ),
    "setup-05-generate-marketing": (
        "Setup 05 — Generate marketing",
        "Builds background ad impressions. Needs only dimensions, so it runs alongside setup-03.",
    ),
    "setup-06-generate-returns-and-promotions": (
        "Setup 06 — Generate returns and promotions",
        "Builds refunds and promotion facts from the fulfilled sales (after setup-03).",
    ),
    "setup-07-generate-store-activity": (
        "Setup 07 — Generate store activity",
        "Builds store open/close events, foot traffic, BLE pings, and zone changes "
        "(after setup-03).",
    ),
    "setup-08-generate-inventory": (
        "Setup 08 — Generate inventory",
        "Builds store and DC inventory ledgers, truck moves and loads (planned and "
        "actual arrivals), reorders, stockouts and logistics incidents from the "
        "fulfillment plan (after setup-03).",
    ),
    "setup-09-attribute-marketing": (
        "Setup 09 — Attribute marketing",
        "Applies deterministic last-touch attribution across receipts, returns, online "
        "orders, payments, promotions, and impressions (after setup-04, 05, and 06).",
    ),
}

TEMPLATE_FOR = {
    "setup-01-seed-dictionaries": "setup-01-seed-dictionaries.ipynb.py",
    "setup-02-generate-dimensions": "driver-02-dimensions.py",
    **{name: STAGE_TEMPLATE for name in STAGE_NOTEBOOK_TEXT},
    "setup-10-publish-silver": "driver-10-publish.py",
    "setup-11-build-gold": "driver-11-gold.py",
    "stream-events": "driver-05-stream.py",
}

# Notebooks that do NOT embed the batch engine cell (self-contained logic).
NO_ENGINE = {"setup-01-seed-dictionaries", "stream-events"}
STREAM_MODULES = [
    "dictionaries/models.py",
    "dictionaries/loader.py",
    "config/generation.py",
    "generation/schemas.py",
    "generation/price_points.py",
    "generation/runtime.py",
    "generation/vocabulary.py",
    "generation/calibration.py",
    "generation/stream_calendar.py",
    "generation/pricing.py",
    "generation/behavior.py",
    "generation/customers.py",
    "generation/baskets.py",
    "generation/traffic.py",
    "generation/receipts.py",
    "generation/store_activity.py",
    "generation/marketing.py",
    "generation/attribution.py",
    "generation/inventory_policy.py",
    "generation/incidents.py",
    "generation/network.py",
    "generation/stream_baskets.py",
    "generation/stream_control.py",
    "generation/stream_frames.py",
    "generation/stream_state.py",
    "generation/stream_supply.py",
    "generation/stream_events.py",
]

# Lakehouse notebooks under fabric/lakehouse/ are hand-authored, except cells
# that start with SHARED_CELL_MARKER: those are copies of package modules, so
# the setup notebooks and the Lakehouse pipelines share one definition.
LAKEHOUSE_DIR = UTILITY.parent / "fabric" / "lakehouse"
SHARED_CELL_MARKER = "# SHARED SOURCE (generated - do not edit): retail_setup/"
_JOB_LOCKS = "generation/job_locks.py"
LAKEHOUSE_SHARED_CELLS: dict[str, list[str]] = {
    "03-streaming-to-silver": [_JOB_LOCKS],
    "04-streaming-to-gold": ["generation/gold_rules.py", _JOB_LOCKS],
    "05-maintain-delta-tables": [_JOB_LOCKS],
    "06-ml-demand-forecast": [_JOB_LOCKS],
    "07-ml-market-basket": [_JOB_LOCKS],
    "08-ml-customer-segmentation": [_JOB_LOCKS],
    "09-ml-churn-prediction": [_JOB_LOCKS],
    "10-ml-promotion-effectiveness": [_JOB_LOCKS],
    "12-ml-stockout-prediction": [_JOB_LOCKS],
    "90-augment-and-dedupe-receipts": [_JOB_LOCKS],
}

_PKG_IMPORT = re.compile(r"^\s*(from retail_setup|import retail_setup)")


def strip_package_imports(source: str) -> str:
    """Drop every retail_setup import line, including multi-line from-imports."""
    out: list[str] = []
    lines = source.split("\n")
    i = 0
    while i < len(lines):
        line = lines[i]
        if _PKG_IMPORT.match(line):
            # Multi-line parenthesized from-import: consume until the closing paren.
            depth = line.count("(") - line.count(")")
            while depth > 0:
                i += 1
                depth += lines[i].count("(") - lines[i].count(")")
            i += 1
            continue
        out.append(line)
        i += 1
    return "\n".join(out)


def rewrite_engine_aliases(source: str) -> str:
    """Rewrite engine.py's module-qualified calls (dims_mod.foo -> foo).

    NOTE for module authors: never use `from retail_setup... import x as y` in
    engine-bundled modules — the import-strip would leave the alias name
    dangling at Fabric runtime (compile() can't catch NameErrors).
    """
    pattern = re.compile(r"\b(" + "|".join(ENGINE_ALIASES) + r")\.")
    rewritten = pattern.sub("", source)
    # downstream guards (compile + no-'_mod.' scan) catch any escape; the sub
    # itself is total over the known alias list, so no re-scan here
    return rewritten


def build_engine_source() -> str:
    parts = [
        "# ENGINE SOURCE (generated — do not edit)",
        "# Built by scripts/build_notebooks.py from utility/src/retail_setup/.",
        "",
    ]
    for rel in ENGINE_MODULES:
        source = (SRC / rel).read_text(encoding="utf-8")
        source = strip_package_imports(source)
        if rel == "generation/engine.py":
            source = rewrite_engine_aliases(source)
        parts.append(f"# --- retail_setup/{rel} ---")
        parts.append(source.strip("\n"))
        parts.append("")
    engine = "\n".join(parts).rstrip("\n")

    # Safety gates: must be valid standalone python, with no package imports,
    # no unresolved module aliases, and no Fabric-only calls.
    compile(engine, "<engine>", "exec")
    for line in engine.split("\n"):
        if re.match(r"^\s*(from|import)\s", line):
            assert "retail_setup" not in line, f"unstripped package import: {line!r}"
    assert "_mod." not in engine, "unrewritten module alias remains in engine source"
    assert "mssparkutils" not in engine, "Fabric-only call leaked into engine cell"
    return engine


def parse_template(text: str) -> list[tuple[str, str]]:
    """Split a cell-marker python file into (cell_type, source) pairs."""
    cells: list[tuple[str, list[str]]] = []
    current: tuple[str, list[str]] | None = None
    for line in text.split("\n"):
        stripped = line.strip()
        if stripped == "# %% [markdown]":
            current = ("markdown", [])
            cells.append(current)
        elif stripped == "# %% [engine]":
            current = ("engine", [])
            cells.append(current)
        elif stripped == "# %% [behavior]":
            current = ("behavior", [])
            cells.append(current)
        elif stripped == "# %% [parameters]":
            current = ("parameters", [])
            cells.append(current)
        elif stripped == "# %%" or stripped.startswith("# %% "):
            current = ("code", [])
            cells.append(current)
        else:
            if current is None:
                raise ValueError(f"content before first cell marker: {line!r}")
            current[1].append(line)

    result: list[tuple[str, str]] = []
    for kind, lines in cells:
        if kind == "markdown":
            lines = [re.sub(r"^# ?", "", line) for line in lines]
        body = "\n".join(lines).strip("\n")
        result.append((kind, body))
    return result


def _source_lines(source: str) -> list[str]:
    lines = source.split("\n")
    return [line + "\n" for line in lines[:-1]] + [lines[-1]]


def _template_text(name: str, template_path: Path) -> str:
    text = template_path.read_text(encoding="utf-8")
    if template_path.name != STAGE_TEMPLATE:
        return text
    title, summary = STAGE_NOTEBOOK_TEXT[name]
    text = (
        text.replace("__SETUP_NOTEBOOK__", name)
        .replace("__SETUP_TITLE__", title)
        .replace("__SETUP_SUMMARY__", summary)
    )
    assert "__SETUP_" not in text, f"unreplaced stage placeholder in {name}"
    return text


def render_notebook(
    template_path: Path,
    engine_source: str | None,
    name: str | None = None,
) -> dict:
    cells = []
    text = _template_text(name or template_path.stem, template_path)
    for index, (kind, body) in enumerate(parse_template(text)):
        if kind == "behavior":
            kind = "code"
            body = "\n\n".join(
                strip_package_imports((SRC / rel).read_text(encoding="utf-8"))
                for rel in STREAM_MODULES
            )
            compile(body, "<stream-behavior>", "exec")
        if kind == "engine":
            if engine_source is None:
                raise ValueError(f"{template_path.name} has an engine cell but no engine source")
            kind, body = "code", engine_source
        metadata: dict = {}
        if kind == "parameters":
            # Fabric parameters cell: a code cell tagged so the pipeline can override it.
            kind = "code"
            metadata = {"tags": ["parameters"]}
        cell = {"cell_type": kind, "id": f"cell-{index}", "metadata": metadata}
        if kind == "code":
            cell["execution_count"] = None
            cell["outputs"] = []
        cell["source"] = _source_lines(body)
        cells.append(cell)
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python"},
            "trident": {
                "lakehouse": {
                    "default_lakehouse_name": "{{LAKEHOUSE_NAME}}",
                },
            },
            "retail_setup": {
                "lakehouse_name": "{{LAKEHOUSE_NAME}}",
                "store_type": "{{STORE_TYPE}}",
                "rendered_ref": "{{DICTIONARY_REF}}",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def shared_cell_source(rel: str) -> str:
    """The generated body of a Lakehouse notebook cell that copies ``rel``."""
    module = strip_package_imports((SRC / rel).read_text(encoding="utf-8")).strip("\n")
    body = "\n".join(
        [
            f"{SHARED_CELL_MARKER}{rel}",
            f"# Edit utility/src/retail_setup/{rel}, then run utility/scripts/build_notebooks.py.",
            "",
            module,
        ]
    )
    compile(body, f"<shared {rel}>", "exec")
    assert "retail_setup" not in "\n".join(
        line for line in body.split("\n") if re.match(r"^\s*(from|import)\s", line)
    ), f"unstripped package import in shared module {rel}"
    return body


def render_lakehouse_notebook(path: Path, modules: list[str]) -> tuple[str, str]:
    """Return (committed text, rebuilt text) for a Lakehouse notebook's shared cells."""
    committed = path.read_text(encoding="utf-8").replace("\r\n", "\n")
    notebook = json.loads(committed)
    found: list[str] = []
    for cell in notebook["cells"]:
        source = "".join(cell.get("source", []))
        if cell.get("cell_type") != "code" or not source.startswith(SHARED_CELL_MARKER):
            continue
        rel = source.split("\n", 1)[0][len(SHARED_CELL_MARKER) :].strip()
        if rel not in modules:
            raise ValueError(f"{path.name}: shared cell for undeclared module {rel}")
        cell["source"] = _source_lines(shared_cell_source(rel))
        found.append(rel)
    if sorted(found) != sorted(modules):
        raise ValueError(f"{path.name}: shared cells {found} != declared {modules}")
    rebuilt = json.dumps(notebook, indent=1, ensure_ascii=False)
    if committed.endswith("\n"):
        rebuilt += "\n"
    return committed, rebuilt


def build_lakehouse_shared(write: bool) -> list[Path]:
    """Refresh (or, with ``write=False``, only diff) the Lakehouse shared cells."""
    if not LAKEHOUSE_DIR.is_dir():
        return []
    drifted = []
    for name, modules in LAKEHOUSE_SHARED_CELLS.items():
        path = LAKEHOUSE_DIR / f"{name}.ipynb"
        committed, rebuilt = render_lakehouse_notebook(path, modules)
        if committed != rebuilt:
            drifted.append(path)
            if write:
                path.write_text(rebuilt, encoding="utf-8", newline="\n")
    return drifted


def notebook_json(nb: dict) -> str:
    # byte-stability relies on insertion-stable dict order from render paths;
    # do NOT add sort_keys=True (it would reorder committed notebooks)
    return json.dumps(nb, indent=1, ensure_ascii=False) + "\n"


def build_all(output_dir: Path) -> dict[str, str]:
    engine_source = build_engine_source()
    output_dir.mkdir(parents=True, exist_ok=True)
    built: dict[str, str] = {}
    for name, template in TEMPLATE_FOR.items():
        needs_engine = name not in NO_ENGINE
        nb = render_notebook(TEMPLATES / template, engine_source if needs_engine else None, name)
        payload = notebook_json(nb)
        (output_dir / f"{name}.ipynb").write_text(payload, encoding="utf-8", newline="\n")
        built[name] = payload
    return built


def check() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        built = build_all(Path(tmp))
    drifted = []
    for name, payload in built.items():
        committed = NOTEBOOKS_DIR / f"{name}.ipynb"
        if not committed.exists() or committed.read_text(encoding="utf-8") != payload:
            drifted.append(committed)
    # A committed notebook no template builds (e.g. after a rename) is drift too.
    drifted.extend(path for path in sorted(NOTEBOOKS_DIR.glob("*.ipynb")) if path.stem not in built)
    drifted.extend(build_lakehouse_shared(write=False))
    if drifted:
        print("notebook drift detected — re-run `python scripts/build_notebooks.py`:")
        for path in drifted:
            print(f"  {path.relative_to(UTILITY.parent)}")
        return 1
    print(f"{len(built)} notebooks in sync")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=NOTEBOOKS_DIR,
        help="directory to write the .ipynb files (default: utility/notebooks)",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="rebuild to a temp dir and diff against committed notebooks",
    )
    args = parser.parse_args(argv)
    if args.check:
        return check()
    built = build_all(args.output_dir)
    for name in built:
        print(f"built {args.output_dir / f'{name}.ipynb'}")
    for path in build_lakehouse_shared(write=True):
        print(f"refreshed shared cells in {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
