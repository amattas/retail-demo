"""Spark-free price points: charm price endings and department gross margins.

Shared by the dimension rows (``dimension_rows.compute_pricing``) and the shelf
price schedule (``pricing.shelf_price``), and importable without Spark.
"""

from math import floor

# (department-name token, gross margin low, high): the share of the sale price
# above cost, drawn per SKU (dimension_rows.compute_pricing). First token found applies.
DEPARTMENT_MARGINS: list[tuple[str, float, float]] = [
    ("electronic", 0.10, 0.25),
    ("jewel", 0.45, 0.65),
    ("watch", 0.40, 0.55),
    ("fragrance", 0.40, 0.60),
    ("toy", 0.30, 0.45),
    ("seasonal", 0.35, 0.55),
    ("footwear", 0.40, 0.55),
    ("apparel", 0.45, 0.60),
    ("clothing", 0.40, 0.55),
    ("accessor", 0.45, 0.60),
    ("sport", 0.30, 0.45),
    ("garden", 0.30, 0.45),
    ("home", 0.30, 0.50),
    ("automotive", 0.25, 0.40),
    ("office", 0.30, 0.50),
    ("tool", 0.30, 0.45),
    ("building", 0.20, 0.35),
    ("electrical", 0.30, 0.45),
    ("plumbing", 0.30, 0.45),
    ("paint", 0.40, 0.55),
    ("hardware", 0.35, 0.50),
    ("pet", 0.25, 0.40),
    ("baby", 0.20, 0.35),
    ("health", 0.25, 0.40),
    ("beauty", 0.35, 0.55),
    ("household", 0.20, 0.35),
    ("fresh", 0.25, 0.40),
    ("grocery", 0.15, 0.30),
]
DEFAULT_MARGIN = (0.25, 0.45)


def margin_band(department: str) -> tuple[float, float]:
    """(low, high) gross margin of a department name."""
    name = department.lower()
    for token, low, high in DEPARTMENT_MARGINS:
        if token in name:
            return low, high
    return DEFAULT_MARGIN


def charm_cents(cents: float) -> int:
    """The nearest charm price: .49 or .99 from $1, a 9-cent ending below it."""
    if cents >= 100:
        return max(99, int(floor((cents + 1) / 50 + 0.5)) * 50 - 1)
    return max(9, int(floor((cents + 1) / 10 + 0.5)) * 10 - 1)
