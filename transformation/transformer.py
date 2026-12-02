"""
StreamLens - TRANSFORM step.

Evolved from Task 3's transform/transformer.py: same design (a class of
small, individually testable steps that each return a new DataFrame, audit
columns, final column selection matching the database table).  The weather
enrichments (heat index, temperature/humidity/wind bands) were replaced with
e-commerce ones:

products     trim text, normalise category → slug + display name, blank brand → NULL,
             final_price after discount, rating_band, stock_status
categories   derived dimension from the product categories
customers    trim text, lower-case email, full_name, age_group
orders       discount_amount, discount_rate
order_items  line_discount
all          etl_run_id audit column
"""

import pandas as pd

from config.settings import LOW_STOCK_THRESHOLD
from utils.logger import setup_logger

logger = setup_logger("transformer")

# Final column sets - must match database/schema.sql
TABLE_COLUMNS = {
    "categories": ["category_slug", "category_name"],
    "products": [
        "product_id", "sku", "title", "description", "category_slug", "brand", "price",
        "discount_percentage", "final_price", "rating", "rating_band", "stock", "stock_status",
        "availability_status", "minimum_order_quantity", "review_count", "etl_run_id",
    ],
    "customers": [
        "customer_id", "first_name", "last_name", "full_name", "username", "email", "phone",
        "age", "age_group", "gender", "role", "etl_run_id",
    ],
    "addresses": [
        "customer_id", "street", "city", "state", "state_code", "postal_code", "country",
        "latitude", "longitude",
    ],
    "companies": ["customer_id", "company_name", "department", "job_title"],
    "orders": [
        "order_id", "customer_id", "total_products", "total_quantity", "gross_amount",
        "net_amount", "discount_amount", "discount_rate", "etl_run_id",
    ],
    "order_items": [
        "order_id", "line_number", "product_id", "product_title", "quantity", "unit_price",
        "discount_percentage", "line_gross", "line_net", "line_discount",
    ],
}

RATING_BANDS = [(4.5, "Excellent"), (4.0, "Good"), (3.0, "Average"), (0.0, "Poor")]
AGE_BINS = [0, 24, 34, 44, 54, 200]
AGE_LABELS = ["18-24", "25-34", "35-44", "45-54", "55+"]


def _strip_text(df: pd.DataFrame, columns: list) -> pd.DataFrame:
    """Trim whitespace; empty strings become NULL."""
    for col in columns:
        if col in df.columns:
            cleaned = [(v.strip() or None) if isinstance(v, str) else (None if pd.isna(v) else v)
                       for v in df[col]]
            # explicit object dtype: pandas 3 would otherwise infer a string dtype and turn None into NaN
            df[col] = pd.Series(cleaned, index=df.index, dtype=object)
    return df


def rating_band(rating: float) -> str:
    for threshold, label in RATING_BANDS:
        if rating >= threshold:
            return label
    return "Poor"


def stock_status(stock: int, low_threshold: int = LOW_STOCK_THRESHOLD) -> str:
    if stock <= 0:
        return "Out of Stock"
    if stock < low_threshold:
        return "Low Stock"
    return "In Stock"


def category_name(slug: str) -> str:
    return slug.replace("-", " ").title()


class DataTransformer:
    """Turns validated frames into analytics-ready, table-shaped frames."""

    def __init__(self, etl_run_id: str):
        self.etl_run_id = etl_run_id

    def transform(self, clean: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
        logger.info("=" * 55)
        logger.info(f"[TRANSFORM] Run {self.etl_run_id}")
        logger.info("=" * 55)

        products = self.transform_products(clean["products"])
        customers = self.transform_customers(clean["customers"])
        out = {
            "categories": self.derive_categories(products),
            "products": products,
            "customers": customers,
            "addresses": customers.copy(),
            "companies": customers.copy(),
            "orders": self.transform_orders(clean["orders"]),
            "order_items": self.transform_order_items(clean["order_items"]),
        }
        out = {name: self._select(name, df) for name, df in out.items()}
        for name, df in out.items():
            logger.info(f"[TRANSFORM] {name:<12} {len(df):>5} rows, {df.shape[1]} columns")
        return out

    # ── Products ─────────────────────────────────────────────────────────────

    def transform_products(self, df: pd.DataFrame) -> pd.DataFrame:
        df = _strip_text(df.copy(), ["sku", "title", "description", "category", "brand",
                                     "availability_status"])
        df["category_slug"] = df["category"].str.lower().str.replace(r"\s+", "-", regex=True)
        df["price"] = df["price"].round(2)
        df["discount_percentage"] = df["discount_percentage"].round(2)
        df["final_price"] = (df["price"] * (1 - df["discount_percentage"] / 100)).round(2)
        df["rating"] = df["rating"].round(2)
        df["rating_band"] = df["rating"].map(rating_band)
        df["stock_status"] = df["stock"].map(stock_status)
        df["review_count"] = df["review_count"].fillna(0)
        df["etl_run_id"] = self.etl_run_id
        return df

    @staticmethod
    def derive_categories(products: pd.DataFrame) -> pd.DataFrame:
        cats = products[["category_slug"]].drop_duplicates().sort_values("category_slug")
        cats["category_name"] = cats["category_slug"].map(category_name)
        return cats.reset_index(drop=True)

    # ── Customers (+ addresses / companies, the Task 2 model) ────────────────

    def transform_customers(self, df: pd.DataFrame) -> pd.DataFrame:
        df = _strip_text(df.copy(), [
            "first_name", "last_name", "username", "email", "phone", "gender", "role", "street",
            "city", "state", "state_code", "postal_code", "country", "company_name",
            "department", "job_title",
        ])
        df["email"] = df["email"].str.lower()
        df["full_name"] = df["first_name"] + " " + df["last_name"]
        df["gender"] = df["gender"].map(lambda g: g.title() if isinstance(g, str) else None)
        df["age_group"] = pd.cut(df["age"].astype("float64"), bins=AGE_BINS, labels=AGE_LABELS)
        df["age_group"] = df["age_group"].astype(object).where(df["age_group"].notna(), None)
        df["latitude"] = df["latitude"].round(6)
        df["longitude"] = df["longitude"].round(6)
        df["etl_run_id"] = self.etl_run_id
        return df

    # ── Orders ───────────────────────────────────────────────────────────────

    def transform_orders(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["gross_amount"] = df["gross_amount"].round(2)
        df["net_amount"] = df["net_amount"].round(2)
        df["discount_amount"] = (df["gross_amount"] - df["net_amount"]).round(2)
        gross = df["gross_amount"].where(df["gross_amount"] > 0)
        df["discount_rate"] = (df["discount_amount"] / gross * 100).round(2).fillna(0.0)
        df["etl_run_id"] = self.etl_run_id
        return df

    def transform_order_items(self, df: pd.DataFrame) -> pd.DataFrame:
        df = _strip_text(df.copy(), ["product_title"])
        for col in ("unit_price", "discount_percentage", "line_gross", "line_net"):
            df[col] = df[col].round(2)
        df["line_discount"] = (df["line_gross"] - df["line_net"]).round(2)
        return df

    # ── Helpers ──────────────────────────────────────────────────────────────

    @staticmethod
    def _select(name: str, df: pd.DataFrame) -> pd.DataFrame:
        return df[TABLE_COLUMNS[name]].reset_index(drop=True)
