"""
StreamLens - EXTRACT step.

Reads one raw batch written by the ingestion layer and flattens the nested API
records into one pandas DataFrame per entity:

    products.json → products
    users.json    → customers     (address + company flattened, Task 2 model)
    carts.json    → orders        (cart header)
                  → order_items   (one row per cart line, with line_number)

Evolved from Task 3's extract/extractor.py (read JSON → flatten → DataFrame).
Changed: e-commerce flattening instead of the hourly weather layout, and the
silent fallback to synthetic data was removed - a missing or unreadable raw
batch is now an error, never replaced by fake data.

Values are kept exactly as delivered (object dtype, no coercion) so that the
validator can detect wrong types.  A record that is not a JSON object is kept
as a row with `_malformed` set, so it is rejected with a reason instead of
disappearing.
"""

import json
from pathlib import Path

import pandas as pd

from config.settings import RAW_DATA_DIR
from ingestion.api_ingestion import MANIFEST_NAME
from utils.logger import setup_logger

logger = setup_logger("extractor")

ENTITIES = ("products", "customers", "orders", "order_items")

PRODUCT_COLUMNS = [
    "product_id", "sku", "title", "description", "category", "brand", "price",
    "discount_percentage", "rating", "stock", "availability_status",
    "minimum_order_quantity", "review_count",
]
CUSTOMER_COLUMNS = [
    "customer_id", "first_name", "last_name", "username", "email", "phone", "age",
    "gender", "role", "street", "city", "state", "state_code", "postal_code", "country",
    "latitude", "longitude", "company_name", "department", "job_title",
]
ORDER_COLUMNS = [
    "order_id", "customer_id", "total_products", "total_quantity", "gross_amount", "net_amount",
]
ORDER_ITEM_COLUMNS = [
    "order_id", "line_number", "product_id", "product_title", "quantity", "unit_price",
    "discount_percentage", "line_gross", "line_net",
]


class RawDataError(Exception):
    """The raw batch is missing, incomplete or not in the expected format."""


def _nested(record: dict, key: str, problems: list) -> dict:
    """Return record[key] if it is an object; note a problem if it is something else."""
    value = record.get(key)
    if value is None:
        return {}
    if not isinstance(value, dict):
        problems.append(f"'{key}' is not an object")
        return {}
    return value


def _frame(rows: list, columns: list) -> pd.DataFrame:
    df = pd.DataFrame(rows, columns=columns + ["_malformed"], dtype=object)
    df["_malformed"] = df["_malformed"].where(df["_malformed"].notna(), None)
    return df


class RawDataExtractor:
    """Reads a raw batch folder and returns flat DataFrames per entity."""

    def __init__(self, raw_data_dir: Path = RAW_DATA_DIR):
        self.raw_data_dir = Path(raw_data_dir)

    # ── Batch discovery ──────────────────────────────────────────────────────

    def latest_batch(self) -> Path:
        """Newest *complete* batch (one that has a manifest)."""
        batches = sorted(
            (p for p in self.raw_data_dir.iterdir() if (p / MANIFEST_NAME).is_file()),
            key=lambda p: p.name,
        ) if self.raw_data_dir.is_dir() else []
        if not batches:
            raise RawDataError(
                f"No complete raw batch found in {self.raw_data_dir}. "
                "Run the ingestion step first: python -m ingestion.api_ingestion"
            )
        return batches[-1]

    # ── Public entry point ───────────────────────────────────────────────────

    def extract(self, batch_dir: Path | str | None = None) -> dict[str, pd.DataFrame]:
        batch_dir = Path(batch_dir) if batch_dir else self.latest_batch()
        logger.info(f"[EXTRACT] Reading raw batch {batch_dir.name}")

        products = self._read_records(batch_dir, "products")
        users = self._read_records(batch_dir, "users")
        carts = self._read_records(batch_dir, "carts")

        frames = {
            "products": self._flatten_products(products),
            "customers": self._flatten_users(users),
        }
        frames["orders"], frames["order_items"] = self._flatten_carts(carts)

        for name, df in frames.items():
            logger.info(f"[EXTRACT] {name:<12} {len(df):>5} rows")
        return frames

    # ── File reading ─────────────────────────────────────────────────────────

    def _read_records(self, batch_dir: Path, entity: str) -> list:
        path = batch_dir / f"{entity}.json"
        if not path.is_file():
            raise RawDataError(f"Raw file missing: {path}")
        try:
            with path.open("r", encoding="utf-8") as fh:
                payload = json.load(fh)
        except json.JSONDecodeError as exc:
            raise RawDataError(
                f"{path} is not valid JSON (line {exc.lineno}, column {exc.colno}): {exc.msg}"
            ) from exc

        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise RawDataError(f"{path} does not have the raw wrapper format {{..., 'data': [...]}}")
        if not payload["data"]:
            raise RawDataError(f"{path} contains no records")
        return payload["data"]

    # ── Flattening ───────────────────────────────────────────────────────────

    def _flatten_products(self, records: list) -> pd.DataFrame:
        rows = []
        for rec in records:
            if not isinstance(rec, dict):
                rows.append({"_malformed": f"record is {type(rec).__name__}, not an object"})
                continue
            reviews = rec.get("reviews")
            rows.append({
                "product_id": rec.get("id"),
                "sku": rec.get("sku"),
                "title": rec.get("title"),
                "description": rec.get("description"),
                "category": rec.get("category"),
                "brand": rec.get("brand"),
                "price": rec.get("price"),
                "discount_percentage": rec.get("discountPercentage"),
                "rating": rec.get("rating"),
                "stock": rec.get("stock"),
                "availability_status": rec.get("availabilityStatus"),
                "minimum_order_quantity": rec.get("minimumOrderQuantity"),
                "review_count": len(reviews) if isinstance(reviews, list) else 0,
            })
        return _frame(rows, PRODUCT_COLUMNS)

    def _flatten_users(self, records: list) -> pd.DataFrame:
        rows = []
        for rec in records:
            if not isinstance(rec, dict):
                rows.append({"_malformed": f"record is {type(rec).__name__}, not an object"})
                continue
            problems: list = []
            address = _nested(rec, "address", problems)
            coords = _nested(address, "coordinates", problems)
            company = _nested(rec, "company", problems)
            rows.append({
                "customer_id": rec.get("id"),
                "first_name": rec.get("firstName"),
                "last_name": rec.get("lastName"),
                "username": rec.get("username"),
                "email": rec.get("email"),
                "phone": rec.get("phone"),
                "age": rec.get("age"),
                "gender": rec.get("gender"),
                "role": rec.get("role"),
                "street": address.get("address"),
                "city": address.get("city"),
                "state": address.get("state"),
                "state_code": address.get("stateCode"),
                "postal_code": address.get("postalCode"),
                "country": address.get("country"),
                "latitude": coords.get("lat"),
                "longitude": coords.get("lng"),
                "company_name": company.get("name"),
                "department": company.get("department"),
                "job_title": company.get("title"),
                "_malformed": "; ".join(problems) or None,
            })
        return _frame(rows, CUSTOMER_COLUMNS)

    def _flatten_carts(self, records: list) -> tuple[pd.DataFrame, pd.DataFrame]:
        orders, items = [], []
        for rec in records:
            if not isinstance(rec, dict):
                orders.append({"_malformed": f"record is {type(rec).__name__}, not an object"})
                continue
            lines = rec.get("products")
            problem = None if isinstance(lines, list) else "'products' is not a list"
            orders.append({
                "order_id": rec.get("id"),
                "customer_id": rec.get("userId"),
                "total_products": rec.get("totalProducts"),
                "total_quantity": rec.get("totalQuantity"),
                "gross_amount": rec.get("total"),
                "net_amount": rec.get("discountedTotal"),
                "_malformed": problem,
            })
            for line_number, line in enumerate(lines if isinstance(lines, list) else [], start=1):
                if not isinstance(line, dict):
                    items.append({
                        "order_id": rec.get("id"), "line_number": line_number,
                        "_malformed": f"line is {type(line).__name__}, not an object",
                    })
                    continue
                items.append({
                    "order_id": rec.get("id"),
                    "line_number": line_number,
                    "product_id": line.get("id"),
                    "product_title": line.get("title"),
                    "quantity": line.get("quantity"),
                    "unit_price": line.get("price"),
                    "discount_percentage": line.get("discountPercentage"),
                    "line_gross": line.get("total"),
                    "line_net": line.get("discountedTotal"),
                })
        return _frame(orders, ORDER_COLUMNS), _frame(items, ORDER_ITEM_COLUMNS)
