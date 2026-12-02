"""
StreamLens - LOAD step.

Evolved from Task 3's load/loader.py and Task 2's load_api_data.py.

Kept from Task 3: batched PostgreSQL inserts via SQLAlchemy, NaN/numpy →
Python value conversion, rejected records stored with reason codes, one audit
row per ETL run in etl_run_log.
Kept from Task 2: ON CONFLICT … DO UPDATE upserts keyed on the natural
source id (re-running updates rows instead of duplicating them), and the whole
batch in ONE transaction - if anything fails nothing is half-written.

Changed: Task 3's ON CONFLICT DO NOTHING became DO UPDATE, because product
prices / stock legitimately change between runs and must not be ignored.
Order lines are replaced per order (delete + insert inside the transaction) so
a cart that lost a line does not keep a stale one.
"""

import json
import math
from datetime import datetime
from decimal import Decimal

import numpy as np
import pandas as pd
from sqlalchemy import MetaData, bindparam, func, literal_column, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from database.connection import get_engine
from utils.logger import setup_logger

logger = setup_logger("loader")

BATCH_SIZE = 500

# table -> conflict target (natural key).  Order matters: parents before children.
UPSERT_TABLES = [
    ("categories", ["category_slug"]),
    ("products", ["product_id"]),
    ("customers", ["customer_id"]),
    ("addresses", ["customer_id"]),
    ("companies", ["customer_id"]),
    ("orders", ["order_id"]),
]
TIMESTAMPED = {"categories", "products", "customers", "orders"}


def py_safe(value):
    """Convert pandas/numpy scalars to plain Python values the DB driver accepts."""
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.floating):
        return None if (np.isnan(value) or np.isinf(value)) else float(value)
    if isinstance(value, np.bool_):
        return bool(value)
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, Decimal):
        return float(value)
    return value


def json_safe(record: dict) -> dict:
    """Make a record JSON-serialisable (for rejected-record storage)."""
    out = {}
    for key, value in record.items():
        if isinstance(value, (list, dict)):
            out[key] = value
            continue
        value = py_safe(value)
        out[key] = value.isoformat() if isinstance(value, datetime) else value
    return out


def to_records(df: pd.DataFrame) -> list[dict]:
    return [{k: py_safe(v) for k, v in row.items()} for row in df.to_dict(orient="records")]


class DataLoader:
    """Loads transformed frames, rejected records and audit data into PostgreSQL."""

    def __init__(self, etl_run_id: str):
        self.etl_run_id = etl_run_id
        self._engine = get_engine()
        self._meta = MetaData()
        self._meta.reflect(bind=self._engine, only=[t for t, _ in UPSERT_TABLES]
                           + ["order_items", "etl_rejected_records"])

    # ── Processed data ───────────────────────────────────────────────────────

    def load(self, frames: dict[str, pd.DataFrame]) -> dict:
        """Upsert all entities in one transaction.  Returns per-table counts."""
        stats = {}
        with self._engine.begin() as conn:
            for table_name, conflict_cols in UPSERT_TABLES:
                stats[table_name] = self._upsert(conn, table_name, frames[table_name], conflict_cols)
            stats["order_items"] = self._replace_order_items(
                conn, frames["order_items"], frames["orders"]["order_id"])

        for table_name, s in stats.items():
            logger.info(f"[LOAD] {table_name:<12} inserted={s['inserted']:>4} updated={s['updated']:>4}")
        return stats

    def _upsert(self, conn, table_name: str, df: pd.DataFrame, conflict_cols: list) -> dict:
        table = self._meta.tables[table_name]
        records = to_records(df)
        inserted = updated = 0
        for start in range(0, len(records), BATCH_SIZE):
            stmt = pg_insert(table).values(records[start:start + BATCH_SIZE])
            update_cols = {c: stmt.excluded[c] for c in df.columns if c not in conflict_cols}
            if table_name in TIMESTAMPED:
                update_cols["updated_at"] = func.now()
            stmt = stmt.on_conflict_do_update(index_elements=conflict_cols, set_=update_cols)
            # xmax = 0 only for freshly inserted rows → lets us report inserts vs updates
            result = conn.execute(stmt.returning(literal_column("(xmax = 0)").label("inserted")))
            flags = [row.inserted for row in result]
            inserted += sum(flags)
            updated += len(flags) - sum(flags)
        return {"inserted": inserted, "updated": updated}

    def _replace_order_items(self, conn, items: pd.DataFrame, order_ids: pd.Series) -> dict:
        table = self._meta.tables["order_items"]
        ids = [int(i) for i in order_ids]
        replaced = 0
        if ids:
            replaced = conn.execute(
                table.delete().where(table.c.order_id.in_(bindparam("ids", expanding=True))),
                {"ids": ids},
            ).rowcount
        records = to_records(items)
        for start in range(0, len(records), BATCH_SIZE):
            conn.execute(table.insert(), records[start:start + BATCH_SIZE])
        # previously-present lines count as updated, the remainder as new
        return {"inserted": max(len(records) - replaced, 0), "updated": min(replaced, len(records))}

    # ── Rejected records ─────────────────────────────────────────────────────

    def load_rejected(self, rejected: dict[str, pd.DataFrame], raw_batch: str | None) -> int:
        """Store rejected records for this run (replacing any from a retried attempt)."""
        table = self._meta.tables["etl_rejected_records"]
        key_col = {"products": "product_id", "customers": "customer_id",
                   "orders": "order_id", "order_items": "order_id"}
        rows = []
        for entity, df in rejected.items():
            for record in df.to_dict(orient="records"):
                reasons = record.pop("_rejection_reasons", "UNKNOWN")
                source_id = py_safe(record.get(key_col[entity]))
                if entity == "order_items" and record.get("line_number") is not None:
                    source_id = f"{source_id}#{py_safe(record.get('line_number'))}"
                rows.append({
                    "etl_run_id": self.etl_run_id,
                    "entity": entity,
                    "source_id": None if source_id is None else str(source_id)[:60],
                    "raw_batch": raw_batch,
                    "record_data": json_safe(record),
                    "rejection_reason": reasons,
                })
        with self._engine.begin() as conn:
            conn.execute(table.delete().where(table.c.etl_run_id == self.etl_run_id))
            if rows:
                conn.execute(table.insert(), rows)
        logger.info(f"[LOAD] etl_rejected_records - {len(rows)} rows stored")
        return len(rows)


# ── ETL run log (from Task 3's log_etl_run, now updated through the run) ─────

def start_run(run_id: str, raw_batch: str | None, trigger_type: str = "manual") -> None:
    with get_engine().begin() as conn:
        conn.execute(text("""
            INSERT INTO etl_run_log (run_id, trigger_type, raw_batch, started_at, status)
            VALUES (:run_id, :trigger_type, :raw_batch, now(), 'running')
            ON CONFLICT (run_id) DO UPDATE SET
                raw_batch = EXCLUDED.raw_batch, status = 'running',
                completed_at = NULL, error_message = NULL
        """), {"run_id": run_id, "trigger_type": trigger_type, "raw_batch": raw_batch})


def update_run(run_id: str, **fields) -> None:
    """Update counters / status.  status='success'|'failed' also stamps completed_at."""
    allowed = {"status", "total_extracted", "total_valid", "total_rejected", "total_loaded",
               "entity_stats", "error_message"}
    unknown = set(fields) - allowed
    if unknown:
        raise ValueError(f"Unknown run-log fields: {unknown}")
    if "entity_stats" in fields:
        fields["entity_stats"] = json.dumps(fields["entity_stats"], default=str)
    sets = [f"{k} = CAST(:{k} AS JSONB)" if k == "entity_stats" else f"{k} = :{k}" for k in fields]
    if fields.get("status") in ("success", "failed"):
        sets.append("completed_at = now()")
    with get_engine().begin() as conn:
        result = conn.execute(
            text(f"UPDATE etl_run_log SET {', '.join(sets)} WHERE run_id = :run_id"),
            {**fields, "run_id": run_id},
        )
        if result.rowcount == 0:   # e.g. failure before the run was registered
            conn.execute(text("""
                INSERT INTO etl_run_log (run_id, started_at, status, error_message)
                VALUES (:run_id, now(), :status, :error_message)
            """), {"run_id": run_id, "status": fields.get("status", "failed"),
                   "error_message": fields.get("error_message")})
