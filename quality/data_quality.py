"""
StreamLens - post-load data-quality checks.

Record-level validation happens *before* loading (validation/validator.py).
These checks run *after* loading, against the database itself, and verify
things a single record cannot prove: totals agree across tables, every
customer has an address, the run loaded what validation passed, etc.

Each check stores a row in data_quality_results.  A failed *critical* check
raises DataQualityError, which fails the Airflow task (and the run).  A failed
*warning* is recorded and shown on the dashboard but does not stop the run.
"""

from dataclasses import dataclass

from sqlalchemy import text

from config.settings import WARN_REJECTION_RATE
from database.connection import get_engine
from utils.logger import setup_logger

logger = setup_logger("data_quality")


class DataQualityError(Exception):
    """One or more critical post-load checks failed."""


@dataclass
class Check:
    name: str
    severity: str        # 'critical' | 'warning'
    sql: str             # returns one number
    passes: callable     # number -> bool
    description: str


CHECKS = [
    Check("products_loaded", "critical", "SELECT COUNT(*) FROM products",
          lambda v: v > 0, "Products table is not empty"),
    Check("customers_loaded", "critical", "SELECT COUNT(*) FROM customers",
          lambda v: v > 0, "Customers table is not empty"),
    Check("orders_loaded", "critical", "SELECT COUNT(*) FROM orders",
          lambda v: v > 0, "Orders table is not empty"),
    Check("orders_without_items", "critical", """
          SELECT COUNT(*) FROM orders o
          WHERE NOT EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.order_id)""",
          lambda v: v == 0, "Every order has at least one line item"),
    Check("order_gross_matches_items", "critical", """
          SELECT COUNT(*) FROM orders o
          JOIN (SELECT order_id, SUM(line_gross) s FROM order_items GROUP BY order_id) i USING (order_id)
          WHERE ABS(o.gross_amount - i.s) > 0.05""",
          lambda v: v == 0, "Order gross amount equals the sum of its lines"),
    Check("order_net_matches_items", "critical", """
          SELECT COUNT(*) FROM orders o
          JOIN (SELECT order_id, SUM(line_net) s FROM order_items GROUP BY order_id) i USING (order_id)
          WHERE ABS(o.net_amount - i.s) > 0.05""",
          lambda v: v == 0, "Order net amount equals the sum of its lines"),
    Check("order_quantity_matches_items", "critical", """
          SELECT COUNT(*) FROM orders o
          JOIN (SELECT order_id, SUM(quantity) q FROM order_items GROUP BY order_id) i USING (order_id)
          WHERE o.total_quantity <> i.q""",
          lambda v: v == 0, "Order quantity equals the sum of its line quantities"),
    Check("final_price_not_above_price", "critical",
          "SELECT COUNT(*) FROM products WHERE final_price > price",
          lambda v: v == 0, "Discounted price never exceeds list price"),
    Check("run_loaded_all_valid_records", "critical", """
          SELECT ABS(total_valid - total_loaded) FROM etl_run_log WHERE run_id = :run_id""",
          lambda v: v == 0, "This run loaded exactly the records that passed validation"),
    Check("customers_without_address", "warning", """
          SELECT COUNT(*) FROM customers c
          WHERE NOT EXISTS (SELECT 1 FROM addresses a WHERE a.customer_id = c.customer_id)""",
          lambda v: v == 0, "Every customer has an address"),
    Check("run_rejection_rate_pct", "warning", """
          SELECT COALESCE(ROUND(total_rejected::NUMERIC / NULLIF(total_extracted, 0) * 100, 2), 0)
          FROM etl_run_log WHERE run_id = :run_id""",
          lambda v: v <= WARN_REJECTION_RATE * 100,
          f"Rejected share of records is at most {WARN_REJECTION_RATE:.0%}"),
    Check("orders_with_repeated_product_lines", "warning", """
          SELECT COUNT(DISTINCT order_id) FROM (
              SELECT order_id FROM order_items GROUP BY order_id, product_id HAVING COUNT(*) > 1
          ) d""",
          lambda v: v == 0,
          "No order lists the same product on more than one line (source quirk; lines are kept)"),
]


def run_quality_checks(run_id: str) -> list[dict]:
    """Run all checks, store results for this run, raise if a critical check fails."""
    results = []
    with get_engine().begin() as conn:
        conn.execute(text("DELETE FROM data_quality_results WHERE etl_run_id = :r"), {"r": run_id})
        for check in CHECKS:
            value = conn.execute(text(check.sql), {"run_id": run_id}).scalar()
            value = float(value) if value is not None else None
            passed = value is not None and bool(check.passes(value))
            results.append({
                "etl_run_id": run_id,
                "check_name": check.name,
                "severity": check.severity,
                "status": "pass" if passed else "fail",
                "observed_value": value,
                "details": check.description,
            })
            level = logger.info if passed else (logger.error if check.severity == "critical" else logger.warning)
            level(f"[DQ] {'PASS' if passed else 'FAIL':<4} {check.severity:<8} {check.name} = {value}")
        conn.execute(text("""
            INSERT INTO data_quality_results
                (etl_run_id, check_name, severity, status, observed_value, details)
            VALUES (:etl_run_id, :check_name, :severity, :status, :observed_value, :details)
        """), results)

    failed = [r["check_name"] for r in results if r["status"] == "fail" and r["severity"] == "critical"]
    if failed:
        raise DataQualityError(f"Critical data-quality checks failed: {', '.join(failed)}")
    return results


def refresh_analytics() -> dict:
    """Refresh the materialized views the dashboard reads (order matters)."""
    counts = {}
    with get_engine().begin() as conn:
        for view in ("mv_product_sales", "mv_category_sales"):
            conn.execute(text(f"REFRESH MATERIALIZED VIEW {view}"))
            counts[view] = conn.execute(text(f"SELECT COUNT(*) FROM {view}")).scalar()
            logger.info(f"[ANALYTICS] {view} refreshed - {counts[view]} rows")
    return counts
