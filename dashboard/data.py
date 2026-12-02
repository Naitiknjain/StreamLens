"""
Dashboard data access.  Every number on the dashboard comes from one of these
queries against the StreamLens PostgreSQL database — nothing is hard-coded.

Filters (category / stock status / rating band) are passed as arrays and
applied in SQL with `= ANY(:param)`.
"""

import pandas as pd
from sqlalchemy import text

from database.connection import get_engine


def _query(sql: str, **params) -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


PRODUCT_FILTER = """
    p.category_slug = ANY(:categories)
    AND p.stock_status = ANY(:stock_statuses)
    AND p.rating_band = ANY(:rating_bands)
"""


# ── Filter options ───────────────────────────────────────────────────────────

def filter_options() -> dict:
    cats = _query("SELECT category_slug, category_name FROM categories ORDER BY category_name")
    return {
        "categories": dict(zip(cats["category_name"], cats["category_slug"])),
        "stock_statuses": _query(
            "SELECT DISTINCT stock_status FROM products ORDER BY 1")["stock_status"].tolist(),
        "rating_bands": _query(
            "SELECT DISTINCT rating_band FROM products ORDER BY 1")["rating_band"].tolist(),
    }


# ── Business metrics (respect filters) ───────────────────────────────────────

def sales_kpis(f: dict) -> dict:
    row = _query(f"""
        SELECT COUNT(DISTINCT oi.order_id)       AS orders,
               COUNT(DISTINCT o.customer_id)     AS customers,
               COALESCE(SUM(oi.line_net), 0)     AS net_revenue,
               COALESCE(SUM(oi.line_gross), 0)   AS gross_revenue,
               COALESCE(SUM(oi.quantity), 0)     AS units_sold
        FROM order_items oi
        JOIN orders o   ON o.order_id = oi.order_id
        JOIN products p ON p.product_id = oi.product_id
        WHERE {PRODUCT_FILTER}
    """, **f).iloc[0].to_dict()
    products = _query(f"""
        SELECT COUNT(*) AS products,
               COUNT(*) FILTER (WHERE stock_status <> 'In Stock') AS stock_alerts
        FROM products p WHERE {PRODUCT_FILTER}
    """, **f).iloc[0].to_dict()
    return {**row, **products}


def product_sales(f: dict) -> pd.DataFrame:
    return _query(f"""
        SELECT ps.* FROM mv_product_sales ps
        JOIN products p ON p.product_id = ps.product_id
        WHERE {PRODUCT_FILTER}
    """, **f)


def revenue_by_customer_group(f: dict, column: str) -> pd.DataFrame:
    assert column in ("age_group", "gender")          # whitelisted: used as an identifier
    return _query(f"""
        SELECT c.{column} AS grp,
               SUM(oi.line_net)             AS net_revenue,
               COUNT(DISTINCT oi.order_id)  AS orders,
               COUNT(DISTINCT c.customer_id) AS customers
        FROM order_items oi
        JOIN orders o    ON o.order_id = oi.order_id
        JOIN customers c ON c.customer_id = o.customer_id
        JOIN products p  ON p.product_id = oi.product_id
        WHERE {PRODUCT_FILTER}
        GROUP BY c.{column}
        ORDER BY c.{column}
    """, **f)


def revenue_by_state(f: dict, limit: int = 10) -> pd.DataFrame:
    return _query(f"""
        SELECT a.state, SUM(oi.line_net) AS net_revenue, COUNT(DISTINCT oi.order_id) AS orders
        FROM order_items oi
        JOIN orders o    ON o.order_id = oi.order_id
        JOIN addresses a ON a.customer_id = o.customer_id
        JOIN products p  ON p.product_id = oi.product_id
        WHERE {PRODUCT_FILTER}
        GROUP BY a.state ORDER BY net_revenue DESC LIMIT :limit
    """, **f, limit=limit)


def orders_overview() -> pd.DataFrame:
    """Order-level values (whole orders, unfiltered)."""
    return _query("""
        SELECT o.order_id, c.full_name AS customer, o.total_products, o.total_quantity,
               o.gross_amount, o.net_amount, o.discount_amount, o.discount_rate
        FROM orders o JOIN customers c ON c.customer_id = o.customer_id
    """)


# ── Pipeline & data quality ──────────────────────────────────────────────────

def run_history(limit: int = 50) -> pd.DataFrame:
    return _query("""
        SELECT * FROM v_etl_run_summary ORDER BY started_at DESC LIMIT :limit
    """, limit=limit)


def dq_results(run_id: str) -> pd.DataFrame:
    return _query("""
        SELECT check_name, severity, status, observed_value, details
        FROM data_quality_results WHERE etl_run_id = :run_id
        ORDER BY severity, check_name
    """, run_id=run_id)


def rejection_reasons(run_id: str) -> pd.DataFrame:
    return _query("""
        SELECT entity, split_part(reason, '(', 1) AS reason, COUNT(*) AS records
        FROM etl_rejected_records,
             LATERAL unnest(string_to_array(rejection_reason, '; ')) AS reason
        WHERE etl_run_id = :run_id
        GROUP BY 1, 2 ORDER BY records DESC
    """, run_id=run_id)


def rejected_sample(run_id: str, limit: int = 50) -> pd.DataFrame:
    return _query("""
        SELECT entity, source_id, rejection_reason, record_data::TEXT AS record_data
        FROM etl_rejected_records WHERE etl_run_id = :run_id
        ORDER BY entity, id LIMIT :limit
    """, run_id=run_id, limit=limit)
