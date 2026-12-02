"""
End-to-end: raw JSON → extract → validate → transform → load → DQ → analytics,
against a real PostgreSQL test database (skipped if none is reachable).
Uses the committed fixture batch, so no API access is needed.
"""

import json
import shutil

import pytest
from sqlalchemy import text

from etl import etl_pipeline as pipeline

pytestmark = pytest.mark.integration


def scalar(engine, sql, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def rows(engine, sql, **params):
    with engine.connect() as conn:          # always close: an open transaction blocks DROP SCHEMA
        return conn.execute(text(sql), params).all()


def table_counts(engine) -> dict:
    tables = ["categories", "products", "customers", "addresses", "companies", "orders", "order_items"]
    return {t: scalar(engine, f"SELECT COUNT(*) FROM {t}") for t in tables}


def test_full_pipeline_loads_fixture(clean_db, fixture_batch, raw_payloads):
    summary = pipeline.run_pipeline(batch_dir=str(fixture_batch))
    counts = table_counts(clean_db)
    carts = raw_payloads["carts"]["data"]

    assert counts["products"] == len(raw_payloads["products"]["data"])
    assert counts["customers"] == counts["addresses"] == counts["companies"] == len(raw_payloads["users"]["data"])
    assert counts["orders"] == len(carts)
    assert counts["order_items"] == sum(len(c["products"]) for c in carts)
    assert summary["rejected"] == 0 and summary["loaded"] == summary["valid"] == summary["extracted"]

    run = dict(scalar(clean_db, "SELECT row_to_json(r) FROM etl_run_log r WHERE run_id = :r",
                      r=summary["run_id"]))
    assert run["status"] == "success" and run["completed_at"] is not None
    assert scalar(clean_db, "SELECT COUNT(*) FROM data_quality_results "
                            "WHERE severity = 'critical' AND status = 'fail'") == 0
    assert scalar(clean_db, "SELECT COUNT(*) FROM mv_product_sales") == counts["products"]


def test_relationships_and_totals(clean_db, fixture_batch, raw_payloads):
    pipeline.run_pipeline(batch_dir=str(fixture_batch))
    # every line joins to a product and an order; every order to a customer with an address
    assert scalar(clean_db, """
        SELECT COUNT(*) FROM order_items oi
        JOIN products p USING (product_id) JOIN orders o USING (order_id)
        JOIN customers c ON c.customer_id = o.customer_id
        JOIN addresses a ON a.customer_id = c.customer_id""") == scalar(
        clean_db, "SELECT COUNT(*) FROM order_items")
    expected_net = round(sum(c["discountedTotal"] for c in raw_payloads["carts"]["data"]), 2)
    assert float(scalar(clean_db, "SELECT SUM(net_amount) FROM orders")) == pytest.approx(expected_net)
    # foreign keys are enforced by the database itself
    with pytest.raises(Exception):
        with clean_db.begin() as conn:
            conn.execute(text("INSERT INTO order_items (order_id, line_number, product_id, quantity, "
                              "unit_price, discount_percentage, line_gross, line_net, line_discount) "
                              "SELECT order_id, 99, 999999, 1, 1, 0, 1, 1, 0 FROM orders LIMIT 1"))


def test_rerun_is_idempotent(clean_db, fixture_batch):
    pipeline.run_pipeline(batch_dir=str(fixture_batch))
    first = table_counts(clean_db)
    second_summary = pipeline.run_pipeline(batch_dir=str(fixture_batch))
    assert table_counts(clean_db) == first
    assert scalar(clean_db, "SELECT COUNT(*) FROM etl_run_log WHERE status = 'success'") == 2
    assert second_summary["loaded"] == second_summary["valid"]


def test_changed_source_values_are_updated(clean_db, fixture_batch, raw_payloads, make_batch):
    pipeline.run_pipeline(batch_dir=str(fixture_batch))
    product = raw_payloads["products"]["data"][0]
    product["stock"] = 0
    pipeline.run_pipeline(batch_dir=str(make_batch(raw_payloads, "changed")))
    row = scalar(clean_db, "SELECT row_to_json(p) FROM products p WHERE product_id = :i", i=product["id"])
    assert row["stock"] == 0 and row["stock_status"] == "Out of Stock"


def test_rejected_records_are_stored_and_valid_ones_loaded(clean_db, raw_payloads, make_batch):
    unsold = {p["id"] for p in raw_payloads["products"]["data"]} - {
        line["id"] for c in raw_payloads["carts"]["data"] for line in c["products"]}
    bad_id = sorted(unsold)[0]
    next(p for p in raw_payloads["products"]["data"] if p["id"] == bad_id)["rating"] = 9.5
    raw_payloads["carts"]["data"][0]["total"] += 50

    summary = pipeline.run_pipeline(batch_dir=str(make_batch(raw_payloads)))

    rejected = {tuple(r) for r in rows(
        clean_db, "SELECT entity, source_id FROM etl_rejected_records WHERE etl_run_id = :r",
        r=summary["run_id"])}
    first_cart = str(raw_payloads["carts"]["data"][0]["id"])
    assert ("products", str(bad_id)) in rejected
    assert ("orders", first_cart) in rejected
    assert scalar(clean_db, "SELECT COUNT(*) FROM products WHERE product_id = :i", i=bad_id) == 0
    assert scalar(clean_db, "SELECT COUNT(*) FROM orders WHERE order_id = :i", i=int(first_cart)) == 0
    assert summary["loaded"] == summary["valid"]


def test_excessive_rejections_fail_the_run(clean_db, raw_payloads, make_batch):
    for product in raw_payloads["products"]["data"]:
        product["price"] = -1                       # everything invalid → cascades to all orders
    with pytest.raises(pipeline.ValidationThresholdError):
        pipeline.run_pipeline(batch_dir=str(make_batch(raw_payloads)))
    status, error = rows(
        clean_db, "SELECT status, error_message FROM etl_run_log ORDER BY started_at DESC LIMIT 1")[0]
    assert status == "failed" and "ValidationThresholdError" in error
    assert table_counts(clean_db)["products"] == 0   # nothing half-loaded


def test_staging_is_cleaned_up(clean_db, fixture_batch):
    summary = pipeline.run_pipeline(batch_dir=str(fixture_batch))
    assert not (pipeline.STAGING_DIR / summary["run_id"]).exists()


def test_dashboard_queries_match_database(clean_db, fixture_batch):
    from dashboard import data as dash
    pipeline.run_pipeline(batch_dir=str(fixture_batch))
    options = dash.filter_options()
    everything = {"categories": list(options["categories"].values()),
                  "stock_statuses": options["stock_statuses"], "rating_bands": options["rating_bands"]}
    kpi = dash.sales_kpis(everything)
    assert kpi["orders"] == scalar(clean_db, "SELECT COUNT(*) FROM orders")
    assert float(kpi["net_revenue"]) == pytest.approx(float(scalar(clean_db, "SELECT SUM(net_amount) FROM orders")))
    assert kpi["units_sold"] == scalar(clean_db, "SELECT SUM(total_quantity) FROM orders")

    one = dict(everything, categories=[everything["categories"][0]])
    expected = scalar(clean_db, "SELECT COALESCE(SUM(oi.line_net), 0) FROM order_items oi "
                                "JOIN products p USING (product_id) WHERE p.category_slug = :c",
                      c=one["categories"][0])
    assert float(dash.sales_kpis(one)["net_revenue"]) == pytest.approx(float(expected))
    assert not dash.run_history().empty
