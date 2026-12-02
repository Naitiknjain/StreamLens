"""Transformation: e-commerce derivations and table shapes."""

import re
from pathlib import Path

import pytest

from transformation import TABLE_COLUMNS, DataTransformer
from transformation.transformer import category_name, rating_band, stock_status
from validation import DataValidator


@pytest.fixture
def transformed(extracted, tmp_path):
    clean, _ = DataValidator("t", output_dir=tmp_path).validate(extracted)
    return DataTransformer("run_42").transform(clean)


def test_final_price_after_discount(transformed):
    p = transformed["products"].iloc[0]
    assert p["final_price"] == pytest.approx(round(p["price"] * (1 - p["discount_percentage"] / 100), 2))
    assert (transformed["products"]["final_price"] <= transformed["products"]["price"]).all()


@pytest.mark.parametrize("rating, band", [
    (4.99, "Excellent"), (4.5, "Excellent"), (4.49, "Good"), (4.0, "Good"),
    (3.99, "Average"), (3.0, "Average"), (2.51, "Poor"), (0, "Poor"),
])
def test_rating_bands(rating, band):
    assert rating_band(rating) == band


@pytest.mark.parametrize("stock, status", [
    (0, "Out of Stock"), (1, "Low Stock"), (9, "Low Stock"), (10, "In Stock"), (500, "In Stock"),
])
def test_stock_status(stock, status):
    assert stock_status(stock, low_threshold=10) == status


def test_category_normalisation(extracted, tmp_path):
    extracted["products"].at[extracted["products"].index[0], "category"] = "  Kitchen Accessories "
    clean, _ = DataValidator("t", output_dir=tmp_path).validate(extracted)
    out = DataTransformer("r").transform(clean)
    assert out["products"].iloc[0]["category_slug"] == "kitchen-accessories"
    assert category_name("womens-jewellery") == "Womens Jewellery"
    assert out["categories"]["category_slug"].is_unique


def test_blank_brand_becomes_null(extracted, tmp_path):
    extracted["products"].at[extracted["products"].index[0], "brand"] = "  "
    clean, _ = DataValidator("t", output_dir=tmp_path).validate(extracted)
    out = DataTransformer("r").transform(clean)
    assert out["products"].iloc[0]["brand"] is None


def test_customer_cleaning(extracted, tmp_path):
    df = extracted["customers"]
    df.at[df.index[0], "email"] = "  Some.One@Example.COM "
    df.at[df.index[0], "first_name"] = " Ada "
    df.at[df.index[0], "age"] = 30
    clean, _ = DataValidator("t", output_dir=tmp_path).validate(extracted)
    c = DataTransformer("r").transform(clean)["customers"].iloc[0]
    assert c["email"] == "some.one@example.com"
    assert c["full_name"].startswith("Ada ")
    assert c["age_group"] == "25-34"


def test_order_and_line_discounts(transformed):
    o = transformed["orders"].iloc[0]
    assert o["discount_amount"] == pytest.approx(round(o["gross_amount"] - o["net_amount"], 2))
    assert o["discount_rate"] == pytest.approx(round(o["discount_amount"] / o["gross_amount"] * 100, 2))
    items = transformed["order_items"]
    assert (items["line_discount"] - (items["line_gross"] - items["line_net"])).abs().max() < 0.011


def test_audit_run_id(transformed):
    for table in ("products", "customers", "orders"):
        assert (transformed[table]["etl_run_id"] == "run_42").all()


def test_output_matches_table_columns(transformed):
    for table, columns in TABLE_COLUMNS.items():
        assert list(transformed[table].columns) == columns


def test_table_columns_exist_in_schema():
    """Guards against the transformer and database/schema.sql drifting apart."""
    schema = (Path(__file__).resolve().parent.parent / "database" / "schema.sql").read_text(encoding="utf-8")
    for table, columns in TABLE_COLUMNS.items():
        block = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\);", schema, re.S)
        assert block, f"table {table} missing from schema.sql"
        defined = set(re.findall(r"^\s{4}(\w+)\s", block.group(1), re.M))
        assert set(columns) <= defined, f"{table}: {set(columns) - defined} not in schema.sql"
