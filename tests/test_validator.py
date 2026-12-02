"""Validation: nulls, duplicates, types, ranges, formats, references, totals."""

import json

import pytest

from validation import DataValidator


@pytest.fixture
def validate(tmp_path):
    def _run(frames):
        return DataValidator("test_run", output_dir=tmp_path).validate(frames)
    return _run


def reasons(rejected, entity, id_col, id_value):
    rows = rejected[entity][rejected[entity][id_col] == id_value]
    assert len(rows) >= 1, f"{entity} {id_value} was not rejected"
    return rows.iloc[0]["_rejection_reasons"]


def set_value(frames, entity, row, column, value):
    df = frames[entity]
    df.at[df.index[row], column] = value


def test_real_fixture_data_is_fully_valid(extracted, validate):
    clean, rejected = validate(extracted)
    for entity, df in rejected.items():
        assert df.empty, f"{entity} unexpectedly rejected: {df['_rejection_reasons'].tolist()}"
    assert len(clean["products"]) == len(extracted["products"])


def test_clean_plus_rejected_equals_input(extracted, validate):
    set_value(extracted, "products", 0, "price", -1)
    set_value(extracted, "customers", 0, "email", None)
    clean, rejected = validate(extracted)
    for entity in extracted:
        assert len(clean[entity]) + len(rejected[entity]) == len(extracted[entity])


# ── Nulls & blanks ───────────────────────────────────────────────────────────

def test_null_required_field(extracted, validate):
    pid = extracted["products"].iloc[0]["product_id"]
    set_value(extracted, "products", 0, "title", None)
    _, rejected = validate(extracted)
    assert "NULL_IN_REQUIRED_FIELD(title)" in reasons(rejected, "products", "product_id", pid)


def test_blank_title(extracted, validate):
    pid = extracted["products"].iloc[0]["product_id"]
    set_value(extracted, "products", 0, "title", "   ")
    _, rejected = validate(extracted)
    assert "BLANK_TEXT(title)" in reasons(rejected, "products", "product_id", pid)


def test_missing_brand_is_allowed(extracted, validate):
    set_value(extracted, "products", 0, "brand", None)
    clean, rejected = validate(extracted)
    assert rejected["products"].empty


# ── Duplicates ───────────────────────────────────────────────────────────────

def test_duplicate_product_keeps_first(extracted, validate):
    import pandas as pd
    products = extracted["products"]
    extracted["products"] = pd.concat([products, products.iloc[[0]]], ignore_index=True)
    clean, rejected = validate(extracted)
    assert len(rejected["products"]) == 1
    assert "DUPLICATE_RECORD" in rejected["products"].iloc[0]["_rejection_reasons"]
    assert (clean["products"]["product_id"] == products.iloc[0]["product_id"]).sum() == 1


def test_numeric_string_id_counts_as_same_key(extracted, validate):
    import pandas as pd
    dup = extracted["products"].iloc[[0]].copy()
    dup["product_id"] = str(dup.iloc[0]["product_id"])        # "1" duplicates 1
    extracted["products"] = pd.concat([extracted["products"], dup], ignore_index=True)
    _, rejected = validate(extracted)
    assert "DUPLICATE_RECORD" in rejected["products"].iloc[0]["_rejection_reasons"]


# ── Types ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("column, value", [
    ("price", "abc"),
    ("price", True),                # bools are not prices
    ("stock", 3.9),                 # stock must be whole
    ("rating", {"stars": 5}),
])
def test_invalid_numeric_types(extracted, validate, column, value):
    pid = extracted["products"].iloc[0]["product_id"]
    set_value(extracted, "products", 0, column, value)
    _, rejected = validate(extracted)
    assert f"INVALID_DATA_TYPE({column})" in reasons(rejected, "products", "product_id", pid)


def test_fractional_id_is_rejected_not_truncated(extracted, validate):
    """Regression for the Task 2 bug where id 3.9 silently became 3 and overwrote user 3."""
    original_ids = set(extracted["customers"]["customer_id"])
    replaced = extracted["customers"].iloc[0]["customer_id"]
    set_value(extracted, "customers", 0, "customer_id", 3.9)
    clean, rejected = validate(extracted)
    assert "INVALID_DATA_TYPE(customer_id)" in rejected["customers"].iloc[0]["_rejection_reasons"]
    assert set(clean["customers"]["customer_id"]) == original_ids - {replaced}   # no id 3 invented


def test_numeric_strings_are_accepted_and_typed(extracted, validate):
    set_value(extracted, "products", 0, "price", " 19.99 ")
    clean, rejected = validate(extracted)
    assert rejected["products"].empty
    assert clean["products"].iloc[0]["price"] == pytest.approx(19.99)
    assert str(clean["products"]["price"].dtype) == "float64"


def test_non_text_title_is_type_error(extracted, validate):
    pid = extracted["products"].iloc[0]["product_id"]
    set_value(extracted, "products", 0, "title", 12345)
    _, rejected = validate(extracted)
    assert "INVALID_DATA_TYPE(title)" in reasons(rejected, "products", "product_id", pid)


def test_rejected_record_keeps_original_value(extracted, validate):
    set_value(extracted, "products", 0, "price", "abc")
    _, rejected = validate(extracted)
    assert rejected["products"].iloc[0]["price"] == "abc"


# ── Ranges & formats ─────────────────────────────────────────────────────────

@pytest.mark.parametrize("column, value", [
    ("price", 0),                   # price must be > 0
    ("price", -10),
    ("discount_percentage", 150),
    ("rating", 5.5),
    ("stock", -1),
])
def test_out_of_range_products(extracted, validate, column, value):
    pid = extracted["products"].iloc[0]["product_id"]
    set_value(extracted, "products", 0, column, value)
    _, rejected = validate(extracted)
    assert f"OUT_OF_RANGE({column})" in reasons(rejected, "products", "product_id", pid)


def test_boundary_values_are_accepted(extracted, validate):
    set_value(extracted, "products", 0, "discount_percentage", 0)
    set_value(extracted, "products", 1, "rating", 5)
    set_value(extracted, "products", 2, "stock", 0)
    _, rejected = validate(extracted)
    assert rejected["products"].empty


def test_invalid_email(extracted, validate):
    cid = extracted["customers"].iloc[0]["customer_id"]
    set_value(extracted, "customers", 0, "email", "not-an-email")
    _, rejected = validate(extracted)
    assert "INVALID_FORMAT(email)" in reasons(rejected, "customers", "customer_id", cid)


# ── References & cascades ────────────────────────────────────────────────────

def test_line_with_unknown_product_rejects_its_order(extracted, validate):
    items = extracted["order_items"]
    order_id = items.iloc[0]["order_id"]
    set_value(extracted, "order_items", 0, "product_id", 999_999)
    clean, rejected = validate(extracted)
    assert "INVALID_REFERENCE(product_id)" in rejected["order_items"].iloc[0]["_rejection_reasons"]
    assert "ORDER_HAS_REJECTED_ITEMS" in reasons(rejected, "orders", "order_id", order_id)
    siblings = rejected["order_items"][rejected["order_items"]["order_id"] == order_id]
    assert (siblings["_rejection_reasons"].str.contains("PARENT_ORDER_REJECTED")).sum() == len(siblings) - 1
    assert order_id not in clean["order_items"]["order_id"].tolist()


def test_order_with_unknown_customer(extracted, validate):
    order_id = extracted["orders"].iloc[0]["order_id"]
    set_value(extracted, "orders", 0, "customer_id", 999_999)
    _, rejected = validate(extracted)
    assert "INVALID_REFERENCE(customer_id)" in reasons(rejected, "orders", "order_id", order_id)


def test_rejected_product_cascades_to_orders_that_sold_it(extracted, validate):
    sold = extracted["order_items"].iloc[0]["product_id"]
    row = extracted["products"].index[extracted["products"]["product_id"] == sold][0]
    extracted["products"].at[row, "price"] = -1
    clean, rejected = validate(extracted)
    assert sold not in clean["order_items"]["product_id"].tolist()
    assert not rejected["orders"].empty


# ── Consistency ──────────────────────────────────────────────────────────────

def test_inconsistent_order_total(extracted, validate):
    order_id = extracted["orders"].iloc[0]["order_id"]
    set_value(extracted, "orders", 0, "gross_amount", extracted["orders"].iloc[0]["gross_amount"] + 100)
    _, rejected = validate(extracted)
    assert "INCONSISTENT_TOTALS" in reasons(rejected, "orders", "order_id", order_id)


def test_inconsistent_line_total(extracted, validate):
    set_value(extracted, "order_items", 0, "line_gross", 1.00)
    _, rejected = validate(extracted)
    assert "INCONSISTENT_TOTALS" in rejected["order_items"].iloc[0]["_rejection_reasons"]


def test_malformed_record_reports_single_reason(make_batch, raw_payloads, validate):
    from extraction import RawDataExtractor
    raw_payloads["carts"]["data"].append("not a cart")
    frames = RawDataExtractor().extract(make_batch(raw_payloads))
    _, rejected = validate(frames)
    malformed = rejected["orders"][rejected["orders"]["order_id"].isna()]
    assert malformed.iloc[0]["_rejection_reasons"] == "MALFORMED_RECORD"


# ── Report ───────────────────────────────────────────────────────────────────

def test_report_and_rejected_csv_are_written(extracted, tmp_path):
    set_value(extracted, "products", 0, "rating", 9)
    validator = DataValidator("report_run", output_dir=tmp_path)
    validator.validate(extracted)
    report = json.loads((tmp_path / "report_run" / "validation_report.json").read_text(encoding="utf-8"))
    assert report["entities"]["products"]["checks"]["OUT_OF_RANGE"]["columns"] == {"rating": 1}
    assert report["total_rejected"] >= 1
    assert (tmp_path / "report_run" / "rejected_products.csv").is_file()
