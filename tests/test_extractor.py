"""Extraction: raw batch → flat DataFrames."""

import json

import pytest

from extraction import RawDataError, RawDataExtractor
from ingestion.api_ingestion import MANIFEST_NAME


def test_extracts_all_entities_from_fixture(extracted, raw_payloads):
    carts = raw_payloads["carts"]["data"]
    assert len(extracted["products"]) == len(raw_payloads["products"]["data"])
    assert len(extracted["customers"]) == len(raw_payloads["users"]["data"])
    assert len(extracted["orders"]) == len(carts)
    assert len(extracted["order_items"]) == sum(len(c["products"]) for c in carts)


def test_nested_user_fields_are_flattened(extracted, raw_payloads):
    user = raw_payloads["users"]["data"][0]
    row = extracted["customers"].iloc[0]
    assert row["customer_id"] == user["id"]
    assert row["city"] == user["address"]["city"]
    assert row["latitude"] == user["address"]["coordinates"]["lat"]
    assert row["company_name"] == user["company"]["name"]


def test_cart_lines_get_order_id_and_line_numbers(extracted, raw_payloads):
    first = raw_payloads["carts"]["data"][0]
    lines = extracted["order_items"][extracted["order_items"]["order_id"] == first["id"]]
    assert lines["line_number"].tolist() == list(range(1, len(first["products"]) + 1))
    assert lines["product_id"].tolist() == [p["id"] for p in first["products"]]


def test_values_are_not_coerced(make_batch, raw_payloads):
    raw_payloads["products"]["data"][0]["price"] = "12.50"
    frames = RawDataExtractor().extract(make_batch(raw_payloads))
    assert frames["products"].iloc[0]["price"] == "12.50"          # validator decides, not extractor


def test_non_object_records_become_malformed_rows(make_batch, raw_payloads):
    raw_payloads["carts"]["data"].append("not a cart")
    raw_payloads["users"]["data"][0]["address"] = "somewhere"
    frames = RawDataExtractor().extract(make_batch(raw_payloads))
    assert frames["orders"]["_malformed"].notna().sum() == 1
    assert "'address' is not an object" in frames["customers"].iloc[0]["_malformed"]


def test_missing_raw_data_is_an_error_not_synthetic_data(tmp_path):
    """Task 3 used to fall back to fake data here; now it must fail loudly."""
    with pytest.raises(RawDataError, match="No complete raw batch"):
        RawDataExtractor(tmp_path).latest_batch()


def test_missing_file_and_invalid_json_are_errors(make_batch, raw_payloads):
    batch = make_batch(raw_payloads)
    (batch / "carts.json").write_text("{ truncated", encoding="utf-8")
    with pytest.raises(RawDataError, match="not valid JSON"):
        RawDataExtractor().extract(batch)
    (batch / "carts.json").unlink()
    with pytest.raises(RawDataError, match="Raw file missing"):
        RawDataExtractor().extract(batch)


def test_latest_batch_ignores_incomplete_batches(tmp_path):
    for name, complete in (("20260101T000000Z", True), ("20260102T000000Z", False)):
        (tmp_path / name).mkdir()
        if complete:
            (tmp_path / name / MANIFEST_NAME).write_text(json.dumps({}), encoding="utf-8")
    assert RawDataExtractor(tmp_path).latest_batch().name == "20260101T000000Z"
