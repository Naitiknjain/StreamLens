"""Ingestion: API → raw JSON (network is mocked; no real API calls)."""

import json
from unittest import mock

import pytest
import requests

from ingestion import api_ingestion as ing


def response(payload, status=200, url="https://dummyjson.com/x"):
    r = requests.models.Response()
    r.status_code = status
    r._content = payload.encode() if isinstance(payload, str) else json.dumps(payload).encode()
    r.url = url
    return r


def envelope(entity, records, total=None):
    return {entity: records, "total": len(records) if total is None else total, "skip": 0, "limit": 0}


class FakeSession:
    """Stands in for requests.Session: returns the canned response per endpoint path."""

    def __init__(self, by_path):
        self.by_path, self.calls = by_path, []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params, timeout))
        result = self.by_path[url.rsplit("/", 1)[-1]]
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def good_session(raw_payloads):
    return FakeSession({
        "products": response(envelope("products", raw_payloads["products"]["data"])),
        "users": response(envelope("users", raw_payloads["users"]["data"])),
        "carts": response(envelope("carts", raw_payloads["carts"]["data"])),
    })


def test_ingest_writes_immutable_batch_with_metadata(tmp_path, good_session):
    with mock.patch.object(ing, "_session", return_value=good_session):
        batch = ing.ingest_api_data(batch_id="20260101T000000Z", raw_root=tmp_path)

    batch = tmp_path / "20260101T000000Z"
    assert (batch / ing.MANIFEST_NAME).is_file()
    for entity in ("products", "users", "carts"):
        raw = json.loads((batch / f"{entity}.json").read_text(encoding="utf-8"))
        assert set(raw) == {"source", "entity", "ingestion_timestamp", "record_count", "api_total", "data"}
        assert raw["record_count"] == len(raw["data"]) > 0
    manifest = json.loads((batch / ing.MANIFEST_NAME).read_text(encoding="utf-8"))
    assert set(manifest["entities"]) == {"products", "users", "carts"}


def test_users_request_excludes_sensitive_fields(good_session, tmp_path):
    with mock.patch.object(ing, "_session", return_value=good_session):
        ing.ingest_api_data(batch_id="b", raw_root=tmp_path)
    users_call = next(c for c in good_session.calls if c[0].endswith("/users"))
    selected = users_call[1]["select"].split(",")
    assert "password" not in selected and "ssn" not in selected and "bank" not in selected
    assert users_call[2] == ing.API_TIMEOUT_SECONDS          # timeout always set


@pytest.mark.parametrize("error", [
    requests.exceptions.Timeout(),
    requests.exceptions.ConnectionError(),
])
def test_network_errors_are_raised(error):
    session = FakeSession({"products": error})
    with pytest.raises(type(error)):
        ing.fetch_api_data("products", session)


def test_http_error_is_raised():
    session = FakeSession({"products": response("boom", status=500)})
    with pytest.raises(requests.exceptions.HTTPError):
        ing.fetch_api_data("products", session)


def test_non_json_body_is_raised():
    session = FakeSession({"products": response("<html>not json</html>")})
    with pytest.raises(requests.exceptions.RequestException):
        ing.fetch_api_data("products", session)


@pytest.mark.parametrize("payload, message", [
    ([1, 2, 3], "expected a JSON object"),
    ({"items": []}, "no 'products' list"),
    (envelope("products", []), "empty data"),
    (envelope("products", [{"id": 1}], total=5), "incomplete response"),
])
def test_invalid_response_shapes_are_rejected(payload, message):
    session = FakeSession({"products": response(payload)})
    with pytest.raises(ing.InvalidAPIResponse, match=message):
        ing.fetch_api_data("products", session)


def test_malformed_records_are_kept_and_counted():
    session = FakeSession({"products": response(envelope("products", [{"id": 1}, "junk", {"x": 1}]))})
    fetched = ing.fetch_api_data("products", session)
    assert len(fetched["records"]) == 3                      # raw layer keeps what the API sent
    assert fetched["malformed"] == 2


def test_failed_ingestion_leaves_no_manifest(tmp_path, raw_payloads):
    session = FakeSession({
        "products": response(envelope("products", raw_payloads["products"]["data"])),
        "users": requests.exceptions.ConnectionError(),
        "carts": response(envelope("carts", raw_payloads["carts"]["data"])),
    })
    with mock.patch.object(ing, "_session", return_value=session), \
            pytest.raises(requests.exceptions.ConnectionError):
        ing.ingest_api_data(batch_id="partial", raw_root=tmp_path)
    assert not (tmp_path / "partial" / ing.MANIFEST_NAME).exists()   # incomplete batch is never "complete"
