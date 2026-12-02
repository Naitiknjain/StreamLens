"""
StreamLens - API ingestion (raw data layer).

Evolved from Task 1's ingestion/api_ingestion.py.  Kept: the
fetch → validate → save structure, the requests timeout, the explicit handling
of timeout / connection / HTTP / request / invalid-response errors, and the
raw-file metadata wrapper {source, ingestion_timestamp, record_count, data}.

Changed for the e-commerce platform:
  • Source is the DummyJSON e-commerce API (products, users, carts).
  • Transient failures (429 / 5xx) are retried with exponential back-off.
  • Every run writes an immutable, timestamped batch folder instead of
    overwriting one file:  raw_data/<batch_id>/{products,users,carts}.json
    plus a _manifest.json that is written last and marks the batch complete.
  • Response validation also checks completeness (records received == the
    API's reported total) and counts malformed records.

Usage:
    python -m ingestion.api_ingestion
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.settings import (
    API_BASE_URL,
    API_ENDPOINTS,
    API_MAX_RETRIES,
    API_TIMEOUT_SECONDS,
    RAW_DATA_DIR,
)
from utils.logger import setup_logger

logger = setup_logger("ingestion")

MANIFEST_NAME = "_manifest.json"


class InvalidAPIResponse(ValueError):
    """The API answered, but the payload is not what the platform expects."""


def _session() -> requests.Session:
    retry = Retry(
        total=API_MAX_RETRIES,
        backoff_factor=1,                       # 1s, 2s, 4s …
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,                  # final status is checked by raise_for_status()
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


def validate_response(entity: str, payload) -> list:
    """Check the envelope of a DummyJSON list response and return its records."""
    if not isinstance(payload, dict):
        raise InvalidAPIResponse(f"{entity}: expected a JSON object, got {type(payload).__name__}")

    records = payload.get(entity)
    if not isinstance(records, list):
        raise InvalidAPIResponse(f"{entity}: response has no '{entity}' list")
    if not records:
        raise InvalidAPIResponse(f"{entity}: API returned empty data")

    total = payload.get("total")
    if isinstance(total, int) and total != len(records):
        raise InvalidAPIResponse(
            f"{entity}: incomplete response - received {len(records)} of {total} records"
        )

    malformed = sum(1 for r in records if not isinstance(r, dict) or "id" not in r)
    if malformed:
        # Kept in the raw layer on purpose (raw = exactly what the API sent);
        # the ETL validator rejects them with a recorded reason.
        logger.warning(f"{entity}: {malformed} record(s) are malformed (not an object / no id)")
    return records


def fetch_api_data(entity: str, session: requests.Session | None = None) -> dict:
    """Fetch one entity collection; returns {'records', 'url', 'api_total', 'malformed'}."""
    endpoint = API_ENDPOINTS[entity]
    url = f"{API_BASE_URL}{endpoint['path']}"
    session = session or _session()

    try:
        logger.info(f"Requesting {entity} from {url} ...")
        response = session.get(url, params=endpoint["params"], timeout=API_TIMEOUT_SECONDS)
        response.raise_for_status()
        payload = response.json()
        records = validate_response(entity, payload)
        logger.info(f"{entity}: {len(records)} records received (HTTP {response.status_code})")
        return {
            "records": records,
            "url": response.url,
            "api_total": payload.get("total"),
            "malformed": sum(1 for r in records if not isinstance(r, dict) or "id" not in r),
        }

    except requests.exceptions.Timeout:
        logger.error(f"{entity}: API request timed out after {API_TIMEOUT_SECONDS}s.")
        raise
    except requests.exceptions.ConnectionError:
        logger.error(f"{entity}: could not connect to {API_BASE_URL}.")
        raise
    except requests.exceptions.HTTPError as error:
        logger.error(f"{entity}: HTTP request failed: {error}")
        raise
    except requests.exceptions.RequestException as error:   # includes invalid JSON bodies
        logger.error(f"{entity}: API request failed: {error}")
        raise
    except InvalidAPIResponse as error:
        logger.error(f"Invalid API response: {error}")
        raise


def _write_json_atomic(path: Path, content: dict) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(content, fh, indent=2, ensure_ascii=False)
    os.replace(tmp, path)       # never leaves a half-written file behind


def save_raw_data(entity: str, fetched: dict, batch_dir: Path, ingested_at: str) -> Path:
    """Write one entity's raw records with ingestion metadata (Task 1 wrapper format)."""
    raw = {
        "source": fetched["url"],
        "entity": entity,
        "ingestion_timestamp": ingested_at,
        "record_count": len(fetched["records"]),
        "api_total": fetched["api_total"],
        "data": fetched["records"],
    }
    path = batch_dir / f"{entity}.json"
    _write_json_atomic(path, raw)
    logger.info(f"{entity}: raw data saved to {path}")
    return path


def new_batch_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def ingest_api_data(batch_id: str | None = None, raw_root: Path = RAW_DATA_DIR) -> str:
    """Fetch every configured entity into a new raw batch.  Returns the batch directory."""
    batch_id = batch_id or new_batch_id()
    batch_dir = Path(raw_root) / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    ingested_at = datetime.now(timezone.utc).isoformat()

    session = _session()
    files = {}
    for entity in API_ENDPOINTS:
        fetched = fetch_api_data(entity, session)
        path = save_raw_data(entity, fetched, batch_dir, ingested_at)
        files[entity] = {
            "file": path.name,
            "record_count": len(fetched["records"]),
            "api_total": fetched["api_total"],
            "malformed_records": fetched["malformed"],
        }

    _write_json_atomic(batch_dir / MANIFEST_NAME, {
        "batch_id": batch_id,
        "source": API_BASE_URL,
        "ingestion_timestamp": ingested_at,
        "entities": files,
    })
    logger.info(f"Raw batch complete: {batch_dir}")
    return str(batch_dir)


if __name__ == "__main__":
    print("=" * 60)
    print("STREAMLENS - API INGESTION & RAW DATA")
    print("=" * 60)
    output_dir = ingest_api_data()
    print("=" * 60)
    print(f"Raw batch: {output_dir}")
    print("=" * 60)
