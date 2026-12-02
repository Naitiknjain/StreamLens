"""
Shared pytest setup.

• Puts the project root on sys.path (as Task 3's conftest did).
• Sends staging / rejected / log output to a temporary folder so tests never
  touch the real project folders.
• Integration tests use a separate database (default `streamlens_test`, override
  with STREAMLENS_TEST_DB_NAME) and are skipped automatically when PostgreSQL is
  not reachable.  The test database is wiped, so its name must end in `_test`.
"""

import json
import os
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_TMP = Path(tempfile.mkdtemp(prefix="streamlens_tests_"))
for var in ("STAGING_DIR", "REJECTED_DIR", "LOGS_DIR"):
    os.environ[var] = str(_TMP / var.lower())

FIXTURE_BATCH = ROOT / "tests" / "fixtures" / "sample_batch"


@pytest.fixture
def fixture_batch() -> Path:
    return FIXTURE_BATCH


@pytest.fixture
def raw_payloads() -> dict:
    """The fixture batch's raw JSON wrappers, keyed by entity (fresh copy per test)."""
    return {e: json.loads((FIXTURE_BATCH / f"{e}.json").read_text(encoding="utf-8"))
            for e in ("products", "users", "carts")}


@pytest.fixture
def extracted(fixture_batch):
    from extraction import RawDataExtractor
    return RawDataExtractor().extract(fixture_batch)


@pytest.fixture
def make_batch(tmp_path):
    """Write raw payloads to a new batch folder and return its path."""
    from ingestion.api_ingestion import MANIFEST_NAME

    def _make(payloads: dict, name: str = "batch") -> Path:
        batch = tmp_path / name
        batch.mkdir()
        for entity, payload in payloads.items():
            (batch / f"{entity}.json").write_text(json.dumps(payload), encoding="utf-8")
        (batch / MANIFEST_NAME).write_text(json.dumps({"batch_id": name}), encoding="utf-8")
        return batch

    return _make


# ── Integration database ─────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def test_db():
    name = os.getenv("STREAMLENS_TEST_DB_NAME", "streamlens_test")
    if not name.endswith("_test"):
        pytest.exit(f"Refusing to wipe database '{name}': test DB names must end in '_test'.")
    os.environ["DB_NAME"] = name

    from sqlalchemy import text

    from database.connection import get_engine, initialise_schema
    try:
        engine = get_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        pytest.skip(f"PostgreSQL test database '{name}' not reachable: {exc}")
    return engine, initialise_schema


@pytest.fixture
def clean_db(test_db):
    """Empty schema, freshly created, for each integration test."""
    engine, initialise_schema = test_db
    from sqlalchemy import text
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout = '15s'"))   # fail fast instead of hanging
        conn.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
    initialise_schema()
    return engine
