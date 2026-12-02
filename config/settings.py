"""
StreamLens - central configuration.

Everything that is environment-specific (database credentials, paths, API
location) comes from environment variables, loaded from the project's `.env`
file when present.  Variables already set in the environment (e.g. by
Airflow or CI) take precedence over `.env`.

Evolved from Task 3's config/config.py: same idea (one place for paths and
rules), with the weather settings replaced by the e-commerce source and the
database settings unified with Task 2's `.env` convention.
"""

import os
from pathlib import Path

from dotenv import load_dotenv

# ── Project root ─────────────────────────────────────────────────────────────
BASE_DIR = Path(os.getenv("STREAMLENS_HOME", Path(__file__).resolve().parent.parent))
load_dotenv(BASE_DIR / ".env", override=False)

# ── Data directories ─────────────────────────────────────────────────────────
RAW_DATA_DIR = Path(os.getenv("RAW_DATA_DIR", BASE_DIR / "raw_data"))            # immutable API snapshots
STAGING_DIR = Path(os.getenv("STAGING_DIR", BASE_DIR / "staging"))               # per-run intermediate Parquet
REJECTED_DIR = Path(os.getenv("REJECTED_DIR", BASE_DIR / "rejected_records"))    # rejected CSVs + reports
LOGS_DIR = Path(os.getenv("LOGS_DIR", BASE_DIR / "logs"))


def ensure_directories() -> None:
    for directory in (RAW_DATA_DIR, STAGING_DIR, REJECTED_DIR, LOGS_DIR):
        directory.mkdir(parents=True, exist_ok=True)


# ── External API (DummyJSON e-commerce demo API) ─────────────────────────────
API_BASE_URL = os.getenv("API_BASE_URL", "https://dummyjson.com").rstrip("/")
API_TIMEOUT_SECONDS = int(os.getenv("API_TIMEOUT_SECONDS", "20"))
API_MAX_RETRIES = int(os.getenv("API_MAX_RETRIES", "3"))

# Entity name -> endpoint + query parameters.  `limit=0` asks DummyJSON for the
# full collection in one response.  For users we request only the fields the
# platform needs: the raw /users payload also contains (fake) passwords, SSNs,
# bank cards and crypto wallets, which should never be written to disk.
API_ENDPOINTS = {
    "products": {"path": "/products", "params": {"limit": 0}},
    "users": {
        "path": "/users",
        "params": {
            "limit": 0,
            "select": "id,firstName,lastName,maidenName,age,gender,email,phone,"
                      "username,role,address,company",
        },
    },
    "carts": {"path": "/carts", "params": {"limit": 0}},
}

# ── Database (PostgreSQL) ────────────────────────────────────────────────────
def db_settings() -> dict:
    """Read DB settings at call time so tests/Airflow can override them."""
    return {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "database": os.getenv("DB_NAME", "streamlens"),
        "user": os.getenv("DB_USER", "postgres"),
        "password": os.getenv("DB_PASSWORD", ""),
    }


SCHEMA_FILE = BASE_DIR / "database" / "schema.sql"

# ── Business thresholds ──────────────────────────────────────────────────────
LOW_STOCK_THRESHOLD = int(os.getenv("LOW_STOCK_THRESHOLD", "10"))

# Fail the run if more than this share of records is rejected - a sign that the
# source schema changed rather than that a few records are bad.
MAX_REJECTION_RATE = float(os.getenv("MAX_REJECTION_RATE", "0.20"))
# Above this share the run still succeeds but the data-quality check is flagged.
WARN_REJECTION_RATE = float(os.getenv("WARN_REJECTION_RATE", "0.05"))
