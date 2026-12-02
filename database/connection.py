"""
PostgreSQL connectivity - one SQLAlchemy engine for the whole platform.

Combines Task 2's db_connection.py (credentials from `.env`, clear error when
settings are missing) with Task 3's db_connector.py (pooled SQLAlchemy engine
with pre-ping).  Uses the psycopg 3 driver chosen by Task 2.
"""

from functools import lru_cache

from sqlalchemy import URL, create_engine, text
from sqlalchemy.engine import Engine

from config.settings import SCHEMA_FILE, db_settings
from utils.logger import setup_logger

logger = setup_logger("database")


def database_url() -> URL:
    settings = db_settings()
    missing = [key for key in ("host", "database", "user") if not settings[key]]
    if missing:
        raise RuntimeError(
            "Missing database settings: " + ", ".join(missing)
            + ". Copy .env.example to .env and configure it."
        )
    return URL.create(
        "postgresql+psycopg",
        username=settings["user"],
        password=settings["password"] or None,
        host=settings["host"],
        port=settings["port"],
        database=settings["database"],
    )


@lru_cache(maxsize=4)
def _engine_for(url: str) -> Engine:
    logger.info("Creating SQLAlchemy engine.")
    return create_engine(url, pool_pre_ping=True, pool_size=5, max_overflow=5)


def get_engine() -> Engine:
    """Engine for the currently configured database (cached per URL)."""
    return _engine_for(database_url().render_as_string(hide_password=False))


def test_connection() -> tuple[str, str]:
    """Return (database, user); raises if the database is unreachable."""
    with get_engine().connect() as conn:
        return tuple(conn.execute(text("SELECT current_database(), current_user")).one())


def initialise_schema() -> None:
    """Apply database/schema.sql.  Safe to run repeatedly (IF NOT EXISTS everywhere)."""
    ddl = SCHEMA_FILE.read_text(encoding="utf-8")
    with get_engine().begin() as conn:
        conn.exec_driver_sql(ddl)
    logger.info(f"Schema applied from {SCHEMA_FILE.name}.")


if __name__ == "__main__":
    import sys

    database, user = test_connection()
    print(f"Connection successful: database={database}, user={user}")
    if "--init" in sys.argv:
        initialise_schema()
        print("Schema applied (tables, indexes and analytics views).")
