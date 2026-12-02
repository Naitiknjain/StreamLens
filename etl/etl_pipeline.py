"""
StreamLens - pipeline runner.

Evolved from Task 3's etl_pipeline.py: every stage is a `step_*` function
that the Airflow DAG calls as a separate task, and `run_pipeline()` chains the
same functions for a standalone run.  No ETL logic lives in the DAG.

    ingest → extract → validate → transform → load → quality checks → refresh analytics

Steps hand data to each other through a per-run staging folder
(staging/<run_id>/), because Airflow tasks run in separate processes and XCom
is only meant for small values.  Staging files are pandas pickles: internal,
written and read only by this pipeline, and deleted by the cleanup step.

Standalone usage:
    python -m etl.etl_pipeline                 # ingest from the API, then ETL
    python -m etl.etl_pipeline --skip-ingest   # ETL on the newest raw batch
    python -m etl.etl_pipeline --batch-dir raw_data/20260927T141153Z
"""

import argparse
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from config.settings import MAX_REJECTION_RATE, STAGING_DIR, ensure_directories
from database.connection import initialise_schema
from extraction.extractor import ENTITIES, RawDataExtractor
from ingestion.api_ingestion import ingest_api_data
from loading.loader import DataLoader, start_run, update_run
from quality.data_quality import refresh_analytics, run_quality_checks
from transformation.transformer import TABLE_COLUMNS, DataTransformer
from utils.logger import setup_logger
from validation.validator import DataValidator

logger = setup_logger("pipeline")

# Tables whose rows correspond 1:1 to validated source records.
FACT_AND_ENTITY_TABLES = ("products", "customers", "orders", "order_items")


class ValidationThresholdError(Exception):
    """Too many records were rejected - likely a source/schema problem."""


# ── Run ids & staging ────────────────────────────────────────────────────────

def make_run_id(prefix: str = "manual") -> str:
    return f"{prefix}__{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"


def sanitize_run_id(run_id: str) -> str:
    """Airflow run ids contain ':' and '+', which are not valid in Windows paths."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)


def _stage_dir(run_id: str) -> Path:
    return STAGING_DIR / run_id


def _save_stage(run_id: str, stage: str, frames: dict[str, pd.DataFrame]) -> None:
    directory = _stage_dir(run_id)
    directory.mkdir(parents=True, exist_ok=True)
    for name, df in frames.items():
        df.to_pickle(directory / f"{stage}_{name}.pkl")


def _load_stage(run_id: str, stage: str, names) -> dict[str, pd.DataFrame]:
    directory = _stage_dir(run_id)
    frames = {}
    for name in names:
        path = directory / f"{stage}_{name}.pkl"
        if not path.is_file():
            raise FileNotFoundError(f"Staging file missing: {path} - did the '{stage}' step run?")
        frames[name] = pd.read_pickle(path)
    return frames


# ── Steps (each one is an Airflow task) ──────────────────────────────────────

def step_ingest(batch_id: str | None = None) -> str:
    """API → raw_data/<batch>/.  Returns the batch directory."""
    ensure_directories()
    return ingest_api_data(batch_id=batch_id)


def step_extract(run_id: str, batch_dir: str | None = None, trigger_type: str = "manual") -> dict:
    """Raw batch → flat DataFrames.  Also prepares the schema and registers the run."""
    ensure_directories()
    initialise_schema()
    extractor = RawDataExtractor()
    batch_path = Path(batch_dir) if batch_dir else extractor.latest_batch()
    start_run(run_id, raw_batch=batch_path.name, trigger_type=trigger_type)

    frames = extractor.extract(batch_path)
    _save_stage(run_id, "extracted", frames)
    counts = {name: len(df) for name, df in frames.items()}
    update_run(run_id, total_extracted=sum(counts.values()))
    return {"raw_batch": batch_path.name, "rows": counts}


def step_validate(run_id: str, raw_batch: str | None = None) -> dict:
    """Split into valid / rejected; store rejected records; enforce the rejection threshold."""
    frames = _load_stage(run_id, "extracted", ENTITIES)
    validator = DataValidator(etl_run_id=run_id)
    clean, rejected = validator.validate(frames)
    _save_stage(run_id, "clean", clean)

    DataLoader(run_id).load_rejected(rejected, raw_batch)
    report = validator.report
    update_run(run_id, total_valid=report["total_valid"], total_rejected=report["total_rejected"],
               entity_stats={"validation": report["entities"]})

    if any(clean[name].empty for name in ENTITIES):
        empty = [name for name in ENTITIES if clean[name].empty]
        raise ValidationThresholdError(f"No valid records left for: {', '.join(empty)}")
    if report["rejection_rate"] > MAX_REJECTION_RATE:
        raise ValidationThresholdError(
            f"Rejection rate {report['rejection_rate']:.1%} exceeds the limit of "
            f"{MAX_REJECTION_RATE:.0%} - check rejected_records/{run_id}/validation_report.json"
        )
    return {"valid": report["total_valid"], "rejected": report["total_rejected"],
            "rejection_rate": report["rejection_rate"]}


def step_transform(run_id: str) -> dict:
    clean = _load_stage(run_id, "clean", ENTITIES)
    transformed = DataTransformer(run_id).transform(clean)
    _save_stage(run_id, "transformed", transformed)
    return {name: len(df) for name, df in transformed.items()}


def step_load(run_id: str) -> dict:
    transformed = _load_stage(run_id, "transformed", TABLE_COLUMNS)
    stats = DataLoader(run_id).load(transformed)
    total_loaded = sum(stats[t]["inserted"] + stats[t]["updated"] for t in FACT_AND_ENTITY_TABLES)
    update_run(run_id, total_loaded=total_loaded)
    return {"total_loaded": total_loaded, "tables": stats}


def step_quality_checks(run_id: str) -> dict:
    results = run_quality_checks(run_id)
    return {
        "passed": sum(r["status"] == "pass" for r in results),
        "warnings": [r["check_name"] for r in results if r["status"] == "fail"],
    }


def step_refresh_analytics(run_id: str) -> dict:
    counts = refresh_analytics()
    update_run(run_id, status="success")
    return counts


def step_cleanup(run_id: str) -> None:
    directory = _stage_dir(run_id)
    if directory.exists():
        shutil.rmtree(directory)
        logger.info(f"[CLEANUP] Removed staging folder {directory}")


def mark_run_failed(run_id: str, error: str) -> None:
    try:
        update_run(run_id, status="failed", error_message=error[:2000])
    except Exception as exc:     # never mask the original failure
        logger.error(f"Could not record failure in etl_run_log: {exc}")


# ── Standalone full run ──────────────────────────────────────────────────────

def run_pipeline(skip_ingest: bool = False, batch_dir: str | None = None) -> dict:
    run_id = make_run_id()
    logger.info("#" * 60)
    logger.info(f"# STREAMLENS PIPELINE - run {run_id}")
    logger.info("#" * 60)
    try:
        if batch_dir is None and not skip_ingest:
            batch_dir = step_ingest()
        extracted = step_extract(run_id, batch_dir)
        validated = step_validate(run_id, extracted["raw_batch"])
        step_transform(run_id)
        loaded = step_load(run_id)
        quality = step_quality_checks(run_id)
        step_refresh_analytics(run_id)
    except Exception as exc:
        logger.error(f"[PIPELINE] FAILED - {exc}", exc_info=True)
        mark_run_failed(run_id, f"{type(exc).__name__}: {exc}")
        raise
    finally:
        step_cleanup(run_id)

    summary = {
        "run_id": run_id,
        "raw_batch": extracted["raw_batch"],
        "extracted": sum(extracted["rows"].values()),
        "valid": validated["valid"],
        "rejected": validated["rejected"],
        "loaded": loaded["total_loaded"],
        "dq_warnings": quality["warnings"],
    }
    logger.info("#" * 60)
    for key, value in summary.items():
        logger.info(f"#  {key:<12}: {value}")
    logger.info("#" * 60)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="StreamLens end-to-end pipeline")
    parser.add_argument("--skip-ingest", action="store_true",
                        help="do not call the API; process the newest raw batch")
    parser.add_argument("--batch-dir", help="process this raw batch folder")
    args = parser.parse_args()
    run_pipeline(skip_ingest=args.skip_ingest, batch_dir=args.batch_dir)
