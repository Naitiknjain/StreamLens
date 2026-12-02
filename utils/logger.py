"""
Centralised logger (from Task 3's utils/logger.py).

Logs go to stdout - which is exactly what Airflow captures into its task logs —
and to a daily file under logs/.
"""

import logging
import sys
from datetime import datetime


def setup_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Return a named logger wired to stdout and a daily log file (idempotent)."""
    logger = logging.getLogger(f"streamlens.{name}")
    if logger.handlers:
        return logger

    logger.setLevel(level)
    logger.propagate = False
    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)-24s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    logger.addHandler(console)

    try:
        from config.settings import LOGS_DIR

        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(
            LOGS_DIR / f"streamlens_{datetime.now():%Y%m%d}.log", encoding="utf-8"
        )
        file_handler.setFormatter(fmt)
        logger.addHandler(file_handler)
    except OSError as exc:  # read-only filesystem etc. - console logging still works
        logger.warning(f"File logging disabled: {exc}")

    return logger
