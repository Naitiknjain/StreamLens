"""
StreamLens - VALIDATE step.

Evolved from Task 3's validate/validator.py.  Kept: the approach of
accumulating '; '-separated reason codes per record, splitting into clean /
rejected sets, and writing a JSON validation report plus rejected CSVs.
Replaced: the weather rules, with e-commerce rules from validation/rules.py.

Checks (reason codes)
─────────────────────
MALFORMED_RECORD          record/nested field is not a JSON object
NULL_IN_REQUIRED_FIELD    required value missing
INVALID_DATA_TYPE         not a number / not a whole number / not text
BLANK_TEXT                required text is empty or whitespace
INVALID_FORMAT            e.g. email without '@'
OUT_OF_RANGE              price <= 0, rating > 5, stock < 0, …
DUPLICATE_RECORD          same key seen earlier in the batch (first kept)
INVALID_REFERENCE         product / customer / order it points to is not valid
INCONSISTENT_TOTALS       line or order amounts do not add up
ORDER_WITHOUT_ITEMS       an order with no line items
ORDER_HAS_REJECTED_ITEMS  an order whose line items failed validation
PARENT_ORDER_REJECTED     a line item whose order failed validation

Rejected records keep their original (uncoerced) values so the reason can be
inspected; clean records are returned with proper numeric types.
"""

import json
import math
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from config.settings import REJECTED_DIR
from utils.logger import setup_logger
from validation.rules import AMOUNT_TOLERANCE, ENTITY_RULES, VALIDATION_ORDER

logger = setup_logger("validator")

REASONS = "_rejection_reasons"


def _to_number(value, integer: bool):
    """Return (number | None, is_type_error) for one raw value."""
    if value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NA:
        return None, False
    if isinstance(value, (bool, np.bool_)):
        return None, True                       # True/False are not quantities
    if isinstance(value, (int, float, np.integer, np.floating)):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError:
            return None, True
    else:
        return None, True                       # dict, list, …
    if math.isnan(number) or math.isinf(number):
        return None, True
    if integer and not number.is_integer():
        return None, True                       # 3.9 is not a valid id / quantity
    return (int(number) if integer else number), False


def _is_non_text(value) -> bool:
    if isinstance(value, (dict, list)):
        return True
    return value is not None and not pd.isna(value) and not isinstance(value, str)


class DataValidator:
    """Validates extracted frames and splits them into clean / rejected sets."""

    def __init__(self, etl_run_id: str = "", rules: dict = ENTITY_RULES,
                 output_dir: Path = REJECTED_DIR):
        self.etl_run_id = etl_run_id or datetime.now().strftime("%Y%m%d_%H%M%S")
        self.rules = rules
        self.output_dir = Path(output_dir)
        self._report = {
            "run_id": self.etl_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "total_input": 0,
            "total_valid": 0,
            "total_rejected": 0,
            "entities": {},
        }

    @property
    def report(self) -> dict:
        return self._report

    # ── Public entry point ───────────────────────────────────────────────────

    def validate(self, frames: dict[str, pd.DataFrame], save: bool = True):
        """Returns (clean, rejected): dicts of DataFrames keyed by entity."""
        logger.info("=" * 55)
        logger.info(f"[VALIDATE] Run {self.etl_run_id}")
        logger.info("=" * 55)

        originals, typed = {}, {}
        valid_keys: dict[str, set] = {}

        for entity in VALIDATION_ORDER:
            df = frames[entity].reset_index(drop=True).copy()
            originals[entity] = df
            typed[entity] = self._row_checks(entity, df, valid_keys)
            if entity == "order_items":
                self._check_item_amounts(typed[entity])
            if entity == "orders":
                self._check_order_consistency(typed["orders"], typed["order_items"])
            valid_keys[entity] = self._valid_key_set(entity, typed[entity])

        self._cascade_rejected_orders(typed["order_items"], valid_keys["orders"], typed["orders"])

        clean, rejected = {}, {}
        for entity in VALIDATION_ORDER:
            t = typed[entity]
            bad = t[REASONS] != ""
            clean[entity] = t.loc[~bad].drop(columns=[REASONS, "_malformed"]).reset_index(drop=True)
            rej = originals[entity].loc[bad].copy()
            rej[REASONS] = t.loc[bad, REASONS].str.rstrip("; ")
            rejected[entity] = rej.drop(columns=["_malformed"]).reset_index(drop=True)
            self._summarise(entity, len(t), len(clean[entity]), len(rejected[entity]))

        self._log_summary()
        if save:
            self._save(rejected)
        return clean, rejected

    # ── Row-level checks ─────────────────────────────────────────────────────

    def _flag(self, entity: str, df: pd.DataFrame, mask, code: str, column: str | None = None):
        mask = pd.Series(mask, index=df.index).fillna(False).astype(bool)
        if code != "MALFORMED_RECORD":
            # a record that is not even an object gets one clear reason, not a
            # cascade of "missing field" findings
            mask &= df["_malformed"].isna()
        n = int(mask.sum())
        if not n:
            return
        label = f"{code}({column})" if column else code          # e.g. OUT_OF_RANGE(price)
        df.loc[mask, REASONS] = df.loc[mask, REASONS] + label + "; "
        checks = self._report["entities"].setdefault(entity, {}).setdefault("checks", {})
        entry = checks.setdefault(code, {"occurrences": 0, "columns": {}})
        entry["occurrences"] += n
        if column:
            entry["columns"][column] = entry["columns"].get(column, 0) + n

    def _row_checks(self, entity: str, raw: pd.DataFrame, valid_keys: dict) -> pd.DataFrame:
        rules = self.rules[entity]
        df = raw.copy()
        df[REASONS] = ""

        self._flag(entity, df, df["_malformed"].notna(), "MALFORMED_RECORD")

        for col in rules["required"]:
            self._flag(entity, df, raw[col].isna(), "NULL_IN_REQUIRED_FIELD", col)

        # Types: text columns must hold strings; numeric columns are coerced.
        for col in rules["text"]:
            self._flag(entity, df, raw[col].map(_is_non_text), "INVALID_DATA_TYPE", col)
        for col in rules["integer"] + rules["numeric"]:
            integer = col in rules["integer"]
            converted = raw[col].map(lambda v: _to_number(v, integer))
            self._flag(entity, df, converted.map(lambda t: t[1]), "INVALID_DATA_TYPE", col)
            values = converted.map(lambda t: t[0])
            df[col] = (pd.array(values.tolist(), dtype="Int64") if integer
                       else pd.to_numeric(values, errors="coerce").astype("float64"))

        for col in rules["non_blank"]:
            blank = raw[col].map(lambda v: isinstance(v, str) and not v.strip())
            self._flag(entity, df, blank, "BLANK_TEXT", col)

        for col, pattern in rules["formats"].items():
            bad = raw[col].map(lambda v: isinstance(v, str) and bool(v.strip())
                               and not pattern.match(v.strip()))
            self._flag(entity, df, bad, "INVALID_FORMAT", col)

        for col, bounds in rules["ranges"].items():
            s = df[col].astype("float64")
            out = pd.Series(False, index=df.index)
            if "min" in bounds:
                inclusive = bounds.get("min_inclusive", True)
                out |= (s < bounds["min"]) if inclusive else (s <= bounds["min"])
            if "max" in bounds:
                out |= s > bounds["max"]
            self._flag(entity, df, out & s.notna(), "OUT_OF_RANGE", col)

        key = rules["key"]
        has_key = df[key].notna().all(axis=1)
        dup = has_key & df.duplicated(subset=key, keep="first")
        self._flag(entity, df, dup, "DUPLICATE_RECORD", ",".join(key))

        for col, (parent, _parent_col) in rules["references"].items():
            allowed = valid_keys.get(parent, set())
            missing = df[col].map(lambda v: not pd.isna(v) and int(v) not in allowed)
            self._flag(entity, df, missing, "INVALID_REFERENCE", col)

        return df

    def _valid_key_set(self, entity: str, df: pd.DataFrame) -> set:
        key = self.rules[entity]["key"]
        ok = df[df[REASONS] == ""]
        if len(key) == 1:
            return set(ok[key[0]].dropna().astype(int).tolist())
        return set(map(tuple, ok[key].astype(int).values.tolist()))

    # ── Cross-record consistency ─────────────────────────────────────────────

    def _check_item_amounts(self, items: pd.DataFrame) -> None:
        tol = AMOUNT_TOLERANCE
        gross_mismatch = (items["unit_price"] * items["quantity"] - items["line_gross"]).abs() > tol
        net_above_gross = items["line_net"] > items["line_gross"] + tol
        expected_net = items["line_gross"] * (1 - items["discount_percentage"] / 100)
        net_mismatch = (expected_net - items["line_net"]).abs() > tol
        bad = (gross_mismatch | net_above_gross | net_mismatch).fillna(False)
        self._flag("order_items", items, bad, "INCONSISTENT_TOTALS", "line_gross/line_net")

    def _check_order_consistency(self, orders: pd.DataFrame, items: pd.DataFrame) -> None:
        tol = AMOUNT_TOLERANCE
        per_order = items.dropna(subset=["order_id"]).groupby("order_id").agg(
            lines=("line_number", "size"),
            qty=("quantity", "sum"),
            gross=("line_gross", "sum"),
            net=("line_net", "sum"),
            rejected_lines=(REASONS, lambda r: int((r != "").sum())),
        )
        joined = orders[["order_id"]].join(per_order, on="order_id")

        no_items = orders["order_id"].notna() & joined["lines"].isna()
        self._flag("orders", orders, no_items, "ORDER_WITHOUT_ITEMS")

        inconsistent = (
            ((orders["gross_amount"] - joined["gross"]).abs() > tol)
            | ((orders["net_amount"] - joined["net"]).abs() > tol)
            | (orders["total_quantity"].astype("float64") != joined["qty"].astype("float64"))
            | (orders["total_products"].astype("float64") != joined["lines"].astype("float64"))
            | (orders["net_amount"] > orders["gross_amount"] + tol)
        ) & joined["lines"].notna()
        self._flag("orders", orders, inconsistent.fillna(False), "INCONSISTENT_TOTALS")

        self._flag("orders", orders, joined["rejected_lines"].fillna(0) > 0, "ORDER_HAS_REJECTED_ITEMS")

    def _cascade_rejected_orders(self, items: pd.DataFrame, valid_orders: set, orders: pd.DataFrame):
        known_orders = set(orders["order_id"].dropna().astype(int).tolist())
        order_ids = items["order_id"]
        parent_rejected = order_ids.map(
            lambda v: (not pd.isna(v)) and int(v) in known_orders and int(v) not in valid_orders)
        self._flag("order_items", items, parent_rejected & (items[REASONS] == ""),
                   "PARENT_ORDER_REJECTED")
        unknown = order_ids.map(lambda v: (not pd.isna(v)) and int(v) not in known_orders)
        self._flag("order_items", items, unknown, "INVALID_REFERENCE", "order_id")

    # ── Reporting ────────────────────────────────────────────────────────────

    def _summarise(self, entity: str, n_in: int, n_valid: int, n_rej: int) -> None:
        entry = self._report["entities"].setdefault(entity, {})
        entry.update({"input": n_in, "valid": n_valid, "rejected": n_rej})
        entry.setdefault("checks", {})
        self._report["total_input"] += n_in
        self._report["total_valid"] += n_valid
        self._report["total_rejected"] += n_rej

    def _log_summary(self) -> None:
        r = self._report
        rate = r["total_rejected"] / r["total_input"] if r["total_input"] else 0.0
        r["rejection_rate"] = round(rate, 4)
        for entity, e in r["entities"].items():
            checks = {code: v["occurrences"] for code, v in e["checks"].items()}
            logger.info(f"[VALIDATE] {entity:<12} valid={e['valid']:>5} rejected={e['rejected']:>4} {checks or ''}")
        logger.info(f"[VALIDATE] Total: {r['total_valid']} valid | {r['total_rejected']} rejected "
                    f"({rate:.1%})")

    def _save(self, rejected: dict[str, pd.DataFrame]) -> None:
        run_dir = self.output_dir / self.etl_run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        with open(run_dir / "validation_report.json", "w", encoding="utf-8") as fh:
            json.dump(self._report, fh, indent=2, default=str)
        for entity, df in rejected.items():
            if not df.empty:
                df.to_csv(run_dir / f"rejected_{entity}.csv", index=False)
        logger.info(f"[VALIDATE] Report and rejected records written to {run_dir}")
