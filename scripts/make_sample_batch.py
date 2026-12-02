"""
Build a raw batch for tests or demos from a real ingested batch.

The e-commerce successor of Task 3's generate_sample_data.py: instead of
synthesising weather, it copies REAL DummyJSON records and - optionally —
injects deliberate, documented faults so the validator has something to catch.
It never writes into raw_data/, so production runs can't pick it up by accident.

Examples
    # small, clean, self-consistent subset (used for tests/fixtures/sample_batch)
    python scripts/make_sample_batch.py --dest tests/fixtures/sample_batch --carts 8

    # the full dataset with injected faults (demo of rejection handling)
    python scripts/make_sample_batch.py --dest sample_data/error_demo_batch --inject-errors
    python -m etl.etl_pipeline --batch-dir sample_data/error_demo_batch
"""

import argparse
import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from extraction.extractor import RawDataExtractor  # noqa: E402
from ingestion.api_ingestion import MANIFEST_NAME  # noqa: E402

# Each injected fault and the reason code the validator is expected to report.
FAULTS = [
    ("products", "price set to -5.00", "OUT_OF_RANGE"),
    ("products", "rating set to the string 'excellent'", "INVALID_DATA_TYPE"),
    ("products", "title set to whitespace", "BLANK_TEXT"),
    ("products", "a product repeated with the same id", "DUPLICATE_RECORD"),
    ("users", "email set to 'not-an-email'", "INVALID_FORMAT"),
    ("users", "firstName removed", "NULL_IN_REQUIRED_FIELD"),
    ("carts", "cart total inflated by 100", "INCONSISTENT_TOTALS"),
    ("carts", "a line quantity set to 0", "OUT_OF_RANGE"),
    ("carts", "userId points to a customer that does not exist", "INVALID_REFERENCE"),
    ("carts", "a cart record that is a plain string", "MALFORMED_RECORD"),
]


def load(batch: Path, entity: str) -> dict:
    return json.loads((batch / f"{entity}.json").read_text(encoding="utf-8"))


def subset(products: dict, users: dict, carts: dict, n_carts: int):
    """First n carts plus exactly the products/users they reference (+ 3 unsold products)."""
    carts["data"] = carts["data"][:n_carts]
    product_ids = {line["id"] for cart in carts["data"] for line in cart["products"]}
    user_ids = {cart["userId"] for cart in carts["data"]}
    unsold = [p for p in products["data"] if p["id"] not in product_ids][:3]
    products["data"] = [p for p in products["data"] if p["id"] in product_ids] + unsold
    users["data"] = [u for u in users["data"] if u["id"] in user_ids]


def inject_errors(products: dict, users: dict, carts: dict) -> None:
    sold = {line["id"] for cart in carts["data"] for line in cart["products"]}
    unsold = [p for p in products["data"] if p["id"] not in sold]
    # product faults go on products no cart references, so the effect is isolated
    unsold[0]["price"] = -5.0
    unsold[1]["rating"] = "excellent"
    unsold[2]["title"] = "   "
    products["data"].append(copy.deepcopy(products["data"][0]))

    buyers = {cart["userId"] for cart in carts["data"]}
    users["data"][0]["email"] = "not-an-email"          # cascades: that user's cart is rejected
    non_buyer = next((u for u in users["data"] if u["id"] not in buyers), users["data"][1])
    non_buyer.pop("firstName", None)

    carts["data"][1]["total"] = round(carts["data"][1]["total"] + 100, 2)
    carts["data"][2]["products"][0]["quantity"] = 0
    carts["data"][3]["userId"] = 999_999
    carts["data"].append("this is not a cart")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", help="raw batch to copy (default: newest in raw_data/)")
    parser.add_argument("--dest", required=True, help="output folder (outside raw_data/)")
    parser.add_argument("--carts", type=int, default=0, help="keep only the first N carts (0 = all)")
    parser.add_argument("--inject-errors", action="store_true", help="inject the documented faults")
    args = parser.parse_args()

    source = Path(args.source) if args.source else RawDataExtractor().latest_batch()
    dest = Path(args.dest)
    dest.mkdir(parents=True, exist_ok=True)

    products, users, carts = (load(source, e) for e in ("products", "users", "carts"))
    if args.carts:
        subset(products, users, carts, args.carts)
    if args.inject_errors:
        inject_errors(products, users, carts)

    entities = {}
    for name, payload in (("products", products), ("users", users), ("carts", carts)):
        payload["record_count"] = len(payload["data"])
        payload["api_total"] = len(payload["data"])
        (dest / f"{name}.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
        entities[name] = {"file": f"{name}.json", "record_count": len(payload["data"])}

    (dest / MANIFEST_NAME).write_text(json.dumps({
        "batch_id": dest.name,
        "derived_from": source.name,
        "injected_faults": [f"{e}: {d} -> {code}" for e, d, code in FAULTS] if args.inject_errors else [],
        "entities": entities,
    }, indent=2), encoding="utf-8")
    print(f"Wrote {dest} (from {source.name}; errors injected: {args.inject_errors})")
    for name, info in entities.items():
        print(f"  {name:<9} {info['record_count']} records")


if __name__ == "__main__":
    main()
