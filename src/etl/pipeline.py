"""Pipeline: extract -> standardise -> validate -> deduplicate -> PII controls -> load.

Usage:
    python -m etl.pipeline --raw-dir data/raw --out-dir data/output [--no-mongo]
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from etl import load, pii, transform
from etl.extract import extract

log = logging.getLogger("etl.pipeline")

DEFAULT_URI = "mongodb://localhost:27017"
DEFAULT_DB = "customer_etl"
FREE_TEXT_SCAN_COLUMNS = ["full_name", "email", "phone", "address", "notes"]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run(
    raw_dir: str | Path,
    out_dir: str | Path,
    *,
    use_mongo: bool = True,
    mongo_uri: str = DEFAULT_URI,
    db_name: str = DEFAULT_DB,
    collections: tuple | None = None,
    salt: str | None = None,
    today: date | None = None,
) -> dict:
    """Run the pipeline once and return the lineage record for the run.

    `collections` = (customers, pipeline_runs) lets tests inject a fake MongoDB.
    """
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    run_id = uuid.uuid4().hex[:12]
    record: dict = {"run_id": run_id, "started_at": _now(), "status": "running"}
    log.info("Run %s started", run_id)

    salt = salt or os.environ.get("PII_SALT")
    if not salt:
        log.warning("PII_SALT not set; using an insecure development salt. Set PII_SALT in real use.")
        salt = "dev-only-salt"

    customers = runs = None
    if collections is not None:
        customers, runs = collections
    elif use_mongo:
        customers, runs = load.connect(mongo_uri, db_name)  # fail fast, before any work is done

    try:
        # ---- Extract
        raw, sources = extract(raw_dir)
        record["sources"] = sources
        record["pii_detected_in_raw"] = pii.detect_pii(raw, FREE_TEXT_SCAN_COLUMNS)
        log.info("PII detected in raw data: %s", record["pii_detected_in_raw"])

        # ---- Transform
        clean = transform.standardize(raw)
        phones_nulled = int((clean["phone"].notna() & clean["phone_std"].isna()).sum())
        reasons = transform.validate(clean, today)
        invalid_mask = reasons != ""
        valid, invalid = clean[~invalid_mask], clean[invalid_mask]

        kept, dupes = transform.deduplicate(valid)

        rejected = pd.concat(
            [
                invalid.assign(reject_reason=reasons[invalid_mask]),
                dupes.assign(reject_reason=transform.DUPLICATE_REASON),
            ]
        ).sort_index()
        rejected = rejected.rename(columns={"_source_file": "source_file", "_source_row": "source_row"})

        reason_counts = Counter(r for combo in rejected["reject_reason"] for r in combo.split(";"))

        # ---- PII controls
        output = pii.apply_pii_controls(kept, salt)

        # ---- Load
        parquet_path = out_dir / "customers_clean.parquet"
        quarantine_path = out_dir / "rejected.csv"
        load.write_parquet(output, parquet_path)
        load.write_quarantine(rejected, quarantine_path)

        mongo_summary = {"enabled": customers is not None}
        if customers is not None:
            docs = load.to_documents(output)
            for d in docs:
                d["run_id"] = run_id
            mongo_summary.update(load.upsert_customers(customers, docs, run_id))

        record["counts"] = {
            "rows_extracted": len(raw),
            "rows_rejected_validation": len(invalid),
            "rows_rejected_duplicate": len(dupes),
            "rows_rejected_total": len(rejected),
            "rows_clean": len(output),
            "phone_values_nulled": phones_nulled,
        }
        record["reject_reasons"] = dict(reason_counts)
        record["mongo"] = mongo_summary
        record["outputs"] = {"parquet": str(parquet_path), "rejected_csv": str(quarantine_path)}

        # Nothing may vanish: every extracted row is either loaded or quarantined.
        c = record["counts"]
        if c["rows_extracted"] != c["rows_clean"] + c["rows_rejected_total"]:
            raise RuntimeError(f"Row count mismatch: {c}")
        record["status"] = "success"
        return record

    except Exception as exc:
        record["status"] = "failed"
        record["error"] = repr(exc)
        log.exception("Run %s failed", run_id)
        raise
    finally:
        record["finished_at"] = _now()
        path = load.write_run_log(record, out_dir / "runs")
        if runs is not None:
            try:
                load.record_run(runs, record)
            except Exception:  # never mask the original error with a logging failure
                log.exception("Could not write run record to MongoDB")
        log.info("Run %s %s; lineage record: %s", run_id, record["status"], path)


def _print_summary(record: dict) -> None:
    c = record["counts"]
    print("\n=== Pipeline summary ===")
    print(f"run id          : {record['run_id']}")
    print(f"rows extracted  : {c['rows_extracted']}")
    print(f"rows loaded     : {c['rows_clean']}")
    print(f"rows rejected   : {c['rows_rejected_total']}")
    for reason, n in sorted(record["reject_reasons"].items(), key=lambda kv: -kv[1]):
        print(f"    {reason:<26}{n}")
    print(f"phones nulled   : {c['phone_values_nulled']}")
    m = record["mongo"]
    if m["enabled"]:
        print(f"mongodb         : {m['upserted']} inserted, {m['matched']} already present")
    else:
        print("mongodb         : skipped (--no-mongo)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Customer data ETL pipeline with PII masking.")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--out-dir", default="data/output")
    parser.add_argument("--no-mongo", action="store_true", help="skip loading into MongoDB")
    parser.add_argument("--mongo-uri", default=os.environ.get("MONGO_URI", DEFAULT_URI))
    parser.add_argument("--db", default=os.environ.get("MONGO_DB", DEFAULT_DB))
    args = parser.parse_args(argv)

    Path("logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler("logs/pipeline.log")],
    )

    try:
        record = run(
            args.raw_dir,
            args.out_dir,
            use_mongo=not args.no_mongo,
            mongo_uri=args.mongo_uri,
            db_name=args.db,
        )
    except Exception as exc:
        hint = " (is MongoDB running? try `docker compose up -d`, or pass --no-mongo)" if "ServerSelection" in type(exc).__name__ else ""
        print(f"\nPipeline failed: {exc}{hint}", file=sys.stderr)
        return 1
    _print_summary(record)
    return 0


if __name__ == "__main__":
    sys.exit(main())
