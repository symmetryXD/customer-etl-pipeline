"""Load: write Parquet + quarantine file, upsert into MongoDB, record the run."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pymongo import MongoClient, UpdateOne

log = logging.getLogger(__name__)

QUARANTINE_COLUMNS = ["source_file", "source_row", "customer_id", "reject_reason"]


def write_parquet(df: pd.DataFrame, path: Path) -> None:
    df.to_parquet(path, index=False, engine="pyarrow")
    log.info("Wrote %d rows to %s", len(df), path)


def write_quarantine(df: pd.DataFrame, path: Path) -> None:
    """Rejected rows. Deliberately holds NO raw PII: use source_file + source_row to find the record."""
    df[QUARANTINE_COLUMNS].to_csv(path, index=False)
    log.info("Wrote %d rejected rows to %s", len(df), path)


def connect(uri: str, db_name: str, timeout_ms: int = 3000):
    """Connect and return (customers_collection, pipeline_runs_collection). Fails fast if unreachable."""
    client = MongoClient(uri, serverSelectionTimeoutMS=timeout_ms)
    client.admin.command("ping")
    db = client[db_name]
    log.info("Connected to MongoDB database '%s'", db_name)
    return db["customers"], db["pipeline_runs"]


def _to_python(value):
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item"):  # numpy scalar -> python scalar
        return value.item()
    return value


def to_documents(df: pd.DataFrame) -> list[dict]:
    """DataFrame rows -> plain dicts BSON can encode. Missing values are omitted."""
    docs = []
    for record in df.to_dict("records"):
        docs.append({k: _to_python(v) for k, v in record.items() if not pd.isna(v)})
    return docs


def upsert_customers(collection, docs: list[dict], run_id: str) -> dict:
    """Idempotent load: each customer is upserted by _id = customer_id.

    Running the pipeline twice on the same input produces the same documents
    instead of duplicates.
    """
    if not docs:
        return {"upserted": 0, "modified": 0, "matched": 0}
    now = datetime.now(timezone.utc)
    ops = [
        UpdateOne(
            {"_id": doc["customer_id"]},
            {
                "$set": {**doc, "last_run_id": run_id, "updated_at": now},
                "$setOnInsert": {"first_loaded_at": now},
            },
            upsert=True,
        )
        for doc in docs
    ]
    result = collection.bulk_write(ops, ordered=False).bulk_api_result
    summary = {
        "upserted": result.get("nUpserted", 0),
        "modified": result.get("nModified", 0),
        "matched": result.get("nMatched", 0),
    }
    log.info("MongoDB upsert: %s", summary)
    return summary


def write_run_log(record: dict, runs_dir: Path) -> Path:
    runs_dir.mkdir(parents=True, exist_ok=True)
    stamp = record["started_at"].replace(":", "").replace("-", "")[:15]
    path = runs_dir / f"run_{stamp}_{record['run_id']}.json"
    path.write_text(json.dumps(record, indent=2), encoding="utf-8")
    return path


def record_run(runs_collection, record: dict) -> None:
    runs_collection.insert_one(dict(record))  # copy: insert_one adds an ObjectId _id
