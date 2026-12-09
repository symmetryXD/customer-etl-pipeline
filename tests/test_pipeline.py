import json
import re
from datetime import date

import mongomock
import pandas as pd
import pytest

from etl import pipeline
from etl.extract import SchemaError, extract
from etl.generate_data import generate

TODAY = date(2026, 1, 1)


@pytest.fixture
def raw_dir(tmp_path):
    out = tmp_path / "raw"
    generate(rows=300, out_dir=out, seed=7)
    return out


@pytest.fixture
def collections():
    db = mongomock.MongoClient().db
    return db["customers"], db["pipeline_runs"]


def run(raw_dir, tmp_path, collections=None, **kw):
    return pipeline.run(raw_dir, tmp_path / "out", collections=collections, use_mongo=False, today=TODAY, salt="test", **kw)


def test_extract_reads_all_three_formats(raw_dir):
    df, sources = extract(raw_dir)
    assert {s["format"] for s in sources} == {"csv", "json", "xml"}
    assert len(df) == sum(s["rows_read"] for s in sources)
    assert {"customer_id", "email", "signup_date", "_source_file", "_source_row"} <= set(df.columns)


def test_extract_rejects_file_missing_required_columns(tmp_path):
    (tmp_path / "bad.csv").write_text("customer_id,full_name\nC1,Asha\n")
    with pytest.raises(SchemaError, match="email"):
        extract(tmp_path)


def test_every_row_is_either_loaded_or_quarantined(raw_dir, tmp_path):
    rec = run(raw_dir, tmp_path)
    c = rec["counts"]
    assert rec["status"] == "success"
    assert c["rows_extracted"] == c["rows_clean"] + c["rows_rejected_total"]
    assert c["rows_rejected_total"] > 0 and c["rows_clean"] > 0


def test_clean_output_has_unique_ids_and_no_raw_pii(raw_dir, tmp_path):
    run(raw_dir, tmp_path)
    df = pd.read_parquet(tmp_path / "out" / "customers_clean.parquet")
    assert df["customer_id"].is_unique
    assert df["email_masked"].str.match(r"^.\*\*\*@").all()
    assert df["phone_masked"].dropna().str.match(r"^\+91\*{6}\d{4}$").all()
    assert not df["notes_redacted"].dropna().str.contains("@").any()
    assert not df["notes_redacted"].dropna().str.contains(r"\d{10}").any()
    assert "email" not in df.columns and "address" not in df.columns


def test_quarantine_file_has_reasons_and_no_raw_pii(raw_dir, tmp_path):
    rec = run(raw_dir, tmp_path)
    rej = pd.read_csv(tmp_path / "out" / "rejected.csv")
    assert list(rej.columns) == ["source_file", "source_row", "customer_id", "reject_reason"]
    assert len(rej) == rec["counts"]["rows_rejected_total"]
    assert rej["reject_reason"].notna().all()
    assert "duplicate_customer_id" in set(rej["reject_reason"])


def test_run_log_is_written_with_sources_and_checksums(raw_dir, tmp_path):
    rec = run(raw_dir, tmp_path)
    logs = list((tmp_path / "out" / "runs").glob("run_*.json"))
    assert len(logs) == 1
    saved = json.loads(logs[0].read_text())
    assert saved["run_id"] == rec["run_id"]
    assert all(re.fullmatch(r"[0-9a-f]{64}", s["sha256"]) for s in saved["sources"])
    assert saved["pii_detected_in_raw"]["notes"]["email"] > 0


def test_mongo_load_is_idempotent(raw_dir, tmp_path, collections):
    customers, runs = collections
    first = run(raw_dir, tmp_path, collections)
    count_after_first = customers.count_documents({})
    assert count_after_first == first["counts"]["rows_clean"]
    assert first["mongo"]["upserted"] == count_after_first

    second = run(raw_dir, tmp_path, collections)
    assert customers.count_documents({}) == count_after_first      # no duplicates
    assert second["mongo"]["upserted"] == 0
    assert second["mongo"]["matched"] == count_after_first
    assert runs.count_documents({}) == 2                           # one lineage record per run

    doc = customers.find_one()
    assert doc["last_run_id"] == second["run_id"] and "first_loaded_at" in doc
    assert doc["source_file"] and doc["source_row"] >= 1           # traceable to source


def test_failed_run_is_logged_with_status_failed(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(FileNotFoundError):
        pipeline.run(empty, tmp_path / "out", use_mongo=False, salt="x")
    saved = json.loads(next((tmp_path / "out" / "runs").glob("run_*.json")).read_text())
    assert saved["status"] == "failed" and "FileNotFoundError" in saved["error"]
