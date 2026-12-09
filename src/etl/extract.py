"""Extract: read CSV, JSON and XML sources into one DataFrame with canonical column names."""
from __future__ import annotations

import csv
import hashlib
import json
import logging
from pathlib import Path
from xml.etree import ElementTree as ET

import pandas as pd

log = logging.getLogger(__name__)

CANONICAL = ["customer_id", "full_name", "email", "phone", "address", "signup_date", "notes"]
REQUIRED = ["customer_id", "full_name", "email", "signup_date"]

# Each source names its fields differently. Map them all onto the canonical schema.
JSON_FIELDS = {
    "id": "customer_id",
    "name": "full_name",
    "email_address": "email",
    "mobile": "phone",
    "address": "address",
    "signupDate": "signup_date",
    "notes": "notes",
}
XML_FIELDS = {
    "id": "customer_id",
    "fullName": "full_name",
    "email": "email",
    "phone": "phone",
    "address": "address",
    "signupDate": "signup_date",
    "notes": "notes",
}


class SchemaError(ValueError):
    """A source file is missing columns the pipeline cannot work without."""


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _read_json(path: Path) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    items = data["customers"] if isinstance(data, dict) else data
    return [{JSON_FIELDS[k]: v for k, v in item.items() if k in JSON_FIELDS} for item in items]


def _read_xml(path: Path) -> list[dict]:
    root = ET.parse(path).getroot()
    return [
        {XML_FIELDS[c.tag]: c.text for c in el if c.tag in XML_FIELDS}
        for el in root.findall("customer")
    ]


READERS = {".csv": ("csv", _read_csv), ".json": ("json", _read_json), ".xml": ("xml", _read_xml)}


def extract(raw_dir: str | Path) -> tuple[pd.DataFrame, list[dict]]:
    """Read every supported file in raw_dir.

    Returns (dataframe, sources). Every row carries _source_file and _source_row
    (1-based record number within its file) so it can be traced back later.
    `sources` describes each file read, for the lineage log.
    """
    raw_dir = Path(raw_dir)
    files = sorted(
        p for p in raw_dir.iterdir()
        if p.suffix.lower() in READERS and not p.name.startswith("_")
    )
    if not files:
        raise FileNotFoundError(f"No .csv/.json/.xml files found in {raw_dir}")

    frames, sources = [], []
    for path in files:
        fmt, reader = READERS[path.suffix.lower()]
        df = pd.DataFrame(reader(path), dtype="object")

        missing = [c for c in REQUIRED if c not in df.columns]
        if missing:
            raise SchemaError(f"{path.name}: missing required columns {missing}")

        df = df.reindex(columns=CANONICAL)  # optional columns become empty
        df["_source_file"] = path.name
        df["_source_row"] = range(1, len(df) + 1)
        frames.append(df)
        sources.append({"file": path.name, "format": fmt, "rows_read": len(df), "sha256": _sha256(path)})
        log.info("Extracted %d rows from %s (%s)", len(df), path.name, fmt)

    return pd.concat(frames, ignore_index=True), sources
