"""Generate messy, synthetic customer data as CSV, JSON and XML.

Everything here is fake (Faker + random). Problems are injected on purpose so the
pipeline has real work to do: duplicates, missing values, malformed emails, bad
dates, inconsistent phone/date formats, stray whitespace and PII hiding inside a
free-text notes field.

Each format also uses different field names, like real-world sources do.

Usage:
    python -m etl.generate_data --rows 1000 --out-dir data/raw --seed 42
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import re
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from xml.etree import ElementTree as ET

from faker import Faker

CANONICAL = ["customer_id", "full_name", "email", "phone", "address", "signup_date", "notes"]
EMAIL_DOMAINS = ["gmail.com", "yahoo.in", "outlook.com", "rediffmail.com", "example.org"]
DATE_STYLES = ["%Y-%m-%d", "%d/%m/%Y", "%d %b %Y"]  # ISO, day-first, "05 Mar 2023"


def _format_phone(phone: str, rng: random.Random) -> str:
    style = rng.choice(["plain", "country", "spaced", "zero", "dashed"])
    return {
        "plain": phone,
        "country": f"+91{phone}",
        "spaced": f"+91 {phone[:5]} {phone[5:]}",
        "zero": f"0{phone}",
        "dashed": f"{phone[:5]}-{phone[5:]}",
    }[style]


def _clean_records(n: int, seed: int) -> list[dict]:
    fake = Faker("en_IN")
    Faker.seed(seed)
    rng = random.Random(seed)
    start, end = date(2018, 1, 1), date(2025, 12, 31)
    span = (end - start).days

    records = []
    for i in range(1, n + 1):
        name = fake.name()
        handle = re.sub(r"[^a-z]+", ".", name.lower()).strip(".")
        email = f"{handle}{rng.randint(1, 99)}@{rng.choice(EMAIL_DOMAINS)}"
        phone = rng.choice("6789") + "".join(rng.choices("0123456789", k=9))
        signup = start + timedelta(days=rng.randint(0, span))

        notes = ""
        roll = rng.random()
        if roll < 0.06:  # PII hiding in free text
            notes = f"Prefers calls on {_format_phone(phone, rng)}"
        elif roll < 0.10:
            notes = f"Alternate email: {fake.email()}"
        elif roll < 0.20:
            notes = rng.choice(["Prefers WhatsApp", "Wholesale customer", "Requested invoice copy"])

        records.append(
            {
                "customer_id": f"C{i:05d}",
                "full_name": name,
                "email": email,
                "phone": _format_phone(phone, rng),
                "address": fake.address().replace("\n", ", "),
                "signup_date": signup.strftime(rng.choice(DATE_STYLES)),
                "notes": notes,
            }
        )
    return records


def _break_email(email: str, rng: random.Random) -> str:
    kind = rng.choice(["no_at", "no_tld", "double_at"])
    if kind == "no_at":
        return email.replace("@", "")
    if kind == "no_tld":
        return email.rsplit(".", 1)[0]
    return email.replace("@", "@@")


def _inject_problems(records: list[dict], rng: random.Random) -> Counter:
    """Corrupt records in place. Returns how many of each problem were injected."""
    n = len(records)
    stats: Counter = Counter()

    def pick(fraction: float) -> list[int]:
        return rng.sample(range(n), max(1, int(n * fraction)))

    for i in pick(0.05):  # messy case / whitespace (fixable, not rejected)
        records[i]["email"] = f"  {records[i]['email'].upper()} "
        records[i]["full_name"] = f"  {records[i]['full_name'].lower()}  "
        stats["messy_case_whitespace"] += 1
    for i in pick(0.03):
        records[i]["email"] = rng.choice(["", None])
        stats["missing_email"] += 1
    for i in pick(0.03):
        if records[i]["email"]:
            records[i]["email"] = _break_email(records[i]["email"].strip(), rng)
            stats["malformed_email"] += 1
    for i in pick(0.03):
        records[i]["signup_date"] = rng.choice(["31/02/2024", "not available", "2099-01-01", "00/00/0000"])
        stats["bad_date"] += 1
    for i in pick(0.01):
        records[i]["full_name"] = ""
        stats["missing_name"] += 1
    for i in pick(0.03):  # non-blocking: phone is nulled, row is kept
        records[i]["phone"] = rng.choice(["12345", "phone-pending"])
        stats["invalid_phone"] += 1

    for i in pick(0.03):  # duplicates: half are less complete than the original
        dup = dict(records[i])
        if rng.random() < 0.5:
            dup["phone"] = ""
            dup["notes"] = ""
        records.append(dup)
        stats["duplicate_rows"] += 1
    return stats


def _write_csv(records: list[dict], path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CANONICAL)
        writer.writeheader()
        for r in records:
            writer.writerow({k: ("" if r[k] is None else r[k]) for k in CANONICAL})


def _write_json(records: list[dict], path: Path) -> None:
    payload = {
        "customers": [
            {
                "id": r["customer_id"],
                "name": r["full_name"],
                "email_address": r["email"],
                "mobile": r["phone"],
                "address": r["address"],
                "signupDate": r["signup_date"],
                "notes": r["notes"],
            }
            for r in records
        ]
    }
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def _write_xml(records: list[dict], path: Path) -> None:
    tags = {
        "id": "customer_id",
        "fullName": "full_name",
        "email": "email",
        "phone": "phone",
        "address": "address",
        "signupDate": "signup_date",
        "notes": "notes",
    }
    root = ET.Element("customers")
    for r in records:
        el = ET.SubElement(root, "customer")
        for tag, key in tags.items():
            ET.SubElement(el, tag).text = r[key] or None
    tree = ET.ElementTree(root)
    ET.indent(tree)
    tree.write(path, encoding="utf-8", xml_declaration=True)


def generate(rows: int = 1000, out_dir: str | Path = "data/raw", seed: int = 42) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob(pattern="customers_*"):
        old.unlink()

    rng = random.Random(seed)
    records = _clean_records(rows, seed)
    stats = _inject_problems(records, rng)
    rng.shuffle(records)

    cut1, cut2 = int(len(records) * 0.4), int(len(records) * 0.7)
    parts = {
        "customers_crm.csv": records[:cut1],
        "customers_web.json": records[cut1:cut2],
        "customers_legacy.xml": records[cut2:],
    }
    _write_csv(parts["customers_crm.csv"], out / "customers_crm.csv")
    _write_json(parts["customers_web.json"], out / "customers_web.json")
    _write_xml(parts["customers_legacy.xml"], out / "customers_legacy.xml")

    manifest = {
        "seed": seed,
        "base_customers": rows,
        "records_written": {name: len(recs) for name, recs in parts.items()},
        "injected_problems": dict(stats),
    }
    (out / "_generation_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate messy synthetic customer data.")
    parser.add_argument("--rows", type=int, default=1000, help="number of base customers")
    parser.add_argument("--out-dir", default="data/raw")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    manifest = generate(args.rows, args.out_dir, args.seed)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
