"""Transform: standardise values, validate rows, remove duplicates.

Rows that fail are never dropped silently. Each gets a reject reason and is written to
the quarantine file by the pipeline.
"""
from __future__ import annotations

import re
from datetime import date, datetime

import pandas as pd

from etl.extract import CANONICAL

EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}$")

# Tried in order. 03/04/2024 is read as day-first (3 April), a documented assumption.
DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d %b %Y")
MIN_SIGNUP_DATE = date(2015, 1, 1)

DUPLICATE_REASON = "duplicate_customer_id"


def _is_blank(value) -> bool:
    return bool(pd.isna(value)) or (isinstance(value, str) and not value.strip())


def _clean_text(value) -> str | None:
    """Trim and collapse whitespace; blank becomes None."""
    if _is_blank(value):
        return None
    return " ".join(str(value).split())


def parse_date(value) -> date | None:
    """Parse any supported date format. Returns None if it can't be parsed or doesn't exist."""
    if _is_blank(value):
        return None
    text = str(value).strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def standardize_phone(value) -> str | None:
    """Normalise Indian mobile numbers to +91XXXXXXXXXX. Returns None if invalid."""
    if _is_blank(value):
        return None
    digits = re.sub(r"\D", "", str(value))
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10 and digits[0] in "6789":
        return "+91" + digits
    return None


def standardize(raw: pd.DataFrame) -> pd.DataFrame:
    """Return a cleaned copy (same index as raw) with parsed date and standardised phone."""
    df = raw.copy()
    for col in CANONICAL:
        df[col] = df[col].map(_clean_text)
    df["customer_id"] = df["customer_id"].map(lambda v: v.upper() if isinstance(v, str) else v)
    df["email"] = df["email"].map(lambda v: v.lower() if isinstance(v, str) else v)
    df["signup_date_parsed"] = df["signup_date"].map(parse_date)
    df["phone_std"] = df["phone"].map(standardize_phone)
    return df


def find_issues(row: dict, today: date) -> list[str]:
    """Business rules for a single standardised row. Empty list means the row is valid."""
    issues = []
    if _is_blank(row["customer_id"]):
        issues.append("missing_customer_id")
    if _is_blank(row["full_name"]):
        issues.append("missing_full_name")

    if _is_blank(row["email"]):
        issues.append("missing_email")
    elif not EMAIL_RE.match(row["email"]):
        issues.append("invalid_email")

    if _is_blank(row["signup_date"]):
        issues.append("missing_signup_date")
    elif _is_blank(row["signup_date_parsed"]):
        issues.append("invalid_signup_date")
    elif not (MIN_SIGNUP_DATE <= row["signup_date_parsed"] <= today):
        issues.append("signup_date_out_of_range")
    return issues


def validate(clean: pd.DataFrame, today: date | None = None) -> pd.Series:
    """Return a Series of reject reasons (';'-joined), empty string for valid rows."""
    today = today or date.today()
    reasons = [";".join(find_issues(r, today)) for r in clean.to_dict("records")]
    return pd.Series(reasons, index=clean.index, dtype="object")


def deduplicate(valid: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Keep one row per customer_id: the most complete one (earliest wins ties).

    Returns (kept, duplicates).
    """
    fields = ["email", "phone_std", "address", "notes"]
    scored = valid.assign(_completeness=valid[fields].notna().sum(axis=1))
    ordered = scored.sort_values(["customer_id", "_completeness"], ascending=[True, False], kind="stable")
    is_dup = ordered.duplicated("customer_id", keep="first")
    kept = ordered[~is_dup].drop(columns="_completeness").sort_index()
    dupes = ordered[is_dup].drop(columns="_completeness").sort_index()
    return kept, dupes
