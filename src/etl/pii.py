"""PII detection and masking helpers.

Design: data minimisation. Raw emails and phone numbers never reach the output.
  - email   -> masked ("r***@gmail.com") plus a salted hash so records can still be joined
  - phone   -> keep country code + last 4 digits
  - name    -> initials only
  - address -> dropped; only the postal code is kept
  - free text -> emails and phone numbers are redacted in place
"""
from __future__ import annotations

import hashlib
import re

import pandas as pd

EMAIL_FINDER = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
# Indian mobile numbers: optional +91 / 91 / 0 prefix, then 10 digits starting 6-9
PHONE_FINDER = re.compile(r"(?<!\d)(?:\+?91[\s-]?|0)?[6-9]\d{4}[\s-]?\d{5}(?!\d)")
POSTAL_CODE = re.compile(r"\b\d{6}\b")


def mask_email(email) -> str | None:
    if pd.isna(email) or "@" not in str(email):
        return None
    local, domain = str(email).split("@", 1)
    return f"{local[:1]}***@{domain}"


def mask_phone(phone) -> str | None:
    """'+919876543210' -> '+91******3210'."""
    if pd.isna(phone):
        return None
    phone = str(phone)
    if len(phone) <= 7:
        return "*" * len(phone)
    return phone[:3] + "*" * (len(phone) - 7) + phone[-4:]


def mask_name(name) -> str | None:
    """'Ravi Kumar' -> 'R*** K***'."""
    if pd.isna(name):
        return None
    return " ".join(f"{word[0]}***" for word in str(name).split())


def hash_value(value, salt: str) -> str | None:
    """Salted SHA-256 of a normalised value: lets you join on email without storing it."""
    if pd.isna(value):
        return None
    normalised = str(value).strip().lower()
    return hashlib.sha256(f"{salt}:{normalised}".encode("utf-8")).hexdigest()


def redact_free_text(text) -> str | None:
    if pd.isna(text):
        return None
    text = EMAIL_FINDER.sub("[REDACTED_EMAIL]", str(text))
    return PHONE_FINDER.sub("[REDACTED_PHONE]", text)


def extract_postal_code(address) -> str | None:
    if pd.isna(address):
        return None
    found = POSTAL_CODE.findall(str(address))
    return found[-1] if found else None


def detect_pii(df: pd.DataFrame, columns: list[str]) -> dict[str, dict[str, int]]:
    """Scan columns for emails and phone numbers. Returns {column: {"email": n, "phone": n}}."""
    report: dict[str, dict[str, int]] = {}
    for col in columns:
        values = df[col].dropna().astype(str)
        emails = int(values.str.contains(EMAIL_FINDER).sum())
        phones = int(values.str.contains(PHONE_FINDER).sum())
        if emails or phones:
            report[col] = {"email": emails, "phone": phones}
    return report


def apply_pii_controls(df: pd.DataFrame, salt: str) -> pd.DataFrame:
    """Turn the cleaned frame into the privacy-safe output schema."""
    out = pd.DataFrame(index=df.index)
    out["customer_id"] = df["customer_id"]
    out["full_name_masked"] = df["full_name"].map(mask_name)
    out["email_masked"] = df["email"].map(mask_email)
    out["email_hash"] = df["email"].map(lambda v: hash_value(v, salt))
    out["phone_masked"] = df["phone_std"].map(mask_phone)
    out["postal_code"] = df["address"].map(extract_postal_code)
    out["signup_date"] = pd.to_datetime(df["signup_date_parsed"])
    out["notes_redacted"] = df["notes"].map(redact_free_text)
    out["source_file"] = df["_source_file"]
    out["source_row"] = df["_source_row"]
    return out
