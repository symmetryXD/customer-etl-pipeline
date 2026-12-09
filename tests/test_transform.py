from datetime import date

import pandas as pd
import pytest

from etl import transform
from etl.extract import CANONICAL

TODAY = date(2026, 1, 1)


def make_raw(**overrides):
    row = {
        "customer_id": "c00001", "full_name": "  asha   rao ", "email": " ASHA@Gmail.com ",
        "phone": "098765-43210", "address": "1 MG Road, Pune 411001",
        "signup_date": "05 Mar 2023", "notes": "", "_source_file": "a.csv", "_source_row": 1,
    }
    row.update(overrides)
    return pd.DataFrame([row])


@pytest.mark.parametrize("text,expected", [
    ("2024-03-05", date(2024, 3, 5)),
    ("05/03/2024", date(2024, 3, 5)),      # day-first
    ("05 Mar 2024", date(2024, 3, 5)),
    ("31/02/2024", None),                   # does not exist
    ("not available", None),
    ("", None),
    (None, None),
])
def test_parse_date(text, expected):
    assert transform.parse_date(text) == expected


@pytest.mark.parametrize("text,expected", [
    ("9876543210", "+919876543210"),
    ("+91 98765 43210", "+919876543210"),
    ("098765-43210", "+919876543210"),
    ("+919876543210", "+919876543210"),
    ("12345", None),
    ("phone-pending", None),
    ("5876543210", None),                   # must start 6-9
    (None, None),
])
def test_standardize_phone(text, expected):
    assert transform.standardize_phone(text) == expected


def test_standardize_cleans_text_fields():
    clean = transform.standardize(make_raw())
    row = clean.iloc[0]
    assert row["customer_id"] == "C00001"
    assert row["email"] == "asha@gmail.com"
    assert row["full_name"] == "asha rao"
    assert row["phone_std"] == "+919876543210"
    assert row["signup_date_parsed"] == date(2023, 3, 5)


def reasons_for(**overrides):
    clean = transform.standardize(make_raw(**overrides))
    return transform.validate(clean, TODAY).iloc[0]


def test_valid_row_has_no_reasons():
    assert reasons_for() == ""


@pytest.mark.parametrize("overrides,reason", [
    ({"email": ""}, "missing_email"),
    ({"email": "asha.gmail.com"}, "invalid_email"),
    ({"email": "asha@@gmail.com"}, "invalid_email"),
    ({"email": "asha@gmail"}, "invalid_email"),
    ({"full_name": ""}, "missing_full_name"),
    ({"customer_id": None}, "missing_customer_id"),
    ({"signup_date": ""}, "missing_signup_date"),
    ({"signup_date": "31/02/2024"}, "invalid_signup_date"),
    ({"signup_date": "2099-01-01"}, "signup_date_out_of_range"),
    ({"signup_date": "2010-01-01"}, "signup_date_out_of_range"),
])
def test_validation_reasons(overrides, reason):
    assert reason in reasons_for(**overrides).split(";")


def test_multiple_problems_are_all_reported():
    reasons = reasons_for(email="", signup_date="nope").split(";")
    assert set(reasons) == {"missing_email", "invalid_signup_date"}


def test_bad_phone_does_not_reject_the_row():
    assert reasons_for(phone="12345") == ""


def test_deduplicate_keeps_most_complete_row():
    rows = pd.concat([
        make_raw(phone="", notes="", _source_row=1),
        make_raw(phone="9876543210", notes="vip", _source_row=2),
    ], ignore_index=True)
    clean = transform.standardize(rows)
    kept, dupes = transform.deduplicate(clean)
    assert len(kept) == 1 and len(dupes) == 1
    assert kept.iloc[0]["_source_row"] == 2
    assert dupes.iloc[0]["_source_row"] == 1


def test_deduplicate_tie_keeps_first():
    rows = pd.concat([make_raw(_source_row=1), make_raw(_source_row=2)], ignore_index=True)
    kept, dupes = transform.deduplicate(transform.standardize(rows))
    assert kept.iloc[0]["_source_row"] == 1
    assert dupes.iloc[0]["_source_row"] == 2
