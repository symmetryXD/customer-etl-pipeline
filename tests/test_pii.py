import pandas as pd

from etl import pii


def test_mask_email_keeps_first_char_and_domain():
    assert pii.mask_email("ravi.k@gmail.com") == "r***@gmail.com"


def test_mask_email_handles_missing_and_invalid():
    assert pii.mask_email(None) is None
    assert pii.mask_email("not-an-email") is None


def test_mask_phone_keeps_country_code_and_last_four():
    assert pii.mask_phone("+919876543210") == "+91******3210"


def test_mask_name_keeps_initials_only():
    assert pii.mask_name("Ravi Kumar") == "R*** K***"


def test_hash_is_deterministic_case_insensitive_and_salted():
    a = pii.hash_value("Ravi@Gmail.com ", "salt1")
    assert a == pii.hash_value("ravi@gmail.com", "salt1")
    assert a != pii.hash_value("ravi@gmail.com", "salt2")
    assert "ravi" not in a


def test_redact_free_text_removes_email_and_phone():
    text = "Call +91 98765 43210 or mail ravi@example.org please"
    out = pii.redact_free_text(text)
    assert "98765" not in out and "@" not in out
    assert "[REDACTED_PHONE]" in out and "[REDACTED_EMAIL]" in out


def test_redact_leaves_harmless_text_alone():
    assert pii.redact_free_text("Prefers WhatsApp") == "Prefers WhatsApp"


def test_extract_postal_code_takes_last_six_digit_group():
    assert pii.extract_postal_code("12 MG Road, Pune, Maharashtra 411001") == "411001"
    assert pii.extract_postal_code("no code here") is None


def test_detect_pii_counts_by_column():
    df = pd.DataFrame({"notes": ["call 9876543210", "mail a@b.com", "nothing"], "other": ["x", "y", "z"]})
    assert pii.detect_pii(df, ["notes", "other"]) == {"notes": {"email": 1, "phone": 1}}
