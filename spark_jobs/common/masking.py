"""PII masking / tokenization transforms applied in the bronze -> silver step.

Each function takes and returns a `pyspark.sql.Column` so they compose in a
single `.select()`/`.withColumn()` chain and are unit-testable with small
in-memory DataFrames (see tests/test_spark_jobs.py) without a running cluster.

Design (Section 6.5 of the project spec):
  - SSN, card number: irreversible SHA-256 hash with a server-side salt, used
    as a join key. The salt never leaves the environment (SECUREFLOW_MASKING_SALT),
    so the hash can't be brute-forced back to the SSN by anyone without it,
    and isn't reversible even with the salt (that's the point of a hash vs.
    encryption -- there's no key that recovers the original value).
  - Card number: format-preserving-ish tokenization that keeps the last 4
    digits (needed for customer-facing "card ending in ...") and hashes the
    rest, so it's still useful for fraud-pattern joins without exposing the PAN.
  - Email/name: generalized rather than hashed, since downstream analytics
    still wants a human-readable (if less precise) value.
  - Zip code: truncated to the first 3 digits, a standard k-anonymity trick
    (matches HIPAA Safe Harbor's treatment of ZIP codes).
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def hash_with_salt(col: Column, salt: str) -> Column:
    """Irreversible SHA-256 hash of `col` concatenated with a static salt."""
    return F.sha2(F.concat(col.cast("string"), F.lit(salt)), 256)


def tokenize_card_number(col: Column, salt: str) -> Column:
    """Keep last 4 digits; replace the rest with a salted hash prefix."""
    digits = F.regexp_replace(col.cast("string"), r"[^0-9]", "")
    last4 = F.substring(digits, -4, 4)
    prefix_hash = F.substring(F.sha2(F.concat(digits, F.lit(salt)), 256), 1, 12)
    return F.concat(F.lit("tok_"), prefix_hash, F.lit("_"), last4)


def mask_email(col: Column) -> Column:
    """`jane.doe@example.com` -> `j***@example.com`."""
    at_pos = F.instr(col, "@")
    local_first_char = F.substring(col, 1, 1)
    domain = F.substring(col, at_pos, F.length(col) - at_pos + 1)
    return F.concat(local_first_char, F.lit("***"), domain)


def generalize_name(col: Column) -> Column:
    """`Jane Marie Doe` -> `J. Doe` (first initial + last token)."""
    parts = F.split(F.trim(col), r"\s+")
    first_initial = F.concat(F.upper(F.substring(F.element_at(parts, 1), 1, 1)), F.lit("."))
    last_part = F.element_at(parts, -1)
    return F.concat(first_initial, F.lit(" "), last_part)


def truncate_zip(col: Column) -> Column:
    """`98105-1234` -> `981**` (first 3 digits, k-anonymity style)."""
    digits = F.regexp_replace(col.cast("string"), r"[^0-9]", "")
    return F.concat(F.substring(digits, 1, 3), F.lit("**"))


def mask_phone(col: Column) -> Column:
    """Keep only the last 4 digits, e.g. `(555) 123-4567` -> `***-4567`."""
    digits = F.regexp_replace(col.cast("string"), r"[^0-9]", "")
    last4 = F.substring(digits, -4, 4)
    return F.concat(F.lit("***-"), last4)
