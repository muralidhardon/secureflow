"""Unit tests for the masking transforms and quality-check gates, using
small in-memory DataFrames on a local[2] Spark session -- no cluster, no
Iceberg catalog, no MinIO required (Section 9 of the spec)."""
from __future__ import annotations

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import functions as F

from spark_jobs.common import masking
from spark_jobs.common.quality_checks import check_table_quality, split_valid_and_quarantine

SALT = "test_salt"


def test_hash_with_salt_is_deterministic_and_irreversible(spark):
    df = spark.createDataFrame([("123-45-6789",), ("987-65-4321",)], ["ssn"])
    hashed = df.select(masking.hash_with_salt(F.col("ssn"), SALT).alias("ssn_hash")).collect()

    assert hashed[0]["ssn_hash"] != "123-45-6789"
    assert len(hashed[0]["ssn_hash"]) == 64  # sha256 hex digest length
    assert hashed[0]["ssn_hash"] != hashed[1]["ssn_hash"]

    # Deterministic: same input + salt -> same hash, so it's still usable as a join key.
    again = df.select(masking.hash_with_salt(F.col("ssn"), SALT).alias("ssn_hash")).collect()
    assert hashed[0]["ssn_hash"] == again[0]["ssn_hash"]


def test_tokenize_card_number_keeps_last4(spark):
    df = spark.createDataFrame([("4111-1111-1111-1234",)], ["card_number"])
    result = df.select(masking.tokenize_card_number(F.col("card_number"), SALT).alias("token")).collect()
    token = result[0]["token"]
    assert token.endswith("1234")
    assert token.startswith("tok_")
    assert "1111" not in token.replace("1234", "")  # rest of the PAN isn't present


def test_mask_email(spark):
    df = spark.createDataFrame([("jane.doe@example.com",)], ["email"])
    result = df.select(masking.mask_email(F.col("email")).alias("masked")).collect()
    assert result[0]["masked"] == "j***@example.com"


def test_generalize_name(spark):
    df = spark.createDataFrame([("Jane Marie Doe",)], ["name"])
    result = df.select(masking.generalize_name(F.col("name")).alias("masked")).collect()
    assert result[0]["masked"] == "J. Doe"


def test_truncate_zip(spark):
    df = spark.createDataFrame([("98105-1234",)], ["zip_code"])
    result = df.select(masking.truncate_zip(F.col("zip_code")).alias("zip")).collect()
    assert result[0]["zip"] == "981**"


def test_mask_phone(spark):
    df = spark.createDataFrame([("(555) 123-4567",)], ["phone"])
    result = df.select(masking.mask_phone(F.col("phone")).alias("masked")).collect()
    assert result[0]["masked"] == "***-4567"


def test_split_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [
            ("c1", "a1", "Jane Doe"),
            ("c2", None, "John Smith"),  # missing account_id -> quarantine
            (None, "a3", "No ID"),  # missing customer_id -> quarantine
        ],
        ["customer_id", "account_id", "name"],
    )
    valid, quarantine = split_valid_and_quarantine(df, ["customer_id", "account_id"])

    assert valid.count() == 1
    assert valid.collect()[0]["customer_id"] == "c1"
    assert quarantine.count() == 2
    reasons = {row["customer_id"]: row["quarantine_reason"] for row in quarantine.collect()}
    assert reasons["c2"] == "account_id_null"


def test_check_table_quality_passes_within_bounds(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b"), (3, None)], ["id", "category"])
    result = check_table_quality(df, "test_table", min_rows=1, max_null_rate={"category": 0.5})
    assert result.passed
    assert result.row_count == 3


def test_check_table_quality_fails_on_null_rate(spark):
    df = spark.createDataFrame([(1, None), (2, None), (3, "c")], ["id", "category"])
    result = check_table_quality(df, "test_table", min_rows=1, max_null_rate={"category": 0.1})
    assert not result.passed
    assert "category" in result.failures[0]
    with pytest.raises(ValueError):
        result.raise_if_failed()


def test_check_table_quality_fails_below_min_rows(spark):
    df = spark.createDataFrame([(1, "a")], ["id", "category"])
    result = check_table_quality(df, "test_table", min_rows=10)
    assert not result.passed


def test_assert_df_equality_smoke(spark):
    # Sanity check that chispa itself is wired up correctly in this environment.
    left = spark.createDataFrame([(1, "a")], ["id", "val"])
    right = spark.createDataFrame([(1, "a")], ["id", "val"])
    assert_df_equality(left, right)
