"""Bronze -> Silver: schema enforcement, validation/quarantine, PII masking.

Reads newline-delimited JSON from `raw/<entity>/`, enforces an explicit
schema (malformed/mistyped rows fail schema inference and are treated as
invalid), splits rows into valid vs. quarantine, applies the masking
transforms from `common/masking.py`, deduplicates on the primary key, and
writes the result to an Iceberg table under the `silver` namespace.

Usage:
    spark-submit bronze_to_silver.py --entity customers
    spark-submit bronze_to_silver.py --entity transactions
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

sys.path.append(os.path.dirname(__file__))

from common import masking  # noqa: E402
from common.audit import write_audit_record  # noqa: E402
from common.quality_checks import split_valid_and_quarantine  # noqa: E402
from common.spark_session import build_spark_session, raw_path  # noqa: E402

CATALOG = "secureflow"
BUCKET = os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow")
SALT = os.environ.get("SECUREFLOW_MASKING_SALT", "dev_salt_change_me")

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), nullable=False),
        StructField("account_id", StringType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("ssn", StringType(), nullable=False),
        StructField("date_of_birth", StringType(), nullable=True),
        StructField("phone", StringType(), nullable=True),
        StructField("street", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("state", StringType(), nullable=True),
        StructField("zip_code", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
    ]
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), nullable=False),
        StructField("account_id", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("merchant", StringType(), nullable=True),
        StructField("merchant_category", StringType(), nullable=True),
        StructField("card_number", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=True),
        StructField("geo_lat", DoubleType(), nullable=True),
        StructField("geo_lon", DoubleType(), nullable=True),
    ]
)

REQUIRED_COLUMNS = {
    "customers": ["customer_id", "account_id", "name", "email", "ssn"],
    "transactions": ["transaction_id", "account_id", "amount", "card_number"],
}
PRIMARY_KEY = {"customers": "customer_id", "transactions": "transaction_id"}


def mask_customers(df: DataFrame) -> DataFrame:
    return df.select(
        "customer_id",
        "account_id",
        masking.generalize_name(F.col("name")).alias("name_masked"),
        masking.mask_email(F.col("email")).alias("email_masked"),
        masking.hash_with_salt(F.col("ssn"), SALT).alias("ssn_hash"),
        F.col("date_of_birth"),
        masking.mask_phone(F.col("phone")).alias("phone_masked"),
        F.col("city"),
        F.col("state"),
        masking.truncate_zip(F.col("zip_code")).alias("zip_prefix"),
        F.to_date("created_at").alias("ingestion_date"),
    )


def mask_transactions(df: DataFrame) -> DataFrame:
    return df.select(
        "transaction_id",
        "account_id",
        "amount",
        "merchant",
        "merchant_category",
        masking.tokenize_card_number(F.col("card_number"), SALT).alias("card_token"),
        F.to_timestamp("timestamp").alias("txn_timestamp"),
        F.to_date("timestamp").alias("ingestion_date"),
        "geo_lat",
        "geo_lon",
        (F.col("amount") > 3000).alias("is_high_value"),
    )


def write_or_append_iceberg(spark: SparkSession, df: DataFrame, table: str, partition_col: str) -> None:
    full_name = f"{CATALOG}.{table}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{table.split('.')[0]}")
    if spark.catalog.tableExists(full_name):
        df.writeTo(full_name).append()
    else:
        df.writeTo(full_name).using("iceberg").partitionedBy(F.col(partition_col)).create()


def run(entity: str) -> None:
    spark = build_spark_session(f"bronze_to_silver_{entity}")
    schema = CUSTOMERS_SCHEMA if entity == "customers" else TRANSACTIONS_SCHEMA
    required = REQUIRED_COLUMNS[entity]
    primary_key = PRIMARY_KEY[entity]

    raw = spark.read.schema(schema).json(raw_path(BUCKET, entity))

    valid, quarantine = split_valid_and_quarantine(raw, required)
    deduped = valid.dropDuplicates([primary_key])

    masked = mask_customers(deduped) if entity == "customers" else mask_transactions(deduped)

    silver_table = f"silver.{entity}_masked"
    write_or_append_iceberg(spark, masked, silver_table, "ingestion_date")

    quarantine_count = quarantine.count()
    if quarantine_count > 0:
        (
            quarantine.write.mode("append")
            .json(f"s3a://{BUCKET}/quarantine/{entity}/")
        )

    silver_count = masked.count()
    write_audit_record(
        job_name=f"bronze_to_silver_{entity}",
        tables=[silver_table],
        action="write",
        row_counts={"silver": silver_count, "quarantine": quarantine_count},
        status="success",
    )
    print(f"[bronze_to_silver:{entity}] wrote {silver_count} rows to {silver_table}, "
          f"quarantined {quarantine_count} rows")

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entity", choices=["customers", "transactions"], required=True)
    args = parser.parse_args()
    run(args.entity)


if __name__ == "__main__":
    main()
