"""Silver -> Gold: business-level aggregates for the API/analytics layer.

Reads `silver.transactions_masked`, produces:
  - `gold.daily_aggregates`: transaction volume/amount per day + merchant
    category (partitioned by (ingestion_date, merchant_category) for
    partition pruning on the common "last N days for category X" query).
  - `gold.high_value_flags`: count of flagged high-value transactions per
    day + merchant category.
  - `gold.customer_activity_daily`: per-customer daily transaction activity,
    joining transactions to customers on account_id -- the join large
    enough to demonstrate the AQE/salting skew story (see common/performance.py).

Runs a table-quality gate (common/quality_checks.py) before publishing and
raises (failing the DAG) if it doesn't pass, per Section 9.

Usage:
    spark-submit silver_to_gold.py
    spark-submit silver_to_gold.py --enable-salting   # force manual salting demo
    spark-submit silver_to_gold.py --disable-aqe      # for an AQE-off baseline benchmark
"""
from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import functions as F

sys.path.append(os.path.dirname(__file__))

from common.audit import write_audit_record  # noqa: E402
from common.performance import broadcast_hint, explode_salted_key, salt_skewed_key  # noqa: E402
from common.quality_checks import check_table_quality  # noqa: E402
from common.spark_session import build_spark_session  # noqa: E402

CATALOG = "secureflow"

# Small reference table -- a textbook broadcast-join candidate (Section 6.3).
MERCHANT_RISK_TIERS = [
    ("grocery", "low"), ("electronics", "medium"), ("travel", "medium"),
    ("restaurants", "low"), ("utilities", "low"), ("healthcare", "low"),
    ("entertainment", "medium"), ("clothing", "low"), ("automotive", "medium"),
    ("online_retail", "high"),
]


def write_or_replace_partition(spark, df, table: str, partition_cols: list[str]) -> None:
    full_name = f"{CATALOG}.{table}"
    namespace = table.split(".")[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{namespace}")
    if spark.catalog.tableExists(full_name):
        # Overwrite by partition: safe to re-run for the same day without
        # duplicating gold rows (Iceberg dynamic partition overwrite).
        df.writeTo(full_name).overwritePartitions()
    else:
        writer = df.writeTo(full_name).using("iceberg")
        for col in partition_cols:
            writer = writer.partitionedBy(F.col(col))
        writer.create()


def run(enable_salting: bool, disable_aqe: bool = False) -> None:
    extra_conf = {"spark.sql.adaptive.enabled": "false"} if disable_aqe else None
    spark = build_spark_session("silver_to_gold", extra_conf=extra_conf)

    transactions = spark.table(f"{CATALOG}.silver.transactions_masked")
    customers = spark.table(f"{CATALOG}.silver.customers_masked")
    risk_tiers = spark.createDataFrame(MERCHANT_RISK_TIERS, ["merchant_category", "risk_tier"])

    # --- gold.daily_aggregates: broadcast join against the small risk-tier
    # lookup instead of a shuffle-heavy sort-merge join (explain() below
    # confirms Spark picks BroadcastHashJoin once AQE sees the small side).
    enriched = transactions.join(broadcast_hint(risk_tiers), on="merchant_category", how="left")

    t0 = time.perf_counter()
    daily_aggregates = (
        enriched.groupBy("ingestion_date", "merchant_category", "risk_tier")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
        )
    )
    daily_aggregates.explain()  # printed to the Spark driver log for the benchmark writeup
    daily_aggregates_count = daily_aggregates.count()
    elapsed_aggregates = time.perf_counter() - t0
    print(f"[silver_to_gold] daily_aggregates: {daily_aggregates_count} rows in {elapsed_aggregates:.2f}s "
          f"(full stage metrics: Spark UI at spark-master:8090)")

    # --- gold.high_value_flags
    high_value_flags = (
        transactions.filter(F.col("is_high_value"))
        .groupBy("ingestion_date", "merchant_category")
        .agg(F.count("*").alias("high_value_count"))
    )

    # --- gold.customer_activity_daily: transactions restricted to accounts
    # that exist in customers (a referential-integrity filter, not a column
    # fetch -- every field this table needs is already in transactions), so
    # a left_semi join is both the correct shape and avoids the ambiguous
    # duplicate `account_id` column a regular inner join on a *different*
    # join key (`_salted_key`) would otherwise leave on both sides.
    # This is the join with real skew potential (a handful of accounts can
    # dominate transaction volume). AQE's skewJoin handling covers the
    # common case; --enable-salting demonstrates the manual fallback.
    if enable_salting:
        salted_txns = salt_skewed_key(transactions, "account_id", num_buckets=8)
        salted_customers = explode_salted_key(customers.select("account_id"), "account_id", num_buckets=8)
        activity_join = salted_txns.join(salted_customers, on="_salted_key", how="left_semi").drop("_salted_key")
    else:
        activity_join = transactions.join(customers, on="account_id", how="left_semi")

    customer_activity_daily = (
        activity_join.groupBy("ingestion_date", "account_id")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
        )
    )

    # --- quality gate before publish (Section 9) ---
    result = check_table_quality(
        daily_aggregates,
        "gold.daily_aggregates",
        min_rows=1,
        max_null_rate={"merchant_category": 0.0, "total_amount": 0.0},
    )
    if not result.passed:
        write_audit_record(
            job_name="silver_to_gold",
            tables=["gold.daily_aggregates"],
            action="quality_gate",
            status="failed",
            detail="; ".join(result.failures),
        )
        result.raise_if_failed()  # fails the task -> Airflow retries / dead-letters

    write_or_replace_partition(spark, daily_aggregates, "gold.daily_aggregates", ["ingestion_date", "merchant_category"])
    write_or_replace_partition(spark, high_value_flags, "gold.high_value_flags", ["ingestion_date"])
    write_or_replace_partition(spark, customer_activity_daily, "gold.customer_activity_daily", ["ingestion_date"])

    write_audit_record(
        job_name="silver_to_gold",
        tables=["gold.daily_aggregates", "gold.high_value_flags", "gold.customer_activity_daily"],
        action="write",
        row_counts={"daily_aggregates": daily_aggregates_count},
        status="success",
    )

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--enable-salting", action="store_true")
    parser.add_argument("--disable-aqe", action="store_true", help="For before/after benchmarking (Section 6.3 of the spec).")
    args = parser.parse_args()
    run(args.enable_salting, disable_aqe=args.disable_aqe)


if __name__ == "__main__":
    main()
