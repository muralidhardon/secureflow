"""Data-quality gates used at each medallion layer.

Two levels, matching Section 9 of the project spec:
  1. Row-level, in bronze -> silver: split records into "valid" and
     "quarantine" based on required-field null checks, instead of failing
     the whole batch on one bad record.
  2. Table-level, in silver -> gold (`quality_and_publish_dag`): assert row
     counts and null rates stay within expected bounds; raise loudly if not,
     so the DAG fails instead of silently publishing bad data.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def split_valid_and_quarantine(
    df: DataFrame, required_columns: list[str]
) -> tuple[DataFrame, DataFrame]:
    """Return (valid_rows, quarantined_rows_with_reason)."""
    null_checks: list[Column] = [F.col(c).isNull() for c in required_columns]
    is_invalid = null_checks[0]
    for check in null_checks[1:]:
        is_invalid = is_invalid | check

    reason_parts = [
        F.when(F.col(c).isNull(), F.lit(f"{c}_null")) for c in required_columns
    ]
    reason = F.array_join(F.array(*[F.coalesce(p, F.lit("")) for p in reason_parts]), ",")
    reason = F.regexp_replace(F.regexp_replace(reason, r"(,)+", ","), r"^,|,$", "")

    quarantine = df.filter(is_invalid).withColumn("quarantine_reason", reason)
    valid = df.filter(~is_invalid)
    return valid, quarantine


@dataclass
class QualityCheckResult:
    table: str
    passed: bool
    row_count: int
    failures: list[str] = field(default_factory=list)

    def raise_if_failed(self) -> None:
        if not self.passed:
            raise ValueError(
                f"Data quality check failed for '{self.table}' "
                f"(row_count={self.row_count}): {'; '.join(self.failures)}"
            )


def check_table_quality(
    df: DataFrame,
    table: str,
    *,
    min_rows: int = 1,
    max_null_rate: dict[str, float] | None = None,
) -> QualityCheckResult:
    """Assert row count and per-column null rates stay within bounds.

    `max_null_rate` maps column -> maximum tolerable fraction of nulls, e.g.
    {"account_id": 0.0, "amount": 0.01}.
    """
    row_count = df.count()
    failures: list[str] = []

    if row_count < min_rows:
        failures.append(f"row_count {row_count} below minimum {min_rows}")

    if row_count > 0 and max_null_rate:
        agg_exprs = [
            (F.sum(F.col(c).isNull().cast("int")) / F.lit(row_count)).alias(c)
            for c in max_null_rate
        ]
        null_rates = df.agg(*agg_exprs).collect()[0].asDict()
        for column, max_rate in max_null_rate.items():
            observed = null_rates.get(column) or 0.0
            if observed > max_rate:
                failures.append(
                    f"column '{column}' null rate {observed:.4f} exceeds max {max_rate:.4f}"
                )

    return QualityCheckResult(table=table, passed=not failures, row_count=row_count, failures=failures)
