"""Performance helpers referenced from silver_to_gold.py (Section 6.3).

AQE (`spark.sql.adaptive.*`, enabled in `spark_session.build_spark_session`)
already auto-detects and splits skewed partitions in sort-merge joins for
most cases -- that's the default line of defense and needs no code changes.

`salt_skewed_key` is the manual fallback for the case AQE doesn't fully
cover: a join key with a few extremely hot values (e.g. one account_id
responsible for a disproportionate share of transactions) where even a
post-AQE partition is still too large for one task. The technique: append a
random integer suffix to the hot side's key to fan a single hot partition
out across N tasks, and explode the small side's key into all N salted
variants so every row still finds its match.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def salt_skewed_key(df: DataFrame, key_col: str, num_buckets: int = 8, salted_col: str = "_salted_key") -> DataFrame:
    """Large/hot side of a skewed join: fan the key out across N buckets."""
    return df.withColumn(salted_col, F.concat(F.col(key_col), F.lit("_"), (F.rand() * num_buckets).cast("int")))


def explode_salted_key(df: DataFrame, key_col: str, num_buckets: int = 8, salted_col: str = "_salted_key") -> DataFrame:
    """Small side of a skewed join: replicate each row across all N salt values
    so it still matches whichever bucket the hot side's row landed in."""
    buckets = F.array([F.lit(i) for i in range(num_buckets)])
    return df.withColumn("_bucket", F.explode(buckets)).withColumn(
        salted_col, F.concat(F.col(key_col), F.lit("_"), F.col("_bucket"))
    ).drop("_bucket")


def broadcast_hint(df: DataFrame) -> DataFrame:
    """Explicit broadcast hint for a small dimension table in a join."""
    return F.broadcast(df)
