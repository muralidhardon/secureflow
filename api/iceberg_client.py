"""Read path for `GET /data/gold/{table}`, via pyiceberg against the REST catalog.

Chosen over embedding a Spark session in the API process (heavy, slow to
start) or DuckDB's Iceberg extension (still marked experimental as of this
writing) -- pyiceberg is the official lightweight Python Iceberg client and
speaks the REST catalog protocol directly. Fine for gold tables, which are
aggregates and small; not a substitute for Spark on the raw/silver volumes.

Iceberg doesn't support server-side row offsets (it's not a row store), so
pagination here is: scan with a pushdown filter, materialize to a Python
list, then slice. Reasonable for gold-sized tables; would need a different
approach (e.g. pre-materialized pages, or a real OLAP query engine) at
much larger scale.
"""
from __future__ import annotations

from functools import lru_cache

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError

from api.config import aws_settings, settings

ALLOWED_GOLD_TABLES = {"daily_aggregates", "high_value_flags", "customer_activity_daily"}


@lru_cache(maxsize=1)
def get_catalog() -> Catalog:
    return load_catalog(
        "secureflow",
        **{
            "type": "rest",
            "uri": settings.iceberg_catalog_uri,
            "warehouse": settings.iceberg_warehouse,
            "s3.endpoint": settings.s3_endpoint,
            "s3.access-key-id": aws_settings.aws_access_key_id,
            "s3.secret-access-key": aws_settings.aws_secret_access_key,
            "s3.force-virtual-addressing": "false",
        },
    )


class TableNotFoundError(LookupError):
    pass


def query_gold_table(
    table_name: str,
    *,
    ingestion_date: str | None = None,
    merchant_category: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> tuple[list[dict], int]:
    if table_name not in ALLOWED_GOLD_TABLES:
        raise TableNotFoundError(f"'{table_name}' is not a published gold table")

    catalog = get_catalog()
    try:
        table = catalog.load_table(f"gold.{table_name}")
    except NoSuchTableError as exc:
        raise TableNotFoundError(
            f"gold.{table_name} doesn't exist yet -- run quality_and_publish_dag first"
        ) from exc

    row_filter = "TRUE"
    filters = []
    if ingestion_date:
        filters.append(f"ingestion_date = '{ingestion_date}'")
    if merchant_category and "merchant_category" in table.schema().column_names:
        filters.append(f"merchant_category = '{merchant_category}'")
    if filters:
        row_filter = " AND ".join(filters)

    arrow_table = table.scan(row_filter=row_filter).to_arrow()
    records = arrow_table.to_pylist()
    total = len(records)
    page = records[offset : offset + limit]
    return page, total
