# Iceberg REST Catalog

Configuration lives in [`docker-compose.yml`](../../docker-compose.yml) (the
`iceberg-rest` and `postgres-iceberg` services) -- there's no separate
config file. It runs `tabulario/iceberg-rest` with a JDBC catalog backend
(`org.apache.iceberg.jdbc.JdbcCatalog`) pointed at `postgres-iceberg` for
table metadata, and `org.apache.iceberg.aws.s3.S3FileIO` pointed at MinIO
for table data.

Namespaces created by the pipeline: `silver` (customers_masked,
transactions_masked) and `gold` (daily_aggregates, high_value_flags,
customer_activity_daily). They're created on first write by
`spark_jobs/bronze_to_silver.py` / `spark_jobs/silver_to_gold.py`
(`CREATE NAMESPACE IF NOT EXISTS`) -- nothing to pre-provision here.

## Inspecting the catalog directly

```bash
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --conf spark.sql.catalog.secureflow=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.secureflow.type=rest \
  --conf spark.sql.catalog.secureflow.uri=http://iceberg-rest:8181 \
  -e "SHOW TABLES IN secureflow.gold;"
```

Or from Python, with `pyiceberg` (see `api/iceberg_client.py` for the exact
config keys the API uses to connect):

```bash
pyiceberg --uri http://localhost:8181 list gold
```

## Schema evolution / time travel demo

Both are native Iceberg features, no extra tooling needed:

```sql
-- schema evolution: add a column without rewriting the table
ALTER TABLE secureflow.silver.transactions_masked ADD COLUMN dispute_flag BOOLEAN;

-- time travel: query yesterday's snapshot
SELECT * FROM secureflow.gold.daily_aggregates VERSION AS OF <snapshot_id>;
-- list snapshots to find an id:
SELECT * FROM secureflow.gold.daily_aggregates.snapshots;
```
