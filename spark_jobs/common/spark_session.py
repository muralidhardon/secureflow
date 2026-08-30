"""Shared SparkSession factory wired for the Iceberg REST catalog on MinIO.

Every job (bronze_to_silver, silver_to_gold, and tests-via-fixture) builds
its session through here so the catalog/S3 configuration lives in one place.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

CATALOG_NAME = "secureflow"


def build_spark_session(app_name: str, *, extra_conf: dict[str, str] | None = None) -> SparkSession:
    catalog_uri = os.environ.get("SECUREFLOW_ICEBERG_CATALOG_URI", "http://iceberg-rest:8181")
    warehouse = os.environ.get("SECUREFLOW_ICEBERG_WAREHOUSE", "s3://secureflow/warehouse")
    s3_endpoint = os.environ.get("SECUREFLOW_S3_ENDPOINT", "http://minio:9000")

    builder = (
        SparkSession.builder.appName(app_name)
        # Hadoop's S3A connector, used for plain `s3a://` reads/writes of the
        # raw/quarantine/failed JSON landing zones (not Iceberg tables).
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin_change_me"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "rest")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", catalog_uri)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", warehouse)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.endpoint", s3_endpoint)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.path-style-access", "true")
        # MinIO has no real AWS region, but the AWS SDK v2 client Iceberg's
        # S3FileIO uses (iceberg-aws-bundle) refuses to build without one --
        # it has no MinIO-aware default the way Hadoop's S3A connector does.
        # Without this, executors fail with SdkClientException: "Unable to
        # load region from any of the providers in the chain".
        .config(f"spark.sql.catalog.{CATALOG_NAME}.client.region", "us-east-1")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.region", "us-east-1")
        # Same story for credentials: the container's AWS_ACCESS_KEY_ID/
        # AWS_SECRET_ACCESS_KEY env vars are visible to the driver but not to
        # executor JVMs, and Iceberg's AWS SDK v2 client doesn't fall back to
        # Hadoop's fs.s3a.* creds -- it needs its own StaticCredentialsProvider,
        # which these two properties enable.
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.access-key-id", os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.secret-access-key", os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin_change_me"))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", CATALOG_NAME)
        # Adaptive Query Execution: coalesces shuffle partitions and switches
        # sort-merge joins to broadcast joins at runtime when a side turns
        # out to be small -- see Section 6.3 (performance) in the spec.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # Pin session timezone so timestamp parsing/display doesn't drift
        # with whatever timezone the container happens to run in.
        .config("spark.sql.session.timeZone", "UTC")
    )

    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    return builder.getOrCreate()


def raw_path(bucket: str, entity: str) -> str:
    return f"s3a://{bucket}/raw/{entity}/"


def quarantine_path(bucket: str, entity: str) -> str:
    return f"s3a://{bucket}/quarantine/{entity}/"


def failed_path(bucket: str, entity: str) -> str:
    return f"s3a://{bucket}/failed/{entity}/"
