"""Synthetic PII + transaction data generator for SecureFlow's bronze layer.

Generates fake `customers` and `transactions` records with Faker (no real
data anywhere) and writes them as newline-delimited JSON directly to the
MinIO `raw/` landing zone in batches, so the pipeline exercises real
partitioning/volume concerns instead of loading everything into memory.

A configurable fraction of records is deliberately malformed (missing
required fields, wrong types) so the bronze-to-silver Spark job has real
rows to route to `quarantine/`.

Usage:
    python generate.py --entity customers --rows 100000 --batch-size 10000
    python generate.py --entity transactions --rows 1000000 --batch-size 50000 \
        --malformed-rate 0.01

For the scale described in the project spec (5-20M customers,
50-200M transactions), run this in the background with a large --rows value;
batches are streamed to S3 as they're generated so memory stays bounded.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import random
import uuid
from datetime import datetime, timezone

import boto3
from faker import Faker

fake = Faker()

MERCHANT_CATEGORIES = [
    "grocery", "electronics", "travel", "restaurants", "utilities",
    "healthcare", "entertainment", "clothing", "automotive", "online_retail",
]


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SECUREFLOW_S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin_change_me"),
        region_name="us-east-1",
    )


def _maybe_malform(record: dict, malformed_rate: float, required_fields: list[str]) -> dict:
    """Randomly corrupt a record to exercise validation/quarantine logic."""
    if random.random() >= malformed_rate:
        return record
    corruption = random.choice(["drop_field", "wrong_type", "null_field"])
    field = random.choice(required_fields)
    if corruption == "drop_field":
        record.pop(field, None)
    elif corruption == "null_field":
        record[field] = None
    elif corruption == "wrong_type":
        record[field] = {"unexpected": "object"}
    return record


def generate_customer() -> dict:
    return {
        "customer_id": str(uuid.uuid4()),
        "account_id": str(uuid.uuid4()),
        "name": fake.name(),
        "email": fake.email(),
        "ssn": fake.ssn(),
        "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=90).isoformat(),
        "phone": fake.phone_number(),
        "street": fake.street_address(),
        "city": fake.city(),
        "state": fake.state_abbr(),
        "zip_code": fake.zipcode(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def generate_transaction(account_ids: list[str]) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": random.choice(account_ids) if account_ids else str(uuid.uuid4()),
        "amount": round(random.uniform(1.0, 5000.0), 2),
        "merchant": fake.company(),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "card_number": fake.credit_card_number(),
        "timestamp": fake.date_time_between(start_date="-30d", end_date="now", tzinfo=timezone.utc).isoformat(),
        "geo_lat": float(fake.latitude()),
        "geo_lon": float(fake.longitude()),
    }


def write_batch(s3, bucket: str, entity: str, batch: list[dict], batch_idx: int, ingestion_date: str) -> str:
    buf = io.StringIO()
    for record in batch:
        buf.write(json.dumps(record) + "\n")
    key = f"raw/{entity}/ingestion_date={ingestion_date}/batch_{batch_idx:06d}.jsonl"
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue().encode("utf-8"))
    return key


def load_recent_account_ids(s3, bucket: str, limit: int = 50_000) -> list[str]:
    """Sample account_ids out of the most recently generated customers batch,
    so transactions actually join against real customers instead of being
    unjoinable random UUIDs. Falls back to [] if no customers exist yet
    (e.g. first run, or standalone `--entity transactions` testing)."""
    paginator = s3.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix="raw/customers/"):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    if not keys:
        return []

    keys.sort(reverse=True)  # newest ingestion_date/batch first
    account_ids: list[str] = []
    for key in keys:
        if len(account_ids) >= limit:
            break
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        for line in body.splitlines():
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            account_id = record.get("account_id")
            if account_id:
                account_ids.append(account_id)
            if len(account_ids) >= limit:
                break
    return account_ids


def run(entity: str, rows: int, batch_size: int, malformed_rate: float, bucket: str) -> None:
    s3 = _s3_client()
    ingestion_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    required = {
        "customers": ["customer_id", "account_id", "name", "email", "ssn"],
        "transactions": ["transaction_id", "account_id", "amount", "card_number"],
    }[entity]

    account_ids: list[str] = []
    if entity == "transactions":
        account_ids = load_recent_account_ids(s3, bucket, limit=min(rows, 50_000))
        if not account_ids:
            print("[transactions] no existing customers found in raw/customers/; "
                  "using random account_ids (run generate.py --entity customers first for joinable data)")
            account_ids = [str(uuid.uuid4()) for _ in range(min(rows, 50_000))]

    written_batches = 0
    total_written = 0
    batch: list[dict] = []

    def flush(idx: int) -> None:
        nonlocal total_written
        if not batch:
            return
        key = write_batch(s3, bucket, entity, batch, idx, ingestion_date)
        total_written += len(batch)
        print(f"[{entity}] wrote {len(batch)} rows -> s3://{bucket}/{key} (total {total_written}/{rows})")

    for i in range(rows):
        record = generate_customer() if entity == "customers" else generate_transaction(account_ids)
        record = _maybe_malform(record, malformed_rate, required)
        batch.append(record)
        if len(batch) >= batch_size:
            flush(written_batches)
            written_batches += 1
            batch = []
    flush(written_batches)

    print(f"[{entity}] done: {total_written} rows across {written_batches + (1 if batch else 0)} batches")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entity", choices=["customers", "transactions"], required=True)
    parser.add_argument("--rows", type=int, default=10_000, help="Total rows to generate")
    parser.add_argument("--batch-size", type=int, default=5_000, help="Rows per S3 object")
    parser.add_argument("--malformed-rate", type=float, default=0.02, help="Fraction of rows to corrupt")
    parser.add_argument("--bucket", default=os.environ.get("SECUREFLOW_S3_BUCKET", "secureflow"))
    args = parser.parse_args()

    run(
        entity=args.entity,
        rows=args.rows,
        batch_size=args.batch_size,
        malformed_rate=args.malformed_rate,
        bucket=args.bucket,
    )


if __name__ == "__main__":
    main()
