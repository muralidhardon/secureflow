# MinIO

Configuration lives in [`docker-compose.yml`](../../docker-compose.yml) (the
`minio` and `minio-init` services) plus [`.env`](../../.env.example) --
there's no separate MinIO config file to edit.

`minio-init` creates the bucket layout on first `make up`:

```
secureflow/
├── raw/<entity>/ingestion_date=YYYY-MM-DD/       bronze landing zone
├── quarantine/<entity>/                          rows that failed validation
├── failed/<entity>/ingestion_date=YYYY-MM-DD/    dead-lettered batches
├── warehouse/                                    Iceberg table data + metadata
└── audit/{spark,api}/                            structured audit log records
```

## Encryption at rest (optional)

MinIO's single-key SSE-S3 auto-encryption needs a KMS key. It's left
disabled by default so a misconfigured key can't block the whole stack from
starting -- to turn it on:

```bash
./generate-sse-key.sh   # prints a MINIO_KMS_SECRET_KEY value
```

Add the printed value to `.env`, then uncomment `MINIO_KMS_SECRET_KEY` in the
`minio` service's `environment` block in `docker-compose.yml` and `make up`
again. Every object written after that point is encrypted at rest;
previously-written objects are not retroactively encrypted.

## TLS

The `minio`/`iceberg-rest`/`spark-*`/`airflow-*` services talk to each other
over the Docker bridge network without TLS -- this is the same limitation
noted in the top-level README (self-signed certs across every internal hop
add real setup cost without adding much for a local single-host demo). A
production deployment would put a real CA-signed cert in front of each
service, or run inside a mesh that terminates TLS for you.
