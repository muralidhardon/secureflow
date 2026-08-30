# SecureFlow

A secure, multi-stage ETL pipeline for synthetic PII/financial data: **Apache
Spark** + **Apache Airflow** + **Apache Iceberg** on **MinIO**, with a
**FastAPI** service in front and security controls (masking, tokenization,
RBAC, audit logging) built in at every layer. All data is synthetic, generated
with `Faker` -- nothing real ever touches this pipeline.

See [`secureflow_project_spec.md`](secureflow_project_spec.md) for the full
design rationale; this README is the practical "how to run it" companion.

## Architecture

```mermaid
flowchart TB
    subgraph Gen["Data Generation"]
        FAKE[Faker-based synthetic generator]
    end
    subgraph Landing["MinIO (S3-compatible)"]
        RAW[(raw/ - bronze)]
    end
    subgraph Orchestration["Airflow 3 (LocalExecutor)"]
        DAG1[ingestion_dag]
        DAG2[transform_and_mask_dag]
        DAG3[quality_and_publish_dag]
    end
    subgraph Processing["Spark 4 standalone cluster"]
        BRONZE[Bronze: schema enforcement]
        SILVER[Silver: masking, tokenization, quarantine]
        GOLD[Gold: aggregation, quality gate]
    end
    subgraph Storage["Iceberg REST Catalog + Postgres"]
        ICE_S[(silver.*)]
        ICE_G[(gold.*)]
    end
    subgraph API["FastAPI"]
        AUTH[JWT + RBAC]
        ENDPOINTS[pipeline / data / metrics]
    end

    FAKE --> RAW
    DAG1 --> RAW
    RAW --> BRONZE --> SILVER --> GOLD
    DAG2 --> SILVER
    DAG3 --> GOLD
    SILVER --> ICE_S
    GOLD --> ICE_G
    ICE_G --> ENDPOINTS
    AUTH --> ENDPOINTS
    DAG1 -.trigger.-> DAG2 -.trigger.-> DAG3
```

## What's implemented

| Component | Where |
|---|---|
| Synthetic data generator (Faker, batched, malformed-row injection) | [`generator/generate.py`](generator/generate.py) |
| Bronze -> Silver: schema enforcement, quarantine, masking/tokenization | [`spark_jobs/bronze_to_silver.py`](spark_jobs/bronze_to_silver.py), [`spark_jobs/common/masking.py`](spark_jobs/common/masking.py) |
| Silver -> Gold: aggregation, broadcast join, skew-salting, quality gate | [`spark_jobs/silver_to_gold.py`](spark_jobs/silver_to_gold.py), [`spark_jobs/common/performance.py`](spark_jobs/common/performance.py) |
| 3 Airflow DAGs: retries, exponential backoff, Slack alerting, dead-letter | [`dags/`](dags/) |
| Secure REST API: JWT auth, RBAC, rate limiting, audit logging | [`api/`](api/) |
| Docker Compose stack: MinIO, Iceberg REST+Postgres, Spark cluster, Airflow, API | [`docker-compose.yml`](docker-compose.yml) |
| CI: lint, unit tests, full-stack smoke test | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |
| Unit tests (masking, quality gates, API auth/RBAC, DAG validation) | [`tests/`](tests/) |

All of the above has been **run end-to-end on a live `docker compose up`
stack**, not just unit-tested -- see "What I verified" below.

## Quick start

Requirements: Docker Desktop with **at least 8GB RAM allocated** (12-16GB
recommended -- this stack runs a 2 Postgres + MinIO + Iceberg REST catalog +
3-node Spark cluster + 4 Airflow components + API, about a dozen containers).

```bash
cp .env.example .env
# edit .env: at minimum change MASKING_SALT, API_JWT_SECRET,
# AIRFLOW__WEBSERVER__SECRET_KEY to random values (see the generation
# command in .env.example's comments)

make up
```

Then:
- Airflow UI: http://localhost:8080 (user/pass from `.env`, default `admin` / `admin_change_me`)
- MinIO console: http://localhost:9001
- Spark master UI: http://localhost:8090
- API docs (Swagger): http://localhost:8000/docs

Generate data and run the pipeline:

```bash
make generate-data          # triggers ingestion_dag, which chains into
                             # transform_and_mask_dag -> quality_and_publish_dag
```

Or drive it through the API:

```bash
# get a token
curl -X POST http://localhost:8000/auth/token \
  -d "username=admin&password=admin_change_me"

# trigger the pipeline
curl -X POST http://localhost:8000/pipeline/trigger \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"dag_id": "ingestion_dag", "conf": {"customer_rows": 5000, "transaction_rows": 20000}}'

# once it's finished, read a gold table
curl "http://localhost:8000/data/gold/daily_aggregates?limit=20" \
  -H "Authorization: Bearer <token>"
```

`make down` stops the stack; `make clean` also wipes all volumes (MinIO data,
Postgres data) for a clean-slate restart.

## Scale

Default row counts in `ingestion_dag` are small (20k customers / 100k
transactions) so the stack is fast to exercise on a laptop. To push toward
the spec's target scale (5-20M customers, 50-200M transactions), override via
DAG run conf:

```bash
curl -X POST http://localhost:8000/pipeline/trigger \
  -H "Authorization: Bearer <token>" -H "Content-Type: application/json" \
  -d '{"dag_id": "ingestion_dag", "conf": {"customer_rows": 5000000, "transaction_rows": 50000000}}'
```

This is where the real partitioning/shuffle/memory problems mentioned in the
spec actually show up -- expect to need more Spark worker memory
(`SPARK_WORKER_MEMORY` in `docker-compose.yml`) and more time.

## Testing

```bash
pip install -r requirements-dev.txt
make lint            # ruff
make test-spark      # masking + quality-check unit tests (pyspark local[2], no Docker)
make test-api        # auth/RBAC unit tests (clients mocked, no Docker)
make test            # everything, including DAG validation (needs apache-airflow installed)
```

`test_spark_jobs.py` and `test_api.py` need no running services at all --
they're pure unit tests against local Spark / a mocked FastAPI app.
`test_dags.py` needs `apache-airflow` + `apache-airflow-providers-apache-spark`
installed (in `requirements-dev.txt`) to import `DagBag`.

## Security controls (Section 6.5 of the spec)

- **Masking/tokenization** (`spark_jobs/common/masking.py`): SSN -> salted
  SHA-256 hash (irreversible, still usable as a join key); card number ->
  last-4-preserving token; email -> `j***@domain`; name -> `J. Doe`; zip ->
  first-3-digits (k-anonymity style, same treatment HIPAA Safe Harbor uses).
- **RBAC**: `viewer` (read gold tables, check pipeline status) vs. `admin`
  (also trigger pipeline runs). See `api/auth.py`.
- **Audit logging**: every API call and every Spark job run writes a
  structured JSON record (who/what/when/which table) to `audit/api/` or
  `audit/spark/` in MinIO. See `api/audit.py` and `spark_jobs/common/audit.py`.
- **Rate limiting**: `slowapi` on every endpoint (`/auth/token`: 10/min,
  `/pipeline/trigger`: 5/min, reads: 30/min).
- **Secrets**: nothing hardcoded; everything comes from `.env` (gitignored).
  `.env.example` documents every variable and flags which ones must change
  before any non-local use.
- **Encryption at rest**: optional MinIO SSE-S3, see
  [`infra/minio/README.md`](infra/minio/README.md).
- **Encryption in transit**: **not implemented** -- see Known limitations below.

## Known limitations / deviations from the spec

Being upfront about these matters more than pretending they don't exist:

- **TLS between services is not implemented.** Every hop (Airflow<->Spark,
  Spark<->MinIO, API<->Iceberg REST) runs over the Docker bridge network in
  plaintext. Self-signed certs on every internal hop would add real
  configuration surface without teaching much for a single-host local demo.
  A production deployment would terminate TLS at each service or run inside
  a mesh that does it for you. Documented here rather than silently skipped.
- **`GET /pipeline/status/{run_id}`** from the spec became
  **`GET /pipeline/status/{dag_id}/{run_id}`**: Airflow dag_run_ids are only
  unique within a DAG, so the dag_id has to be part of the lookup.
- **`GET /data/gold/{table}` pagination is scan-then-slice**, not a real
  server-side OFFSET: Iceberg is a columnar table format, not a row store,
  so there's no native row-offset pushdown. Fine for gold-sized aggregate
  tables; wouldn't scale to paginating a raw/silver-sized table this way.
- **passlib was dropped in favor of the `bcrypt` package directly.** The spec
  suggested passlib for password hashing, but passlib 1.7.4 (its latest
  release) doesn't recognize bcrypt>=4.1's API and throws at hash time, and
  the project has had no release fixing it. `bcrypt` on its own has no such
  issue and is one fewer dependency.
- **Prometheus/Grafana, Vault, Great Expectations, Kubernetes, Kafka** are
  stretch goals from spec Section 12 and are **not implemented**.
- **Two default local users** (`admin`/`admin_change_me`,
  `viewer`/`viewer_change_me`, both overridable via `.env`) back the API's
  RBAC. This is explicitly a demo-scale user store (Section 6.6 already flags
  it this way) -- a real deployment needs a real identity provider, not
  hardcoded users.

## What I verified

This isn't just written-and-hoped -- it was built with a live Docker daemon
available and actually run, end to end, with real bugs found and fixed
along the way rather than left for you to hit first. Specifically:

- `docker compose up` boots all 13 containers to healthy.
- `ingestion_dag` ran and generated real data into MinIO, with **100%
  referential integrity** verified between transactions and customers
  (transactions sample real `account_id`s written by the customers batch)
  and the malformed-row injection confirmed present in the output.
- `transform_and_mask_dag` ran both `bronze_to_silver` Spark jobs
  (customers + transactions) to completion: real masked/tokenized/hashed
  Parquet data landed in `silver.customers_masked` and
  `silver.transactions_masked`, partitioned by `ingestion_date`, with
  Iceberg metadata/manifest/snapshot files all present and correct.
- `quality_and_publish_dag` ran `silver_to_gold` to completion: all three
  gold tables (`daily_aggregates`, `high_value_flags`,
  `customer_activity_daily`) published with real aggregated data, including
  the broadcast-joined `risk_tier` column.
- The API's `/auth/token`, `/pipeline/trigger`, and `/data/gold/{table}`
  endpoints were exercised against the live stack -- including reading real
  gold-table rows back out through pyiceberg.
- `pytest tests/test_spark_jobs.py` (11/11) and `tests/test_api.py` (10/10)
  pass for real, plus `ruff check .` is clean across the repo.

**Bugs this surfaced that a code-review-only pass would have missed** (all
fixed in the current code): a Docker build-context path error; `pip install
--user` failing under Airflow's own venv; Airflow's `airflow-init` running as
root, which disables Python's user-site-packages resolution entirely (so a
bare `airflow` CLI call couldn't even import itself) -- fixed by delegating
to the base image's own `/entrypoint` bootstrap instead of calling `airflow
db migrate` directly; a missing `boto3` dependency in the API image; a
`pyiceberg[s3fs]` extra whose `aiobotocore` pin conflicted with an explicit
`boto3` pin (fixed by dropping the unused `s3fs` extra -- the API uses
pyiceberg's PyArrow-based S3 I/O, not fsspec); Airflow's `/auth/token`
returning HTTP 201 rather than 200; a required-but-nullable `logical_date`
field Airflow 3.3.1's trigger API needs present in the body even as `null`;
an ambiguous duplicate-column bug in the Spark skew-salting join (fixed with
a `left_semi` join instead of a redundant column fetch); Iceberg's AWS SDK
v2 client needing an explicit region and static credentials as *catalog
properties* (not just container env vars, which don't reach Spark
executors); an amd64-hardcoded `JAVA_HOME` that broke on Apple Silicon; a
Python 3.13-vs-3.10 minor-version mismatch between the Airflow-based driver
and the Spark-cluster-based executors (PySpark refuses to run mixed
versions) -- fixed by installing a matching Python 3.10 for the driver via
`uv`, at the *same absolute path* on both the Airflow and Spark images so
Spark's `PYSPARK_PYTHON` propagation to executors resolves correctly on
both sides; and a `/root` directory permissions issue that blocked the
non-root `airflow` user from executing that installed interpreter at all.

None of that is a sign the design was wrong going in -- it's what "first
boot of a 13-container distributed stack" actually looks like, and it's
exactly the debugging most from-scratch infra projects need regardless of
who or what wrote the first draft. It's already done here.

**What's still genuinely untested:** true multi-million-row scale (only
small/medium row counts were run here -- see Scale below), the Slack
alerting path end-to-end (no webhook configured in this environment, so
only the "log instead of send" fallback was exercised), and the CI
`compose-smoke` GitHub Actions job (written but not run on an actual GitHub
runner).

## Build plan status (spec Section 8)

| Phase | Scope | Status |
|---|---|---|
| 1 | Docker Compose skeleton | **Booted end-to-end**, all 13 containers healthy |
| 2 | Data generator | Written, unit-tested, and run live (100% referential integrity verified) |
| 3 | Airflow + ingestion_dag | Run live end-to-end against Airflow 3.3.1 |
| 4 | Bronze -> Silver Spark job | Run live end-to-end; real masked Iceberg tables produced |
| 5 | Silver -> Gold aggregation | Run live end-to-end; all 3 gold tables published with real data |
| 6 | Performance pass | AQE enabled by default; salting utility + `--enable-salting` flag included; **no benchmark numbers recorded yet -- only small/medium row counts have been run so far, see Scale below and Section 11 of the spec on not fabricating them** |
| 7 | FastAPI service | Run live end-to-end, including reading real gold-table data back through pyiceberg |
| 8 | Security hardening | Masking, RBAC, audit logging, rate limiting implemented and exercised live; TLS explicitly not (see Known limitations) |
| 9 | CI/CD | GitHub Actions workflow written (lint+test job, compose-smoke job); **not yet run on an actual GitHub runner** |
| 10 | Stretch goals | Not started |

## Repository structure

```
secureflow/
├── docker-compose.yml       full local stack
├── docker/{airflow,spark}/  Dockerfiles extending the base images with Iceberg/Hadoop-AWS jars
├── Makefile                 make up / down / test / generate-data
├── .github/workflows/ci.yml lint + unit tests + compose smoke test
├── generator/generate.py    synthetic data generator
├── dags/                    ingestion_dag, transform_and_mask_dag, quality_and_publish_dag
├── spark_jobs/               bronze_to_silver.py, silver_to_gold.py, common/{masking,quality_checks,performance,audit}.py
├── api/                     FastAPI app: auth, routers, iceberg/airflow clients
├── tests/                   pytest: Spark unit tests, API tests, DAG validation
└── infra/{minio,iceberg-catalog}/  service-specific notes and helper scripts
```

## Resume bullets

Per spec Section 11: leave numbers as placeholders until you've actually run
the pipeline at scale and measured them. Nothing here is fabricated.
