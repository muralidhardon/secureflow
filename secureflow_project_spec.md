# SecureFlow: Secure ETL Pipeline for Sensitive Data at Scale

**Target signal:** Apache Spark, Apache Airflow, Apache Iceberg/Delta Lake, secure REST API development, DevOps/CI-CD, ETL architecture for sensitive datasets, pipeline reliability and alerting.

**Built for:** Tesla Internship, Software Engineer, Information Security (Spring 2027), and reusable for similar data engineering/platform security roles.

---

## 1. Purpose and Target Signal

This project is designed to directly close the five keyword gaps identified against the Tesla JD: Apache Spark, Apache Airflow, Apache Iceberg or Delta Lake, ETL pipelines, and a security-flavored domain story. Every component below maps to a specific bullet in the "What You'll Do" and "What You'll Bring" sections of that posting. Section 10 has the explicit mapping table.

The framing is deliberate: instead of a generic Spark tutorial pipeline (taxi trips, retail sales), this is an ETL system for **synthetic sensitive data** (PII and financial transactions), because that is the actual domain of an Information Security team. Using synthetic data means no legal or compliance risk, but the pipeline still has to solve real problems: masking, tokenization, access control, encryption, auditability, and failure recovery at volume.

---

## 2. Scenario and Dataset

Simulate a fintech-style data platform (a natural narrative tie-in to your Visa internship) that ingests raw customer and transaction records containing PII, and produces cleaned, masked, aggregated datasets for downstream analytics consumers, while enforcing security controls at every stage.

**Dataset:** Synthetically generated with Python's `Faker` library, not scraped or real. Generate at scale:

- `customers`: name, email, SSN (fake), address, date of birth, phone, account_id (target 5 to 20 million rows)
- `transactions`: transaction_id, account_id, amount, merchant, timestamp, card_number (fake), geo location (target 50 to 200 million rows, generated in batches to simulate streaming-like ingestion)

Generating at this scale is itself part of the Spark performance story: you will hit real partitioning, shuffle, and memory problems that a toy dataset never surfaces, which is what "hands-on mastery" actually requires.

---

## 3. Architecture Overview

```mermaid
flowchart TB
    subgraph Gen["Data Generation"]
        FAKE[Faker-based synthetic generator]
    end

    subgraph Landing["Landing Zone - MinIO S3-compatible storage"]
        RAW[(raw/ - bronze)]
    end

    subgraph Orchestration["Apache Airflow 3"]
        DAG1[ingestion_dag]
        DAG2[transform_and_mask_dag]
        DAG3[quality_and_publish_dag]
    end

    subgraph Processing["Apache Spark 4 - PySpark jobs"]
        BRONZE[Bronze: raw ingest, schema enforcement]
        SILVER[Silver: PII masking, tokenization, validation]
        GOLD[Gold: aggregation, analytics tables]
    end

    subgraph Storage["Apache Iceberg tables on MinIO"]
        ICE_S[(silver.transactions_masked)]
        ICE_G[(gold.daily_aggregates)]
        CATALOG[[REST Catalog + Postgres]]
    end

    subgraph API["Secure REST API - FastAPI"]
        AUTH[JWT auth + RBAC]
        ENDPOINTS[/pipeline status, data query, metrics/]
    end

    subgraph Security["Security Controls"]
        VAULT[Secrets manager]
        AUDIT[Audit log store]
        TLS[TLS everywhere]
    end

    subgraph DevOps["DevOps / CI-CD"]
        DOCKER[Docker Compose / K8s]
        CI[GitHub Actions: lint, test, build, deploy]
        MON[Alerting: Airflow SLA + Slack/email]
    end

    FAKE --> RAW
    DAG1 --> RAW
    RAW --> BRONZE --> SILVER --> GOLD
    DAG2 --> SILVER
    DAG3 --> GOLD
    SILVER --> ICE_S
    GOLD --> ICE_G
    ICE_S --> CATALOG
    ICE_G --> CATALOG
    ICE_G --> ENDPOINTS
    AUTH --> ENDPOINTS
    AUDIT -.logs.- ENDPOINTS
    AUDIT -.logs.- Processing
    MON -.watches.- Orchestration
    CI --> DOCKER
```

---

## 4. Tech Stack

| Layer | Technology | Why |
|---|---|---|
| Orchestration | Apache Airflow 3.x | DAG scheduling, retries, SLAs, alerting |
| Processing | Apache Spark 4.x (PySpark) | Distributed ETL, transformation, aggregation |
| Table format | Apache Iceberg 1.11.x (Spark runtime for 3.5/4.0) | ACID tables, schema evolution, time travel, partition evolution |
| Object storage | MinIO | S3-compatible, runs locally in Docker, no cloud cost |
| Catalog | Iceberg REST Catalog backed by Postgres | Table metadata management |
| API | FastAPI + Pydantic + python-jose (JWT) | Matches JD's explicit "Flask, FastAPI" callout, async, typed |
| Secrets | `.env` + Docker secrets for local; note path to HashiCorp Vault as stretch goal | Avoids hardcoded credentials |
| CI/CD | GitHub Actions | Lint, unit test, build images, spin up compose stack, run integration tests |
| Containerization | Docker Compose (single-node "cluster": 1 Spark master + 2 workers) | Local, free, still demonstrates distributed execution |
| Monitoring/Alerting | Airflow built-in SLA misses + on_failure_callback to Slack webhook or email | Matches "failure recovery mechanisms and alerting" |
| Testing | pytest, chispa (Spark DataFrame assertions), Airflow DAG validation tests, httpx for API tests | Correctness and CI gating |

Use Delta Lake instead of Iceberg only if you want the alternative signal; the JD lists both with a slash, so either satisfies the keyword. This spec defaults to Iceberg because the REST catalog pattern is currently the more common interview topic and pairs cleanly with Spark 4.

---

## 5. Data Flow: Medallion Architecture

1. **Bronze (raw)**: Faker output lands as Parquet/JSON in MinIO `raw/` prefix, partitioned by ingestion date. No transformation, immutable, append-only. This is your audit trail of what was received.
2. **Silver (cleaned + masked)**: Spark job reads bronze, enforces schema, deduplicates, validates (nulls, malformed rows go to a `quarantine/` path instead of failing the job), and applies security transformations:
   - SSN and card numbers: irreversible hashing (SHA-256 with salt) for join keys, or format-preserving tokenization if you want to demonstrate reversible tokenization with a lookup vault
   - Email/name/address: masked or generalized (e.g., zip code truncated to first 3 digits)
   - Writes to Iceberg table `silver.customers_masked`, `silver.transactions_masked`
3. **Gold (aggregated/analytics-ready)**: Spark job aggregates silver tables into business-level views (daily transaction volume per merchant category, flagged high-value transaction counts, etc.), written to `gold.*` Iceberg tables. This is what the API layer serves.

---

## 6. Component Details

### 6.1 Data Generation and Ingestion
- A standalone Python script (`generator/generate.py`) using `Faker`, run in batches, writing directly to MinIO via `boto3`.
- Simulate arrival patterns: some batches include malformed records (missing fields, wrong types) on purpose, to exercise your validation and quarantine logic.

### 6.2 Orchestration (Airflow)
- Three DAGs: `ingestion_dag` (triggers generator, or watches for new files), `transform_and_mask_dag` (submits Spark jobs for bronze to silver), `quality_and_publish_dag` (data quality checks, then silver to gold).
- Use `SparkSubmitOperator` or `SparkKubernetesOperator` (if you add the Kubernetes stretch goal) to submit jobs to the Spark cluster.
- Configure retries with exponential backoff, SLA misses, and `on_failure_callback` that posts to a Slack webhook (or sends email via SMTP) with the failed task, run ID, and log link. This directly satisfies "robust failure recovery mechanisms and alerting."
- Add a dead-letter pattern: a task that catches persistent failures after max retries and moves the batch to a `failed/` path with an alert, rather than silently dropping data.

### 6.3 Processing (Spark)
- Write jobs as PySpark scripts, not notebooks, so they can be CI-tested and submitted via Airflow.
- Demonstrate actual performance optimization work, not just correctness, since the JD explicitly calls out "low latency and high throughput":
  - Partition tables by date and a high-cardinality column (e.g., merchant_category) to enable partition pruning
  - Use `explain()` to check for shuffle-heavy joins, and fix with broadcast joins where one side is small
  - Enable and tune Adaptive Query Execution (AQE)
  - Benchmark before/after (record wall-clock time and shuffle read/write bytes) so you have concrete numbers for your resume bullet, this is exactly where a stat like "cut job runtime by 35%" comes from
  - Handle skew explicitly (salting a skewed join key) and document it

### 6.4 Storage (Iceberg)
- Deploy the Iceberg REST Catalog (official Docker image) backed by Postgres for metadata.
- Demonstrate schema evolution (add a column to `transactions` mid-project, without rewriting the whole table) and time travel (query yesterday's snapshot of `gold.daily_aggregates` to show the audit capability, relevant for a security team that needs to answer "what did this table look like before an incident").

### 6.5 Security Layer
- Encryption in transit: TLS between services where feasible in local Docker (self-signed certs, document the limitation).
- Encryption at rest: enable MinIO server-side encryption.
- Secrets: never hardcode; use `.env` files excluded via `.gitignore`, loaded through Docker secrets or environment injection. Note in the README where a real deployment would swap this for Vault or AWS Secrets Manager.
- RBAC on the API: two roles minimum, `viewer` (read gold tables) and `admin` (trigger pipeline runs, view raw audit logs).
- Audit logging: every API call and every Spark job run writes a structured log line (who, what, when, which table) to a dedicated audit log table or file, queryable later. This is the single most "Information Security" specific artifact in the project, worth calling out explicitly in interviews.

### 6.6 Secure REST API (FastAPI)
- Endpoints: `POST /pipeline/trigger`, `GET /pipeline/status/{run_id}`, `GET /data/gold/{table}` (paginated, filtered query against Iceberg via a Spark or DuckDB read), `GET /metrics` (job run history, latency stats).
- JWT-based auth (`python-jose`), password hashing with `passlib`/bcrypt for a small local user store.
- Input validation via Pydantic models to prevent injection-style abuse of query parameters.
- Rate limiting (e.g., `slowapi`) on public endpoints, since this is meant to look like a production-minded, security-conscious API, not a toy CRUD app.

### 6.7 DevOps and CI/CD
- `docker-compose.yml` spinning up: Spark master + 2 workers, Airflow (webserver, scheduler, triggerer, Postgres metadata DB), MinIO, Iceberg REST catalog + its Postgres, FastAPI app.
- GitHub Actions workflow: on every push, run `flake8`/`ruff` lint, `pytest` unit tests, build all Docker images, then spin up the full compose stack in the CI runner and run a smoke test (trigger a small end-to-end DAG run against a tiny synthetic sample) before tearing down.
- `Makefile` with `make up`, `make down`, `make test`, `make generate-data` so the whole thing is one-command reproducible for anyone reviewing your GitHub repo, including a recruiter or interviewer.

### 6.8 Monitoring and Alerting
- Airflow's own UI covers DAG-level monitoring out of the box.
- Stretch: Prometheus + Grafana dashboard scraping Spark and Airflow metrics exporters, for a "production observability" story.

---

## 7. Suggested Repository Structure

```
secureflow/
├── docker-compose.yml
├── Makefile
├── .github/workflows/ci.yml
├── generator/
│   └── generate.py
├── dags/
│   ├── ingestion_dag.py
│   ├── transform_and_mask_dag.py
│   └── quality_and_publish_dag.py
├── spark_jobs/
│   ├── bronze_to_silver.py
│   ├── silver_to_gold.py
│   └── common/
│       ├── masking.py
│       └── quality_checks.py
├── api/
│   ├── main.py
│   ├── auth.py
│   ├── models.py
│   └── routers/
├── tests/
│   ├── test_spark_jobs.py
│   ├── test_api.py
│   └── test_dags.py
├── infra/
│   ├── iceberg-catalog/
│   └── minio/
└── README.md
```

---

## 8. Build Plan and Milestones

| Phase | Scope | Rough time |
|---|---|---|
| 1 | Docker Compose skeleton: Spark cluster, MinIO, Postgres all up and talking to each other, no pipeline logic yet | 3 to 5 days |
| 2 | Data generator producing bronze data at scale into MinIO | 2 to 3 days |
| 3 | Airflow deployed, `ingestion_dag` running and orchestrating the generator | 2 to 3 days |
| 4 | Spark bronze to silver job: schema enforcement, masking, quarantine logic, Iceberg tables created | 5 to 7 days |
| 5 | Spark silver to gold aggregation job, wired into `quality_and_publish_dag` | 3 to 4 days |
| 6 | Performance pass: partitioning, AQE, broadcast joins, skew handling, before/after benchmarks documented | 3 to 5 days |
| 7 | FastAPI service with auth, RBAC, endpoints reading gold tables | 4 to 6 days |
| 8 | Security hardening: encryption, secrets handling, audit logging | 2 to 4 days |
| 9 | CI/CD: GitHub Actions, tests, Makefile, README, architecture diagram | 3 to 4 days |
| 10 | Stretch goals if time allows (see Section 12) | open |

Total: roughly 4 to 6 weeks at a part-time student pace.

---

## 9. Testing Strategy

- **Spark jobs**: unit test transformation functions (masking, hashing, aggregation logic) with `pytest` and `chispa` for DataFrame equality assertions, using small in-memory fixtures, not the full dataset.
- **DAGs**: use Airflow's `DagBag` to assert all DAGs import without errors and have no cycles; test individual task callables in isolation where possible.
- **API**: `pytest` + `httpx.AsyncClient` for endpoint tests, including an explicit test that an unauthenticated request to a protected route is rejected.
- **Data quality**: assert row counts and null rates at each medallion layer stay within expected bounds; fail the DAG loudly if not.

---

## 10. JD Requirement to Project Component Mapping

| JD requirement | Project component |
|---|---|
| Apache Airflow, Apache Spark for large-volume processing | Sections 6.2, 6.3 |
| Building and optimizing ETL pipelines for large-scale, sensitive datasets | Sections 2, 5, 6.3 |
| Efficient data ingestion, transformation, storage | Section 5 (medallion architecture) |
| Robust failure recovery and alerting | Section 6.2 (retries, SLA, Slack/email callback, dead-letter path) |
| Optimize Spark jobs for low latency and high throughput | Section 6.3 (AQE, broadcast joins, skew handling, benchmarks) |
| Secure and scalable REST APIs (Python or Java) | Section 6.6 (FastAPI, JWT, RBAC, rate limiting) |
| DevOps-driven environment, CI/CD for ETL and API deployments | Section 6.7 |
| Hands-on mastery of Apache Spark, Airflow, Apache Iceberg/Delta Lake | Sections 6.3, 6.2, 6.4 |
| Proven expertise architecting data pipelines | Full architecture, Section 3 |

---

## 11. Draft Resume Bullets (fill in real numbers once built, do not estimate)

- Architected a secure, multi-stage ETL pipeline processing [X million] synthetic records using **Apache Spark** and **Apache Airflow**, with masking and tokenization of PII fields before storage in **Apache Iceberg** tables.
- Reduced Spark job runtime by [X%] through partition tuning, adaptive query execution, and broadcast join optimization, benchmarked against an unoptimized baseline.
- Built failure recovery and alerting into pipeline orchestration, including automatic retries, SLA monitoring, and Slack-based failure notification, reducing silent data loss risk.
- Designed and secured a **FastAPI** REST service with JWT authentication and role-based access control to expose pipeline status and processed data to downstream consumers.
- Implemented full CI/CD via **GitHub Actions**, including automated linting, unit tests, and end-to-end smoke tests against a containerized **Docker Compose** stack.

Leave numbers as placeholders until you actually measure them. Do not put fabricated metrics on your resume.

---

## 12. Stretch Goals (only after core pipeline works end to end)

- Swap Docker Compose for a local Kubernetes deployment (kind/minikube), reusing your existing K8s experience from the Visa internship and adding that signal to this project too.
- Add Prometheus + Grafana for Spark/Airflow metrics dashboards.
- Add a HashiCorp Vault container for real secrets management instead of `.env` files.
- Add Great Expectations for formal data quality contracts instead of hand-rolled assertions.
- Add a second ingestion path simulating streaming (Kafka to Spark Structured Streaming) if you want to push further past what the JD asks for.
