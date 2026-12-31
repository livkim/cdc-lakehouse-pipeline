# CDC-to-Lakehouse Migration Pipeline

[![CI](https://github.com/livkim/cdc-lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/livkim/cdc-lakehouse-pipeline/actions/workflows/ci.yml)

Production-style, multi-tenant **Change Data Capture (CDC) → Lakehouse → Dimensional Mart** pipeline built with **PostgreSQL (logical replication), Debezium, Kafka (Redpanda), PySpark, Apache Iceberg, LocalStack (S3), dbt, Apache Airflow, and GitHub Actions**.

Designed around a synthetic multi-tenant healthcare encounters & billing workload to demonstrate **idempotent CDC ingestion, PII/PHI tokenization, out-of-order deduplication, SCD Type 2 history, automated data-quality gates, and reconciliation**.

## Architecture

```mermaid
flowchart LR
    PG["PostgreSQL OLTP\n(wal_level=logical)"] -->|"WAL Stream"| DBZ["Debezium Connect\n(Postgres CDC)"]
    DBZ -->|"CDC Topics"| KAFKA["Redpanda / Kafka\n+ Schema Registry"]
    KAFKA -->|"Micro-batch / Stream"| SPARK["PySpark Job\n(Dedup + PII Masking)"]
    SPARK -->|"ACID MERGE INTO"| ICE["Apache Iceberg\n(LocalStack S3 Bronze/Silver)"]
    ICE -->|"Gold Marts + SCD2"| DBT["dbt\n(DuckDB / Snowflake)"]
    AF["Apache Airflow"] -.->|"Orchestrates & Validates"| SPARK
    AF -.->|"dbt build + DQ Gates"| DBT
```

## Tech Stack

| Layer | Technology | What It Demonstrates |
|---|---|---|
| **Source OLTP** | PostgreSQL 16 (`wal_level=logical`) | Multi-tenant relational schema (`patients`, `encounters`, `claims`) with WAL replication |
| **CDC & Streaming** | Debezium + Redpanda (Kafka API) | Log-based CDC, event envelopes (`c`/`u`/`d`), Schema Registry, zero-polling extraction |
| **Lakehouse Compute** | PySpark + Apache Iceberg (on LocalStack S3) | Schema evolution, ACID `MERGE INTO` upserts, tombstone deletes, PII/PHI tokenization |
| **Analytics & Modeling** | dbt Core (DuckDB local / Snowflake-ready) | Staging models, SCD Type 2 snapshots, star-schema marts, automated `schema.yml` tests |
| **Orchestration** | Apache Airflow | DAG scheduling, CDC lag/health checks, Spark compaction, `dbt build`, parity reconciliation |
| **Quality & CI/CD** | `pytest` + GitHub Actions | Unit/integration tests for CDC dedup & PII masking, DAG validation, linting |

## Repository Layout

```text
cdc-lakehouse-pipeline/
├── airflow/dags/            # Airflow orchestration DAG
├── dbt/                     # dbt project (staging, SCD2 snapshots, marts, DQ tests)
├── debezium/                # Debezium Postgres connector configuration
├── docker/postgres/         # OLTP schema init & seed SQL
├── spark/                   # PySpark CDC-to-Iceberg MERGE job
├── src/cdc_lakehouse/       # Core Python library (CDC parsing, PII masking, dedup, generator)
├── tests/                   # Unit & end-to-end local pipeline tests (zero-Docker)
├── docker-compose.yml       # Full local containerized stack
└── .github/workflows/ci.yml # GitHub Actions CI pipeline
```

## Quickstart

### Option A: Zero-Docker Local Mode (Python Only)
Run the core CDC event generator, Debezium envelope parser, out-of-order deduplicator, PII/PHI masker, and reconciliation test suite immediately with just Python 3.10+:

```powershell
# Run the built-in test suite (works with unittest or pytest)
python -m unittest discover -s tests -v
```

Generate a sample synthetic CDC stream locally:

```powershell
python -m cdc_lakehouse.generator --mode jsonl --events 50 --out data/sample_cdc.jsonl
```

### Option B: Full Containerized Stack (Docker Desktop / WSL2)
```powershell
# 1. Start Postgres, Redpanda (Kafka + Console), Debezium Connect, LocalStack (S3), and Airflow
docker compose up -d

# 2. Register the Debezium PostgreSQL CDC connector
curl -X POST http://localhost:8083/connectors `
  -H "Content-Type: application/json" `
  -d "@debezium/register-connector.json"

# 3. Generate live synthetic OLTP inserts/updates/deletes into Postgres
python -m cdc_lakehouse.generator --mode postgres --events 100

# 4. Run PySpark CDC-to-Iceberg merge into LocalStack S3
docker exec cdc-spark /opt/spark/bin/spark-submit `
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4 `
  /opt/spark-jobs/cdc_to_iceberg.py

# 5. Build Gold marts and run dbt data quality tests
docker exec cdc-dbt dbt build --profiles-dir .

# 6. Inspect UIs:
#    - Redpanda Console (live Kafka CDC topics): http://localhost:8080
#    - Apache Airflow (DAG graph & runs):        http://localhost:8081
#    - LocalStack S3 health:                     http://localhost:4566/_localstack/health
```

## Verified End-to-End Output

```text
# Apache Iceberg Silver Table on S3 (partitioned by tenant_id)
warehouse/silver/claims/data/tenant_id=clinic_central/...parquet
warehouse/silver/claims/data/tenant_id=clinic_east/...parquet
warehouse/silver/claims/data/tenant_id=clinic_west/...parquet
warehouse/silver/claims/metadata/v2.metadata.json

# dbt build (DuckDB reading directly from S3 via httpfs)
Done. PASS=12 WARN=0 ERROR=0 SKIP=0 TOTAL=12

# OLTP vs. Gold Mart Reconciliation
PostgreSQL active claims: 23 claims | 342,500 cents
dbt Gold mart claims:     23 claims | 342,500 cents (exact match)
```

## Key Engineering Design Decisions

1. **Idempotent CDC Deduplication:** Out-of-order or replayed Kafka messages are resolved deterministically by `(tenant_id, entity_id)` keeping the highest `(lsn, ts_ms)` event, with tombstones/deletes (`op = 'd'`) preserved as soft-deletes in the Silver Iceberg layer.
2. **Privacy-by-Design (PHI/PII Isolation):** Direct identifiers (`full_name`, `email`, `health_card_number`) are deterministically tokenized using keyed HMAC-SHA256 before landing in Silver Iceberg tables so joins remain intact without exposing raw PII downstream.
3. **End-to-End Reconciliation:** Every batch compares source OLTP active row counts and financial totals against Silver/Gold mart outputs, failing the Airflow quality gate if drift exceeds tolerance.
