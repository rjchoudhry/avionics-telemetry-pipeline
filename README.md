# Avionics Telemetry Data Pipeline

An end-to-end **Medallion Architecture** data engineering project simulating multi-rate aircraft avionics telemetry—from fault-injected streaming ingestion through PySpark validation/quarantine to local analytics (**Airflow + DuckDB + dbt**), cloud warehousing (**GCS + BigQuery**), and containerized orchestration (**Metaflow + Kubernetes**).

## Architecture Overview

```mermaid
flowchart TD
    DGP["Synthetic Telemetry Generator (dgp.py + schema.py)"]
    RP["Redpanda / Kafka Stream (produce_raw.py)"]
    BR["Bronze Layer: Raw JSONL (consume_bronze.py)"]
    SP["PySpark Silver & Quarantine Parquet (transform_silver.py)"]

    DGP --> RP --> BR --> SP

    subgraph P1 ["1. Local Orchestration (Airflow)"]
        AF["Airflow DAG (avionics_telemetry_dag.py)"]
        AF_STEPS["Daily Schedule: transform_silver -> dbt run -> dbt test"]
        AF --> AF_STEPS
    end

    subgraph P2 ["2. Local Analytics (DuckDB + dbt)"]
        DBT_STG["Staging Views (stg_telemetry_silver, stg_telemetry_quarantine)"]
        DBT_MART["Gold Marts & Tests (mart_flight_channel_summary, mart_quarantine_audit)"]
        DBT_STG --> DBT_MART
    end

    subgraph P3 ["3. Cloud Lakehouse (GCS + BigQuery)"]
        ORCH["Orchestrator with Retries (orchestrate_pipeline.py)"]
        GCS["GCS Upload + 14-Day Lifecycle (gcs_methods/bq_helper.py)"]
        BQ["BigQuery Clustered Tables & Gold SQL (sql/build_gold.sql)"]
        ORCH --> GCS --> BQ
    end

    SP --> AF
    SP --> DBT_STG
    SP --> ORCH
```

## Key Engineering Highlights

- **Realistic Data Generation & Fault Injection (`dgp.py`, `schema.py`)**: Simulates multi-frequency avionics channels (`airspeed_kts` @ 10 Hz, `baro_altitude_ft` @ 5 Hz, `bus_voltage_v` @ 1 Hz) with injected duplicates, out-of-order timestamps, stuck values, malformed types, and out-of-bounds spikes validated against Pydantic contracts.
- **Immutable Bronze Landing (`produce_raw.py`, `consume_bronze.py`, `docker-compose.yaml`)**: Streams events through a local Redpanda (Kafka-compatible) broker and lands append-only, date-partitioned JSONL envelopes preserving topic, partition, offset, and UTC ingest metadata.
- **Idempotent Silver & Auditable Quarantine (`transform_silver.py`)**: PySpark job deduplicates events with window functions (`flight_id`, `seq_num`, `channel`), enforces sensor bounds and required fields, and separates clean telemetry from quarantined records with explicit `quarantine_reason` codes.
- **Three Serving & Orchestration Paths**:
  1. **Local Airflow (`airflow/dags/avionics_telemetry_dag.py`)**: Daily DAG chaining Silver PySpark transformations with `dbt run` and `dbt test`.
  2. **DuckDB + dbt (`dbt_avionics/`)**: Zero-infrastructure analytical warehouse transforming Silver/Quarantine Parquet into Gold marts with automated `not_null` schema assertions.
  3. **GCS + BigQuery (`orchestrate_pipeline.py`, `gcs_methods/`, `sql/build_gold.sql`)**: Retrying Python orchestrator that uploads partitioned Parquet to GCS (with a 14-day lifecycle deletion rule), loads clustered BigQuery tables, and materializes Gold SQL marts.
- **Containerized Metaflow Workflow (`step2_metaflow_k8s/`)**: Portable Dockerized Metaflow DAG demonstrating `@kubernetes` and `@retry` step decorators.

## Repository Structure

```text
.
├── dgp.py                          # Synthetic avionics telemetry generator with fault injection
├── schema.py                       # Pydantic telemetry schema and sensor channel bounds
├── docker-compose.yaml             # Local Redpanda (Kafka-compatible) streaming broker
├── produce_raw.py                  # Publishes generated telemetry to Redpanda
├── consume_bronze.py               # Consumes Kafka events to append-only Bronze JSONL
├── transform_silver.py             # PySpark Bronze -> Silver & Quarantine Parquet (+ optional BQ sync)
├── orchestrate_pipeline.py         # End-to-end runner for Silver sync + BigQuery Gold SQL with retries
├── gcs_methods/
│   ├── bq_helper.py                # GCS Parquet upload & BigQuery load helper
│   └── lifecycle.json              # GCS 14-day bucket object retention policy
├── sql/
│   └── build_gold.sql              # BigQuery Gold marts (channel summary & quarantine audit)
├── dbt_avionics/
│   ├── dbt_project.yml             # dbt project configuration
│   ├── profiles.yml                # Local DuckDB connection profile
│   └── models/
│       ├── schema.yml              # Model docs and data-quality tests
│       ├── staging/                # stg_telemetry_silver.sql, stg_telemetry_quarantine.sql
│       └── marts/                  # mart_flight_channel_summary.sql, mart_quarantine_audit.sql
├── airflow/
│   └── dags/
│       └── avionics_telemetry_dag.py  # Local Airflow DAG (Spark -> dbt run -> dbt test)
├── step2_metaflow_k8s/
│   ├── telemetry_flow.py           # Metaflow DAG with @kubernetes and @retry decorators
│   ├── Dockerfile                  # Container image for Metaflow execution
│   └── requirements.txt            # Container Python dependencies
├── run_mvp.py                      # Lightweight standalone local MVP runner
├── ingest.py                       # MVP validation, dedup, and Parquet writer
└── model_and_test.py               # MVP DuckDB analytical summaries and assertions
```

## Quick Start

### 1. Stream Raw Telemetry to Bronze
```bash
docker compose up -d
python produce_raw.py
python consume_bronze.py
```

### 2. Transform Bronze to Silver & Quarantine (PySpark)
```bash
python transform_silver.py --ingest-date 2026-12-14
```

### 3. Run Local Warehouse & Data Quality Tests (DuckDB + dbt)
```bash
cd dbt_avionics
dbt run --profiles-dir .
dbt test --profiles-dir .
```

### 4. Sync to GCS & Build BigQuery Gold Marts (Optional Cloud Path)
Configure your GCP environment variables (no project IDs or credentials are committed to this repo):
```bash
export GCP_PROJECT_ID="your-gcp-project"
export GCS_BUCKET="your-gcs-bucket"
export BQ_LOCATION="us-west1"

python orchestrate_pipeline.py --ingest-date 2026-12-14
```

### 5. Local Airflow Orchestration
Point `AIRFLOW_HOME` to `./airflow` and trigger the `avionics_telemetry_pipeline` DAG to run `transform_silver -> dbt run -> dbt test` automatically.

---

*Note: Generated pipeline data (`data/`), local databases (`*.db`, `*.duckdb`), Airflow runtime configs, virtual environments, and credentials are intentionally excluded via `.gitignore`.*
