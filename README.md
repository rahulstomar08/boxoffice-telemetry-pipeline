# Real-Time Box Office Telemetry & Occupancy Streaming Pipeline

[![Python 3.11](https://img.shields.io/badge/Python-3.11-blue.svg)](https://www.python.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft%207.5-black.svg)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/PySpark-3.5%20Structured%20Streaming-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1-00ADD8.svg)](https://delta.io/)
[![dbt Core](https://img.shields.io/badge/dbt%20Core-1.x-FF694B.svg)](https://www.getdbt.com/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.4-017CEE.svg)](https://airflow.apache.org/)
[![Grafana](https://img.shields.io/badge/Grafana-OSS-F46800.svg)](https://grafana.com/)

A containerized, fault-tolerant **Lambda/Kappa-hybrid streaming and batch lakehouse pipeline** that ingests, deduplicates, models, and visualizes cinema seat-booking telemetry across **Delhi NCR** and **Bengaluru** up to the **T-10 minute pre-showtime lock cutoff**.

In v1.0, `ingestion/simulator.py` generates stateful forward-only booking snapshots from a **4-theatre, 6-screen seed configuration** spanning multiplexes (`PVR Select Citywalk`, `PVR Orion Mall`) and single screens (`Delite Cinema`, `Urvashi Cinema`), while the architecture is sized to scale toward broader multi-cinema metro footprints (~4,200 daily shows in full design benchmarks).

---

## Architecture Overview

```text
[ Ingestion Layer ]              [ Streaming Layer ]                [ Lakehouse Layer ]           [ Warehouse & BI ]
+------------------+             +-----------------+                +-------------------+          +------------------+
| Python Async     |             | Apache Kafka    |                | PySpark Streaming |          | PostgreSQL 16    |
| Stateful Poller  | --(JSON)--> | KRaft Mode      | --(Microbatch)->| MinIO Object Store| --(dbt)->| Star Schema Mart |
| (Pydantic v2)    |             | Key: show_id    |                | (Bronze + Silver) |          +--------+---------+
+------------------+             +-----------------+                +---------+---------+                   |
                                                                              |                             v
                                                                    +---------v---------+          +------------------+
                                                                    | Apache Airflow    |          | Grafana Live     |
                                                                    | OPTIMIZE + VACUUM |          | 5-Panel Telemetry|
                                                                    | & dbt build DAG   |          | Dashboard        |
                                                                    +-------------------+          +------------------+
```

### Key Architectural Highlights
* **Boundary Schema Validation:** Pydantic v2 (`ingestion/models.py`) validates payload structure, seat state bitmasks, and pricing tiers before events hit Kafka.
* **Decoupled Partitioning Strategy:** Kafka (`raw.cinema.seat_snapshots`, 6 partitions) is partitioned by `show_id` to preserve chronological booking order (`T-24h` → `T-10m`), whereas MinIO Bronze storage is partitioned by coarse keys (`event_date`, `city_code`) to avoid directory fragmentation.
* **Dual-Sink Silver Processing:** PySpark Structured Streaming (`processing/silver_transform.py`) flattens nested seat categories, applies a **15-minute event-time watermark** on `snapshot_timestamp`, deduplicates via `SHA256(show_id || snapshot_window || category_name)`, appends to Delta Lake on MinIO, and executes idempotent `ON CONFLICT (dedup_hash) DO UPDATE` upserts into PostgreSQL.
* **Small File Mitigation:** Nightly Airflow DAG (`dag_nightly_lakehouse_compaction_and_dbt`) runs Delta Lake `OPTIMIZE` (bin-packing into 128 MB–256 MB blocks), `ZORDER BY (movie_id, theatre_id)`, and `VACUUM` (7-day retention) before triggering `dbt build`.
* **India Box Office Fiscal Modeling:** dbt marts compute theatre-level offline counter multipliers (`1.08x` multiplexes, `1.35x` single screens) and statutory Indian GST slabs (`18%` for tickets > ₹100, `12%` for tickets ≤ ₹100).

---

## v1.0 Seed Topology (`ingestion/seeds/theatres_seed.json`)

| Theatre | Chain Type | City / Sub-Zone | Screens & Formats | Offline Multiplier |
| :--- | :--- | :--- | :--- | :--- |
| **PVR Select Citywalk** | Multiplex (`PVR INOX`) | Delhi NCR (`South Delhi`) | `Audi 1 - IMAX` (`IMAX 2D`), `Audi 2 - Premiere` (`Regular 2D`) | `1.08x` |
| **Delite Cinema** | Single Screen (`Indie Single Screen`) | Delhi NCR (`Central Delhi`) | `Main Auditorium` (`Regular 2D`) | `1.35x` |
| **PVR Orion Mall** | Multiplex (`PVR INOX`) | Bengaluru (`Rajajinagar`) | `Audi 1 - IMAX` (`IMAX 2D`), `Audi 2 - 4DX` (`4DX`) | `1.08x` |
| **Urvashi Cinema** | Single Screen (`Indie Single Screen`) | Bengaluru (`Lalbagh Road`) | `Main Dolby 4K Hall` (`Regular 2D`) | `1.35x` |

---

## Tech Stack

| Pipeline Layer | Implementation | Cloud Equivalent |
| :--- | :--- | :--- |
| **Ingestion & Validation** | Python 3.11, Pydantic v2, `confluent-kafka` | AWS Lambda / ECS Fargate |
| **Message Broker** | Apache Kafka 7.5 (KRaft mode, dual listeners) | Amazon MSK / Confluent Cloud |
| **Stream & Batch Compute** | Apache Spark 3.5 (PySpark Structured Streaming) | AWS Glue / Databricks / EMR |
| **Medallion Lakehouse** | MinIO (S3-compatible) + Delta Lake 3.1 | Amazon S3 + Glue Data Catalog |
| **Analytical Warehouse** | PostgreSQL 16 + dbt Core (`dbt-postgres`) | Amazon Redshift / Snowflake |
| **Orchestration** | Apache Airflow 2.8.4 (`LocalExecutor`) | Amazon MWAA / Astronomer |
| **BI & Observability** | Grafana OSS (5-panel live telemetry dashboard) | Amazon Managed Grafana |

---

## Project Structure

```text
boxoffice-telemetry-pipeline/
├── airflow_dags/
│   └── dag_nightly_lakehouse_compaction_and_dbt.py   # Nightly Delta OPTIMIZE + dbt build DAG
├── boxoffice_warehouse/
│   ├── models/
│   │   ├── staging/stg_seat_snapshots.sql            # Cleaned streaming staging view
│   │   └── marts/                                    # Star schema dimensions, facts & tests
│   └── seeds/                                        # Cinema & release reference topology
├── docker/
│   └── docker-compose.yml                            # Kafka, MinIO, Spark, Postgres, Airflow, Grafana
├── ingestion/
│   ├── models.py                                     # Pydantic v2 data contracts
│   ├── simulator.py                                  # Stateful forward-only seat booking producer
│   └── seeds/theatres_seed.json                      # 4-theatre, 6-screen seed registry
└── processing/
    ├── bronze_ingest.py                              # Raw Kafka -> MinIO Parquet stream
    ├── silver_transform.py                           # Watermarked Silver Delta + Postgres upsert stream
    └── nightly_compaction.py                         # Delta Lake OPTIMIZE, ZORDER & VACUUM batch job
```

---

## Quick Start (Local Docker Deployment)

### 1. Start Core Infrastructure
```bash
cd docker
docker compose up -d
```

### 2. Initialize MinIO Bucket & PostgreSQL Staging Table
```bash
docker exec -it minio_lakehouse mkdir -p /data/boxoffice-lake

docker exec -i postgres_warehouse psql -U postgres -d boxoffice <<'EOF'
CREATE TABLE IF NOT EXISTS staging_seat_snapshots (
    dedup_hash VARCHAR(64) PRIMARY KEY,
    event_id VARCHAR(64),
    show_id VARCHAR(128),
    theatre_id VARCHAR(64),
    city_code VARCHAR(10),
    movie_id VARCHAR(64),
    snapshot_window VARCHAR(20),
    snapshot_timestamp TIMESTAMP,
    category_name VARCHAR(54),
    base_price DECIMAL(10, 2),
    booked_seats INT,
    tracked_gross_inr DECIMAL(12, 2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
EOF
```

### 3. Run Streaming Ingestion & Processing Jobs
```bash
# Terminal 1: Start synthetic seat-booking event producer
pip install confluent-kafka pydantic
python -m ingestion.simulator

# Terminal 2: Start Bronze raw Parquet stream
docker exec -d spark_processor /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark/work-dir/processing/bronze_ingest.py

# Terminal 3: Start Silver Delta Lake + PostgreSQL dual-sink stream
docker exec -d spark_processor /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.delta:delta-spark_2.12:3.1.0 \
  /opt/spark/work-dir/processing/silver_transform.py
```

### 4. Build Warehouse Models & Access Web UIs
* **Apache Airflow UI:** `http://localhost:8080` (`admin` / `admin`) — enable and trigger `dag_nightly_lakehouse_compaction_and_dbt`.
* **Grafana BI Dashboard:** `http://localhost:3000` (`admin` / `admin`) — view live net collections, sub-zone occupancy gauges, advance booking velocity curves, format ATP yields, and pipeline SLA freshness.
* **MinIO Console:** `http://localhost:9001` (`admin` / `password123`) — inspect `bronze/` and `silver/` Delta Lake partitions.

---

## Data Warehouse Star Schema (`boxoffice_warehouse`)

* **`dim_theatres`**: Multiplex/single-screen metadata, sub-zones, screen capacities, and offline counter multipliers.
* **`dim_movies`**: Title, language, format (`2D`, `3D`, `IMAX`, `4DX`), and censor rating.
* **`fct_show_occupancy_snapshots`**: Periodic snapshot grain (`show_id`, `snapshot_window`) tracking booked seats, occupancy percentage, and tracked gross INR across `T-24h` to `T-10m`.
* **`fct_daily_box_office`**: Accumulating daily box office mart computing Tracked Gross, Estimated Total Gross, and statutory India Net Collections.

---