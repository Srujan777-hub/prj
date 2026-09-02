# Real-Time E-Commerce Data Platform

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.5-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS_S3-Medallion_Lakehouse-569A31?style=for-the-badge&logo=amazonaws&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data_Warehouse-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Core-FF694B?style=for-the-badge&logo=dbt&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.7-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker&logoColor=white)

An end-to-end, production-grade **Real-Time & Batch E-Commerce Data Platform** designed to emulate **5+ years of Data Engineering operational experience**.

---

## 🏗️ Architecture Lineage

![Architecture Diagram](docs/architecture_diagram.svg)

---

## 🌟 Key Engineering Features

- **Medallion Lakehouse Architecture (Bronze → Silver → Gold)**: Raw data ingestion, standardized cleaned data with Parquet columnar compression, and business KPI aggregations.
- **Idempotency & Event Deduplication**: Zero duplicate counting on event replays using unique `event_id` tracking.
- **Watermarking & Late-Arriving Events**: 30-minute event-time watermark in PySpark Structured Streaming for state-store memory protection.
- **Partition Pruning**: Date-partitioned S3 storage (`year=YYYY/month=MM/day=DD`) eliminating costly full table scans.
- **Dead Letter Queue (DLQ / Quarantine) & Automated Remediation**: Corrupt records (null customer IDs, negative payment amounts) are isolated to `rejected/` paths, then automatically recovered via deterministic remediation rules (sign inversion correction, guest reconciliation mapping) back into Silver marts.
- **Real-Time Fraud & Anomaly Detection Engine**: High-velocity bursts, 3-sigma statistical price outliers, and payment failure retry bursts are scored (0-100) and tagged with operational actions (`BLOCK_TRANSACTION`, `MANUAL_FRAUD_REVIEW`, `CHALLENGE_2FA_AUTH`).
- **Data Quality Circuit Breaker & Observability Gate**: Schema contracts, non-null assertions, uniqueness verification, and volume freshness checks gate promotion into analytical marts.
- **Dimensional Star Schema & Risk Marts**: Kimball-style `FACT_ORDERS`, `DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_PAYMENT`, `FACT_FRAUD_ALERTS`, `DIM_RISK_PROFILE` data warehouse modeling.
- **dbt Transformations & Data Quality Tests**: Staging, intermediate, and dimensional marts with schema assertions (`unique`, `not_null`, foreign keys).
- **Airflow Orchestration**: Fully automated DAG managing extraction, transformations, fraud detection, DLQ remediation, warehouse syncing, quality tests, and SLA breach callbacks.
- **Executive Analytics Dashboard**: Modern interactive dark-mode dashboard visualizing revenue velocity, AOV, state heatmaps, top products, live fraud alerts feed, and DLQ remediation telemetry.

---

## 📁 Repository Directory Layout

```
ecommerce-data-platform/
├── README.md                          # Production Repository Guide
├── requirements.txt                   # Dependency Specification
├── verify_platform.py                 # End-to-End Platform Verification Test Suite
├── data_generator/
│   └── generate_dataset.py            # Synthetic Multi-Entity Generator with Edge Cases
├── spark/
│   ├── bronze_to_silver.py            # Cleans Raw Data, Deduplicates, Partitioning, DLQ Quarantine
│   ├── silver_to_gold.py              # Aggregates Daily Sales, Customer LTV, Product KPIs
│   ├── streaming_orders.py            # Structured Streaming Consumer with 30m Watermark
│   ├── checkpoint_manager.py          # High-Water Mark State Control Manager
│   ├── anomaly_fraud_detector.py      # Real-Time Fraud & Anomaly Detection Engine
│   ├── dlq_reprocessor.py             # Automated DLQ Remediation & Capital Recovery
│   └── data_quality_gates.py          # Data Quality Circuit Breaker & Observability Gate
├── kafka/
│   ├── order_producer.py              # Order Stream Event Producer
│   └── payment_producer.py            # Payment Stream Event Producer
├── sql/
│   ├── 01_ddl_snowflake_schemas.sql   # Snowflake Database & Schema Setup
│   ├── 02_star_schema_marts.sql       # Star Schema DDL
│   ├── 03_analytics_queries.sql       # Analytical SQL Queries
│   └── 04_fraud_and_anomaly_analytics.sql # Fraud & DLQ Recovery Analytics Queries
├── dbt/
│   ├── dbt_project.yml                # dbt Configuration
│   ├── profiles.yml                   # DuckDB & Snowflake Profiles
│   └── models/
│       ├── staging/                   # stg_orders, stg_customers, stg_products, stg_payments
│       ├── intermediate/              # int_orders_enriched
│       └── marts/                     # fact_orders, dim_customer, dim_product, fact_fraud_alerts, dim_risk_profile
├── airflow/
│   └── dags/
│       └── ecommerce_dag.py           # Production Airflow Orchestration DAG
├── docker/
│   └── docker-compose.yml             # Kafka, Zookeeper, MinIO, Postgres, Airflow Containers
├── dashboard/
│   └── index.html                     # Executive BI Dashboard with Security Intelligence
└── docs/
    ├── architecture_diagram.svg       # Architecture Lineage Diagram
    ├── data_model.md                  # Star Schema ERD & Data Dictionary
    └── pipeline_design.md             # Senior DE Interview Prep & Deep-Dive Guide
```

---

## 🚀 Quickstart & Execution

### 1. Generate Synthetic Datasets
```bash
python data_generator/generate_dataset.py
```

### 2. Execute Medallion Pipeline (Bronze → Silver → Gold)
```bash
python spark/bronze_to_silver.py
python spark/silver_to_gold.py
```

### 3. Run Real-Time Stream Consumer (Watermarking & Deduplication)
```bash
python spark/streaming_orders.py
python spark/checkpoint_manager.py
```

### 4. Execute Fraud Detection, DLQ Remediation & Data Quality Gates
```bash
python spark/anomaly_fraud_detector.py
python spark/dlq_reprocessor.py
python spark/data_quality_gates.py
```

### 5. Run Full End-to-End Verification Test Suite
```bash
python verify_platform.py
```

### 6. Run dbt Transformations & Data Quality Tests
```bash
cd dbt
dbt run --profiles-dir .
dbt test --profiles-dir .
```

### 7. Launch Executive BI Dashboard
Open `dashboard/index.html` in any web browser to view live KPIs, revenue charts, fraud alert feeds, and DLQ auto-remediation telemetry.

---

## 🎙️ Senior Data Engineer Interview Talk Track

> *"I designed an end-to-end e-commerce data platform capable of handling both batch and streaming workloads. Kafka captures order and payment events, while Spark Structured Streaming processes events using a 30-minute watermark for late-arriving records and `event_id` deduplication for idempotency.*
> 
> *The storage layout follows an S3 Medallion architecture (Bronze/Silver/Gold) with date partitioning (`year/month/day`) in Parquet format to enable predicate pushdown. Malformed records are isolated to a Dead Letter Queue quarantine area to guarantee 99.99% pipeline reliability.*
> 
> *Curated datasets are loaded into Snowflake/DuckDB where dbt builds dimensional models (FACT_ORDERS, DIM_CUSTOMER, DIM_PRODUCT), and Apache Airflow orchestrates the workflow while executing automated data quality validations before serving executive BI dashboards."*
