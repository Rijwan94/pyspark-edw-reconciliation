# PySpark EDW Reconciliation Pipeline (`Stage → Validated → Core → Data Mart`)

A production-style **PySpark + Parquet + Docker** ETL pipeline that bridges **legacy enterprise ETL operations** (Informatica PowerCenter / Oracle ODS / Control-M) to **modern Lakehouse Data & ML Engineering**.

> **100% Synthetic Data:** Uses generated sample invoices with intentional duplicates, nulls, and negative amounts to demonstrate real data-quality isolation and batch reconciliation.

## Architecture Flow

```mermaid
flowchart LR
    A[generate_sample_data.py<br/>510 Synthetic Rows] --> B[Stage Layer<br/>invoices_stage.csv]
    B --> C{Validated Split<br/>Null / Negative Check}
    C -->|Bad Rows| Q[(Quarantine<br/>Parquet)]
    C -->|Clean Rows| D[Core Layer<br/>Window ROW_NUMBER Dedup]
    D --> E[(Core Invoices<br/>Parquet)]
    D --> F[(Data Mart KPIs<br/>Monthly x Region Parquet)]
    B -.-> R[reconciliation_audit.json<br/>Stage == Core + Dup + Quarantine]
    Q -.-> R
    D -.-> R
```

## Quick Start (Docker — Recommended on Windows)
Running PySpark inside Docker avoids Windows `winutils.exe` / `HADOOP_HOME` setup:
```bash
docker build -t pyspark-edw-demo .
docker run --rm pyspark-edw-demo
```

## Run Local Data Generator & Tests (No Java Needed)
```bash
python src/generate_sample_data.py
python -m pytest -v
```

## Interview Bridge
See [docs/LEGACY_TO_MODERN_MAPPING.md](docs/LEGACY_TO_MODERN_MAPPING.md) for a concise mapping table from **Informatica / Oracle / Control-M → PySpark / Parquet / Airflow**.
