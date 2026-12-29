# Legacy Enterprise ETL → Modern Big Data Mapping (Interview Guide)

A quick cheat-sheet bridging **3 years of production ETL operations** (PepsiCo STAR2 via TCS) to modern **PySpark / Lakehouse / Cloud** engineering.

| Legacy Stack (What I Ran in Prod) | Modern Equivalent (This Repo / Cloud) | Interview Talking Point |
| :--- | :--- | :--- |
| **Informatica PowerCenter 10.2** | **PySpark** (`src/pipeline.py`) | Same ETL logic (extract, validate, dedup, aggregate) — scaled horizontally across Spark executors |
| **Oracle 11g ODS / EDW Tables** | **Parquet / Delta Lake** (`data/output/`) | Columnar storage with predicate pushdown and compression for fast analytics |
| **Control-M 22×7 Batch Scheduling** | **Apache Airflow / Databricks Jobs** | DAG-based orchestration with retries, SLAs, and failure alerts |
| **Control Tables (`ECG_HDR_CNTRL`, `EDW_INTGRTN_POINT`)** | **Reconciliation Audit JSON / Delta Audit Table** | Guarantees `Stage == Core + Duplicates + Quarantined` before downstream KPI publishing |
| **ServiceNow P1–P4 Incident Handling** | **Quarantine Layer + Automated DQ Alerts** | Bad rows are isolated (`quarantine/`) instead of crashing the nightly batch or polluting reports |
| **`ROW_NUMBER() OVER (PARTITION BY ...)` in SQL** | **PySpark `Window.partitionBy().orderBy()`** | Exact same deduplication logic, just expressed in Spark DataFrame API |

## Top 3 Interview Questions
1. **How do you prevent silent data loss in an ETL pipeline?**
   Always enforce a balance check (`Stage == Core + Duplicates + Quarantined`) and write an audit control record per batch run before exposing the Data Mart.
2. **Why quarantine bad records instead of dropping them?**
   Dropping loses auditability. Quarantining isolates bad records for root-cause analysis while keeping the valid pipeline flowing within SLA.
3. **Why Parquet over CSV for Core and Data Mart layers?**
   Parquet is columnar, compressed, preserves schemas/types, and skips irrelevant columns during analytical reads.
