"""PySpark ETL Reconciliation Pipeline: Stage -> Validated -> Core -> Data Mart.

Models a modern Big Data / Lakehouse equivalent of legacy enterprise ETL ops
(Informatica PowerCenter + Oracle ODS/EDW + Control-M batch reconciliation):
- Stage:      Read raw CSV with explicit schema.
- Validated:  Split clean rows vs. quarantine bad rows (null customer_id, amount <= 0).
- Core:       Deduplicate by invoice_id using Window ROW_NUMBER() keeping latest updated_at.
- Data Mart:  Aggregate monthly & regional revenue KPIs and write Parquet.
- Control:    Write reconciliation audit JSON comparing Stage == Core + Duplicates + Quarantined.
"""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_CSV = BASE_DIR / "data" / "raw" / "invoices_stage.csv"
OUT_DIR = BASE_DIR / "data" / "output"

INVOICE_SCHEMA = StructType(
    [
        StructField("invoice_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("invoice_date", StringType(), True),
        StructField("amount_inr", DoubleType(), True),
        StructField("region", StringType(), True),
        StructField("lifecycle_status", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)


def run_pipeline() -> dict:
    spark = (
        SparkSession.builder.appName("PySparkEDWReconciliation")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Stage Layer
        stage_df = spark.read.csv(str(RAW_CSV), header=True, schema=INVOICE_SCHEMA)
        stage_count = stage_df.count()

        # 2. Validated vs. Quarantine Split
        # Explicitly check isNotNull() so Spark three-valued NULL logic never drops rows!
        valid_cond = (
            F.col("invoice_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & (F.length(F.trim(F.col("customer_id"))) > 0)
            & F.col("amount_inr").isNotNull()
            & (F.col("amount_inr") > 0)
        )
        valid_df = stage_df.filter(valid_cond)
        quarantine_df = stage_df.filter(~valid_cond)
        quarantine_count = quarantine_df.count()

        # 3. Core Layer (deduplicate by latest updated_at)
        win = Window.partitionBy("invoice_id").orderBy(F.col("updated_at").desc())
        ranked_df = valid_df.withColumn("rn", F.row_number().over(win))
        core_df = ranked_df.filter(F.col("rn") == 1).drop("rn")
        dup_count = ranked_df.filter(F.col("rn") > 1).count()
        core_count = core_df.count()

        # 4. Data Mart Layer (monthly + regional KPIs)
        mart_df = (
            core_df.withColumn("invoice_month", F.substring("invoice_date", 1, 7))
            .groupBy("invoice_month", "region")
            .agg(
                F.count("invoice_id").alias("invoice_count"),
                F.round(F.sum("amount_inr"), 2).alias("total_amount_inr"),
                F.round(F.avg("amount_inr"), 2).alias("avg_amount_inr"),
            )
            .orderBy("invoice_month", "region")
        )

        # Write Parquet outputs
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        quarantine_df.write.mode("overwrite").parquet(str(OUT_DIR / "quarantine"))
        core_df.write.mode("overwrite").parquet(str(OUT_DIR / "core_invoices"))
        mart_df.write.mode("overwrite").parquet(str(OUT_DIR / "mart_regional_kpis"))

        # 5. Control Table Reconciliation Audit
        balanced = stage_count == (core_count + dup_count + quarantine_count)
        audit = {
            "stage_rows": stage_count,
            "core_rows": core_count,
            "duplicates_removed": dup_count,
            "quarantined_rows": quarantine_count,
            "reconciled_balance_check": balanced,
        }
        (OUT_DIR / "reconciliation_audit.json").write_text(
            json.dumps(audit, indent=2), encoding="utf-8"
        )
        print("Reconciliation Audit:", json.dumps(audit, indent=2))
        if not balanced:
            raise RuntimeError("Reconciliation mismatch detected!")
        return audit
    finally:
        spark.stop()


if __name__ == "__main__":
    run_pipeline()
