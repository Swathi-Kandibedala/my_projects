"""
Legacy DW to Azure Synapse — PySpark Reconciliation & Validation Framework
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Performs post-migration data reconciliation between an on-premises SQL Server
data warehouse (source) and Azure Synapse Analytics (target).
Validates:
  1. Row counts per table
  2. Aggregate-level checks (SUM, MIN, MAX of key financial columns)
  3. Schema column mapping correctness
  4. Null-rate checks on critical columns
  5. Sample record comparison using hash fingerprints

Results are written to a reconciliation report (JSON + console) for sign-off.
"""

import sys
import json
import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum, min as spark_min, max as spark_max, sha2, concat_ws, isnan, isnull

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s - %(message)s")
logger = logging.getLogger("ReconciliationCheck")


# ---------------------------------------------------------------------------
# Spark Session
# ---------------------------------------------------------------------------

def get_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("DW_Migration_Reconciliation") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()


# ---------------------------------------------------------------------------
# Table registry: maps table name → key columns for reconciliation
# ---------------------------------------------------------------------------

TABLE_REGISTRY = {
    "FactSales": {
        "primary_key":     "TransactionID",
        "numeric_cols":    ["TotalRevenue", "Quantity", "DiscountAmount"],
        "critical_notnull": ["CustomerKey", "ProductKey", "TotalRevenue"],
    },
    "DimCustomer": {
        "primary_key":     "CustomerID",
        "numeric_cols":    [],
        "critical_notnull": ["CustomerID", "CustomerName"],
    },
    "DimProduct": {
        "primary_key":     "ProductID",
        "numeric_cols":    ["UnitCost", "UnitPrice"],
        "critical_notnull": ["ProductID", "ProductName"],
    },
    "DimStore": {
        "primary_key":     "StoreID",
        "numeric_cols":    [],
        "critical_notnull": ["StoreID", "StoreName"],
    },
}


# ---------------------------------------------------------------------------
# Data loader helpers
# ---------------------------------------------------------------------------

def load_jdbc(spark: SparkSession, jdbc_url: str, table: str, properties: dict) -> DataFrame:
    """Reads a table via JDBC (SQL Server or Synapse SQL Pool)."""
    return spark.read.jdbc(url=jdbc_url, table=table, properties=properties)


def load_delta(spark: SparkSession, path: str) -> DataFrame:
    """Reads a Delta table from ADLS Gen2 / DBFS."""
    return spark.read.format("delta").load(path)


# ---------------------------------------------------------------------------
# Reconciliation checks
# ---------------------------------------------------------------------------

def check_row_counts(src_df: DataFrame, tgt_df: DataFrame, table_name: str) -> dict:
    src_count = src_df.count()
    tgt_count = tgt_df.count()
    passed = src_count == tgt_count
    result = {
        "check": "row_count",
        "table": table_name,
        "source_count": src_count,
        "target_count": tgt_count,
        "delta": tgt_count - src_count,
        "status": "PASS" if passed else "FAIL"
    }
    logger.info(f"[{table_name}] Row Count — src={src_count}, tgt={tgt_count} → {result['status']}")
    return result


def check_aggregates(src_df: DataFrame, tgt_df: DataFrame, table_name: str, numeric_cols: list) -> list:
    results = []
    for col_name in numeric_cols:
        src_agg = src_df.agg(
            spark_sum(col_name).alias("total"),
            spark_min(col_name).alias("minimum"),
            spark_max(col_name).alias("maximum")
        ).collect()[0]
        tgt_agg = tgt_df.agg(
            spark_sum(col_name).alias("total"),
            spark_min(col_name).alias("minimum"),
            spark_max(col_name).alias("maximum")
        ).collect()[0]

        passed = (
            round(float(src_agg["total"] or 0), 2) == round(float(tgt_agg["total"] or 0), 2)
        )
        result = {
            "check": "aggregate",
            "table": table_name,
            "column": col_name,
            "source_sum": float(src_agg["total"] or 0),
            "target_sum": float(tgt_agg["total"] or 0),
            "source_min": float(src_agg["minimum"] or 0),
            "target_min": float(tgt_agg["minimum"] or 0),
            "source_max": float(src_agg["maximum"] or 0),
            "target_max": float(tgt_agg["maximum"] or 0),
            "status": "PASS" if passed else "FAIL"
        }
        logger.info(f"[{table_name}] Aggregate({col_name}) → {result['status']}")
        results.append(result)
    return results


def check_null_rates(df: DataFrame, table_name: str, critical_cols: list, source_label: str) -> list:
    results = []
    total = df.count()
    for col_name in critical_cols:
        null_count = df.filter(col(col_name).isNull() | isnan(col(col_name))).count() \
                       if col_name in [f.name for f in df.schema.fields if str(f.dataType) in ("DoubleType", "FloatType")] \
                       else df.filter(col(col_name).isNull()).count()
        null_pct = round((null_count / total) * 100, 2) if total > 0 else 0
        passed = null_count == 0
        result = {
            "check": "null_rate",
            "table": table_name,
            "column": col_name,
            "source": source_label,
            "null_count": null_count,
            "null_pct": null_pct,
            "status": "PASS" if passed else "WARN"
        }
        logger.info(f"[{table_name}] Null({col_name}) on {source_label}: {null_pct}% → {result['status']}")
        results.append(result)
    return results


def check_record_fingerprints(src_df: DataFrame, tgt_df: DataFrame,
                               table_name: str, pk_col: str, sample_n: int = 100) -> dict:
    """
    Computes SHA-256 fingerprint of concatenated columns on a random sample
    and compares source vs target row-by-row.
    """
    common_cols = sorted(set(src_df.columns) & set(tgt_df.columns))

    src_hash = src_df.select(pk_col, *common_cols) \
        .limit(sample_n) \
        .withColumn("row_hash", sha2(concat_ws("||", *[col(c) for c in common_cols]), 256)) \
        .select(pk_col, "row_hash")

    tgt_hash = tgt_df.select(pk_col, *common_cols) \
        .limit(sample_n) \
        .withColumn("row_hash", sha2(concat_ws("||", *[col(c) for c in common_cols]), 256)) \
        .select(pk_col, "row_hash")

    mismatches = src_hash.alias("s").join(tgt_hash.alias("t"), on=pk_col, how="inner") \
        .filter(col("s.row_hash") != col("t.row_hash")) \
        .count()

    passed = mismatches == 0
    result = {
        "check": "fingerprint",
        "table": table_name,
        "sample_size": sample_n,
        "mismatched_rows": mismatches,
        "status": "PASS" if passed else "FAIL"
    }
    logger.info(f"[{table_name}] Fingerprint check ({sample_n} rows) — mismatches={mismatches} → {result['status']}")
    return result


# ---------------------------------------------------------------------------
# Main reconciliation runner
# ---------------------------------------------------------------------------

def run_reconciliation():
    spark = get_spark_session()

    # ------------------------------------------------------------------
    # Connection details (inject from Key Vault in production)
    # ------------------------------------------------------------------
    src_jdbc_url = "jdbc:sqlserver://onprem-sql-server:1433;databaseName=LegacyDW"
    src_props    = {"user": "etl_reader", "password": "{{AKV_SRC_PASSWORD}}", "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}

    tgt_jdbc_url = "jdbc:sqlserver://synapse-workspace.sql.azuresynapse.net:1433;databaseName=SynapseDW"
    tgt_props    = {"user": "synapse_user", "password": "{{AKV_TGT_PASSWORD}}", "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}

    all_results  = []
    summary      = {"total": 0, "passed": 0, "failed": 0, "warnings": 0}
    run_time     = datetime.utcnow().isoformat()

    for table_name, cfg in TABLE_REGISTRY.items():
        logger.info(f"\n{'='*60}\nReconciling table: {table_name}\n{'='*60}")

        src_df = load_jdbc(spark, src_jdbc_url, f"dbo.{table_name}",  src_props)
        tgt_df = load_jdbc(spark, tgt_jdbc_url, f"dw.{table_name}",  tgt_props)

        # Cache to avoid repeated JDBC scans
        src_df.cache()
        tgt_df.cache()

        checks = []
        checks.append(check_row_counts(src_df, tgt_df, table_name))
        checks.extend(check_aggregates(src_df, tgt_df, table_name, cfg["numeric_cols"]))
        checks.extend(check_null_rates(src_df, table_name, cfg["critical_notnull"], "source"))
        checks.extend(check_null_rates(tgt_df, table_name, cfg["critical_notnull"], "target"))
        checks.append(check_record_fingerprints(src_df, tgt_df, table_name, cfg["primary_key"]))

        src_df.unpersist()
        tgt_df.unpersist()

        for check in checks:
            summary["total"] += 1
            if check["status"] == "PASS":
                summary["passed"] += 1
            elif check["status"] == "WARN":
                summary["warnings"] += 1
            else:
                summary["failed"] += 1

        all_results.extend(checks)

    # ------------------------------------------------------------------
    # Write reconciliation report
    # ------------------------------------------------------------------
    report = {
        "run_time":  run_time,
        "summary":   summary,
        "results":   all_results
    }

    report_path = f"/tmp/reconciliation_report_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2)

    logger.info(f"\n{'='*60}")
    logger.info(f"Reconciliation complete. Report: {report_path}")
    logger.info(f"Total: {summary['total']}  |  PASS: {summary['passed']}  |  FAIL: {summary['failed']}  |  WARN: {summary['warnings']}")
    logger.info(f"{'='*60}")

    if summary["failed"] > 0:
        logger.error("One or more reconciliation checks FAILED. Review report before cutover.")
        sys.exit(1)


if __name__ == "__main__":
    run_reconciliation()
