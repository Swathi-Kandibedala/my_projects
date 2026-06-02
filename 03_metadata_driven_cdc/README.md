# Metadata-Driven Incremental Loading Framework (CDC)

A reusable, configuration-driven data ingestion framework built on **Azure Data Factory**, **Azure SQL** (control DB), and **Azure Data Lake Storage Gen2**. New source tables can be onboarded without writing pipeline code — just insert a row into the control table.

## Architecture

```mermaid
graph TD
    A[ADF: Lookup Activity] -->|Reads active configs| B[(Azure SQL: pipeline_config)]
    B --> C[ADF: ForEach Activity]
    C -->|Per table| D{Load Type?}
    D -->|FULL| E[Copy: Full Extract → ADLS Gen2]
    D -->|INCREMENTAL / CDC| F[Copy: WHERE watermark_col > last_watermark]
    E --> G[Audit Log Update]
    F --> G
    G --> H[Watermark Advance in pipeline_config]
```

## How It Works

| Step | Detail |
|------|--------|
| **1. Config Lookup** | ADF Lookup activity calls `usp_GetActivePipelineConfigs` to retrieve all source tables registered in `pipeline_config`. |
| **2. ForEach Iteration** | ADF ForEach iterates over configs and passes parameters to a generic, parameterized Copy activity. |
| **3. Dynamic Query** | High-watermark SQL is built at runtime: `WHERE updated_at > '2024-01-15 10:00:00'`. |
| **4. ADLS Write** | Extracted rows are written to ADLS Gen2 as Parquet with date-based folder partitioning. |
| **5. Watermark Update** | On success, `usp_UpdateWatermark` advances the `last_watermark` for the next run. |
| **6. Audit Logging** | `pipeline_audit_log` records rows read/written, run duration, and any errors for full traceability. |

## Key Benefits
- **Zero-code onboarding**: Add a new row to `pipeline_config` to onboard any new source table.
- **Cost efficient**: Incremental loads eliminate full-table scans, dramatically reducing pipeline window and compute cost.
- **Fault tolerant**: Watermark is only updated after a confirmed successful write — re-runs are safe.
- **Observable**: Every run is logged with start/end time, row counts, and watermark values.

## File Structure

```
├── sql/
│   └── control_db_schema.sql   # Control & audit table DDL + stored procedures
├── src/
│   └── incremental_loader.py   # Python orchestrator (mirrors ADF logic, runnable locally)
├── Dockerfile                  # SQL Server ODBC runtime environment
└── README.md
```

## Running Locally

```bash
docker build -t cdc-loader .
docker run --rm cdc-loader
```

> **Note**: Configure real server credentials and Key Vault references before connecting to production sources.
