# Legacy Data Warehouse Migration to Azure Synapse

Migrates an on-premises SQL Server data warehouse to **Azure Synapse Analytics** with zero data loss, validated via a PySpark reconciliation framework. Covers schema re-engineering, ADF lift-and-shift pipelines, PySpark transformation of stored procedures, and a documented cutover runbook.

## Migration Approach

```mermaid
graph LR
    A[(On-Prem SQL Server DW)] -->|ADF: Lift & Shift Copy| B[(ADLS Gen2: Parquet Staging)]
    B -->|PySpark + Spark SQL| C[Databricks: Schema Re-engineering]
    C -->|COPY INTO / PolyBase| D[(Azure Synapse SQL Pool)]
    D -->|PySpark Reconciliation| E{Validation Pass?}
    E -->|YES| F[Cutover & Go-Live]
    E -->|NO| G[Investigate & Remediate]
```

## Schema Re-Engineering Decisions

| Design Aspect | Legacy SQL Server | Azure Synapse |
|---|---|---|
| Index type | B-Tree rowstore | Clustered Columnstore (CCI) |
| Distribution | Implicit (single node) | HASH(CustomerKey) on Facts |
| Dimensions | Heap / B-Tree | REPLICATE (no shuffle joins) |
| Foreign Keys | Enforced | Removed (unsupported, enforced upstream) |
| Surrogate Keys | IDENTITY columns | Pre-populated INT (no IDENTITY in Synapse HASH tables) |

## Reconciliation Framework

The `reconciliation_check.py` PySpark script validates every table across **5 check types** before cutover is approved:

| Check | Description |
|---|---|
| **Row Count** | Source row count == Target row count per table |
| **Aggregate** | SUM / MIN / MAX of financial columns match exactly |
| **Null Rate** | Critical NOT NULL columns have 0 nulls on both sides |
| **Fingerprint** | SHA-256 hash of sampled rows match between source and target |
| **Schema** | Column names and types align between legacy and Synapse DDL |

A JSON reconciliation report is generated at the end of every run with a per-check PASS / FAIL / WARN status and a summary count. **Migration is blocked if any check returns FAIL.**

## File Structure

```
├── sql/
│   ├── legacy_schema.sql           # On-prem SQL Server source DDL
│   └── synapse_target_schema.sql   # Synapse-optimized target DDL
├── src/
│   └── reconciliation_check.py     # PySpark row/aggregate/fingerprint validation
├── Dockerfile                      # PySpark runtime environment
└── README.md
```

## Running Locally

```bash
docker build -t dw-migration .
docker run --rm dw-migration
```

> **Note**: Configure `src_jdbc_url` / `tgt_jdbc_url` and Key Vault credential references before running against live environments.
