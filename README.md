# Swathi Kandibedala — Azure Data Engineering Portfolio

**Azure Data Engineer** with 3 years of experience designing cloud-native data platforms on Microsoft Azure.
This repository contains four end-to-end demo projects that reflect the real-world engineering work described in my resume.

---

## Projects

| # | Project | Key Technologies |
|---|---------|-----------------|
| 01 | [Azure Data Lakehouse & Analytics Platform](./01_azure_data_lakehouse/) | ADF · Databricks · Delta Lake · Synapse · Power BI |
| 02 | [Real-Time Streaming Analytics Pipeline](./02_realtime_streaming_analytics/) | Event Hubs · PySpark Structured Streaming · Delta Lake |
| 03 | [Metadata-Driven Incremental Loading (CDC)](./03_metadata_driven_cdc/) | ADF · Azure SQL · Key Vault · ADLS Gen2 |
| 04 | [Legacy DW Migration to Azure Synapse](./04_warehouse_migration/) | SQL Server · ADF · Databricks · Synapse · Azure DevOps |

---

## Project Summaries

### 01 · Azure Data Lakehouse & Analytics Platform
Implements a full **medallion architecture** (Bronze → Silver → Gold) on ADLS Gen2.
- ADF parameterized pipelines ingest from REST APIs, on-prem SQL, and flat files
- PySpark notebooks in Databricks cleanse, deduplicate, and standardize data as Delta tables
- SCD Type 2 dimensions and aggregate fact tables modelled in Azure Synapse
- Delta OPTIMIZE / Z-ORDER applied for query performance

### 02 · Real-Time Streaming Analytics Pipeline
Near-real-time clickstream ingestion through **Azure Event Hubs → PySpark Structured Streaming → Delta Lake**.
- 10-minute sliding window aggregations with watermarking for late-arriving events
- Exactly-once semantics via checkpointing on ADLS Gen2
- Dead-letter handling for malformed events; stream health monitored via Azure Monitor

### 03 · Metadata-Driven Incremental Loading Framework (CDC)
A **zero-code onboarding** framework driven by a control table in Azure SQL.
- `pipeline_config` table stores source, target, watermark column, and load type per table
- ADF Lookup + ForEach + parameterized Copy activities iterate over all registered tables
- High-watermark CDC eliminates full reloads; audit log tracks every run with row counts
- New datasets onboarded in minutes by inserting a single configuration row

### 04 · Legacy DW Migration to Azure Synapse
End-to-end lift-and-shift migration from **on-premises SQL Server → Azure Synapse Analytics**.
- Schema re-engineered with HASH distribution (Facts) and REPLICATE (Dimensions) for performance
- Stored procedures converted to PySpark / Spark SQL on Databricks
- PySpark reconciliation framework validates row counts, aggregates, null rates, and SHA-256 fingerprints
- Azure DevOps CI/CD pipeline managed cutover with a documented low-downtime runbook

---

## Certifications
- **Microsoft Certified: Azure Data Engineer Associate (DP-203)**
- **Microsoft Certified: Azure Fundamentals (AZ-900)**

## Contact
📧 swathi.k170701@gmail.com &nbsp;|&nbsp; 🔗 [LinkedIn](https://linkedin.com/in/swathi-kandibedala) &nbsp;|&nbsp; 📍 Bangalore, India
