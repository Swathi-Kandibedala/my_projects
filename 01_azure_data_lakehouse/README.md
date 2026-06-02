# End-to-End Azure Data Lakehouse & Analytics Platform

This project implements a cloud-native Medallion Lakehouse architecture on Azure Data Lake Storage Gen2 (ADLS Gen2) using Azure Data Factory (ADF) for ingestion, Azure Databricks (PySpark & Delta Lake) for multi-tier transformations, and Azure Synapse Analytics for dimensional data warehousing.

## Architecture & Data Flow

```mermaid
graph TD
    A[REST API / SQL Source] -->|ADF Copy Activity| B[(Bronze Layer: ADLS Gen2 Raw CSV)]
    B -->|PySpark Ingestion & Cleanse| C[(Silver Layer: Delta Lake Cleaned)]
    C -->|PySpark SCD Type 2 & Aggregations| D[(Gold Layer: Delta Lake Curated)]
    D -->|Synapse PolyBase / COPY INTO| E[Azure Synapse SQL Pool]
    E -->|Power BI DirectQuery / Import| F[KPI Dashboard]
```

### Medallion Layers
1. **Bronze (Raw)**: Ingests raw data files directly from source APIs, preserving history in CSV/JSON formats with source metadata (timestamps, file names).
2. **Silver (Cleansed)**: Validates schemas, enforces datatypes, cleanses null values, deduplicates transactions via transaction hash keys, and writes to Delta format.
3. **Gold (Curated)**: Transforms transaction data into dimensional structures. Implements Slowly Changing Dimensions (SCD) Type 2 for history tracking (`DimCustomer`) and generates aggregated transactional fact data (`FactSales`) optimized for analysis.

---

## Performance Optimizations
* **Delta Lake ACID & Schema Enforcement**: Prevents corrupt data loads from spoiling downstream processes.
* **Delta Optimize & Z-ORDER**: Fact tables are optimized and Z-Ordered by `CustomerID` to speed up join processes in interactive BI tools and downstream Synapse loads.
* **Synapse Distributed Tables**: 
  * Large fact table (`FactSales`) uses **HASH** distribution on `CustomerKey` to prevent data skew and optimize merge joins.
  * Dimension tables (`DimCustomer`, `DimStore`) use **REPLICATE** distribution to keep copies on all compute nodes, avoiding expensive data shuffling (shuffles) during joins.

---

## File Structure

```directory
├── notebooks/
│   ├── bronze_to_silver.py   # Ingestion, cleaning & deduplication
│   └── silver_to_gold.py     # Dimension modeling (SCD Type 2) & Aggregation
├── sql/
│   └── synapse_ddl.sql       # Azure Synapse Star-Schema table creations
├── adf/
│   └── adf_pipeline.json     # ADF Pipeline orchestrations template
├── Dockerfile                # Local PySpark & Delta runtime environment
└── README.md                 # Project documentation
```

---

## Running Locally

To run the local Spark pipeline execution using Docker:

1. **Build the image**:
   ```bash
   docker build -t lakehouse-etl .
   ```

2. **Run the container**:
   ```bash
   docker run --rm lakehouse-etl
   ```
