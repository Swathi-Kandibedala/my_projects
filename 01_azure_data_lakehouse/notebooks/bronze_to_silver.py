"""
Bronze to Silver ETL Pipeline
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Reads raw retail sales transaction data from ADLS Gen2 (Bronze/Raw layer),
performs schema enforcement, data cleansing, deduplication, standardizes date formats,
and writes the cleaned data to Delta Lake format (Silver layer) with merge schema option.
"""

import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, current_timestamp, sha2, concat_ws, desc, row_number
from pyspark.sql.window import Window

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeToSilver")

def get_spark_session():
    """Initializes Spark session with Delta support."""
    return SparkSession.builder \
        .appName("Bronze_to_Silver_Retail_ETL") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def run_transformation(dbutils_params=None):
    spark = get_spark_session()
    
    # Dynamic parameterization (using dbutils widgets or fallback to command line args)
    # If run in Databricks, widget parameters are read. Otherwise use default strings.
    if dbutils_params:
        input_path = dbutils_params.get("input_path", "dbfs:/mnt/bronze/retail/sales_raw")
        output_path = dbutils_params.get("output_path", "dbfs:/mnt/silver/retail/sales_clean")
    else:
        input_path = "dbfs:/mnt/bronze/retail/sales_raw"
        output_path = "dbfs:/mnt/silver/retail/sales_clean"
        
    logger.info(f"Reading raw data from: {input_path}")
    
    # 1. Read Raw CSV/JSON Transact Data
    try:
        raw_df = spark.read.format("csv") \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .load(input_path)
    except Exception as e:
        logger.error(f"Failed to read raw files from {input_path}: {str(e)}")
        sys.exit(1)
        
    # Check if df is empty
    if raw_df.count() == 0:
        logger.warning("No new data to process in bronze layer.")
        return
        
    # 2. Data Cleaning & Standardization
    # - Standardize Date format
    # - Handle null values in critical columns (e.g. customer_id, store_id)
    # - Generate a hash key for unique record identifier
    # - Add metadata audit columns (ingestion_timestamp, source_file_name)
    
    logger.info("Starting data cleaning and standardization...")
    
    cleaned_df = raw_df \
        .filter(col("TransactionID").isNotNull() & col("CustomerID").isNotNull()) \
        .withColumn("TransactionTime", to_timestamp(col("TransactionTime"), "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("CleanedUnitPrice", col("UnitPrice").cast("double")) \
        .withColumn("CleanedQuantity", col("Quantity").cast("integer")) \
        .withColumn("TotalPrice", col("CleanedUnitPrice") * col("CleanedQuantity")) \
        .withColumn("IngestedTimestamp", current_timestamp()) \
        .withColumn("RecordHash", sha2(concat_ws("||", col("TransactionID"), col("CustomerID")), 256))
        
    # 3. Deduplication (Keeping the latest record per TransactionID using window function)
    window_spec = Window.partitionBy("TransactionID").orderBy(desc("TransactionTime"), desc("IngestedTimestamp"))
    deduped_df = cleaned_df.withColumn("rn", row_number().over(window_spec)) \
                           .filter(col("rn") == 1) \
                           .drop("rn")
                           
    # 4. Write to Silver Delta Table
    logger.info(f"Writing deduplicated and cleaned data to Silver path: {output_path}")
    try:
        deduped_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .save(output_path)
        logger.info("Successfully completed Bronze to Silver load.")
    except Exception as e:
        logger.error(f"Error writing to Delta table: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    # Check if running in Databricks context
    try:
        # Databricks widgets check
        dbutils = None
        # In a real notebook, widgets would be defined and read here
        # dbutils.widgets.text("input_path", "dbfs:/mnt/bronze/retail/sales_raw")
        # dbutils.widgets.text("output_path", "dbfs:/mnt/silver/retail/sales_clean")
        # run_transformation({"input_path": dbutils.widgets.get("input_path"), ...})
        run_transformation()
    except NameError:
        # Running as standard Python script
        run_transformation()
