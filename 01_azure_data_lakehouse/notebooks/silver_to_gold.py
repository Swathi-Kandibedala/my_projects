"""
Silver to Gold ETL Pipeline
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Transforms cleansed silver data into curated star-schema fact and dimension tables.
Implements Slowly Changing Dimension (SCD) Type 2 logic using Delta Lake MERGE
for DimCustomer and updates FactSales. Optimizes target tables with Z-ORDER.
"""

import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_date, expr
from delta.tables import DeltaTable

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverToGold")

def get_spark_session():
    return SparkSession.builder \
        .appName("Silver_to_Gold_Retail_ETL") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def run_scd_type2_customer(spark, silver_path, dim_customer_path):
    """
    Implements SCD Type 2 logic for Customer records using Delta Lake Merge.
    Updates existing records (sets end_date and active_flag = false) and inserts new versions.
    """
    logger.info("Executing SCD Type 2 customer updates...")
    
    # 1. Read updates from Silver Layer
    # For demo purposes, we fetch unique customer info from current batch
    silver_customers = spark.read.format("delta").load(silver_path) \
        .select("CustomerID", "CustomerName", "Email", "Country", "TransactionTime") \
        .dropDuplicates(["CustomerID"])
        
    # Check if target DimCustomer exists, if not, initialize it
    try:
        dim_customer_table = DeltaTable.forPath(spark, dim_customer_path)
    except Exception:
        logger.info("DimCustomer table does not exist. Initializing table schema...")
        # Initialize empty table with SCD Type 2 metadata schema
        silver_customers.select(
            col("CustomerID"), col("CustomerName"), col("Email"), col("Country"),
            lit("1900-01-01").cast("date").alias("start_date"),
            lit("9999-12-31").cast("date").alias("end_date"),
            lit(True).alias("is_active")
        ).write.format("delta").mode("overwrite").save(dim_customer_path)
        dim_customer_table = DeltaTable.forPath(spark, dim_customer_path)

    # 2. Perform SCD Type 2 Upsert via Delta Merge
    # We build a staging dataframe that contains:
    #   - Rows that will merge and update existing records
    #   - Rows that will insert as new active records
    
    target_df = dim_customer_table.toDF()
    
    # Identify customers with attribute updates (e.g., Email or Country changed)
    changed_customers = silver_customers.join(
        target_df.filter("is_active = true"),
        on="CustomerID",
        how="inner"
    ).filter(
        (silver_customers.Email != target_df.Email) | 
        (silver_customers.Country != target_df.Country)
    ).select(silver_customers["*"])
    
    # Rows to insert: brand new customers OR new versions of updated customers
    new_customers = silver_customers.join(
        target_df.filter("is_active = true"),
        on="CustomerID",
        how="left_anti"
    )
    
    # Stage all modifications:
    # 1. Records that will insert (new and changed ones) with active metadata
    # 2. Records that will cause updates to close out active historical rows (using null key trick)
    staged_updates = changed_customers.select(
        col("CustomerID"), col("CustomerName"), col("Email"), col("Country"),
        current_date().alias("start_date"),
        lit("9999-12-31").cast("date").alias("end_date"),
        lit(True).alias("is_active"),
        lit("INSERT").alias("merge_action")
    ).union(
        # Merge action to update existing active records to expired
        changed_customers.select(
            col("CustomerID"), col("CustomerName"), col("Email"), col("Country"),
            lit(None).cast("date").alias("start_date"),
            current_date().alias("end_date"),
            lit(False).alias("is_active"),
            lit("UPDATE").alias("merge_action")
        )
    ).union(
        new_customers.select(
            col("CustomerID"), col("CustomerName"), col("Email"), col("Country"),
            current_date().alias("start_date"),
            lit("9999-12-31").cast("date").alias("end_date"),
            lit(True).alias("is_active"),
            lit("INSERT").alias("merge_action")
        )
    )

    # Execute MERGE
    # Match on CustomerID and active flag. If merge_action is UPDATE, close it out.
    # If not matched, insert as new.
    dim_customer_table.alias("target") \
        .merge(
            source=staged_updates.alias("source"),
            condition="target.CustomerID = source.CustomerID AND target.is_active = true AND source.merge_action = 'UPDATE'"
        ) \
        .whenMatchedUpdate(set={
            "end_date": "source.end_date",
            "is_active": "false"
        }) \
        .whenNotMatchedInsert(
            condition="source.merge_action = 'INSERT'",
            values={
                "CustomerID": "source.CustomerID",
                "CustomerName": "source.CustomerName",
                "Email": "source.Email",
                "Country": "source.Country",
                "start_date": "source.start_date",
                "end_date": "source.end_date",
                "is_active": "true"
            }
        ) \
        .execute()
        
    logger.info("DimCustomer SCD Type 2 processing complete.")

def run_fact_sales(spark, silver_path, fact_sales_path):
    """
    Creates and aggregates FactSales for the Gold layer.
    Optimizes partition files.
    """
    logger.info("Loading FactSales Gold Table...")
    silver_df = spark.read.format("delta").load(silver_path)
    
    # Aggregate transaction levels for BI layer
    fact_sales_df = silver_df.groupBy("TransactionID", "CustomerID", "StoreID") \
        .agg(
            expr("sum(TotalPrice) as TotalRevenue"),
            expr("sum(CleanedQuantity) as TotalItems"),
            expr("min(TransactionTime) as SalesTimestamp")
        )
        
    # Write to Gold Delta Table
    fact_sales_df.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("SalesTimestamp") \
        .save(fact_sales_path)
        
    # Optimize and Z-ORDER by CustomerID for fast querying in Synapse / BI tools
    logger.info("Optimizing Gold Fact Table...")
    gold_table = DeltaTable.forPath(spark, fact_sales_path)
    gold_table.optimize().executeZOrderBy("CustomerID")
    
    logger.info("FactSales load and optimization complete.")

def main():
    spark = get_spark_session()
    
    silver_path = "dbfs:/mnt/silver/retail/sales_clean"
    dim_customer_path = "dbfs:/mnt/gold/retail/dim_customer"
    fact_sales_path = "dbfs:/mnt/gold/retail/fact_sales"
    
    run_scd_type2_customer(spark, silver_path, dim_customer_path)
    run_fact_sales(spark, silver_path, fact_sales_path)

if __name__ == "__main__":
    main()
