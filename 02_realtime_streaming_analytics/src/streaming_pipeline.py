"""
Real-Time Structured Streaming Analytics Pipeline
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Consumes clickstream events from Azure Event Hubs (via Kafka Protocol/Interface),
enforces schema on JSON payloads, applies watermarking to handle late-arriving events,
computes windowed aggregation (page views and sessions count),
and writes exactly-once streams to a Delta Lake target.
"""

import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("StreamingPipeline")

def get_spark_session():
    # Includes Spark Kafka SQL integration jar dependency
    return SparkSession.builder \
        .appName("Clickstream_Structured_Streaming") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
        .getOrCreate()

# Define schema for the incoming Clickstream event
clickstream_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("click_timestamp", StringType(), True),
    StructField("duration_seconds", IntegerType(), True),
    StructField("device_type", StringType(), True)
])

def run_streaming_job():
    spark = get_spark_session()
    
    # Event Hub Connection Configuration using Kafka Protocol
    # Credentials would typically be stored in Azure Key Vault and injected
    eventhub_namespace = "evh-clickstream-prod.servicebus.windows.net:9093"
    eventhub_connection_string = "Endpoint=sb://evh-clickstream-prod.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=mock_key"
    topic = "clickstream-events"
    
    # Checkpoint and destination directories
    checkpoint_location = "dbfs:/mnt/delta/clickstream/_checkpoints/streaming_aggregates"
    output_delta_path = "dbfs:/mnt/delta/clickstream/gold_aggregates"
    
    # To run locally for demonstration purposes without live Event Hub, we support a mock socket/directory source.
    # Otherwise, read from Event Hub using Kafka connector.
    run_mode = "mock" # Set to "production" to connect to Event Hub
    
    if run_mode == "production":
        logger.info("Reading live clickstream events from Event Hubs...")
        kafka_options = {
            "kafka.bootstrap.servers": eventhub_namespace,
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.jaas.config": f"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"{eventhub_connection_string}\";",
            "subscribe": topic,
            "startingOffsets": "latest",
            "failOnDataLoss": "false"
        }
        
        raw_stream_df = spark.readStream \
            .format("kafka") \
            .options(**kafka_options) \
            .load()
            
        # Extract payload value and cast to string
        events_df = raw_stream_df.selectExpr("CAST(value AS STRING) as json_payload")
    else:
        logger.info("Running in local mock mode. Reading stream from raw directory folder...")
        # Simulating file stream from a landing directory for local docker run
        events_df = spark.readStream \
            .format("json") \
            .schema(clickstream_schema) \
            .load("/tmp/clickstream_landing/") \
            .selectExpr("CAST(struct(*) AS STRING) as json_payload") # mimic raw schema

    # 1. Parse JSON payload and enforce schema
    parsed_stream_df = events_df \
        .withColumn("data", from_json(col("json_payload"), clickstream_schema)) \
        .select("data.*") \
        .withColumn("click_timestamp", col("click_timestamp").cast(TimestampType()))

    # 2. Apply Watermarking to handle late-arriving records (allow up to 10 minutes delay)
    # 3. Perform windowed aggregation (10 minutes window, sliding every 5 minutes)
    logger.info("Setting up 10-minute sliding window aggregations with watermarks...")
    
    windowed_aggregates_df = parsed_stream_df \
        .withWatermark("click_timestamp", "10 minutes") \
        .groupBy(
            window(col("click_timestamp"), "10 minutes", "5 minutes"),
            col("page_url")
        ) \
        .agg(
            col("customer_id").count().alias("total_clicks"),
            col("customer_id").approx_count_distinct().alias("unique_sessions"),
            col("duration_seconds").avg().alias("average_stay_duration")
        ) \
        .withColumn("processed_time", current_timestamp())

    # 4. Write streaming query output to Gold Delta Lake with exactly-once checkpoints
    logger.info(f"Writing streaming output to Delta Lake path: {output_delta_path}")
    
    query = windowed_aggregates_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_location) \
        .start(output_delta_path)
        
    # Wait for the streaming query to terminate (running continuous)
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Streaming job interrupted. Gracefully shutting down...")
        query.stop()

if __name__ == "__main__":
    run_streaming_job()
