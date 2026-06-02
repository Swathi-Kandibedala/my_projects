# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Install OpenJDK-17 and utilities
RUN mkdir -p /usr/share/man/man1 && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set Java Home
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

WORKDIR /app

# Install PySpark, Delta, and Kafka dependencies
RUN pip install --no-cache-dir \
    pyspark==3.4.1 \
    delta-spark==2.4.0

# Pre-fetch the Spark Kafka package for faster runtimes
RUN python -c "from pyspark.sql import SparkSession; SparkSession.builder.appName('prefetch').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1').getOrCreate()"

COPY src/ /app/src/

# Entry point starts the simulator and the streaming pipeline
CMD ["python", "src/event_hub_producer.py"]
