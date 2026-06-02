# Use an official Python runtime as a parent image
FROM python:3.9-slim

# Install OpenJDK-17 and other utilities required for running Apache Spark
RUN mkdir -p /usr/share/man/man1 && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set Environment Variables for Java and Spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Create app directory
WORKDIR /app

# Install PySpark, Delta Lake, and dependencies
RUN pip install --no-cache-dir \
    pyspark==3.4.1 \
    delta-spark==2.4.0

# Copy code scripts
COPY notebooks/ /app/notebooks/
COPY sql/ /app/sql/

# Command to demonstrate running the Silver transformations locally
CMD ["python", "notebooks/bronze_to_silver.py"]
