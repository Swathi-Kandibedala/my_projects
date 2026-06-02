# Real-Time Streaming Analytics Pipeline

This project implements a near-real-time streaming analytics pipeline that ingests clickstream events through **Azure Event Hubs** (via Kafka compatibility layer) into **Azure Databricks**, processes it using **PySpark Structured Streaming**, and writes clean aggregates to **Delta Lake** tables.

## Architecture

```mermaid
graph LR
    A[Web/Mobile Clients] -->|Clickstream Logs| B[Azure Event Hubs]
    B -->|Kafka Protocol Stream| C[PySpark Structured Streaming]
    C -->|10m Window Aggregations| D[(Delta Lake Gold Aggregations)]
```

### Key Stream Handling Design Details
* **Watermarking**: Out-of-order data is managed using a `10 minutes` watermark. Events delayed by more than 10 minutes are discarded to prevent unbounded memory growth on the Spark driver.
* **Windowed Aggregations**: Users' click sessions are analyzed using a sliding window of `10 minutes`, which slides every `5 minutes`. Metrics calculated:
  * Total page views (`total_clicks`).
  * Unique customer visits (`unique_sessions`).
  * Average time spent on a page (`average_stay_duration`).
* **Exactly-Once Processing**: Secured using streaming checkpoint directories and write-ahead logs on ADLS Gen2. If a compute node restarts, processing resumes precisely from where it paused without duplicating or missing events.

---

## File Structure

```directory
├── src/
│   ├── streaming_pipeline.py  # Structured Streaming PySpark consumer
│   └── event_hub_producer.py  # Mock Event Hub client / stream simulator
├── Dockerfile                 # Pre-packaged Spark and Kafka environment
└── README.md                  # Project documentation
```

---

## Running Locally

To run the pipeline simulator in a Docker environment:

1. **Build the image**:
   ```bash
   docker build -t streaming-analytics .
   ```

2. **Run the simulator**:
   This runs the producer and saves mock stream micro-batches locally for processing:
   ```bash
   docker run --rm streaming-analytics
   ```
