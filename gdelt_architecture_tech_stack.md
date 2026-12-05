# Global News Event Stream Analytics with GDELT

## 1. Project Overview

This project builds an end-to-end streaming analytics platform using the GDELT 2.0 dataset. It ingests global news event data, processes it with Apache Spark Structured Streaming, stores curated datasets in a MinIO-based data lake managed by Apache Iceberg, serves analytical queries through ClickHouse, and presents dashboards in Apache Superset.

The platform follows a **Kappa architecture**: historical backfills and continuously arriving updates are sent through the same Kafka topics and processed by the same Spark streaming pipelines. This avoids maintaining separate batch and streaming processing implementations.

## 2. Architecture

### 2.1 High-Level Architecture

```mermaid
flowchart TD
    A["GDELT 2.0<br/>Events / Mentions / GKG"]
    B["Python Ingestion Service<br/>Poll, download, parse, validate"]
    C["Apache Kafka<br/>Raw event topics"]
    D["Apache Spark Structured Streaming<br/>Clean, enrich, aggregate"]
    E["MinIO Object Storage"]
    F["Apache Iceberg Tables<br/>Bronze / Silver / Gold"]
    G["Apache Parquet Files"]
    H["ClickHouse<br/>Analytical serving database"]
    I["Apache Superset<br/>Dashboards"]
    J["Prometheus + Grafana<br/>Monitoring"]
    K["Kubernetes<br/>Deployment and orchestration"]

    A --> B --> C --> D
    D --> F
    F --- E
    F --- G
    D --> H --> I
    B -. metrics .-> J
    C -. metrics .-> J
    D -. metrics .-> J
    E -. metrics .-> J
    H -. metrics .-> J
    K -. manages .-> B
    K -. manages .-> C
    K -. manages .-> D
    K -. manages .-> E
    K -. manages .-> H
    K -. manages .-> I
    K -. manages .-> J
```

### 2.2 Data Flow

1. **Data source — GDELT 2.0**
   - Retrieve GDELT datasets such as Events, Mentions, and Global Knowledge Graph (GKG).
   - Poll GDELT's update metadata, download newly available compressed files, and support historical backfills.
   - Begin with the Events dataset; add Mentions and GKG after the core pipeline is stable.

2. **Ingestion — Python**
   - Poll for new GDELT files, download and decompress them, and parse their tab-delimited records.
   - Validate records and convert them into a consistent message format such as JSON.
   - Publish records to Kafka topics.
   - Use the same ingestion path for historical backfill and periodic updates.

3. **Message broker — Apache Kafka**
   - Decouple ingestion from stream processing and buffer incoming records.
   - Use separate raw topics, for example:
     - `gdelt.events.raw`
     - `gdelt.mentions.raw`
     - `gdelt.gkg.raw`
   - Configure topic partitions, retention, replication, and consumer settings according to the deployment environment.
   - Route malformed or repeatedly failing records to a dead-letter topic (DLQ).

4. **Stream processing — Apache Spark Structured Streaming**
   - Read records from Kafka and parse them using explicit schemas.
   - Perform data cleaning, timestamp parsing, deduplication, normalization, enrichment, and event classification.
   - Apply event-time windows, watermarks, stateful aggregations, and custom business logic.
   - Produce curated datasets and analytical aggregates.
   - Use durable checkpoints and test restart/recovery behavior.

5. **Data lake — MinIO + Apache Iceberg + Parquet**
   - MinIO stores the underlying data files using the S3-compatible object storage API.
   - Apache Iceberg manages table metadata, snapshots, schema evolution, partition evolution, and atomic table commits.
   - Parquet is the columnar file format used to store table data.
   - Organize tables into three logical layers:
     - **Bronze:** raw or minimally transformed ingested records.
     - **Silver:** cleaned, validated, deduplicated, and enriched records.
     - **Gold:** analytical aggregates and dashboard-oriented datasets.
   - Use an Iceberg catalog (for example, an Iceberg REST catalog implementation) to manage table metadata and commits.

6. **Serving and analytics — ClickHouse**
   - Load selected curated records and aggregates from Spark/Iceberg into ClickHouse.
   - Design tables for analytical access patterns such as time-series trends, country comparisons, event categories, and sentiment summaries.
   - Use batched writes and design retry/deduplication behavior carefully. Do not assume that writes to an external database are automatically exactly-once.

7. **Visualization — Apache Superset**
   - Connect Superset to ClickHouse.
   - Build dashboards for:
     - Global event overview.
     - Event trends and activity over time.
     - Country and region comparisons.
     - Sentiment and tone analysis.
     - Actor and geopolitical relationship analysis, where supported by the available data.

8. **Monitoring — Prometheus + Grafana**
   - Collect infrastructure and application metrics from Kafka, Spark, MinIO, ClickHouse, and ingestion services where exporters or instrumentation are available.
   - Build dashboards for throughput, processing latency, Kafka consumer lag, failures, resource utilization, and storage health.
   - Configure alerts for service failures, growing lag, and processing errors.

9. **Deployment — Kubernetes**
   - Deploy and manage the services using Kubernetes manifests or Helm charts.
   - Use persistent volumes for stateful components and durable checkpoint storage.
   - Use Docker to package application services and Kubernetes to orchestrate them.
   - Minikube can be used for local development and demonstration; production deployment requires an appropriately sized cluster and storage configuration.

### 2.3 Bronze, Silver, and Gold Data Layers

| Layer | Purpose | Example contents |
|---|---|---|
| Bronze | Preserve ingested source data for replay and audit | Raw GDELT Events records, source metadata, ingestion timestamps |
| Silver | Provide clean and consistent event-level data | Parsed timestamps, normalized country codes, deduplicated events, derived categories |
| Gold | Support analytical queries and dashboards | Event counts by country and time, category trends, tone summaries, top actors |

Partition tables using query-relevant, relatively low-cardinality fields such as event date. Avoid partitioning by high-cardinality fields such as individual actors or event IDs.

### 2.4 Important Processing and Reliability Decisions

- **Event time:** Preserve the source event date, GDELT's `DATEADDED` value, ingestion time, and processing time as distinct fields. Select and document the timestamp used for event-time analytics.
- **Late data:** Apply watermarks based on the selected event-time field and the expected lateness of the source.
- **Checkpointing:** Store Spark checkpoints on durable storage, not inside ephemeral containers.
- **Delivery semantics:** Kafka offsets and Spark checkpoints support recovery, but end-to-end exactly-once behavior also depends on sink semantics. Make external ClickHouse writes idempotent or otherwise safe to retry.
- **Historical backfill:** Publish historical records through the same Kafka topics and Spark pipeline used for ongoing updates.
- **Data retention:** Define Kafka retention, Iceberg snapshot retention, and MinIO lifecycle policies deliberately.

## 3. Technology Stack

| Layer | Technology | Role |
|---|---|---|
| Data source | GDELT 2.0 | Global news Events, Mentions, and GKG datasets |
| Ingestion | Python | Polling, downloading, parsing, validation, and Kafka publishing |
| Message broker | Apache Kafka | Durable event transport and buffering |
| Stream processing | Apache Spark Structured Streaming (PySpark) | Distributed parsing, transformation, enrichment, and streaming analytics |
| Object storage | MinIO | S3-compatible storage for data lake files |
| Table format | Apache Iceberg | Table metadata, ACID commits, snapshots, and schema/partition evolution |
| File format | Apache Parquet | Columnar storage for analytical datasets |
| Table catalog | Iceberg REST catalog implementation (for example, Apache Polaris) | Catalog and table metadata management |
| Serving database | ClickHouse | Fast analytical queries and dashboard serving |
| Visualization | Apache Superset | Interactive dashboards and data exploration |
| Containerization | Docker | Build and package service containers |
| Orchestration | Kubernetes (Minikube for local development) | Deploy, manage, and scale services |
| Monitoring | Prometheus + Grafana | Metrics collection, dashboards, and alerting |

### 3.1 Technology Responsibilities

**Apache Kafka**
- Provides buffering between ingestion and processing.
- Allows consumers to process data independently.
- Supports replay within configured retention limits.

**Apache Spark Structured Streaming**
- Provides a unified streaming processing engine.
- Supports event-time windows, watermarks, stateful operations, joins, and aggregations.
- Uses checkpoints to recover streaming progress.

**MinIO + Iceberg + Parquet**
- MinIO provides object storage.
- Iceberg provides the table abstraction and metadata management.
- Parquet stores the actual table data efficiently.

**ClickHouse**
- Acts as the analytical serving database.
- Stores query-optimized tables for dashboards and interactive analysis.
- Complements the Iceberg data lake rather than replacing it.

**Apache Superset**
- Connects to ClickHouse for SQL-based exploration and dashboards.
- Presents trends, comparisons, maps, and aggregate indicators.

**Kubernetes**
- Orchestrates the application and infrastructure services.
- Provides service discovery, restart behavior, resource controls, and deployment management.

## 4. Proposed Repository Structure

```text
gdelt-stream-analytics/
├── ingestion/
│   ├── gdelt_client.py
│   ├── file_downloader.py
│   ├── file_parser.py
│   ├── kafka_producer.py
│   └── ingestion_scheduler.py
├── streaming/
│   ├── schemas/
│   ├── bronze_pipeline.py
│   ├── silver_pipeline.py
│   ├── gold_pipeline.py
│   ├── transformations/
│   └── jobs/
├── storage/
│   ├── iceberg/
│   ├── minio/
│   └── clickhouse/
├── superset/
│   └── dashboards/
├── deployment/
│   ├── docker/
│   └── kubernetes/
├── monitoring/
│   ├── prometheus/
│   └── grafana/
├── tests/
├── config/
├── docs/
└── README.md
```

## 5. Recommended Implementation Order

1. Inspect the GDELT Events schema and build a reliable Python parser.
2. Deploy Kafka and publish a small historical sample to raw topics.
3. Build a Spark Structured Streaming consumer and write Bronze data to MinIO using Iceberg.
4. Add Silver transformations, validation, deduplication, and durable checkpointing.
5. Add Gold aggregations, event-time windows, watermarks, joins, and advanced Spark operations.
6. Validate Iceberg catalog behavior, schema evolution, snapshots, and recovery.
7. Load selected Gold datasets into ClickHouse with retry-safe writes.
8. Connect Superset to ClickHouse and build the dashboards.
9. Deploy the services to Kubernetes with persistent storage.
10. Add Prometheus/Grafana monitoring, automated tests, and performance measurements.

## 6. Scope and Design Notes

- Start with GDELT Events. Add Mentions and GKG only after the initial pipeline is reliable.
- Keep the architecture Kappa: historical and ongoing data use the same Kafka-to-Spark processing path.
- Treat Iceberg as the data lake table format, not as a replacement for MinIO or Parquet.
- Treat ClickHouse as the serving/OLAP layer, not as the system of record for raw data.
- Verify compatibility among Spark, Scala, the Iceberg Spark runtime, the catalog, and the S3-compatible storage configuration before pinning dependency versions.
- Test streaming writes to Iceberg and batched ClickHouse writes under failure and restart scenarios.
- If the course requires a database specifically classified as NoSQL, confirm whether ClickHouse satisfies the instructor's interpretation. ClickHouse is a column-oriented analytical database; it is not a conventional document or wide-column NoSQL database.
