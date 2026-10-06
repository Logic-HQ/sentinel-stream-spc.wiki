# Welcome to the Sentinel-Stream-SPC WIKI!


## SentinelStream

[![Python 3.11](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=fff)](https://python.org)
[![Apache Spark 3.5](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=fff)](https://apache.org)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-000?logo=opentelemetry&logoColor=fff)](#)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=fff)](https://apache.org)

[![License: MIT](https://shields.io)](https://opensource.org)

**SentinelStream** is a production-grade, end-to-end real-time stream processing architecture centered on **Statistical Process Control (SPC)** and **Multivariate Anomaly Detection**. The pipeline ingests high-frequency IoT sensor telemetry, extracts moving window statistical baselines, conducts point-in-time validation checks, isolates multi-variable drift, and splits clean analytics data from quarantined anomalies.

---

## 🗺️ System Architecture

```text
[Data Generator (Python)] 
       │ 
       │ (IoT Sensor Payload) 
       ▼
[Apache Kafka] (Message Broker / Ingestion)
       │ 
       ▼
[PySpark Streaming] (Real-Time Compute Engine) 
       ├── Task 1: Moving Window Metrics (Avg, StdDev) -> SPC 3-Sigma Limits
       ├── Task 2: Real-time Z-Score Evaluation (Instant Outlier Detection)
       └── Task 3: Isolation Forest Micro-batching (Drift & Multi-variable Anomalies)
               │
               ├──► [Anomalies / Corrupt Payloads] 
               │       └──► [Dead Letter Queue (Kafka Topic)] 
               │               └──► [MinIO / S3 Alert Archive Logs]
               │
               └──► [Clean / Validated Data] 
                       └──► [ClickHouse OLAP Database] 
                               └──► [Grafana Monitoring Dashboard]
```

### 🧠 Core Processing Features
* **Task 1: Dynamic Rolling SPC Limits:** Implements automated 3-Sigma control bounds (UCL = μ + 3σ and LCL = μ - 3σ) using PySpark event-time sliding windows and watermarking to prevent state bloat.
* **Task 2: Point-in-Time Z-Score Checks:** Computes dynamic stateless standard deviations on incoming records to flag instantaneous structural shifts (Z > 3.5).
* **Task 3: Vectorized Isolation Forest:** Utilizes PySpark `mapInPandas` backed by Apache Arrow to execute Scikit-Learn's multivariate `IsolationForest` natively on micro-batches, avoiding standard JVM/Python serialization bottlenecks.

---

## 📂 Repository Structure

```text
sentinel-stream/
├── config/                       # Centralized parameter definitions
├── deployments/                  # Multi-container cluster layout
│   ├── docker-compose.yml        # Kafka, MinIO, ClickHouse, Grafana infra
│   └── init-infra.sh             # Automatic bucket and topic provisioner
├── src/                          # Application source code
│   ├── producer/                 # Telemetry synthesis and ingestion
│   │   ├── generator.py          # Synthetic IoT stream generator
│   │   └── dlq_consumer.py       # S3-Sink anomaly log archiver
│   └── streaming/                # PySpark Core Stream Engine
│       ├── main.py               # Application orchestration layer
│       ├── schemas.py            # Strict payload structural models
│       └── tasks/                # Independent analytical steps
│           ├── spc_limits.py     # Sliding window baseline boundaries
│           ├── z_score.py        # Stateless point outlier filtering
│           └── isolation_forest.py # Sklearn mapInPandas integration
├── storage/                      # Database target structures
│   └── clickhouse_schema.sql     # ReplacingMergeTree timeseries layouts
└── Makefile                      # Simplified pipeline orchestration CLI
```

---

## 🚀 Local Quickstart Guide

### Prerequisites
* Docker & Docker Compose
* Python 3.11+
* Apache Spark 3.5+ (configured locally or matching host parameters)

### 1. Provision Infrastructure
Bring up the localized cluster. The integrated `init-infra` container will execute automatically to configure topics and S3 storage instances:
```bash
make infra-up
# Or manually: docker-compose -f deployments/docker-compose.yml up -d
```

### 2. Prepare Databases
Initialize the target analytical definitions within your running ClickHouse instance:
```bash
docker exec -i sentinel-clickhouse clickhouse-client --queries-file /storage/clickhouse_schema.sql
```

### 3. Initialize the Stream Engine
Launch the PySpark pipeline. Ensure you pass the required Apache Spark Kafka processing extensions:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 src/streaming/main.py
```

### 4. Start Telemetry Simulators
Open two new terminal splits to stream active telemetry traffic and manage DLQ archival flows:
```bash
# Tab A: Spin up continuous IoT stream simulation (injects randomized anomaly shifts)
python src/producer/generator.py

# Tab B: Run the S3 Archive consumer to drain dead letter events down to Object Storage
python src/producer/dlq_consumer.py
```

---

## 📊 Infrastructure Layout & Port Map

| Component | Service | External Host Port | Purpose |
| :--- | :--- | :--- | :--- |
| **Apache Kafka** | Broker Core | `9094` | Stream ingestion data highway |
| **Kafka UI** | Dashboard | `8080` | Monitoring partition queues and consumer lag |
| **MinIO** | S3 API / Console | `9000` / `9001` | Hive-partitioned cold storage anomaly logs |
| **ClickHouse** | OLAP Server | `8123` / `9000` | Compressed, time-series telemetry store |
| **Grafana** | Observability UI | `3000` | Real-time dashboards visualizing control limits |

---

## 💡 Production Architecture Considerations

### 🪣 Hive-Style S3 Partitioning
The DLQ archiver pushes filtered event structures into MinIO using a highly organized temporal directory hierarchy:
`s3://sentinel-dlq-archive/year=YYYY/month=MM/day=DD/device_id/metric_alert_timestamp.json`
This ensures tools like **AWS Athena** or **Snowflake External Tables** can evaluate anomalous states without executing expensive global bucket scans.

### 🛡️ State Management & Watermarking
To circumvent unbounded memory state growth during continuous rolling group operations, strict `.withWatermark("timestamp", "10 minutes")` expressions manage historical baseline data, permitting the engine to safely evict tracking states for late-arriving events.

### 📉 ClickHouse Engine Compression
Telemetry sinks exploit the `ReplacingMergeTree` table engine ordered by `(metric_name, device_id, timestamp)` alongside `LowCardinality(String)` columns. This layout allows for high-ratio data compression on repetitive keys while prioritizing index sweeps during visualization queries.

---

## 📜 License
This architecture is open-source software licensed under the [MIT License](https://github.com/Logic-HQ/sentinel-stream-spc/blob/main/LICENSE).
