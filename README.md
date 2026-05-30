# 🚀 High-Throughput Event Streaming & Analytics Pipeline

> A production-grade, real-time user activity tracking and recommendation pipeline — inspired by ByteDance/TikTok's data infrastructure. Built entirely with **free & open-source** software.

---

## 🏗️ Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                        HIGH-THROUGHPUT EVENT STREAMING PIPELINE                      │
│                     (TikTok-Scale User Activity & Recommendation)                    │
└─────────────────────────────────────────────────────────────────────────────────────┘

  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
  │   Mobile /   │     │   Mobile /   │     │   Mobile /   │     │   Mobile /   │
  │  Web Client  │     │  Web Client  │     │  Web Client  │     │  Web Client  │
  └──────┬───────┘     └──────┬───────┘     └──────┬───────┘     └──────┬───────┘
         │                    │                    │                    │
         └────────────────────┴────────────────────┴────────────────────┘
                                        │
                               [HTTP / gRPC Events]
                                        │
                                        ▼
                          ┌─────────────────────────┐
                          │    Event Producer API    │
                          │   (Python FastAPI App)   │
                          │  - Validates events      │
                          │  - Batches & serializes  │
                          └────────────┬────────────┘
                                       │
                              [Kafka Protocol]
                                       │
         ┌─────────────────────────────▼──────────────────────────────┐
         │                    Apache Kafka Cluster                      │
         │                  (Storage-Compute Separated)                 │
         │  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐ │
         │  │  user-activity  │  │  user-sessions  │  │page-views   │ │
         │  │    (topic)      │  │    (topic)      │  │  (topic)    │ │
         │  │  partitions=12  │  │  partitions=6   │  │partitions=6 │ │
         │  └─────────────────┘  └─────────────────┘  └─────────────┘ │
         │  ┌─────────────────┐  ┌─────────────────┐                  │
         │  │  recommendations│  │  error-events   │                  │
         │  │    (topic)      │  │    (topic)      │                  │
         │  └─────────────────┘  └─────────────────┘                  │
         └───────┬──────────────────────┬──────────────────────────────┘
                 │                      │
    ┌────────────▼──────────┐  ┌────────▼──────────────────────────────┐
    │   Apache Flink        │  │       Kafka Connect                   │
    │  (Stream Processing)  │  │  (Sink Connector to ClickHouse/PG)    │
    │                       │  └───────────────┬───────────────────────┘
    │  ┌─────────────────┐  │                  │
    │  │ Aggregation Job │  │          ┌───────▼──────────────────┐
    │  │ - Count views   │  │          │      ClickHouse           │
    │  │ - Session window│  │          │  (Analytical Storage)     │
    │  │ - Anomaly detect│  │          │  - Raw events table       │
    │  └────────┬────────┘  │          │  - Pre-aggregated MVs     │
    │           │           │          │  - Time-series queries    │
    │  ┌────────▼────────┐  │          └──────────────────────────┘
    │  │Recommendation   │  │
    │  │Engine Job       │  │          ┌──────────────────────────┐
    │  │- Collab filter  │  │          │      PostgreSQL           │
    │  │- Content-based  │  │          │  (Operational Storage)    │
    │  └────────┬────────┘  │          │  - User profiles         │
    └───────────┼───────────┘          │  - Content metadata      │
                │                      │  - Recommendation results│
                │                      └──────────────────────────┘
                │
    ┌───────────▼───────────┐
    │       Redis           │
    │   (Caching Layer)     │
    │  - Hot user sessions  │
    │  - Recommendation cache│
    │  - Rate limiting       │
    │  - Leaderboards (ZSet) │
    └───────────────────────┘
                │
    ┌───────────▼───────────────────────────────────┐
    │            Grafana + Prometheus                │
    │         (Observability Dashboard)              │
    │  - Kafka consumer lag metrics                  │
    │  - Flink job throughput (events/sec)           │
    │  - Redis hit/miss rates                        │
    │  - ClickHouse query latency                    │
    └───────────────────────────────────────────────┘
```

---

## 🧩 Storage-Compute Separation Design

```
┌─────────────────────────────────────────────────────────┐
│              COMPUTE LAYER (Stateless / Scalable)        │
│  ┌────────────┐  ┌────────────┐  ┌────────────────────┐ │
│  │  Producer  │  │   Flink    │  │  Query API Service │ │
│  │  Services  │  │  Workers   │  │  (FastAPI + Redis) │ │
│  └────────────┘  └────────────┘  └────────────────────┘ │
└─────────────────────────────────────────────────────────┘
                         │  Scale independently ↕
┌─────────────────────────────────────────────────────────┐
│               STORAGE LAYER (Persistent / Durable)       │
│  ┌────────────┐  ┌────────────┐  ┌────────────────────┐ │
│  │   Kafka    │  │ ClickHouse │  │    PostgreSQL      │ │
│  │  (Stream)  │  │(Analytics) │  │  (Operational DB)  │ │
│  └────────────┘  └────────────┘  └────────────────────┘ │
│                  ┌────────────┐                          │
│                  │   Redis    │                          │
│                  │  (Cache)   │                          │
│                  └────────────┘                          │
└─────────────────────────────────────────────────────────┘
```

---

## 🛠️ Tech Stack (100% Free & Open Source)

| Component         | Technology           | Purpose                              |
|-------------------|----------------------|--------------------------------------|
| **Message Broker**| Apache Kafka         | High-throughput event ingestion      |
| **Stream Process**| Apache Flink         | Real-time aggregations & enrichment  |
| **Hot Cache**     | Redis 7              | Session cache, recommendations       |
| **Analytics DB**  | ClickHouse           | OLAP queries on billions of events   |
| **Operational DB**| PostgreSQL 15        | User profiles, content metadata      |
| **Monitoring**    | Prometheus + Grafana | Metrics, dashboards, alerting        |
| **Load Testing**  | Locust               | Simulate thousands of req/sec        |
| **Orchestration** | Docker Compose / K8s | Single-command cluster deployment    |
| **Language**      | Python 3.11          | Producer, consumer, API services     |

---

## 🚀 Quick Start

### Prerequisites
- Docker Desktop (free) — https://www.docker.com/products/docker-desktop
- Docker Compose v2+
- Python 3.11+ (for load testing & local scripts)
- 8GB+ RAM recommended for full stack

### 1. Clone & Start the Full Cluster

```bash
git clone <your-repo-url>
cd high-throughput-event-streaming

# Start all services (Kafka, Flink, Redis, ClickHouse, Postgres, Grafana)
docker compose up -d

# Verify all services are healthy
docker compose ps
```

### 2. Initialize Kafka Topics & Schemas

```bash
./scripts/init-kafka-topics.sh
```

### 3. Start the Event Producer

```bash
cd producer
pip install -r requirements.txt
python main.py
```

### 4. Start the Flink Processing Job

```bash
cd flink-jobs
# Submit the job to the Flink cluster
docker exec -it flink-jobmanager flink run -py /opt/flink/jobs/activity_processor.py
```

### 5. Run Load Tests

```bash
cd load-testing
pip install -r requirements.txt

# Simulate 1,000 concurrent users ramping to 5,000 req/sec
locust -f locustfile.py --host=http://localhost:8000 --users=1000 --spawn-rate=100 --headless -t 2m
```

### 6. Open Dashboards

| Service            | URL                        | Credentials        |
|--------------------|----------------------------|--------------------|
| Kafka UI           | http://localhost:8080      | (no auth)          |
| Flink Dashboard    | http://localhost:8081      | (no auth)          |
| Grafana            | http://localhost:3000      | admin / admin      |
| ClickHouse UI      | http://localhost:8123/play | default / (no pw)  |

---

## 📂 Project Structure

```
.
├── README.md
├── docker-compose.yml                 # Full cluster: Kafka, Flink, Redis, ClickHouse, PG
├── .env                               # Environment variables
│
├── producer/                          # Event ingestion service
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                        # FastAPI producer app
│   ├── event_schemas.py               # Pydantic event models
│   └── kafka_producer.py              # Kafka client wrapper
│
├── flink-jobs/                        # Stream processing jobs
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── activity_processor.py          # Main Flink job
│   └── recommendation_engine.py       # Real-time recommendation job
│
├── consumer/                          # Kafka consumers / sinks
│   ├── clickhouse_sink.py             # Sink events to ClickHouse
│   └── redis_cache_updater.py         # Update Redis caches
│
├── analytics/                         # ClickHouse schemas & queries
│   ├── schema.sql                     # Table definitions + materialized views
│   └── sample_queries.sql             # Example OLAP queries
│
├── load-testing/                      # Locust load tests
│   ├── requirements.txt
│   └── locustfile.py
│
├── scripts/                           # Utility scripts
│   ├── init-kafka-topics.sh
│   └── seed-postgres.sql
│
├── k8s/                               # Kubernetes manifests
│   ├── kafka/
│   ├── flink/
│   ├── redis/
│   ├── clickhouse/
│   └── postgres/
│
└── monitoring/                        # Prometheus & Grafana configs
    ├── prometheus.yml
    └── grafana/
        └── dashboards/
            └── streaming-pipeline.json
```

---

## 📊 Performance Targets

| Metric                        | Target                    |
|-------------------------------|---------------------------|
| Event ingestion throughput    | > 50,000 events/sec       |
| Kafka end-to-end latency      | < 50ms (p99)              |
| Flink processing latency      | < 200ms (p99)             |
| Redis cache hit rate          | > 95%                     |
| ClickHouse query latency      | < 1s for billion-row scans|

---

## 🔑 Key Design Decisions

1. **Kafka partitioning by `user_id`** — ensures ordered processing per user while enabling parallelism
2. **Flink windowed aggregations** — 1-min tumbling windows for real-time dashboards, 5-min for recommendations
3. **Redis sorted sets** — O(log N) leaderboard updates for trending content
4. **ClickHouse MergeTree + materialized views** — pre-aggregate heavy queries at write time
5. **Storage-Compute Separation** — Kafka (stream storage), ClickHouse (analytical storage), and Flink (compute) scale independently
