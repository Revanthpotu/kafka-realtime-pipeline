# Real-Time Data Pipeline with Apache Kafka

A production-style real-time data pipeline that streams e-commerce events through Apache Kafka, validates and filters data using a stream processor, and delivers clean data to AWS S3 via Kafka Connect — all orchestrated with Docker Compose.

## Architecture

```
                    ┌──────────────┐     ┌──────────────┐
                    │  Zookeeper   │◄───►│ Kafka Broker │
                    │  Port 2181   │     │ Port 9092    │
                    └──────────────┘     └──────────────┘
                                               │
                                               ▼
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│   Python     │    │  raw_events  │    │   Stream     │    │ clean_events │    │    Kafka     │
│  Producer    │───►│   (Bronze)   │───►│  Processor   │───►│   (Silver)   │───►│   Connect    │
│              │    │  3 Partitions│    │  Validates   │    │  3 Partitions│    │  S3 Sink     │
└──────────────┘    └──────────────┘    │  & Filters   │    └──────────────┘    └──────┬───────┘
                                        └──────────────┘                               │
  ⚡ 1 event/sec      📦 All events       🔍 5 checks        ✨ Clean only              ▼
  ~25% invalid        valid + invalid      ~25% dropped       ~75% forwarded     ┌──────────────┐
                                                                                 │  Amazon S3   │
  ┌──────────────┐                                                               │  JSON files  │
  │  Kafka UI    │                                                               │  us-east-1   │
  │  Port 9090   │                                                               └──────┬───────┘
  └──────────────┘                                                                      │
                                                                                        ▼
                                                                                 ┌──────────────┐
                                                                                 │  Snowflake   │
                                                                                 │  (Planned)   │
                                                                                 └──────────────┘
```

**Medallion Architecture:** Bronze (raw data) → Silver (validated data) → Gold (analytics — planned)

## Tech Stack

| Technology | Purpose |
|---|---|
| Apache Kafka | Distributed event streaming |
| Apache Zookeeper | Kafka cluster coordination |
| Kafka Connect | S3 Sink Connector for data export |
| Python | Producer & Stream Processor |
| Docker Compose | Infrastructure as code (4 containers) |
| AWS S3 | Cloud storage for staging |
| Kafka UI | Real-time monitoring dashboard |

## Project Structure

```
kafka-project/
├── docker-compose.yml         # Infrastructure: Zookeeper, Kafka, Connect, UI
├── producer.py                # Generates fake e-commerce events
├── stream_processor.py        # Validates and filters events
├── create_s3_connector.sh     # Creates S3 Sink Connector via REST API
├── requirements.txt           # Python dependencies
├── .gitignore
└── README.md
```

## How It Works

### 1. Event Generation (Bronze Layer)

`producer.py` generates realistic e-commerce events every second:

- **3 event types:** PAGE_VIEW, ADD_TO_CART, PURCHASE
- **5 simulated customers:** CUST_1 through CUST_5
- **~25% intentionally invalid** — simulates real-world dirty data (missing customer_id, negative amounts, invalid event types, missing currency)
- **Message key:** `customer_id` — ensures all events for the same customer go to the same partition, preserving per-customer ordering

```json
{
  "event_id": "a1b2c3d4-5678-90ab-cdef-1234567890ab",
  "customer_id": "CUST_3",
  "event_type": "PURCHASE",
  "amount": 249.99,
  "currency": "USD",
  "event_timestamp": "2026-02-15T14:30:45.123456",
  "is_valid": true,
  "invalid_field": null
}
```

### 2. Stream Processing (Silver Layer)

`stream_processor.py` acts as both a Kafka consumer and producer:

- **Consumes** from `raw_events` topic
- **Validates** each event against 5 business rules:
  - `customer_id` must exist
  - `event_type` must be PAGE_VIEW, ADD_TO_CART, or PURCHASE
  - `amount` must be greater than 0
  - `currency` must exist
  - `is_valid` flag must be true
- **Forwards** valid events to `clean_events` topic
- **Drops** invalid events (~25% of total)
- Uses **manual offset commits** for at-least-once delivery semantics

### 3. Data Export (Staging Layer)

Kafka Connect with S3 Sink Connector:

- Reads from `clean_events` topic automatically
- Batches **10 messages per file** (configurable via `flush.size`)
- Uploads JSON files to S3 **every 60 seconds** or when batch is full
- Organizes files by partition: `topics/clean_events/partition=0/`
- Zero custom code — just JSON configuration

### 4. Analytics (Gold Layer — Planned)

- Snowpipe auto-detects new S3 files via SQS notifications
- Loads into Snowflake Silver tables
- SQL transformations create Gold analytics tables (customer revenue, daily metrics)

## Setup & Installation

### Prerequisites

- Docker Desktop installed and running
- Python 3.8+
- AWS account with S3 bucket (free tier works)

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/kafka-realtime-pipeline.git
cd kafka-realtime-pipeline
```

### 2. Create Python virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Start infrastructure

```bash
docker compose up -d
```

Wait 2-3 minutes for Kafka Connect to initialize. Verify:

```bash
docker ps
```

You should see 4 containers: `zookeeper`, `kafka`, `kafka-connect`, `kafka-ui`.

### 4. Create Kafka topics

```bash
docker exec -it kafka kafka-topics \
  --create --topic raw_events \
  --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092

docker exec -it kafka kafka-topics \
  --create --topic clean_events \
  --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 5. Configure S3 connector

Edit `create_s3_connector.sh` and replace:
- `s3.bucket.name` with your S3 bucket name
- `aws.access.key.id` with your AWS access key
- `aws.secret.access.key` with your AWS secret key

```bash
bash create_s3_connector.sh
```

### 6. Run the pipeline

Terminal 1 — Start the producer:
```bash
python3 producer.py
```

Terminal 2 — Start the stream processor:
```bash
python3 stream_processor.py
```

### 7. Monitor

- **Kafka UI:** http://localhost:9090 — view topics, messages, consumer groups
- **AWS S3 Console:** check your bucket for JSON files under `topics/clean_events/`

## Key Design Decisions

| Decision | Why |
|---|---|
| **customer_id as message key** | Guarantees ordering per customer via consistent partition routing: `hash(key) % partitions` |
| **Manual offset commits** | At-least-once delivery — process first, commit after. Never lose a message. |
| **Separate Bronze & Silver topics** | Raw data preserved for replay. If validation logic has a bug, fix and reprocess from raw_events. |
| **Kafka Connect over custom script** | Production standard. Handles offsets, retries, batching automatically. Zero code to maintain. |
| **Zookeeper mode** | Understand traditional architecture. Most production clusters still use Zookeeper (KRaft migration ongoing). |
| **25% invalid events** | Simulates real-world messy data. Demonstrates data quality handling in streaming pipelines. |

## Production Improvements

If deploying this to production, I would add:

- **Avro + Schema Registry** instead of JSON — smaller messages, schema enforcement, evolution support
- **Replication factor 3** across multiple brokers for fault tolerance
- **Dead letter queue** — send failed events to a separate topic instead of dropping them
- **Monitoring** with Prometheus + Grafana — track consumer lag, broker health, throughput
- **Exactly-once semantics** using Kafka's transactional API
- **Parquet format** in S3 instead of JSON — 90% smaller, faster for analytics
- **Snowflake Snowpipe** for automatic S3-to-warehouse loading
- **SASL/SSL** for authentication and encryption

## Useful Commands

```bash
# Check running containers
docker ps

# View Kafka topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Check consumer group lag
docker exec -it kafka kafka-consumer-groups \
  --describe --group silver-stream-processor \
  --bootstrap-server localhost:9092

# Check Kafka Connect connector status
curl http://localhost:8083/connectors/s3-sink-clean-events/status | python3 -m json.tool

# Explore Zookeeper
docker exec -it zookeeper zookeeper-shell localhost:2181
# Then: ls /brokers/ids
# Then: ls /brokers/topics

# Stop everything
docker compose down
```

## License

MIT
