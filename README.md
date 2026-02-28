# Kafka → Airflow → PostgreSQL Streaming Pipeline

Production-ready streaming data pipeline that consumes events from **Apache Kafka**, applies validation and transformation via a clean Python layer, and loads results into **PostgreSQL** — all orchestrated by **Apache Airflow**.

---

## Architecture

```
┌──────────────┐    ┌─────────────────────────────────────────────┐    ┌────────────────┐
│              │    │              Apache Airflow DAG               │    │                │
│    Kafka     │───▶│  consume_kafka_events → transform_events     │───▶│  PostgreSQL    │
│   (source)   │    │            → load_to_postgres                │    │  events table  │
│              │    │            → pipeline_health_check           │    │                │
└──────────────┘    └─────────────────────────────────────────────┘    └────────────────┘
```

### Component overview

| Layer | Module | Responsibility |
|---|---|---|
| **Consumer** | `src/consumers/kafka_consumer.py` | Poll Kafka, manual offset commit, dead-letter routing |
| **Transformer** | `src/transformers/event_transformer.py` | Schema validation, normalisation, payload hashing |
| **Loader** | `src/loaders/postgres_loader.py` | Batch upsert via `execute_values`, connection pool, retry |
| **Config** | `src/utils/config.py` | Pydantic-settings — 12-factor, type-safe env vars |
| **Logger** | `src/utils/logger.py` | Structured JSON logs via structlog |
| **DAG** | `dags/kafka_consumer_dag.py` | Airflow task graph, XCom data flow, SLA health check |

---

## Quick start

### 1 — Clone and configure

```bash
git clone https://github.com/<your-org>/kafka-airflow-pipeline.git
cd kafka-airflow-pipeline
cp .env.example .env
# Edit .env with your Kafka brokers, PostgreSQL creds, and Airflow keys
```

### 2 — Start the stack (Docker Compose)

```bash
docker compose -f docker/docker-compose.yml up -d
```

Services launched:

| Service | URL / Port |
|---|---|
| Airflow Webserver | http://localhost:8080 (admin / admin) |
| Kafka | localhost:9092 |
| PostgreSQL | localhost:5432 |

### 3 — Apply database migrations

Migrations run automatically on first boot via `docker-entrypoint-initdb.d`.
To run manually:

```bash
psql -h localhost -U $POSTGRES_USER -d $POSTGRES_DB \
     -f migrations/001_create_events_table.sql
```

### 4 — Produce test events

```bash
# Install kafkacat / kcat
echo '{"event_id":"e1","event_type":"page_view","payload":{"url":"/home"}}' \
  | kcat -P -b localhost:9092 -t events
```

### 5 — Trigger the DAG

Either wait for the 5-minute schedule, or trigger manually:

```bash
airflow dags trigger kafka_to_postgres_pipeline
```

---

## Local development

```bash
# Create virtual environment
python -m venv .venv && source .venv/bin/activate

# Install all deps
pip install -r requirements-dev.txt

# Run unit tests with coverage
pytest tests/ -v --cov=src --cov-report=term-missing

# Lint
ruff check src/ dags/ tests/

# Format
ruff format src/ dags/ tests/

# Type check
mypy src/ dags/
```

---

## Configuration reference

All settings are read from environment variables (or `.env`).

| Variable | Required | Default | Description |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | ✅ | — | Comma-separated broker list |
| `KAFKA_TOPIC` | ✅ | — | Source topic name |
| `KAFKA_GROUP_ID` | | `airflow-pipeline-group` | Consumer group ID |
| `KAFKA_MAX_RECORDS_PER_RUN` | | `1000` | Max records per DAG run |
| `POSTGRES_HOST` | | `localhost` | DB host |
| `POSTGRES_PORT` | | `5432` | DB port |
| `POSTGRES_DB` | ✅ | — | Database name |
| `POSTGRES_USER` | ✅ | — | DB user |
| `POSTGRES_PASSWORD` | ✅ | — | DB password |
| `POSTGRES_TARGET_TABLE` | | `events` | Destination table |
| `LOG_LEVEL` | | `INFO` | Logging level |

---

## Pipeline guarantees

- **At-least-once delivery** — Kafka offsets committed only after successful batch collection.
- **Idempotent writes** — PostgreSQL upsert on `event_id`; duplicate messages update the row instead of creating duplicates.
- **Payload integrity** — SHA-256 hash stored alongside every record for change detection.
- **SLA enforcement** — Health-check task fails the DAG run if the load/consume drop rate exceeds 20%.
- **Exponential backoff** — Airflow task retries with backoff (3 retries, up to 30 min).
- **Connection pooling** — `ThreadedConnectionPool` limits DB connections; configurable min/max.

---

## Project structure

```
kafka-airflow-pipeline/
├── dags/
│   └── kafka_consumer_dag.py       # Airflow DAG definition
├── src/
│   ├── consumers/
│   │   └── kafka_consumer.py       # Kafka consumer
│   ├── transformers/
│   │   └── event_transformer.py    # Validation & normalisation
│   ├── loaders/
│   │   └── postgres_loader.py      # PostgreSQL batch upsert
│   └── utils/
│       ├── config.py               # Pydantic settings
│       └── logger.py               # Structured logger
├── tests/
│   ├── test_consumer.py
│   ├── test_transformer.py
│   └── test_loader.py
├── migrations/
│   └── 001_create_events_table.sql
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml
├── .github/workflows/
│   └── ci.yml                      # CI/CD pipeline
├── pyproject.toml                  # Tool config (ruff, mypy, pytest)
├── requirements.txt
├── requirements-dev.txt
├── .env.example
└── README.md
```

---

## CI/CD

GitHub Actions workflow (`.github/workflows/ci.yml`) runs on every push / PR:

1. **Lint** — Ruff + mypy
2. **Unit tests** — pytest with 80% coverage gate
3. **Integration tests** — spins up a real PostgreSQL service container
4. **Build & push** — Docker image to GHCR on merge to `main`

---

## Extending the pipeline

**Add a new event schema field** → Update `_SCHEMA` dict in `event_transformer.py` and add the column to `001_create_events_table.sql` plus `_COLUMNS` in `postgres_loader.py`.

**Add a new Kafka topic** → Duplicate the DAG or parameterise it with `dag_run.conf`.

**Scale out** → Switch Airflow executor to `CeleryExecutor` or `KubernetesExecutor` and add more Kafka partitions.

---

## License

MIT
