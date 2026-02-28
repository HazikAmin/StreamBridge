# ─────────────────────────────────────────────────────────────────────────────
# Multi-stage build — keeps final image lean
# ─────────────────────────────────────────────────────────────────────────────

ARG PYTHON_VERSION=3.11
ARG AIRFLOW_VERSION=2.9.1

# ── Stage 1: dependency builder ───────────────────────────────────────────────
FROM python:${PYTHON_VERSION}-slim AS builder

WORKDIR /build

# System deps needed to compile psycopg2 / confluent-kafka
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
        librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --prefix=/install --no-cache-dir -r requirements.txt


# ── Stage 2: runtime ──────────────────────────────────────────────────────────
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        librdkafka1 \
    && rm -rf /var/lib/apt/lists/*

# Copy installed packages from builder
COPY --from=builder /install /usr/local

USER airflow

# Copy project source
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root src/  /opt/airflow/src/

ENV PYTHONPATH=/opt/airflow \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

LABEL org.opencontainers.image.title="kafka-airflow-pipeline" \
      org.opencontainers.image.description="Kafka → Airflow → PostgreSQL streaming pipeline"
