"""
Kafka → PostgreSQL Streaming Pipeline DAG
Orchestrates event consumption, transformation, and loading via Airflow.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

# ── default args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}

# ── task callables ────────────────────────────────────────────────────────────

def consume_kafka_events(**context):
    """Pull events from Kafka and push raw records to XCom."""
    from src.consumers.kafka_consumer import KafkaEventConsumer
    from src.utils.config import settings
    from src.utils.logger import get_logger

    log = get_logger(__name__)
    log.info("Starting Kafka consumption for execution_date=%s", context["ds"])

    consumer = KafkaEventConsumer(
        bootstrap_servers=settings.kafka.bootstrap_servers,
        topic=settings.kafka.topic,
        group_id=settings.kafka.group_id,
        poll_timeout_s=settings.kafka.poll_timeout_s,
        max_records=settings.kafka.max_records_per_run,
    )

    records = consumer.consume()
    log.info("Consumed %d raw records", len(records))
    context["ti"].xcom_push(key="raw_records", value=records)
    return len(records)


def transform_events(**context):
    """Validate and transform raw Kafka records."""
    from src.transformers.event_transformer import EventTransformer
    from src.utils.logger import get_logger

    log = get_logger(__name__)
    raw_records = context["ti"].xcom_pull(key="raw_records", task_ids="consume_kafka_events")

    if not raw_records:
        log.warning("No records received — skipping transform.")
        context["ti"].xcom_push(key="transformed_records", value=[])
        return 0

    transformer = EventTransformer()
    transformed, skipped = transformer.transform_batch(raw_records)

    log.info("Transformed %d records | Skipped %d invalid", len(transformed), skipped)
    context["ti"].xcom_push(key="transformed_records", value=transformed)
    return len(transformed)


def load_to_postgres(**context):
    """Upsert transformed records into PostgreSQL."""
    from src.loaders.postgres_loader import PostgresLoader
    from src.utils.config import settings
    from src.utils.logger import get_logger

    log = get_logger(__name__)
    records = context["ti"].xcom_pull(key="transformed_records", task_ids="transform_events")

    if not records:
        log.warning("No transformed records to load.")
        return 0

    loader = PostgresLoader(dsn=settings.postgres.dsn)
    inserted, updated = loader.upsert(records, table=settings.postgres.target_table)

    log.info("Postgres load complete — inserted=%d  updated=%d", inserted, updated)
    return inserted + updated


def pipeline_health_check(**context):
    """Emit pipeline metrics and assert SLA compliance."""
    from src.utils.logger import get_logger

    log = get_logger(__name__)
    consumed = context["ti"].xcom_pull(task_ids="consume_kafka_events") or 0
    loaded = context["ti"].xcom_pull(task_ids="load_to_postgres") or 0

    log.info("Pipeline summary — consumed=%d  loaded=%d", consumed, loaded)

    # Alert if drop rate > 20 %
    if consumed > 0 and (loaded / consumed) < 0.80:
        raise ValueError(
            f"High record drop rate: consumed={consumed} loaded={loaded}. "
            "Investigate transformer skips."
        )


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="kafka_to_postgres_pipeline",
    description="Streaming pipeline: Kafka events → transform → PostgreSQL",
    default_args=default_args,
    schedule_interval="*/5 * * * *",   # every 5 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["streaming", "kafka", "postgres"],
) as dag:

    start = EmptyOperator(task_id="start")

    consume = PythonOperator(
        task_id="consume_kafka_events",
        python_callable=consume_kafka_events,
    )

    transform = PythonOperator(
        task_id="transform_events",
        python_callable=transform_events,
    )

    load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    health = PythonOperator(
        task_id="pipeline_health_check",
        python_callable=pipeline_health_check,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)

    start >> consume >> transform >> load >> health >> end
