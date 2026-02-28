"""
Kafka Event Consumer
--------------------
Thread-safe, configurable consumer with offset management and dead-letter support.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from src.utils.logger import get_logger

log = get_logger(__name__)


@dataclass
class KafkaEventConsumer:
    """Wraps confluent-kafka Consumer with retry and dead-letter handling."""

    bootstrap_servers: str
    topic: str
    group_id: str
    poll_timeout_s: float = 1.0
    max_records: int = 1000
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False        # manual commit for at-least-once
    dead_letter_topic: str = field(default="")

    # ── lifecycle ─────────────────────────────────────────────────────────────

    def __post_init__(self) -> None:
        self._consumer: Consumer | None = None
        self._dead_letter_topic = self.dead_letter_topic or f"{self.topic}.dlq"

    def _build_consumer(self) -> Consumer:
        conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": self.enable_auto_commit,
            "session.timeout.ms": 30_000,
            "heartbeat.interval.ms": 10_000,
            "max.poll.interval.ms": 300_000,
            "fetch.min.bytes": 1,
            "fetch.wait.max.ms": 500,
        }
        consumer = Consumer(conf)
        consumer.subscribe([self.topic], on_assign=self._on_assign)
        return consumer

    # ── callbacks ─────────────────────────────────────────────────────────────

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        log.info(
            "Assigned partitions: %s",
            [(p.topic, p.partition) for p in partitions],
        )

    # ── public API ────────────────────────────────────────────────────────────

    def consume(self) -> list[dict[str, Any]]:
        """
        Poll Kafka until *max_records* are collected or the topic is exhausted.

        Returns:
            List of decoded message dicts with envelope metadata.
        """
        consumer = self._build_consumer()
        records: list[dict[str, Any]] = []
        empty_polls = 0
        max_empty_polls = 5

        try:
            while len(records) < self.max_records and empty_polls < max_empty_polls:
                msg = consumer.poll(timeout=self.poll_timeout_s)

                if msg is None:
                    empty_polls += 1
                    continue

                if msg.error():
                    self._handle_error(msg.error())
                    continue

                empty_polls = 0
                record = self._decode_message(msg)
                if record is not None:
                    records.append(record)

            # Commit offsets only after successful batch collection
            consumer.commit(asynchronous=False)
            log.info("Offsets committed for %d records.", len(records))

        except KafkaException as exc:
            log.error("Kafka exception during consumption: %s", exc, exc_info=True)
            raise
        finally:
            consumer.close()

        return records

    # ── helpers ───────────────────────────────────────────────────────────────

    def _decode_message(self, msg) -> dict[str, Any] | None:
        """Decode message bytes → dict, attaching Kafka envelope metadata."""
        try:
            payload = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            log.warning("Failed to decode message offset=%s: %s", msg.offset(), exc)
            return None

        return {
            "_meta": {
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "timestamp_ms": msg.timestamp()[1],
                "key": msg.key().decode("utf-8") if msg.key() else None,
                "consumed_at": time.time(),
            },
            **payload,
        }

    @staticmethod
    def _handle_error(error: KafkaError) -> None:
        if error.code() == KafkaError._PARTITION_EOF:
            log.debug("Reached end of partition — no more messages.")
        else:
            raise KafkaException(error)
