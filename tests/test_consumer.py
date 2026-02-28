"""Tests for KafkaEventConsumer."""

from __future__ import annotations

import json
import time
from unittest.mock import MagicMock, patch

import pytest

from src.consumers.kafka_consumer import KafkaEventConsumer


# ── fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def consumer():
    return KafkaEventConsumer(
        bootstrap_servers="localhost:9092",
        topic="test-topic",
        group_id="test-group",
        poll_timeout_s=0.1,
        max_records=5,
    )


def _make_msg(payload: dict, offset: int = 0, key: str | None = None) -> MagicMock:
    msg = MagicMock()
    msg.error.return_value = None
    msg.value.return_value = json.dumps(payload).encode()
    msg.key.return_value = key.encode() if key else None
    msg.offset.return_value = offset
    msg.partition.return_value = 0
    msg.topic.return_value = "test-topic"
    msg.timestamp.return_value = (1, int(time.time() * 1000))
    return msg


# ── tests ─────────────────────────────────────────────────────────────────────

class TestKafkaEventConsumer:

    def test_decode_valid_message(self, consumer):
        msg = _make_msg({"event_id": "abc", "event_type": "click"}, offset=42, key="user-1")
        result = consumer._decode_message(msg)

        assert result is not None
        assert result["event_id"] == "abc"
        assert result["_meta"]["offset"] == 42
        assert result["_meta"]["key"] == "user-1"

    def test_decode_invalid_json_returns_none(self, consumer):
        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = b"not-json"
        msg.offset.return_value = 0

        result = consumer._decode_message(msg)
        assert result is None

    @patch("src.consumers.kafka_consumer.Consumer")
    def test_consume_returns_records(self, mock_consumer_cls, consumer):
        payloads = [{"event_id": f"id-{i}", "event_type": "view"} for i in range(3)]
        messages = [_make_msg(p, offset=i) for i, p in enumerate(payloads)]
        # After 3 real messages return None 5 times to trigger empty_polls exit
        side_effects = messages + [None] * 5

        mock_instance = MagicMock()
        mock_consumer_cls.return_value = mock_instance
        mock_instance.poll.side_effect = side_effects

        records = consumer.consume()

        assert len(records) == 3
        mock_instance.commit.assert_called_once_with(asynchronous=False)
        mock_instance.close.assert_called_once()

    @patch("src.consumers.kafka_consumer.Consumer")
    def test_consume_respects_max_records(self, mock_consumer_cls, consumer):
        consumer.max_records = 2
        payloads = [{"event_id": f"id-{i}", "event_type": "click"} for i in range(10)]
        messages = [_make_msg(p, offset=i) for i, p in enumerate(payloads)]

        mock_instance = MagicMock()
        mock_consumer_cls.return_value = mock_instance
        mock_instance.poll.side_effect = messages

        records = consumer.consume()
        assert len(records) == 2
