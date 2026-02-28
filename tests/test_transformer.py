"""Tests for EventTransformer."""

from __future__ import annotations

import json

import pytest

from src.transformers.event_transformer import EventTransformer


@pytest.fixture
def transformer():
    return EventTransformer()


def _valid_record(**overrides) -> dict:
    base = {
        "_meta": {"topic": "events", "partition": 0, "offset": 1, "timestamp_ms": 0},
        "event_id": "evt-001",
        "event_type": "Page View",
        "user_id": "user-42",
        "payload": {"url": "/home", "referrer": "google.com"},
        "occurred_at": "2024-03-01T12:00:00",
    }
    base.update(overrides)
    return base


class TestEventTransformer:

    def test_transform_valid_record(self, transformer):
        record = _valid_record()
        results, skipped = transformer.transform_batch([record])

        assert skipped == 0
        assert len(results) == 1
        r = results[0]
        assert r["event_id"] == "evt-001"
        assert r["event_type"] == "page view"           # normalised to lowercase
        assert r["kafka_offset"] == 1
        assert json.loads(r["payload"])["url"] == "/home"

    def test_payload_hash_is_deterministic(self, transformer):
        r1, _ = transformer.transform_batch([_valid_record()])
        r2, _ = transformer.transform_batch([_valid_record()])
        assert r1[0]["payload_hash"] == r2[0]["payload_hash"]

    def test_missing_required_field_skips_record(self, transformer):
        record = _valid_record()
        del record["event_id"]
        results, skipped = transformer.transform_batch([record])
        assert len(results) == 0
        assert skipped == 1

    def test_wrong_type_skips_record(self, transformer):
        record = _valid_record(payload="not-a-dict")
        results, skipped = transformer.transform_batch([record])
        assert skipped == 1

    def test_missing_occurred_at_defaults_gracefully(self, transformer):
        record = _valid_record()
        del record["occurred_at"]
        results, skipped = transformer.transform_batch([record])
        assert skipped == 0
        assert results[0]["occurred_at"] is not None

    def test_batch_partial_failure(self, transformer):
        good = _valid_record()
        bad = _valid_record()
        del bad["event_type"]

        results, skipped = transformer.transform_batch([good, bad, good])
        assert len(results) == 2
        assert skipped == 1
