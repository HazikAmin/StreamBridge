"""
Event Transformer
-----------------
Validates, normalises, and enriches raw Kafka event dicts.
Extend `_SCHEMA` and `_transform_one` for domain-specific rules.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from src.utils.logger import get_logger

log = get_logger(__name__)

# ── JSON-Schema-like validation config ────────────────────────────────────────
# Map field_name → (python_type, required)
_SCHEMA: dict[str, tuple[type, bool]] = {
    "event_id": (str, True),
    "event_type": (str, True),
    "payload": (dict, True),
    "user_id": (str, False),
    "occurred_at": (str, False),
}


@dataclass
class TransformResult:
    records: list[dict[str, Any]] = field(default_factory=list)
    skipped: int = 0
    errors: list[str] = field(default_factory=list)


class EventTransformer:
    """Stateless transformer — safe for concurrent use."""

    def transform_batch(
        self, raw_records: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Transform a batch of raw records.

        Returns:
            Tuple of (transformed_records, skipped_count).
        """
        result = TransformResult()

        for raw in raw_records:
            try:
                validated = self._validate(raw)
                transformed = self._transform_one(validated)
                result.records.append(transformed)
            except ValueError as exc:
                result.skipped += 1
                result.errors.append(str(exc))
                log.warning("Skipping record: %s", exc)

        if result.errors:
            log.warning(
                "Transformation complete — %d skipped. Sample errors: %s",
                result.skipped,
                result.errors[:3],
            )

        return result.records, result.skipped

    # ── private ───────────────────────────────────────────────────────────────

    def _validate(self, record: dict[str, Any]) -> dict[str, Any]:
        """Raise ValueError for invalid records; return clean dict otherwise."""
        for field_name, (expected_type, required) in _SCHEMA.items():
            value = record.get(field_name)
            if required and value is None:
                raise ValueError(f"Missing required field '{field_name}'")
            if value is not None and not isinstance(value, expected_type):
                raise ValueError(
                    f"Field '{field_name}' expected {expected_type.__name__}, "
                    f"got {type(value).__name__}"
                )
        return record

    def _transform_one(self, record: dict[str, Any]) -> dict[str, Any]:
        """
        Normalise a single validated record.
        Extend this method for domain-specific enrichment.
        """
        meta = record.pop("_meta", {})

        # Parse or default occurred_at
        occurred_at_raw = record.get("occurred_at")
        if occurred_at_raw:
            try:
                occurred_at = datetime.fromisoformat(occurred_at_raw).replace(
                    tzinfo=timezone.utc
                )
            except ValueError:
                occurred_at = datetime.now(timezone.utc)
        else:
            occurred_at = datetime.now(timezone.utc)

        # Deterministic record checksum for idempotent upserts
        payload_hash = hashlib.sha256(
            json.dumps(record.get("payload", {}), sort_keys=True).encode()
        ).hexdigest()

        return {
            "event_id": record["event_id"],
            "event_type": record["event_type"].strip().lower(),
            "user_id": record.get("user_id"),
            "payload": json.dumps(record.get("payload", {})),
            "payload_hash": payload_hash,
            "occurred_at": occurred_at.isoformat(),
            "processed_at": datetime.now(timezone.utc).isoformat(),
            # Kafka envelope metadata
            "kafka_topic": meta.get("topic"),
            "kafka_partition": meta.get("partition"),
            "kafka_offset": meta.get("offset"),
        }
