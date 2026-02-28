"""
PostgreSQL Loader
-----------------
Batch-upsert transformed events with connection pooling and retry logic.
Uses psycopg2 + execute_values for high-throughput inserts.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2.extras import execute_values
from psycopg2.pool import ThreadedConnectionPool

from src.utils.logger import get_logger

log = get_logger(__name__)

# Columns that map to the target table (order matters for execute_values)
_COLUMNS = [
    "event_id",
    "event_type",
    "user_id",
    "payload",
    "payload_hash",
    "occurred_at",
    "processed_at",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
]

_UPSERT_SQL = """
INSERT INTO {table} ({cols})
VALUES %s
ON CONFLICT (event_id)
DO UPDATE SET
    payload      = EXCLUDED.payload,
    payload_hash = EXCLUDED.payload_hash,
    processed_at = EXCLUDED.processed_at,
    kafka_offset = EXCLUDED.kafka_offset
RETURNING (xmax = 0) AS inserted
"""


@dataclass
class PostgresLoader:
    """Thread-safe loader backed by a connection pool."""

    dsn: str
    min_connections: int = 1
    max_connections: int = 5
    batch_size: int = 500
    max_retries: int = 3

    def __post_init__(self) -> None:
        self._pool = ThreadedConnectionPool(
            minconn=self.min_connections,
            maxconn=self.max_connections,
            dsn=self.dsn,
        )

    # ── public API ────────────────────────────────────────────────────────────

    def upsert(
        self, records: list[dict[str, Any]], table: str
    ) -> tuple[int, int]:
        """
        Upsert *records* into *table* in batches.

        Returns:
            Tuple of (inserted_count, updated_count).
        """
        if not records:
            return 0, 0

        total_inserted = total_updated = 0

        for batch in self._chunk(records, self.batch_size):
            inserted, updated = self._upsert_batch_with_retry(batch, table)
            total_inserted += inserted
            total_updated += updated

        log.info(
            "Upsert complete — table=%s  inserted=%d  updated=%d",
            table,
            total_inserted,
            total_updated,
        )
        return total_inserted, total_updated

    def close(self) -> None:
        self._pool.closeall()

    # ── private ───────────────────────────────────────────────────────────────

    def _upsert_batch_with_retry(
        self, batch: list[dict[str, Any]], table: str
    ) -> tuple[int, int]:
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                return self._upsert_batch(batch, table)
            except psycopg2.OperationalError as exc:
                last_exc = exc
                wait = 2 ** attempt
                log.warning(
                    "DB operational error (attempt %d/%d) — retrying in %ds: %s",
                    attempt,
                    self.max_retries,
                    wait,
                    exc,
                )
                time.sleep(wait)

        raise RuntimeError(
            f"Failed to upsert batch after {self.max_retries} attempts"
        ) from last_exc

    def _upsert_batch(
        self, batch: list[dict[str, Any]], table: str
    ) -> tuple[int, int]:
        conn = self._pool.getconn()
        inserted = updated = 0

        try:
            with conn:
                with conn.cursor() as cur:
                    rows = [
                        tuple(rec.get(col) for col in _COLUMNS) for rec in batch
                    ]
                    sql = _UPSERT_SQL.format(
                        table=table,
                        cols=", ".join(_COLUMNS),
                    )
                    execute_values(cur, sql, rows, page_size=self.batch_size)
                    results = cur.fetchall()
                    inserted = sum(1 for (is_insert,) in results if is_insert)
                    updated = len(results) - inserted
        except Exception:
            conn.rollback()
            raise
        finally:
            self._pool.putconn(conn)

        return inserted, updated

    @staticmethod
    def _chunk(lst: list, size: int):
        for i in range(0, len(lst), size):
            yield lst[i : i + size]
