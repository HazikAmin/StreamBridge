"""Tests for PostgresLoader."""

from __future__ import annotations

from unittest.mock import MagicMock, call, patch

import pytest

from src.loaders.postgres_loader import PostgresLoader


SAMPLE_RECORDS = [
    {
        "event_id": f"evt-{i}",
        "event_type": "click",
        "user_id": f"user-{i}",
        "payload": "{}",
        "payload_hash": "abc123",
        "occurred_at": "2024-01-01T00:00:00",
        "processed_at": "2024-01-01T00:00:01",
        "kafka_topic": "events",
        "kafka_partition": 0,
        "kafka_offset": i,
    }
    for i in range(10)
]


@pytest.fixture
def loader():
    with patch("src.loaders.postgres_loader.ThreadedConnectionPool") as mock_pool_cls:
        mock_pool = MagicMock()
        mock_pool_cls.return_value = mock_pool

        inst = PostgresLoader(dsn="host=localhost dbname=test user=test password=test")
        inst._pool = mock_pool
        yield inst


class TestPostgresLoader:

    def _setup_mock_conn(self, loader, inserted: int, updated: int):
        """Helper: wire up mock connection to return inserted/updated tuples."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        mock_cur.__enter__ = MagicMock(return_value=mock_cur)
        mock_cur.__exit__ = MagicMock(return_value=False)
        mock_conn.cursor.return_value = mock_cur

        # fetchall returns (True,) for inserts and (False,) for updates
        mock_cur.fetchall.return_value = (
            [(True,)] * inserted + [(False,)] * updated
        )

        loader._pool.getconn.return_value = mock_conn
        return mock_conn, mock_cur

    def test_upsert_returns_correct_counts(self, loader):
        self._setup_mock_conn(loader, inserted=7, updated=3)

        with patch("src.loaders.postgres_loader.execute_values"):
            ins, upd = loader.upsert(SAMPLE_RECORDS, table="events")

        assert ins == 7
        assert upd == 3

    def test_empty_records_returns_zero(self, loader):
        ins, upd = loader.upsert([], table="events")
        assert ins == 0
        assert upd == 0
        loader._pool.getconn.assert_not_called()

    def test_connection_returned_to_pool_on_success(self, loader):
        conn, _ = self._setup_mock_conn(loader, inserted=5, updated=0)

        with patch("src.loaders.postgres_loader.execute_values"):
            loader.upsert(SAMPLE_RECORDS, table="events")

        loader._pool.putconn.assert_called_with(conn)

    def test_retry_on_operational_error(self, loader):
        import psycopg2

        loader._pool.getconn.side_effect = psycopg2.OperationalError("connection refused")

        with pytest.raises(RuntimeError, match="Failed to upsert batch"):
            loader.upsert(SAMPLE_RECORDS[:2], table="events")

        assert loader._pool.getconn.call_count == loader.max_retries

    def test_chunk_splits_correctly(self):
        data = list(range(25))
        chunks = list(PostgresLoader._chunk(data, 10))
        assert len(chunks) == 3
        assert chunks[0] == list(range(10))
        assert chunks[2] == [20, 21, 22, 23, 24]
