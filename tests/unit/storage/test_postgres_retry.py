"""
Unit and mocked integration tests for PostgresRepository retry behavior.
Specification: Day 9 Milestone 1 — Database Failure Recovery & Fault Tolerance.

Verifies:
1. Fresh connection checkouts across retries.
2. Complete atomic transaction boundary per retry attempt (clean rollback before retry).
3. Transient error recovery for batch persistence, single event persistence, and DLQ.
4. Immediate fail-stop on permanent and ambiguous errors without retry.
5. Exact attempt count on retry exhaustion.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, List
from unittest.mock import MagicMock

import pytest
import psycopg
import psycopg_pool

from streamforge.events.geography import BengaluruZone
from streamforge.events.schemas import (
    RideEvent,
    RideEventType,
    RideRequestedPayload,
)
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import BatchItem
from streamforge.storage.retry import DatabaseRetryPolicy, RetryConfig


def _create_sample_event(
    event_id: str = "EVT-RETRY-001",
    ride_id: str = "RIDE-RETRY-001",
) -> RideEvent:
    payload = RideRequestedPayload(
        ride_id=ride_id,
        rider_id="RIDER-001",
        pickup_city=BengaluruZone.KORAMANGALA,
        dropoff_city=BengaluruZone.INDIRANAGAR,
        fare_amount=Decimal("250.00"),
    )
    now = datetime.now(timezone.utc)
    return RideEvent(
        event_id=event_id,
        event_type=RideEventType.REQUESTED,
        occurred_at=now,
        produced_at=now,
        producer="streamforge-retry-test",
        payload=payload,
    )


def make_mock_connection_with_recorder(
    transaction_events: List[str],
    execute_side_effects: Any = None,
    fetchone_values: Any = None,
    fetchall_values: Any = None,
) -> MagicMock:
    conn = MagicMock()
    cursor = MagicMock()

    if execute_side_effects is not None:
        cursor.execute.side_effect = execute_side_effects

    if fetchone_values is not None:
        cursor.fetchone.side_effect = list(fetchone_values)
    else:
        cursor.fetchone.return_value = {"id": 1, "status": "ride.requested", "status_rank": 0}

    if fetchall_values is not None:
        cursor.fetchall.side_effect = list(fetchall_values)
    else:
        cursor.fetchall.return_value = [{"event_id": "EVT-RETRY-001"}]

    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = None
    conn.cursor.return_value = cursor

    @contextmanager
    def transaction_context():
        transaction_events.append("BEGIN")
        try:
            yield
            transaction_events.append("COMMIT")
        except Exception:
            transaction_events.append("ROLLBACK")
            raise

    conn.transaction = transaction_context
    return conn


class TestPostgresRepositoryRetry:
    def test_persist_events_batch_recovers_after_transient_failure_with_fresh_connection(self):
        """
        Verify that a transient error on attempt 1 causes rollback, connection checkout,
        and successful commit on attempt 2.
        """
        transaction_events: List[str] = []
        conn1 = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=psycopg.OperationalError("server closed the connection unexpectedly"),
        )

        conn2 = make_mock_connection_with_recorder(
            transaction_events,
            fetchall_values=[[{"event_id": "EVT-RETRY-001"}]],
            fetchone_values=[{"status": "ride.requested", "status_rank": 0}],
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.side_effect = [
            MagicMock(__enter__=MagicMock(return_value=conn1), __exit__=MagicMock(return_value=None)),
            MagicMock(__enter__=MagicMock(return_value=conn2), __exit__=MagicMock(return_value=None)),
        ]

        retry_policy = DatabaseRetryPolicy(
            config=RetryConfig(max_retries=3, jitter=False, initial_backoff=0.01),
            sleep_fn=lambda _: None,
        )
        repo = PostgresRepository(pool=pool, retry_policy=retry_policy)

        evt = _create_sample_event()
        items = [BatchItem(event=evt, source_partition=0, source_offset=100)]

        result = repo.persist_events_batch(items)

        assert result.accepted_count == 1
        assert result.duplicate_count == 0
        assert pool.connection.call_count == 2
        assert transaction_events == ["BEGIN", "ROLLBACK", "BEGIN", "COMMIT"]

    def test_persist_events_batch_recovers_from_deadlock(self):
        """Verify retry on SQLSTATE 40P01 (deadlock detected)."""
        transaction_events: List[str] = []

        deadlock_exc = psycopg.OperationalError("deadlock detected")
        setattr(deadlock_exc, "sqlstate", "40P01")

        conn1 = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=deadlock_exc,
        )
        conn2 = make_mock_connection_with_recorder(
            transaction_events,
            fetchall_values=[[{"event_id": "EVT-RETRY-001"}]],
            fetchone_values=[{"status": "ride.requested", "status_rank": 0}],
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.side_effect = [
            MagicMock(__enter__=MagicMock(return_value=conn1), __exit__=MagicMock(return_value=None)),
            MagicMock(__enter__=MagicMock(return_value=conn2), __exit__=MagicMock(return_value=None)),
        ]

        repo = PostgresRepository(
            pool=pool,
            retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
        )

        evt = _create_sample_event()
        result = repo.persist_events_batch([BatchItem(event=evt, source_partition=0, source_offset=1)])

        assert result.accepted_count == 1
        assert transaction_events == ["BEGIN", "ROLLBACK", "BEGIN", "COMMIT"]

    def test_persist_events_batch_permanent_error_fails_immediately(self):
        """Permanent error (ProgrammingError) must NOT retry and must checkout only 1 connection."""
        transaction_events: List[str] = []
        conn = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=psycopg.ProgrammingError('relation "rides" does not exist'),
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.return_value.__enter__.return_value = conn
        pool.connection.return_value.__exit__.return_value = None

        repo = PostgresRepository(
            pool=pool,
            retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
        )

        evt = _create_sample_event()
        with pytest.raises(psycopg.ProgrammingError, match="relation.*does not exist"):
            repo.persist_events_batch([BatchItem(event=evt, source_partition=0, source_offset=1)])

        assert pool.connection.call_count == 1
        assert transaction_events == ["BEGIN", "ROLLBACK"]

    def test_persist_events_batch_ambiguous_outcome_fails_immediately_without_retry(self):
        """
        SQLSTATE 40003 (statement completion unknown) must NOT retry in-process.
        Must fail-stop cleanly so Kafka offset remains uncommitted.
        """
        transaction_events: List[str] = []
        ambig_exc = psycopg.OperationalError("connection failure during commit")
        setattr(ambig_exc, "sqlstate", "40003")

        conn = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=ambig_exc,
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.return_value.__enter__.return_value = conn
        pool.connection.return_value.__exit__.return_value = None

        repo = PostgresRepository(
            pool=pool,
            retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
        )

        evt = _create_sample_event()
        with pytest.raises(psycopg.OperationalError, match="connection failure during commit"):
            repo.persist_events_batch([BatchItem(event=evt, source_partition=0, source_offset=1)])

        assert pool.connection.call_count == 1
        assert transaction_events == ["BEGIN", "ROLLBACK"]

    def test_persist_events_batch_exhausts_retries_and_raises(self):
        """Verify exactly 4 attempts when max_retries=3 and persistent failure."""
        transaction_events: List[str] = []
        conn = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=psycopg.OperationalError("could not connect to server: Connection refused"),
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.return_value.__enter__.return_value = conn
        pool.connection.return_value.__exit__.return_value = None

        sleeps: List[float] = []
        retry_policy = DatabaseRetryPolicy(
            config=RetryConfig(max_retries=3, jitter=False, initial_backoff=0.05),
            sleep_fn=sleeps.append,
        )
        repo = PostgresRepository(pool=pool, retry_policy=retry_policy)

        evt = _create_sample_event()
        with pytest.raises(psycopg.OperationalError, match="Connection refused"):
            repo.persist_events_batch([BatchItem(event=evt, source_partition=0, source_offset=1)])

        assert pool.connection.call_count == 4
        assert transaction_events == ["BEGIN", "ROLLBACK"] * 4
        assert len(sleeps) == 3

    def test_persist_event_and_projection_recovers_after_pool_timeout(self):
        """Single event persistence recovers after PoolTimeout."""
        transaction_events: List[str] = []
        conn1 = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=psycopg_pool.PoolTimeout("pool checkout timeout"),
        )
        conn2 = make_mock_connection_with_recorder(
            transaction_events,
            fetchone_values=[
                {"id": 10},  # processed_events insert
                {"status": "ride.requested", "status_rank": 0},  # rides upsert
            ],
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.side_effect = [
            MagicMock(__enter__=MagicMock(return_value=conn1), __exit__=MagicMock(return_value=None)),
            MagicMock(__enter__=MagicMock(return_value=conn2), __exit__=MagicMock(return_value=None)),
        ]

        repo = PostgresRepository(
            pool=pool,
            retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
        )

        evt = _create_sample_event()
        result = repo.persist_event_and_projection(evt)

        assert result.status == "accepted"
        assert pool.connection.call_count == 2
        assert transaction_events == ["BEGIN", "ROLLBACK", "BEGIN", "COMMIT"]

    def test_insert_dead_letter_retries_transient_error(self):
        """DLQ write retries and succeeds on attempt 2."""
        transaction_events: List[str] = []
        conn1 = make_mock_connection_with_recorder(
            transaction_events,
            execute_side_effects=psycopg.OperationalError("server closed the connection unexpectedly"),
        )
        conn2 = make_mock_connection_with_recorder(
            transaction_events,
            fetchone_values=[{"id": 42}],
        )

        pool = MagicMock()
        pool.closed = False
        pool.connection.side_effect = [
            MagicMock(__enter__=MagicMock(return_value=conn1), __exit__=MagicMock(return_value=None)),
            MagicMock(__enter__=MagicMock(return_value=conn2), __exit__=MagicMock(return_value=None)),
        ]

        repo = PostgresRepository(
            pool=pool,
            retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
        )

        dlq_id = repo.insert_dead_letter(
            event_id="EVT-DLQ-01",
            raw_payload={"corrupted": True},
            error_reason="Testing retry",
        )

        assert dlq_id == "DLQ-000042"
        assert pool.connection.call_count == 2
        assert transaction_events == ["BEGIN", "ROLLBACK", "BEGIN", "COMMIT"]
