"""Reliability and safety tests for StreamConsumerWorker."""

from types import SimpleNamespace
from typing import Any, List, Optional
import pytest

from streamforge.consumer import worker as worker_module
from streamforge.consumer.worker import StreamConsumerWorker, MockMessage
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.repository import InMemoryRepository


@pytest.fixture
def processor():
    return StreamProcessor(repository=InMemoryRepository())


class FakeKafkaConsumer:
    """Mock Kafka consumer for live-mode unit testing."""

    def __init__(self, config, commit_result=None, commit_error=None):
        self.config = config
        self.commit_result = commit_result
        self.commit_error = commit_error
        self.subscribed_topics = []
        self.closed = False

    def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
        self.subscribed_topics = list(topics)

    def commit(self, message=None, asynchronous=True):
        if self.commit_error:
            raise self.commit_error
        return self.commit_result

    def close(self):
        self.closed = True


def test_auto_offset_storage_and_auto_commit_disabled_by_default(processor, monkeypatch):
    """Test 1: Consumer enforces enable.auto.commit=False and enable.auto.offset.store=False."""
    created_consumer = []

    def mock_consumer_cls(config):
        fake = FakeKafkaConsumer(config)
        created_consumer.append(fake)
        return fake

    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", mock_consumer_cls)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)
    assert len(created_consumer) == 1
    consumer_instance = created_consumer[0]
    assert consumer_instance.config["enable.auto.commit"] is False
    assert consumer_instance.config["enable.auto.offset.store"] is False
    assert consumer_instance.config["auto.offset.reset"] == "earliest"


def test_unsafe_auto_commit_override_rejected(processor):
    """Test 2: Attempts to enable auto-commit via overrides are explicitly rejected."""
    with pytest.raises(ValueError, match="Unsafe consumer configuration override: 'enable.auto.commit'"):
        StreamConsumerWorker(
            processor=processor,
            consumer_config={"enable.auto.commit": True},
            dry_run=False,
        )


def test_unsafe_auto_offset_store_override_rejected(processor):
    """Test 3: Attempts to enable automatic offset storage via overrides are explicitly rejected."""
    with pytest.raises(ValueError, match="Unsafe consumer configuration override: 'enable.auto.offset.store'"):
        StreamConsumerWorker(
            processor=processor,
            consumer_config={"enable.auto.offset.store": True},
            dry_run=False,
        )


def test_missing_confluent_kafka_raises_runtime_error(processor, monkeypatch):
    """Test 4: When confluent-kafka is missing, live consumer initialization fails fast without silent dry-run fallback."""
    monkeypatch.setattr(worker_module, "CONFLUENT_KAFKA_AVAILABLE", False)

    with pytest.raises(RuntimeError, match="confluent-kafka is not installed"):
        StreamConsumerWorker(processor=processor, dry_run=False)


def test_kafka_initialization_failure_raises_runtime_error(processor, monkeypatch):
    """Test 5: Broker initialization errors fail fast without silent dry-run fallback."""
    def faulty_consumer_cls(config):
        raise RuntimeError("Fatal broker socket error")

    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", faulty_consumer_cls)

    with pytest.raises(RuntimeError, match="Failed to initialize Kafka consumer: Fatal broker socket error"):
        StreamConsumerWorker(processor=processor, dry_run=False)


def test_successful_commit_updates_metrics_after_broker_confirmation(processor, monkeypatch):
    """Test 6: Successful synchronous commit updates metrics only after broker confirmation."""
    fake_consumer = FakeKafkaConsumer(
        config={},
        commit_result=[SimpleNamespace(topic="streamforge.rides.v1", partition=0, offset=101, error=None)],
    )
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}
    msg = MockMessage(topic="streamforge.rides.v1", partition=0, offset=100, key=None, value=b"{}")

    worker._commit_offset(msg)

    assert worker.messages_committed == 1
    assert worker.committed_offsets["streamforge.rides.v1:0"] == 101


def test_failed_commit_does_not_increment_metrics(processor, monkeypatch):
    """Test 7: Failed commit (exception or partition error) does not increment committed metrics."""
    # Sub-case A: Broker throws commit error
    fake_consumer_err = FakeKafkaConsumer(
        config={},
        commit_error=RuntimeError("Broker rebalance in progress"),
    )
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer_err)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}
    msg = MockMessage(topic="streamforge.rides.v1", partition=0, offset=200, key=None, value=b"{}")

    with pytest.raises(RuntimeError, match="Broker rebalance in progress"):
        worker._commit_offset(msg)

    assert worker.messages_committed == 0
    assert "streamforge.rides.v1:0" not in worker.committed_offsets

    # Sub-case B: Partition returns explicit error
    fake_consumer_partition_err = FakeKafkaConsumer(
        config={},
        commit_result=[SimpleNamespace(topic="streamforge.rides.v1", partition=0, offset=201, error="UNKNOWN_TOPIC_OR_PART")],
    )
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer_partition_err)

    worker2 = StreamConsumerWorker(processor=processor, dry_run=False)
    worker2.assigned_partitions = {("streamforge.rides.v1", 0)}
    with pytest.raises(RuntimeError, match="Broker returned partition error during offset commit"):
        worker2._commit_offset(msg)

    assert worker2.messages_committed == 0
    assert "streamforge.rides.v1:0" not in worker2.committed_offsets


def test_commit_returning_none_raises_runtime_error(processor, monkeypatch):
    """Test 8: Synchronous commit returning None/empty confirmation raises RuntimeError and does not increment metrics."""
    fake_consumer = FakeKafkaConsumer(config={}, commit_result=None)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}
    msg = MockMessage(topic="streamforge.rides.v1", partition=0, offset=300, key=None, value=b"{}")

    with pytest.raises(RuntimeError, match="Kafka returned no offset commit confirmation"):
        worker._commit_offset(msg)

    assert worker.messages_committed == 0
    assert "streamforge.rides.v1:0" not in worker.committed_offsets


# ---------------------------------------------------------------------
# Day 9 Milestone 1: Database Failure Recovery & Offset Safety Tests
# ---------------------------------------------------------------------

import json
from unittest.mock import MagicMock
import psycopg
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.retry import DatabaseRetryPolicy, RetryConfig


def _make_valid_event_json() -> bytes:
    return json.dumps({
        "event_id": "EVT-SAF-001",
        "event_type": "ride.requested",
        "occurred_at": "2026-11-29T10:00:00Z",
        "produced_at": "2026-11-29T10:00:00Z",
        "producer": "test-producer",
        "schema_version": 1,
        "payload": {
            "ride_id": "RIDE-SAF-001",
            "rider_id": "RIDER-1",
            "pickup_city": "Koramangala",
            "dropoff_city": "Indiranagar",
            "fare_amount": "300.00",
        },
    }).encode("utf-8")


def test_worker_commits_offset_when_transient_database_error_recovers(monkeypatch):
    """Worker successfully commits Kafka offset when repository transient error recovers on retry."""
    conn1 = MagicMock()
    conn1.cursor.return_value.__enter__.return_value = conn1.cursor.return_value
    conn1.cursor.return_value.execute.side_effect = psycopg.OperationalError("server closed the connection unexpectedly")
    conn1.transaction.return_value.__enter__.return_value = None
    conn1.transaction.return_value.__exit__.return_value = None

    conn2 = MagicMock()
    cursor2 = conn2.cursor.return_value.__enter__.return_value
    cursor2.fetchone.side_effect = [
        {"id": 1},  # processed_events insert
        {"status": "ride.requested", "status_rank": 0},  # rides upsert
    ]
    cursor2.fetchall.return_value = [{"event_id": "EVT-SAF-001"}]
    conn2.transaction.return_value.__enter__.return_value = None
    conn2.transaction.return_value.__exit__.return_value = None

    mock_pool = MagicMock()
    mock_pool.closed = False
    mock_pool.connection.side_effect = [
        MagicMock(__enter__=MagicMock(return_value=conn1), __exit__=MagicMock(return_value=None)),
        MagicMock(__enter__=MagicMock(return_value=conn2), __exit__=MagicMock(return_value=None)),
    ]

    retry_policy = DatabaseRetryPolicy(
        config=RetryConfig(max_retries=2, initial_backoff=0.01, jitter=False),
        sleep_fn=lambda _: None,
    )
    repo = PostgresRepository(pool=mock_pool, retry_policy=retry_policy)
    processor = StreamProcessor(repository=repo)

    fake_consumer = FakeKafkaConsumer(
        config={},
        commit_result=[SimpleNamespace(topic="streamforge.rides.v1", partition=0, offset=51, error=None)],
    )
    msg = MockMessage(
        topic="streamforge.rides.v1",
        partition=0,
        offset=50,
        key=None,
        value=_make_valid_event_json(),
    )
    fake_consumer.poll = MagicMock(return_value=msg)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}

    result = worker.poll_and_process()

    assert result.status == "accepted"
    assert worker.messages_processed == 1
    assert worker.messages_committed == 1
    assert worker.committed_offsets["streamforge.rides.v1:0"] == 51
    assert worker._halted is False


def test_worker_halts_and_does_not_commit_when_database_retries_exhausted(monkeypatch):
    """When DB failure persists across all retries, worker halts and does NOT commit Kafka offset."""
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = conn.cursor.return_value
    conn.cursor.return_value.execute.side_effect = psycopg.OperationalError("connection refused")
    conn.transaction.return_value.__enter__.return_value = None
    conn.transaction.return_value.__exit__.return_value = None

    mock_pool = MagicMock()
    mock_pool.closed = False
    mock_pool.connection.return_value.__enter__.return_value = conn
    mock_pool.connection.return_value.__exit__.return_value = None

    sleeps = []
    retry_policy = DatabaseRetryPolicy(
        config=RetryConfig(max_retries=3, initial_backoff=0.01, jitter=False),
        sleep_fn=sleeps.append,
    )
    repo = PostgresRepository(pool=mock_pool, retry_policy=retry_policy)
    processor = StreamProcessor(repository=repo)

    fake_consumer = FakeKafkaConsumer(config={})
    msg = MockMessage(
        topic="streamforge.rides.v1",
        partition=0,
        offset=50,
        key=None,
        value=_make_valid_event_json(),
    )
    fake_consumer.poll = MagicMock(return_value=msg)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)

    with pytest.raises(psycopg.OperationalError, match="connection refused"):
        worker.poll_and_process()

    assert len(sleeps) == 3
    assert worker.messages_committed == 0
    assert "streamforge.rides.v1:0" not in worker.committed_offsets
    assert worker._halted is True
    assert "Processing/commit failure" in worker._halt_reason or "Halting" in worker._halt_reason


def test_worker_halts_and_does_not_commit_on_ambiguous_database_outcome(monkeypatch):
    """When SQLSTATE 40003 occurs, worker fails fast without retry and does NOT commit Kafka offset."""
    conn = MagicMock()
    ambig_exc = psycopg.OperationalError("commit result unknown")
    setattr(ambig_exc, "sqlstate", "40003")
    conn.cursor.return_value.__enter__.return_value = conn.cursor.return_value
    conn.cursor.return_value.execute.side_effect = ambig_exc
    conn.transaction.return_value.__enter__.return_value = None
    conn.transaction.return_value.__exit__.return_value = None

    mock_pool = MagicMock()
    mock_pool.closed = False
    mock_pool.connection.return_value.__enter__.return_value = conn
    mock_pool.connection.return_value.__exit__.return_value = None

    sleeps = []
    repo = PostgresRepository(
        pool=mock_pool,
        retry_policy=DatabaseRetryPolicy(sleep_fn=sleeps.append),
    )
    processor = StreamProcessor(repository=repo)

    fake_consumer = FakeKafkaConsumer(config={})
    msg = MockMessage(
        topic="streamforge.rides.v1",
        partition=0,
        offset=50,
        key=None,
        value=_make_valid_event_json(),
    )
    fake_consumer.poll = MagicMock(return_value=msg)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)

    with pytest.raises(psycopg.OperationalError, match="commit result unknown"):
        worker.poll_and_process()

    assert sleeps == []  # Zero retries attempted
    assert worker.messages_committed == 0
    assert "streamforge.rides.v1:0" not in worker.committed_offsets
    assert worker._halted is True


def test_batch_worker_halts_and_does_not_commit_offsets_on_database_failure(monkeypatch):
    """Batch poll halts on DB exhaustion and does NOT commit any partition offsets."""
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = conn.cursor.return_value
    conn.cursor.return_value.execute.side_effect = psycopg.OperationalError("server closed connection unexpectedly")
    conn.transaction.return_value.__enter__.return_value = None
    conn.transaction.return_value.__exit__.return_value = None

    mock_pool = MagicMock()
    mock_pool.closed = False
    mock_pool.connection.return_value.__enter__.return_value = conn
    mock_pool.connection.return_value.__exit__.return_value = None

    repo = PostgresRepository(
        pool=mock_pool,
        retry_policy=DatabaseRetryPolicy(sleep_fn=lambda _: None),
    )
    processor = StreamProcessor(repository=repo)

    msgs = [
        MockMessage(topic="streamforge.rides.v1", partition=0, offset=10, key=None, value=_make_valid_event_json()),
        MockMessage(topic="streamforge.rides.v1", partition=1, offset=20, key=None, value=_make_valid_event_json()),
    ]
    fake_consumer = FakeKafkaConsumer(config={})
    fake_consumer.consume = MagicMock(return_value=msgs)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    worker = StreamConsumerWorker(processor=processor, dry_run=False)

    with pytest.raises(psycopg.OperationalError, match="server closed connection unexpectedly"):
        worker.poll_and_process_batch(max_batch_size=10, timeout_seconds=0.1)

    assert worker.messages_committed == 0
    assert worker.committed_offsets == {}
    assert worker._halted is True
    assert "Batch processing/storage failure" in worker._halt_reason


def test_idempotent_recovery_after_halted_worker_recreation(monkeypatch):
    """
    Simulates crash-restart cycle:
    1. Worker 1 persists event to DB, but an ambiguous commit error occurs during persist or offset commit.
    2. Offset is NOT committed to Kafka.
    3. Worker 2 resumes from the uncommitted offset and receives the duplicate message.
    4. Database deduplicates the event cleanly via ON CONFLICT (duplicates_ignored).
    5. Offset is successfully committed by Worker 2.
    """
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [
        None,  # duplicate event (processed_events DO NOTHING returns None)
        {"metric_value": 1},  # counter increment
    ]
    cursor.fetchall.return_value = []
    conn.transaction.return_value.__enter__.return_value = None
    conn.transaction.return_value.__exit__.return_value = None

    mock_pool = MagicMock()
    mock_pool.closed = False
    mock_pool.connection.return_value.__enter__.return_value = conn
    mock_pool.connection.return_value.__exit__.return_value = None

    repo = PostgresRepository(pool=mock_pool)
    processor = StreamProcessor(repository=repo)

    fake_consumer = FakeKafkaConsumer(
        config={},
        commit_result=[SimpleNamespace(topic="streamforge.rides.v1", partition=0, offset=101, error=None)],
    )
    msg = MockMessage(
        topic="streamforge.rides.v1",
        partition=0,
        offset=100,
        key=None,
        value=_make_valid_event_json(),
    )
    fake_consumer.poll = MagicMock(return_value=msg)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    # Worker 2 restarted after Worker 1 crash
    worker2 = StreamConsumerWorker(processor=processor, dry_run=False)
    worker2.assigned_partitions = {("streamforge.rides.v1", 0)}

    result = worker2.poll_and_process()

    assert result.status == "duplicate"
    assert worker2.messages_processed == 1
    assert worker2.messages_committed == 1
    assert worker2.committed_offsets["streamforge.rides.v1:0"] == 101
    assert worker2._halted is False
