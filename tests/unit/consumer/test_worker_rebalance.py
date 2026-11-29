"""
Unit tests for Kafka cooperative rebalance callbacks and partition ownership.
Specification: Day 9 Milestone 3 — Kafka Rebalance Handling.

Verifies:
1. Initial assignment: Records assigned partitions.
2. Cooperative assignment: Adds partitions without clearing existing ones.
3. Partial revocation: Removes only revoked partitions.
4. Partition loss: Removes lost partitions.
5. Lost partition safety: Never commits offsets.
6. Incremental assignment failure: Worker enters safe failure state (_halted is True).
7. Incremental revocation failure: Worker does not retain stale ownership.
8. Empty assignment: Handles cleanly.
9. Unknown partition revocation: Does not corrupt ownership tracking.
10. Commit ownership guard (single & batch): Rejects targets outside tracked ownership.
11. Original partition list verification: Passes original partition list to incremental APIs.
12. Configuration protection: Rejects incompatible partition.assignment.strategy overrides.
13. Default configuration: Injects cooperative-sticky and classic group protocol.
14. Worker close: Resets tracked partition ownership.
15. Fail-closed ownership guard: Rejects commit when assigned_partitions is empty.
16. Compatible config override: Allows passing required values.
17. Dynamic string equality: Accepts value-equivalent config strings via value equality !=.
18. Protocol protection: Rejects incompatible group.protocol (e.g. consumer / KIP-848).
19. Incremental assign API missing: Fails stop if incremental_assign missing.
20. Incremental unassign API missing: Fails stop if incremental_unassign missing and purges ownership.
21. Subscription callback failure: Raises RuntimeError on subscription callback registration failure.
22. Unassign failure on lost: Raises RuntimeError and halts worker if incremental unassign fails on lost partitions.
"""

from types import SimpleNamespace
from typing import Any, Dict, List, Optional
import pytest
from confluent_kafka import TopicPartition

from streamforge.consumer import worker as worker_module
from streamforge.consumer.worker import MockMessage, StreamConsumerWorker


class MockConsumerDouble:
    """Mock Kafka Consumer double implementing incremental rebalance interfaces."""

    def __init__(self, fail_assign: bool = False, fail_unassign: bool = False):
        self.fail_assign = fail_assign
        self.fail_unassign = fail_unassign
        self.subscribed_topics: List[str] = []
        self.callbacks: Dict[str, Any] = {}
        self.incremental_assigned: List[List[Any]] = []
        self.incremental_unassigned: List[List[Any]] = []
        self.committed_calls: List[Any] = []
        self.closed = False

    def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
        self.subscribed_topics = list(topics)
        self.callbacks = {
            "on_assign": on_assign,
            "on_revoke": on_revoke,
            "on_lost": on_lost,
        }

    def incremental_assign(self, partitions):
        if self.fail_assign:
            raise RuntimeError("Incremental assign broker error")
        self.incremental_assigned.append(partitions)

    def incremental_unassign(self, partitions):
        if self.fail_unassign:
            raise RuntimeError("Incremental unassign broker error")
        self.incremental_unassigned.append(partitions)

    def commit(self, message=None, offsets=None, asynchronous=False):
        self.committed_calls.append({"message": message, "offsets": offsets})
        if offsets:
            return offsets
        if message:
            return [TopicPartition(message.topic(), message.partition(), message.offset() + 1)]
        return []

    def close(self):
        self.closed = True


class DummyProcessor:
    def process_raw_message(self, *args, **kwargs):
        return SimpleNamespace(status="accepted")

    def process_batch(self, messages, **kwargs):
        return SimpleNamespace(
            results=[SimpleNamespace(status="accepted", event_id=f"EVT-{i}", latency_ms=1.0) for i in range(len(messages))],
            accepted_count=len(messages),
            duplicate_count=0,
            quarantined_count=0,
            total_latency_ms=1.0 * len(messages),
        )


@pytest.fixture
def mock_consumer_setup(monkeypatch):
    """Fixture providing a controlled mock consumer double for StreamConsumerWorker."""
    consumer_instances: List[MockConsumerDouble] = []

    def factory(cfg):
        instance = MockConsumerDouble()
        consumer_instances.append(instance)
        return instance

    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", factory)
    return consumer_instances


# -------------------------------------------------------------------------
# Test Cases
# -------------------------------------------------------------------------

def test_initial_assignment_records_partitions(mock_consumer_setup):
    """Test 1: Initial partition assignment records assigned partitions in local state."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    partitions = [TopicPartition("streamforge.rides.v1", 0), TopicPartition("streamforge.rides.v1", 1)]
    worker._on_partitions_assigned(consumer, partitions)

    assert worker.assigned_partitions == {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 1)}
    assert len(consumer.incremental_assigned) == 1
    assert consumer.incremental_assigned[0] is partitions


def test_cooperative_assignment_accumulates_without_clearing_existing(mock_consumer_setup):
    """Test 2: Incremental assignment adds partitions without clearing already held assignments."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    # Initial assignment of partition 0
    worker._on_partitions_assigned(consumer, [TopicPartition("streamforge.rides.v1", 0)])
    assert worker.assigned_partitions == {("streamforge.rides.v1", 0)}

    # Second assignment adds partition 1
    worker._on_partitions_assigned(consumer, [TopicPartition("streamforge.rides.v1", 1)])
    assert worker.assigned_partitions == {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 1)}


def test_partial_revocation_removes_only_revoked_partitions(mock_consumer_setup):
    """Test 3: Partial revocation removes strictly the revoked partitions, keeping retained partitions active."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    # Assign partitions 0, 1, 2
    worker._on_partitions_assigned(
        consumer,
        [
            TopicPartition("streamforge.rides.v1", 0),
            TopicPartition("streamforge.rides.v1", 1),
            TopicPartition("streamforge.rides.v1", 2),
        ],
    )
    assert len(worker.assigned_partitions) == 3

    # Revoke strictly partition 1
    revoked = [TopicPartition("streamforge.rides.v1", 1)]
    worker._on_partitions_revoked(consumer, revoked)

    assert worker.assigned_partitions == {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 2)}
    assert len(consumer.incremental_unassigned) == 1
    assert consumer.incremental_unassigned[0] is revoked


def test_partition_loss_removes_lost_partitions(mock_consumer_setup):
    """Test 4: on_lost removes lost partitions from local tracking."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    worker._on_partitions_assigned(
        consumer,
        [TopicPartition("streamforge.rides.v1", 0), TopicPartition("streamforge.rides.v1", 1)],
    )

    lost = [TopicPartition("streamforge.rides.v1", 0)]
    worker._on_partitions_lost(consumer, lost)

    assert worker.assigned_partitions == {("streamforge.rides.v1", 1)}
    assert len(consumer.incremental_unassigned) == 1
    assert consumer.incremental_unassigned[0] is lost


def test_lost_partition_safety_never_commits_offsets(mock_consumer_setup):
    """Test 5: on_lost NEVER calls commit or attempts offset persistence."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    worker._on_partitions_assigned(
        consumer,
        [TopicPartition("streamforge.rides.v1", 0), TopicPartition("streamforge.rides.v1", 1)],
    )

    worker._on_partitions_lost(
        consumer,
        [TopicPartition("streamforge.rides.v1", 0), TopicPartition("streamforge.rides.v1", 1)],
    )

    # Offset commit methods must NOT have been called
    assert len(consumer.committed_calls) == 0
    assert worker.messages_committed == 0
    assert len(worker.assigned_partitions) == 0


def test_incremental_assignment_failure_enters_safe_halted_state(monkeypatch):
    """Test 6: Broker exception during incremental_assign halts the worker cleanly."""
    failing_consumer = MockConsumerDouble(fail_assign=True)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: failing_consumer)

    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)

    with pytest.raises(RuntimeError, match="Incremental assign broker error"):
        worker._on_partitions_assigned(failing_consumer, [TopicPartition("streamforge.rides.v1", 0)])

    assert worker._halted is True
    assert "Fatal error during incremental partition assignment" in str(worker._halt_reason)


def test_incremental_revocation_failure_does_not_retain_stale_ownership(monkeypatch):
    """Test 7: If incremental_unassign raises an exception, local tracking does not retain stale ownership."""
    failing_consumer = MockConsumerDouble(fail_unassign=True)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: failing_consumer)

    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    # Pre-populate partitions 0 and 1
    worker.assigned_partitions = {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 1)}

    with pytest.raises(RuntimeError, match="Incremental unassign broker error"):
        worker._on_partitions_revoked(failing_consumer, [TopicPartition("streamforge.rides.v1", 0)])

    # Partition 0 was removed before the broker call, preventing stale ownership retention
    assert ("streamforge.rides.v1", 0) not in worker.assigned_partitions
    assert worker.assigned_partitions == {("streamforge.rides.v1", 1)}
    assert worker._halted is True
    assert "Fatal error during incremental partition unassignment" in str(worker._halt_reason)


def test_empty_assignment_handles_cleanly(mock_consumer_setup):
    """Test 8: Empty partition assignment handles cleanly without error."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    worker.assigned_partitions = {("streamforge.rides.v1", 0)}
    worker._on_partitions_assigned(consumer, [])

    assert worker.assigned_partitions == {("streamforge.rides.v1", 0)}
    assert len(consumer.incremental_assigned) == 1
    assert consumer.incremental_assigned[0] == []


def test_unknown_partition_revocation_does_not_corrupt_tracking(mock_consumer_setup):
    """Test 9: Revoking an untracked partition does not corrupt existing ownership state."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    worker.assigned_partitions = {("streamforge.rides.v1", 0)}
    # Revoke partition 99 which was not assigned
    worker._on_partitions_revoked(consumer, [TopicPartition("streamforge.rides.v1", 99)])

    assert worker.assigned_partitions == {("streamforge.rides.v1", 0)}
    assert len(consumer.incremental_unassigned) == 1


def test_commit_ownership_guard_rejects_unassigned_single_message(mock_consumer_setup):
    """Test 10A: _commit_offset rejects committing offsets for partitions outside tracked ownership."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}

    msg = MockMessage(topic="streamforge.rides.v1", partition=1, offset=10, key=None, value=b"{}")

    with pytest.raises(RuntimeError, match="Cannot commit offset for unassigned partition"):
        worker._commit_offset(msg)


def test_commit_ownership_guard_rejects_unassigned_batch(mock_consumer_setup):
    """Test 10B: _commit_batch_offsets rejects target offsets containing unassigned partitions."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}

    target_offsets = {
        ("streamforge.rides.v1", 0): 11,
        ("streamforge.rides.v1", 1): 5,  # Unassigned!
    }

    with pytest.raises(RuntimeError, match="Cannot commit batch offsets for unassigned/revoked partitions"):
        worker._commit_batch_offsets(target_offsets, message_count=2)


def test_original_partition_list_passed_to_incremental_apis(mock_consumer_setup):
    """Test 11: Callback passes the original partition list object to the incremental librdkafka APIs."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    consumer = mock_consumer_setup[0]

    plist = [TopicPartition("streamforge.rides.v1", 0)]
    worker._on_partitions_assigned(consumer, plist)
    assert consumer.incremental_assigned[0] is plist

    worker._on_partitions_revoked(consumer, plist)
    assert consumer.incremental_unassigned[0] is plist


def test_configuration_protection_rejects_incompatible_strategy():
    """Test 12: Incompatible partition.assignment.strategy override raises ValueError."""
    with pytest.raises(ValueError, match="Unsafe consumer configuration override: 'partition.assignment.strategy'"):
        StreamConsumerWorker(
            processor=DummyProcessor(),
            consumer_config={"partition.assignment.strategy": "range,roundrobin"},
            dry_run=False,
        )


def test_default_configuration_includes_cooperative_sticky_and_classic(mock_consumer_setup):
    """Test 13: Default consumer configuration sets cooperative-sticky and classic group protocol."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), dry_run=False)

    assert worker.consumer_config["partition.assignment.strategy"] == "cooperative-sticky"
    assert worker.consumer_config["group.protocol"] == "classic"
    assert worker.consumer_config["enable.auto.commit"] is False
    assert worker.consumer_config["enable.auto.offset.store"] is False


def test_close_resets_assigned_partitions(mock_consumer_setup):
    """Test 14: Worker close() cleanly clears assigned partition ownership."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 1)}
    worker.is_running = True

    worker.close()

    assert len(worker.assigned_partitions) == 0
    assert worker.is_running is False


def test_empty_ownership_guard_rejects_commit(mock_consumer_setup):
    """Test 15: Empty assigned_partitions fails closed, rejecting both single and batch commits."""
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    assert len(worker.assigned_partitions) == 0

    msg = MockMessage(topic="streamforge.rides.v1", partition=0, offset=10, key=None, value=b"{}")
    with pytest.raises(RuntimeError, match="Cannot commit offset for unassigned partition"):
        worker._commit_offset(msg)

    target_offsets = {("streamforge.rides.v1", 0): 11}
    with pytest.raises(RuntimeError, match="Cannot commit batch offsets for unassigned/revoked partitions"):
        worker._commit_batch_offsets(target_offsets, message_count=1)


def test_compatible_string_override_accepted(mock_consumer_setup):
    """Test 16: Supplying identical values for protected config does not raise ValueError."""
    worker = StreamConsumerWorker(
        processor=DummyProcessor(),
        consumer_config={
            "partition.assignment.strategy": "cooperative-sticky",
            "group.protocol": "classic",
        },
        dry_run=False,
    )
    assert worker.consumer_config["partition.assignment.strategy"] == "cooperative-sticky"
    assert worker.consumer_config["group.protocol"] == "classic"


def test_dynamically_constructed_compatible_strategy_string_accepted(mock_consumer_setup):
    """Test 17: Dynamically constructed string equal in value but distinct in identity is accepted (value equality !=)."""
    dynamic_strategy = str("cooperative" + "-sticky")
    dynamic_protocol = str("clas" + "sic")
    worker = StreamConsumerWorker(
        processor=DummyProcessor(),
        consumer_config={
            "partition.assignment.strategy": dynamic_strategy,
            "group.protocol": dynamic_protocol,
        },
        dry_run=False,
    )
    assert worker.consumer_config["partition.assignment.strategy"] == "cooperative-sticky"
    assert worker.consumer_config["group.protocol"] == "classic"


def test_incompatible_group_protocol_rejected():
    """Test 18: Incompatible group.protocol override (e.g. consumer / KIP-848) raises ValueError."""
    with pytest.raises(ValueError, match="Unsafe consumer configuration override: 'group.protocol' must be classic"):
        StreamConsumerWorker(
            processor=DummyProcessor(),
            consumer_config={"group.protocol": "consumer"},
            dry_run=False,
        )


def test_missing_incremental_assign_api_fail_stop():
    """Test 19: Consumer double lacking incremental_assign causes _on_partitions_assigned to fail-stop."""
    class IncompleteConsumerDouble:
        def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
            pass

    consumer = IncompleteConsumerDouble()
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=True)

    with pytest.raises(RuntimeError, match="does not support required incremental_assign API"):
        worker._on_partitions_assigned(consumer, [TopicPartition("streamforge.rides.v1", 0)])

    assert worker._halted is True
    assert "incremental_assign API" in worker._halt_reason


def test_missing_incremental_unassign_api_fail_stop():
    """Test 20: Consumer double lacking incremental_unassign causes _on_partitions_revoked to fail-stop."""
    class IncompleteConsumerDouble:
        def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
            pass

    consumer = IncompleteConsumerDouble()
    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=True)
    worker.assigned_partitions = {("streamforge.rides.v1", 0)}

    with pytest.raises(RuntimeError, match="does not support required incremental_unassign API"):
        worker._on_partitions_revoked(consumer, [TopicPartition("streamforge.rides.v1", 0)])

    assert worker._halted is True
    assert "incremental_unassign API" in worker._halt_reason
    # Partition 0 was removed before error was raised
    assert ("streamforge.rides.v1", 0) not in worker.assigned_partitions


def test_subscription_callback_registration_failure_raises_immediately(monkeypatch):
    """Test 21: Consumer whose subscribe() rejects rebalance callback kwargs raises RuntimeError immediately with no silent fallback."""
    class IncompatibleSubscribeConsumer:
        def subscribe(self, topics):
            # Only accepts 1 argument; raises TypeError when on_assign/on_revoke/on_lost are passed
            raise TypeError("subscribe() got unexpected keyword arguments: 'on_assign'")

    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: IncompatibleSubscribeConsumer())

    with pytest.raises(RuntimeError, match="Failed to initialize Kafka consumer"):
        StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)


def test_incremental_unassign_failure_on_lost_halts_worker(monkeypatch):
    """Test 22: Incremental unassign broker exception in _on_partitions_lost halts the worker."""
    failing_consumer = MockConsumerDouble(fail_unassign=True)
    monkeypatch.setattr(worker_module.confluent_kafka, "Consumer", lambda cfg: failing_consumer)

    worker = StreamConsumerWorker(processor=DummyProcessor(), topic="streamforge.rides.v1", dry_run=False)
    worker.assigned_partitions = {("streamforge.rides.v1", 0), ("streamforge.rides.v1", 1)}

    with pytest.raises(RuntimeError, match="Incremental unassign broker error"):
        worker._on_partitions_lost(failing_consumer, [TopicPartition("streamforge.rides.v1", 0)])

    assert worker._halted is True
    assert "Fatal error during incremental partition unassignment on lost partitions" in str(worker._halt_reason)
    assert ("streamforge.rides.v1", 0) not in worker.assigned_partitions
    assert worker.assigned_partitions == {("streamforge.rides.v1", 1)}
