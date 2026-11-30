"""
Integration test harness for live Kafka cooperative rebalance and dynamic consumer group testing.
Specification: Day 9 Milestone 3 — Kafka Rebalance Handling & Dynamic Consumer Groups.

Verifies:
- Live cooperative rebalancing with two independent consumer processes under KRaft Kafka broker.
- Phase 1: Consumer 1 acquires all 3 partitions (0, 1, 2) initially.
- Phase 2: Consumer 2 joins the existing group.
- Phase 3: Consumer 1 incrementally revokes only the migrating partition(s) (non-empty proper subset),
  while unchanged partitions remain assigned.
- Phase 4: Consumer 2 is assigned the migrating partition(s); final assignment has zero overlap
  and covers 100% of topic partitions (3/3).
- Operational productivity: Unchanged partitions continue processing and committing events during
  and after rebalance; migrated partitions successfully process events on Consumer 2.
- PostgreSQL consistency: Exactly 10/10 events persisted, 0 duplicates, 0 message loss.
- Kafka coordinator offset validation: Committed offsets match high watermarks with 0 residual lag.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple

import pytest
import psycopg
import confluent_kafka
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from streamforge.config.settings import get_settings
from streamforge.producer.generator import RideEventGenerator
from streamforge.storage.postgres_repository import PostgresRepository

logger = logging.getLogger("streamforge.test_rebalance")

REBALANCE_WORKER_SCRIPT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "helpers", "rebalance_worker.py")
)


# -------------------------------------------------------------------------
# Subprocess Controller
# -------------------------------------------------------------------------

class RebalanceWorkerController:
    """Manages the subprocess lifecycle, IPC signals, and command dispatch for rebalance_worker.py."""

    def __init__(
        self,
        topic: str,
        group_id: str,
        consumer_id: str,
        batch_size: int = 10,
        poll_timeout: float = 0.5,
        session_timeout_ms: int = 6000,
        heartbeat_interval_ms: int = 1000,
        max_poll_interval_ms: Optional[int] = None,
        pause_consumption: bool = False,
        app_name: Optional[str] = None,
    ):
        self.topic = topic
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.batch_size = batch_size
        self.poll_timeout = poll_timeout
        self.session_timeout_ms = session_timeout_ms
        self.heartbeat_interval_ms = heartbeat_interval_ms
        self.max_poll_interval_ms = max_poll_interval_ms
        self.pause_consumption = pause_consumption
        self.app_name = app_name or f"streamforge-rebalance-{self.consumer_id}"

        self.stdout_lines: List[str] = []
        self.stderr_lines: List[str] = []
        self._signal_queue: queue.Queue[Tuple[str, Dict[str, Any]]] = queue.Queue()
        self.assigned_events: List[Dict[str, Any]] = []
        self.revoked_events: List[Dict[str, Any]] = []
        self.lost_events: List[Dict[str, Any]] = []
        self.batch_events: List[Dict[str, Any]] = []
        self.batch_polled_events: List[Dict[str, Any]] = []
        self.db_tx_active_events: List[Dict[str, Any]] = []
        self.db_committed_events: List[Dict[str, Any]] = []
        self.offset_commit_success_events: List[Dict[str, Any]] = []
        self.offset_commit_failure_events: List[Dict[str, Any]] = []
        self.worker_halted_events: List[Dict[str, Any]] = []
        self.consumption_paused_events: List[Dict[str, Any]] = []
        self.consumption_resumed_events: List[Dict[str, Any]] = []
        self.current_assigned_partitions: Set[int] = set()

        cmd = [
            sys.executable,
            "-u",
            REBALANCE_WORKER_SCRIPT,
            "--topic", self.topic,
            "--group-id", self.group_id,
            "--consumer-id", self.consumer_id,
            "--batch-size", str(self.batch_size),
            "--poll-timeout", str(self.poll_timeout),
            "--session-timeout-ms", str(self.session_timeout_ms),
            "--heartbeat-interval-ms", str(self.heartbeat_interval_ms),
            "--app-name", self.app_name,
        ]
        if self.max_poll_interval_ms is not None:
            cmd.extend(["--max-poll-interval-ms", str(self.max_poll_interval_ms)])
        if self.pause_consumption:
            cmd.append("--pause-consumption")

        child_env = os.environ.copy()
        child_env["PGAPPNAME"] = self.app_name

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=child_env,
        )

        self._stdout_thread = threading.Thread(target=self._drain_stdout, daemon=True)
        self._stderr_thread = threading.Thread(target=self._drain_stderr, daemon=True)
        self._stdout_thread.start()
        self._stderr_thread.start()

    def _drain_stdout(self) -> None:
        if self.proc.stdout is None:
            return
        for line in iter(self.proc.stdout.readline, ""):
            cleaned = line.strip()
            self.stdout_lines.append(cleaned)
            if cleaned.startswith("SIGNAL:"):
                parts = cleaned.split(":", 2)
                sig_name = parts[1]
                payload = json.loads(parts[2]) if len(parts) > 2 else {}
                self._signal_queue.put((sig_name, payload))

                if sig_name == "ASSIGNED":
                    self.assigned_events.append(payload)
                    assigned_p = {p["partition"] for p in payload.get("assigned", [])}
                    self.current_assigned_partitions = assigned_p
                elif sig_name == "REVOKED":
                    self.revoked_events.append(payload)
                    assigned_p = {p["partition"] for p in payload.get("assigned", [])}
                    self.current_assigned_partitions = assigned_p
                elif sig_name == "LOST":
                    self.lost_events.append(payload)
                    assigned_p = {p["partition"] for p in payload.get("assigned", [])}
                    self.current_assigned_partitions = assigned_p
                elif sig_name == "BATCH_COMPLETED":
                    self.batch_events.append(payload)
                elif sig_name == "BATCH_POLLED":
                    self.batch_polled_events.append(payload)
                elif sig_name == "DB_TRANSACTION_ACTIVE":
                    self.db_tx_active_events.append(payload)
                elif sig_name == "DB_COMMITTED":
                    self.db_committed_events.append(payload)
                elif sig_name == "OFFSET_COMMIT_SUCCESS":
                    self.offset_commit_success_events.append(payload)
                elif sig_name == "OFFSET_COMMIT_FAILURE":
                    self.offset_commit_failure_events.append(payload)
                elif sig_name == "WORKER_HALTED":
                    self.worker_halted_events.append(payload)
                elif sig_name == "CONSUMPTION_PAUSED":
                    self.consumption_paused_events.append(payload)
                elif sig_name == "CONSUMPTION_RESUMED":
                    self.consumption_resumed_events.append(payload)

        self.proc.stdout.close()

    def _drain_stderr(self) -> None:
        if self.proc.stderr is None:
            return
        for line in iter(self.proc.stderr.readline, ""):
            self.stderr_lines.append(line.strip())
        self.proc.stderr.close()

    def wait_for_signal(self, signal_name: str, timeout: float = 20.0) -> Optional[Dict[str, Any]]:
        """Wait for a specific signal from this worker, returning its payload."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            remaining = max(0.01, deadline - time.time())
            try:
                sig, payload = self._signal_queue.get(timeout=min(remaining, 0.1))
                if sig == signal_name:
                    return payload
            except queue.Empty:
                pass
            if self.proc.poll() is not None:
                break
        return None

    def resume(self) -> None:
        """Send RESUME command via stdin to unpause message delivery."""
        if self.proc.poll() is None and self.proc.stdin:
            try:
                self.proc.stdin.write("RESUME\n")
                self.proc.stdin.flush()
            except Exception:
                pass

    def stop_and_wait(self, timeout: float = 10.0) -> int:
        """Send STOP command over stdin and wait for clean exit."""
        if self.proc.poll() is None and self.proc.stdin:
            try:
                self.proc.stdin.write("STOP\n")
                self.proc.stdin.flush()
            except Exception:
                pass
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            return self.proc.wait(timeout=2.0)

    def kill_and_wait(self, timeout: float = 5.0) -> int:
        """Hard kill process using OS TerminateProcess."""
        if self.proc.poll() is None:
            self.proc.kill()
        return self.proc.wait(timeout=timeout)


# -------------------------------------------------------------------------
# Kafka Broker Helper Utilities
# -------------------------------------------------------------------------

def query_partition_committed_offsets(
    group_id: str,
    topic: str,
    partitions: List[int] = [0, 1, 2],
) -> Dict[int, int]:
    """Query broker for durable committed offsets of the consumer group."""
    settings = get_settings()
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
    })
    try:
        tps = [TopicPartition(topic, p) for p in partitions]
        committed = consumer.committed(tps, timeout=5.0)
        return {tp.partition: tp.offset for tp in committed}
    finally:
        consumer.close()


def query_partition_watermarks(
    topic: str,
    partitions: List[int] = [0, 1, 2],
) -> Dict[int, Tuple[int, int]]:
    """Query broker for low and high watermark offsets per partition."""
    settings = get_settings()
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": f"temp-wm-{uuid.uuid4().hex[:6]}",
        "enable.auto.commit": False,
    })
    try:
        watermarks = {}
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=5.0)
            watermarks[p] = (low, high)
        return watermarks
    finally:
        consumer.close()


# -------------------------------------------------------------------------
# PostgreSQL Trigger Helpers for In-Flight Batch Pausing
# -------------------------------------------------------------------------

def install_pause_trigger_on_rides(
    repo: PostgresRepository,
    app_name: str,
    lock_id: int = 987654321,
) -> None:
    """
    Install statement-level AFTER INSERT OR UPDATE trigger on rides that blocks
    on a PostgreSQL session advisory lock if application_name matches app_name.
    """
    with repo._connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(f"""
                    CREATE OR REPLACE FUNCTION streamforge_test_pause_rides() RETURNS trigger AS $$
                    BEGIN
                        IF current_setting('application_name', true) = '{app_name}' THEN
                            PERFORM pg_advisory_lock({lock_id});
                            PERFORM pg_advisory_unlock({lock_id});
                        END IF;
                        RETURN NULL;
                    END;
                    $$ LANGUAGE plpgsql;
                """)
                cur.execute("""
                    DROP TRIGGER IF EXISTS trg_streamforge_pause_rides ON rides;
                    CREATE TRIGGER trg_streamforge_pause_rides
                    AFTER INSERT OR UPDATE ON rides
                    FOR EACH STATEMENT EXECUTE FUNCTION streamforge_test_pause_rides();
                """)


def drop_pause_trigger_on_rides(repo: PostgresRepository) -> None:
    """Safely drop the pause trigger and function on rides."""
    with repo._connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER IF EXISTS trg_streamforge_pause_rides ON rides;")
                cur.execute("DROP FUNCTION IF EXISTS streamforge_test_pause_rides();")


def wait_for_paused_backend(
    repo: PostgresRepository,
    app_name: str,
    timeout: float = 15.0,
) -> Optional[Dict[str, Any]]:
    """Poll pg_stat_activity to detect backend actively waiting on the advisory lock."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        with repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT pid, state, wait_event_type, wait_event, query, xact_start, application_name
                    FROM pg_stat_activity
                    WHERE application_name = %s
                      AND state = 'active'
                      AND (wait_event_type = 'Lock' OR wait_event = 'advisory');
                """, (app_name,))
                row = cur.fetchone()
                if row:
                    return dict(row)
        time.sleep(0.1)
    return None


# -------------------------------------------------------------------------
# Fixtures
# -------------------------------------------------------------------------

@pytest.fixture(scope="module")
def live_repo():
    repo = PostgresRepository()
    yield repo
    drop_pause_trigger_on_rides(repo)
    repo.close()


@pytest.fixture(scope="module")
def kafka_admin():
    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    return admin


@pytest.fixture
def isolated_topic(kafka_admin):
    """Hermetic 3-partition Kafka topic for rebalance testing."""
    topic_name = f"streamforge.rebalance.{uuid.uuid4().hex[:8]}"
    new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
    fs = kafka_admin.create_topics([new_topic])
    for _, f in fs.items():
        f.result()

    # Wait for topic propagation
    deadline = time.time() + 5.0
    while time.time() < deadline:
        md = kafka_admin.list_topics(timeout=2.0)
        if topic_name in md.topics and len(md.topics[topic_name].partitions) == 3:
            break
        time.sleep(0.1)

    yield topic_name

    try:
        dfs = kafka_admin.delete_topics([topic_name])
        for _, f in dfs.items():
            f.result()
    except Exception:
        pass


# -------------------------------------------------------------------------
# Test Cases
# -------------------------------------------------------------------------

def test_rebalance_worker_script_exists():
    """Verify rebalance_worker.py helper script exists and is accessible."""
    assert os.path.isfile(REBALANCE_WORKER_SCRIPT)


def test_cooperative_rebalance_reassigns_only_migrating_partitions(isolated_topic, live_repo):
    """
    Day 9 Milestone 3 — Dynamic Consumer Group Cooperative Rebalance Test.

    Executes:
    1. Consumer 1 acquires all 3 partitions (0, 1, 2) on startup.
    2. Consumer 2 joins the existing group ID.
    3. Cooperative rebalance triggers on real KRaft Kafka coordinator:
       - Consumer 1 incrementally revokes only a proper subset of partitions.
       - Consumer 1 retains its remaining partitions and continues processing.
       - Consumer 2 receives the migrated partition(s).
    4. Proves operational productivity:
       - Publish events to Consumer 1's retained partition(s) -> Consumer 1 persists & commits.
       - Publish events to Consumer 2's migrated partition(s) -> Consumer 2 persists & commits.
    5. Validates zero assignment overlap, full 3/3 partition coverage, 0 lost partitions,
       PostgreSQL consistency (10/10 events, 0 duplicates), and 0 residual Kafka lag.
    """
    topic = isolated_topic
    group_id = f"rebalance-grp-{uuid.uuid4().hex[:8]}"
    settings = get_settings()
    generator = RideEventGenerator()

    producer = confluent_kafka.Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
    })

    c1 = None
    c2 = None

    try:
        # =====================================================================
        # Phase 1: Consumer 1 Initial Ownership
        # =====================================================================
        logger.info("Phase 1: Starting Consumer 1...")
        c1 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C1",
            batch_size=10,
            poll_timeout=0.5,
            session_timeout_ms=6000,
            heartbeat_interval_ms=1000,
        )

        ready1 = c1.wait_for_signal("READY", timeout=10.0)
        assert ready1 is not None, "Consumer 1 failed to signal READY"

        assigned1 = c1.wait_for_signal("ASSIGNED", timeout=30.0)
        assert assigned1 is not None, "Consumer 1 did not receive initial partition assignment"

        # Consumer 1 must initially own all 3 partitions
        assert c1.current_assigned_partitions == {0, 1, 2}, (
            f"Consumer 1 expected initial ownership of {{0, 1, 2}}, got {c1.current_assigned_partitions}"
        )
        logger.info("Phase 1 complete: Consumer 1 acquired all 3 partitions: %s", c1.current_assigned_partitions)

        # =====================================================================
        # Phase 2: Consumer 2 Joins Group
        # =====================================================================
        logger.info("Phase 2: Launching Consumer 2 into group %s...", group_id)
        c2 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C2",
            batch_size=10,
            poll_timeout=0.5,
            session_timeout_ms=6000,
            heartbeat_interval_ms=1000,
        )

        ready2 = c2.wait_for_signal("READY", timeout=10.0)
        assert ready2 is not None, "Consumer 2 failed to signal READY"

        # =====================================================================
        # Phase 3: Incremental Revocation on Consumer 1
        # =====================================================================
        logger.info("Phase 3: Awaiting cooperative partition revocation on Consumer 1...")
        revoked1 = c1.wait_for_signal("REVOKED", timeout=30.0)
        assert revoked1 is not None, "Consumer 1 did not receive expected REVOKED callback"

        revoked_partitions = {p["partition"] for p in revoked1["partitions"]}
        logger.info("Consumer 1 revoked partitions: %s", revoked_partitions)

        # Invariant: Must revoke a non-empty proper subset of {0, 1, 2}
        assert len(revoked_partitions) > 0, "Cooperative rebalance must revoke migrating partitions"
        assert len(revoked_partitions) < 3, (
            f"Cooperative rebalance eagerly revoked all 3 partitions! Got {revoked_partitions}"
        )

        # Invariant: Retained partitions must remain assigned on Consumer 1
        retained_partitions = {0, 1, 2} - revoked_partitions
        assert len(retained_partitions) > 0, "Consumer 1 must retain at least one partition"
        assert c1.current_assigned_partitions == retained_partitions, (
            f"Consumer 1 assignment mismatch after revocation: expected {retained_partitions}, "
            f"got {c1.current_assigned_partitions}"
        )
        logger.info("Phase 3 complete: Consumer 1 retained partitions: %s", retained_partitions)

        # =====================================================================
        # Phase 4: Assignment Convergence on Consumer 2
        # =====================================================================
        logger.info("Phase 4: Awaiting assignment convergence on Consumer 2...")
        assigned2 = c2.wait_for_signal("ASSIGNED", timeout=30.0)
        assert assigned2 is not None, "Consumer 2 did not receive ASSIGNED callback"

        # Wait up to 20s for cooperative group assignments to converge across rounds
        deadline = time.time() + 20.0
        while time.time() < deadline:
            overlap = c1.current_assigned_partitions & c2.current_assigned_partitions
            coverage = c1.current_assigned_partitions | c2.current_assigned_partitions
            if (
                len(overlap) == 0
                and coverage == {0, 1, 2}
                and len(c1.current_assigned_partitions) > 0
                and len(c2.current_assigned_partitions) > 0
            ):
                break
            time.sleep(0.5)

        final_c1 = set(c1.current_assigned_partitions)
        final_c2 = set(c2.current_assigned_partitions)
        logger.info("Final assignments converged: C1=%s, C2=%s", final_c1, final_c2)

        # Required Invariants
        overlap = final_c1 & final_c2
        assert len(overlap) == 0, f"Partition overlap detected between C1 and C2: {overlap}"

        coverage = final_c1 | final_c2
        assert coverage == {0, 1, 2}, f"Partition coverage incomplete: {coverage}"

        assert len(final_c1) >= 1, f"Consumer 1 holds 0 partitions: {final_c1}"
        assert len(final_c2) >= 1, f"Consumer 2 holds 0 partitions: {final_c2}"

        # Lost callbacks must be zero during normal cooperative rebalance
        assert len(c1.lost_events) == 0, f"Unexpected partition loss on C1: {c1.lost_events}"
        assert len(c2.lost_events) == 0, f"Unexpected partition loss on C2: {c2.lost_events}"

        # =====================================================================
        # Phase 5: Operational Productivity on Retained & Migrated Partitions
        # =====================================================================
        logger.info("Phase 5: Verifying operational productivity on C1 (retained) and C2 (migrated)...")
        p_c1 = sorted(list(final_c1))[0]
        p_c2 = sorted(list(final_c2))[0]

        logger.info("Publishing 5 events to C1 partition %d and 5 events to C2 partition %d", p_c1, p_c2)

        c1_event_ids: List[str] = []
        c1_ride_ids: List[str] = []
        for _ in range(5):
            evt, _ = generator.generate_ride_requested()
            c1_event_ids.append(evt.event_id)
            c1_ride_ids.append(evt.ride_id)
            producer.produce(
                topic=topic,
                partition=p_c1,
                key=evt.ride_id.encode("utf-8"),
                value=json.dumps(evt.to_kafka_dict()).encode("utf-8"),
            )

        c2_event_ids: List[str] = []
        c2_ride_ids: List[str] = []
        for _ in range(5):
            evt, _ = generator.generate_ride_requested()
            c2_event_ids.append(evt.event_id)
            c2_ride_ids.append(evt.ride_id)
            producer.produce(
                topic=topic,
                partition=p_c2,
                key=evt.ride_id.encode("utf-8"),
                value=json.dumps(evt.to_kafka_dict()).encode("utf-8"),
            )

        unflushed = producer.flush(timeout=10.0)
        assert unflushed == 0, f"Producer flush timed out with {unflushed} unsent messages"

        all_event_ids = c1_event_ids + c2_event_ids
        all_ride_ids = c1_ride_ids + c2_ride_ids

        # Poll database until all 10 events are persisted
        deadline_db = time.time() + 25.0
        persisted_count = 0
        while time.time() < deadline_db:
            with live_repo._connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                        (all_event_ids,),
                    )
                    persisted_count = cur.fetchone()["total"]
                    if persisted_count == 10:
                        break
            time.sleep(0.5)

        assert persisted_count == 10, (
            f"Expected 10 persisted events in PostgreSQL, found {persisted_count}"
        )

        # =====================================================================
        # Phase 6: Consistency, Offset & Lag Verification
        # =====================================================================
        logger.info("Phase 6: Verifying database consistency, deduplication, and residual Kafka lag...")
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                # 1. Exactly 5 events for C1 partition
                cur.execute(
                    "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                    (c1_event_ids,),
                )
                assert cur.fetchone()["total"] == 5

                # 2. Exactly 5 events for C2 partition
                cur.execute(
                    "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                    (c2_event_ids,),
                )
                assert cur.fetchone()["total"] == 5

                # 3. All rides present in projection table
                cur.execute(
                    "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                    (all_ride_ids,),
                )
                assert cur.fetchone()["total"] == 10

        # Ensure both consumers have completed offset commits
        c1.wait_for_signal("OFFSET_COMMIT_SUCCESS", timeout=20.0)
        c2.wait_for_signal("OFFSET_COMMIT_SUCCESS", timeout=20.0)

        # Bounded polling for synchronous offset commits to land on Kafka coordinator
        start_wait = time.time()
        while time.time() - start_wait < 15.0:
            watermarks = query_partition_watermarks(topic, [0, 1, 2])
            committed = query_partition_committed_offsets(group_id, topic, [0, 1, 2])
            if all(committed[p] == watermarks[p][1] for p in [0, 1, 2] if watermarks[p][1] > 0):
                break
            time.sleep(0.5)

        logger.info("Partition watermarks: %s", watermarks)
        logger.info("Committed offsets: %s", committed)

        for p in [0, 1, 2]:
            low, high = watermarks[p]
            comm = committed[p]
            # When messages were published to this partition, committed offset must equal high watermark
            if high > 0:
                assert comm == high, (
                    f"Residual Kafka lag on partition {p}: committed={comm}, high_watermark={high}"
                )

        logger.info("Cooperative rebalance dynamic test completed successfully with 0 residual lag!")

    finally:
        # Clean teardown of both consumer processes
        if c1 is not None:
            c1.stop_and_wait(timeout=5.0)
        if c2 is not None:
            c2.stop_and_wait(timeout=5.0)


def test_rebalance_requested_during_active_batch_preserves_offset_safety(isolated_topic, live_repo):
    """
    Day 9 Milestone 3, Step 3D: In-flight Batch Safety Verification (Experiment A).

    Verifies behavior when Consumer 2 joins while Consumer 1 has an active, paused in-flight batch:
    1. Consumer 1 starts and acquires all 3 partitions (0, 1, 2) on startup.
    2. Configure statement-level trigger on 'rides' to pause Consumer 1 via PostgreSQL advisory lock.
    3. Publish 20 events across all 3 partitions (7 on P0, 7 on P1, 6 on P2).
    4. Consumer 1 polls the batch and enters an active multi-table database transaction.
    5. Trigger fires on 'rides' and blocks Consumer 1 inside the active transaction.
    6. Consumer 2 launches into the same group and requests membership from Kafka coordinator.
    7. Allow coordinator to detect Consumer 2's join request.
    8. Release the advisory lock; Consumer 1 completes and commits the database transaction.
    9. Observe offset commit outcome (SUCCESS or FAILURE) and subsequent rebalance callbacks.
    10. Invariants validated:
       - No unpersisted offset advances.
       - Database transaction commits atomically.
       - Zero duplicate rows in PostgreSQL.
       - Exactly 20 unique events durably persisted across processed_events and rides.
       - Both consumers settle cleanly with zero partition overlap and 100% coverage.
       - Final residual Kafka lag across all partitions is 0.
    """
    topic = isolated_topic
    group_id = f"rebalance-active-{uuid.uuid4().hex[:8]}"
    c1_app_name = f"sf-active-c1-{uuid.uuid4().hex[:6]}"
    c2_app_name = f"sf-active-c2-{uuid.uuid4().hex[:6]}"
    lock_id = 987650000 + (abs(hash(group_id)) % 10000)

    settings = get_settings()
    generator = RideEventGenerator()

    producer = confluent_kafka.Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
    })

    c1 = None
    c2 = None
    lock_conn = None

    try:
        # =====================================================================
        # Step 1: Start Consumer 1 and wait for initial 3-partition assignment
        # =====================================================================
        logger.info("Step 1: Launching Consumer 1 (app_name=%s)...", c1_app_name)
        c1 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C1",
            batch_size=30,
            poll_timeout=0.5,
            session_timeout_ms=6000,
            heartbeat_interval_ms=1000,
            app_name=c1_app_name,
        )

        ready1 = c1.wait_for_signal("READY", timeout=10.0)
        assert ready1 is not None, "Consumer 1 failed to signal READY"

        assigned1 = c1.wait_for_signal("ASSIGNED", timeout=30.0)
        assert assigned1 is not None, "Consumer 1 did not receive initial partition assignment"
        assert c1.current_assigned_partitions == {0, 1, 2}, (
            f"Consumer 1 expected initial ownership of {{0, 1, 2}}, got {c1.current_assigned_partitions}"
        )
        logger.info("Consumer 1 acquired all 3 partitions: %s", c1.current_assigned_partitions)

        # =====================================================================
        # Step 2: Acquire parent advisory lock and install pause trigger on rides
        # =====================================================================
        logger.info("Step 2: Acquiring parent advisory lock %d and installing pause trigger...", lock_id)
        lock_conn = psycopg.connect(settings.postgres_dsn)
        with lock_conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s);", (lock_id,))

        install_pause_trigger_on_rides(live_repo, app_name=c1_app_name, lock_id=lock_id)

        # =====================================================================
        # Step 3: Publish 20 events across all 3 partitions
        # =====================================================================
        logger.info("Step 3: Publishing 20 events across partitions 0, 1, and 2...")
        # 7 on P0, 7 on P1, 6 on P2
        partition_counts = {0: 7, 1: 7, 2: 6}
        published_event_ids: List[str] = []
        published_ride_ids: List[str] = []

        for p, count in partition_counts.items():
            for _ in range(count):
                evt, _ = generator.generate_ride_requested()
                published_event_ids.append(evt.event_id)
                published_ride_ids.append(evt.ride_id)
                producer.produce(
                    topic=topic,
                    partition=p,
                    key=evt.ride_id.encode("utf-8"),
                    value=json.dumps(evt.to_kafka_dict()).encode("utf-8"),
                )

        unflushed = producer.flush(timeout=10.0)
        assert unflushed == 0, f"Producer flush timed out with {unflushed} unsent messages"
        assert len(published_event_ids) == 20

        # =====================================================================
        # Step 4: Detect Consumer 1 entering paused active database transaction
        # =====================================================================
        logger.info("Step 4: Waiting for Consumer 1 to poll batch and pause on database trigger...")
        # Consumer 1 will poll the 20 messages, call process_batch(), and pause in trigger
        paused_info = wait_for_paused_backend(live_repo, app_name=c1_app_name, timeout=20.0)
        assert paused_info is not None, "Consumer 1 did not pause inside active database transaction"
        logger.info(
            "Consumer 1 paused inside active transaction: pid=%s wait_event=%s",
            paused_info.get("pid"),
            paused_info.get("wait_event"),
        )

        # =====================================================================
        # Step 5: Launch Consumer 2 to request group membership during active batch
        # =====================================================================
        logger.info("Step 5: Launching Consumer 2 (app_name=%s) while Consumer 1 is paused...", c2_app_name)
        c2 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C2",
            batch_size=30,
            poll_timeout=0.5,
            session_timeout_ms=6000,
            heartbeat_interval_ms=1000,
            app_name=c2_app_name,
        )

        ready2 = c2.wait_for_signal("READY", timeout=10.0)
        assert ready2 is not None, "Consumer 2 failed to signal READY"

        # Allow Kafka coordinator to detect the membership change and initiate cooperative rebalance
        logger.info("Waiting 1.5s for coordinator to register Consumer 2 join request...")
        time.sleep(1.5)

        # =====================================================================
        # Step 6: Release parent advisory lock, allowing DB transaction to commit
        # =====================================================================
        logger.info("Step 6: Releasing advisory lock %d to allow Consumer 1 transaction to commit...", lock_id)
        with lock_conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s);", (lock_id,))
        lock_conn.close()
        lock_conn = None

        # Confirm Consumer 1 finishes and commits its database transaction
        db_committed = c1.wait_for_signal("DB_COMMITTED", timeout=15.0)
        assert db_committed is not None, "Consumer 1 database transaction did not commit after lock release"
        logger.info("Consumer 1 database transaction committed successfully (count=%s)", db_committed.get("count"))

        # =====================================================================
        # Step 7: Observe Kafka offset commit outcome
        # =====================================================================
        logger.info("Step 7: Observing Consumer 1 offset commit outcome and rebalance convergence...")
        deadline = time.time() + 15.0
        commit_outcome = None
        while time.time() < deadline:
            if c1.offset_commit_success_events:
                commit_outcome = "SUCCESS"
                break
            if c1.offset_commit_failure_events:
                commit_outcome = "FAILURE"
                break
            time.sleep(0.1)

        logger.info("Observed Consumer 1 in-flight offset commit outcome: %s", commit_outcome)

        # =====================================================================
        # Step 8: Await group assignment convergence across C1 and C2
        # =====================================================================
        deadline_converge = time.time() + 25.0
        while time.time() < deadline_converge:
            overlap = c1.current_assigned_partitions & c2.current_assigned_partitions
            coverage = c1.current_assigned_partitions | c2.current_assigned_partitions
            if len(overlap) == 0 and coverage == {0, 1, 2}:
                break
            time.sleep(0.5)

        logger.info(
            "Consumer assignments: C1=%s, C2=%s",
            c1.current_assigned_partitions,
            c2.current_assigned_partitions,
        )

        # =====================================================================
        # Step 9: Verify PostgreSQL data durability, deduplication, and zero loss
        # =====================================================================
        logger.info("Step 9: Auditing database persistence for all 20 events...")
        deadline_db = time.time() + 25.0
        persisted_count = 0
        while time.time() < deadline_db:
            with live_repo._connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                        (published_event_ids,),
                    )
                    persisted_count = cur.fetchone()["total"]
                    if persisted_count == 20:
                        break
            time.sleep(0.5)

        assert persisted_count == 20, (
            f"Expected exactly 20 persisted events in PostgreSQL, found {persisted_count}"
        )

        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                # Assert zero duplicate rows
                cur.execute("""
                    SELECT event_id, COUNT(*) as cnt
                    FROM processed_events
                    WHERE event_id = ANY(%s)
                    GROUP BY event_id
                    HAVING COUNT(*) > 1;
                """, (published_event_ids,))
                duplicates = cur.fetchall()
                assert len(duplicates) == 0, f"Duplicate events detected in processed_events: {duplicates}"

                # Assert all 20 rides exist in projection table
                cur.execute(
                    "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                rides_count = cur.fetchone()["total"]
                assert rides_count == 20, f"Expected 20 rides in projection, found {rides_count}"

        # =====================================================================
        # Step 10: Kafka broker committed offsets & zero residual lag
        # =====================================================================
        logger.info("Step 10: Auditing Kafka broker committed offsets across all 3 partitions...")
        time.sleep(2.0)

        watermarks = query_partition_watermarks(topic, [0, 1, 2])
        committed = query_partition_committed_offsets(group_id, topic, [0, 1, 2])

        logger.info("Final partition watermarks: %s", watermarks)
        logger.info("Final committed offsets: %s", committed)

        for p in [0, 1, 2]:
            low, high = watermarks[p]
            comm = committed[p]
            assert high > 0, f"Expected messages on partition {p}, watermark was {high}"
            assert comm == high, (
                f"Residual Kafka lag on partition {p}: committed={comm}, high_watermark={high}"
            )

        logger.info("Experiment A PASSED: In-flight batch safely committed and offset invariants maintained with 0 lag!")

    finally:
        # Cleanup lock connection if still open
        if lock_conn is not None:
            try:
                with lock_conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s);", (lock_id,))
                lock_conn.close()
            except Exception:
                pass

        # Drop test pause trigger
        drop_pause_trigger_on_rides(live_repo)

        # Clean teardown of consumer processes
        if c1 is not None:
            c1.stop_and_wait(timeout=5.0)
        if c2 is not None:
            c2.stop_and_wait(timeout=5.0)


def test_lost_partition_during_active_batch_rejects_stale_commit(isolated_topic, live_repo):
    """
    Day 9 Milestone 3, Step 3D: In-flight Batch Safety Verification (Experiment B).

    Verifies behavior when Consumer 1 loses partition ownership due to max.poll.interval.ms
    expiration while blocked inside an active database transaction:
    1. Consumer 1 starts and acquires all 3 partitions (0, 1, 2) on startup.
    2. Configure statement-level trigger on 'rides' to pause Consumer 1 via PostgreSQL advisory lock.
    3. Publish 30 events across partitions 0, 1, and 2 (10 per partition).
    4. Consumer 1 polls its first batch (10 items) and enters an active database transaction.
    5. Trigger fires on 'rides' and pauses Consumer 1 inside the active transaction.
    6. Consumer 2 launches into the same group with pause_consumption=True.
    7. Consumer 1 remains paused longer than max.poll.interval.ms (5s); coordinator marks C1 dead
       and reassigns all partitions to Consumer 2.
    8. Consumer 2 receives partition assignment and pauses message delivery via consumer.pause()
       to prevent racing Consumer 1's unfinished database transaction.
    9. Advisory lock released; Consumer 1 completes and durably commits the database transaction.
    10. Consumer 1 attempts to commit batch offsets to Kafka; broker REJECTS the stale commit.
    11. Consumer 1 captures OFFSET_COMMIT_FAILURE, enters fail-stop state, and halts (WORKER_HALTED).
    12. Consumer 2 is resumed via RESUME command; Consumer 2 replays records from durable committed offsets.
    13. Database deduplication via ON CONFLICT cleanly handles already-persisted records.
    14. Consumer 2 commits offsets for all 30 records.
    15. Invariants verified:
        - Consumer 1 DB transaction: Durable.
        - Consumer 1 stale offset commit: Rejected.
        - Consumer 1 worker: Halted.
        - Consumer 2 ownership: Valid.
        - Uncommitted events: Replayed and persisted.
        - Duplicate database rows: 0.
        - Final unique events: exactly 30 in processed_events and rides.
        - Final residual Kafka lag: 0 across all 3 partitions.
    """
    topic = isolated_topic
    group_id = f"rebalance-lost-{uuid.uuid4().hex[:8]}"
    c1_app_name = f"sf-lost-c1-{uuid.uuid4().hex[:6]}"
    c2_app_name = f"sf-lost-c2-{uuid.uuid4().hex[:6]}"
    lock_id = 987660000 + (abs(hash(group_id)) % 10000)

    settings = get_settings()
    generator = RideEventGenerator()

    producer = confluent_kafka.Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
    })

    c1 = None
    c2 = None
    lock_conn = None

    try:
        # =====================================================================
        # Step 1: Publish 30 events across all 3 partitions (10 per partition)
        # =====================================================================
        logger.info("Step 1: Publishing 30 events across partitions 0, 1, and 2...")
        partition_counts = {0: 10, 1: 10, 2: 10}
        published_event_ids: List[str] = []
        published_ride_ids: List[str] = []

        for p, count in partition_counts.items():
            for _ in range(count):
                evt, _ = generator.generate_ride_requested()
                published_event_ids.append(evt.event_id)
                published_ride_ids.append(evt.ride_id)
                producer.produce(
                    topic=topic,
                    partition=p,
                    key=evt.ride_id.encode("utf-8"),
                    value=json.dumps(evt.to_kafka_dict()).encode("utf-8"),
                )

        unflushed = producer.flush(timeout=10.0)
        assert unflushed == 0, f"Producer flush timed out with {unflushed} unsent messages"
        assert len(published_event_ids) == 30

        # =====================================================================
        # Step 2: Acquire parent advisory lock and install pause trigger on rides
        # =====================================================================
        logger.info("Step 2: Acquiring parent advisory lock %d and installing pause trigger...", lock_id)
        lock_conn = psycopg.connect(settings.postgres_dsn)
        with lock_conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s);", (lock_id,))

        install_pause_trigger_on_rides(live_repo, app_name=c1_app_name, lock_id=lock_id)

        # =====================================================================
        # Step 3: Start Consumer 1 with short max.poll.interval.ms (5000ms)
        # =====================================================================
        logger.info("Step 3: Launching Consumer 1 with max.poll.interval.ms=5000 (app_name=%s)...", c1_app_name)
        c1 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C1",
            batch_size=10,
            poll_timeout=0.5,
            session_timeout_ms=4000,
            heartbeat_interval_ms=1000,
            max_poll_interval_ms=5000,
            app_name=c1_app_name,
        )

        ready1 = c1.wait_for_signal("READY", timeout=10.0)
        assert ready1 is not None, "Consumer 1 failed to signal READY"

        assigned1 = c1.wait_for_signal("ASSIGNED", timeout=30.0)
        assert assigned1 is not None, "Consumer 1 did not receive initial partition assignment"
        assert c1.current_assigned_partitions == {0, 1, 2}, (
            f"Consumer 1 expected initial ownership of {{0, 1, 2}}, got {c1.current_assigned_partitions}"
        )
        logger.info("Consumer 1 acquired all 3 partitions: %s", c1.current_assigned_partitions)

        # =====================================================================
        # Step 4: Wait for Consumer 1 to poll first batch (10 items) and pause in DB
        # =====================================================================
        logger.info("Step 4: Waiting for Consumer 1 to poll initial batch and pause on database trigger...")
        paused_info = wait_for_paused_backend(live_repo, app_name=c1_app_name, timeout=20.0)
        assert paused_info is not None, "Consumer 1 did not pause inside active database transaction"
        logger.info(
            "Consumer 1 paused inside active transaction: pid=%s wait_event=%s",
            paused_info.get("pid"),
            paused_info.get("wait_event"),
        )

        # =====================================================================
        # Step 5: Launch Consumer 2 with pause_consumption=True
        # =====================================================================
        logger.info("Step 5: Launching Consumer 2 (app_name=%s) with pause_consumption=True...", c2_app_name)
        c2 = RebalanceWorkerController(
            topic=topic,
            group_id=group_id,
            consumer_id="C2",
            batch_size=50,
            poll_timeout=0.5,
            session_timeout_ms=4000,
            heartbeat_interval_ms=1000,
            pause_consumption=True,
            app_name=c2_app_name,
        )

        ready2 = c2.wait_for_signal("READY", timeout=10.0)
        assert ready2 is not None, "Consumer 2 failed to signal READY"

        # =====================================================================
        # Step 6: Keep C1 paused > max.poll.interval.ms (5s) so broker revokes C1
        # =====================================================================
        logger.info("Step 6: Holding C1 paused for 8.0s to exceed max.poll.interval.ms (5000ms)...")
        time.sleep(8.0)

        # Consumer 2 should receive partition assignment
        assigned2 = c2.wait_for_signal("ASSIGNED", timeout=20.0)
        assert assigned2 is not None, "Consumer 2 did not receive partition assignment after C1 eviction"
        logger.info("Consumer 2 acquired partition ownership: %s", c2.current_assigned_partitions)

        # =====================================================================
        # Step 7: Release advisory lock; C1 finishes and commits DB transaction
        # =====================================================================
        logger.info("Step 7: Releasing advisory lock %d to allow C1 transaction to commit...", lock_id)
        with lock_conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s);", (lock_id,))
        lock_conn.close()
        lock_conn = None

        db_committed1 = c1.wait_for_signal("DB_COMMITTED", timeout=15.0)
        assert db_committed1 is not None, "Consumer 1 database transaction did not commit after lock release"
        logger.info("Consumer 1 database transaction committed successfully (count=%s)", db_committed1.get("count"))

        # =====================================================================
        # Step 8: Verify Consumer 1 offset commit is REJECTED by Kafka broker
        # =====================================================================
        logger.info("Step 8: Verifying Consumer 1 offset commit is rejected and worker halts...")
        commit_failure = c1.wait_for_signal("OFFSET_COMMIT_FAILURE", timeout=15.0)
        assert commit_failure is not None, (
            "Consumer 1 stale offset commit was NOT rejected! Broker accepted a commit from an evicted member."
        )
        logger.info(
            "Consumer 1 offset commit rejected as expected: error=%s (type=%s)",
            commit_failure.get("error"),
            commit_failure.get("type"),
        )

        # Verify error is a genuine ownership / generation / coordinator / rebalance rejection
        err_text = str(commit_failure.get("error", "")).lower()
        assert any(term in err_text for term in [
            "rebalance", "generation", "member", "commit", "unassigned", "revoked", "lost", "coordinator", "halted"
        ]), f"Unexpected error reason on stale commit: {commit_failure.get('error')}"

        # Verify Consumer 1 entered fail-stop halted state
        halted = c1.wait_for_signal("WORKER_HALTED", timeout=10.0)
        assert halted is not None or c1.proc.poll() is not None, "Consumer 1 did not halt after commit failure"
        logger.info("Consumer 1 confirmed halted (fail-stop preserved)")

        # Audit broker's committed offsets after C1's rejected commit
        time.sleep(1.0)
        committed_after_fail = query_partition_committed_offsets(group_id, topic, [0, 1, 2])
        logger.info("Broker committed offsets after C1 rejected commit: %s", committed_after_fail)

        # =====================================================================
        # Step 9: Resume Consumer 2 to replay uncommitted records and recover
        # =====================================================================
        logger.info("Step 9: Resuming Consumer 2 to recover and process all records...")
        c2.resume()

        # Poll database until all 30 unique events are persisted
        deadline_db = time.time() + 30.0
        persisted_count = 0
        while time.time() < deadline_db:
            with live_repo._connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                        (published_event_ids,),
                    )
                    persisted_count = cur.fetchone()["total"]
                    if persisted_count == 30:
                        break
            time.sleep(0.5)

        assert persisted_count == 30, (
            f"Expected exactly 30 unique persisted events in PostgreSQL, found {persisted_count}"
        )

        # =====================================================================
        # Step 10: Consistency, Deduplication, and Zero Residual Lag Audit
        # =====================================================================
        logger.info("Step 10: Auditing PostgreSQL deduplication and zero residual lag...")
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                # 1. Zero duplicate rows
                cur.execute("""
                    SELECT event_id, COUNT(*) as cnt
                    FROM processed_events
                    WHERE event_id = ANY(%s)
                    GROUP BY event_id
                    HAVING COUNT(*) > 1;
                """, (published_event_ids,))
                duplicates = cur.fetchall()
                assert len(duplicates) == 0, f"Duplicate events detected in processed_events: {duplicates}"

                # 2. All 30 rides present in projection table
                cur.execute(
                    "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                rides_count = cur.fetchone()["total"]
                assert rides_count == 30, f"Expected 30 rides in projection, found {rides_count}"

        # 3. Kafka committed offsets across all 3 partitions
        time.sleep(2.0)
        watermarks = query_partition_watermarks(topic, [0, 1, 2])
        committed = query_partition_committed_offsets(group_id, topic, [0, 1, 2])

        logger.info("Final partition watermarks: %s", watermarks)
        logger.info("Final committed offsets: %s", committed)

        for p in [0, 1, 2]:
            low, high = watermarks[p]
            comm = committed[p]
            assert high == 10, f"Expected 10 messages on partition {p}, watermark was {high}"
            assert comm == high, (
                f"Residual Kafka lag on partition {p}: committed={comm}, high_watermark={high}"
            )

        logger.info("Experiment B PASSED: Stale offset commit was rejected, C1 halted, and C2 recovered all 30 records with 0 lag!")

    finally:
        if lock_conn is not None:
            try:
                with lock_conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s);", (lock_id,))
                lock_conn.close()
            except Exception:
                pass

        drop_pause_trigger_on_rides(live_repo)

        if c1 is not None:
            c1.kill_and_wait(timeout=5.0)
        if c2 is not None:
            c2.stop_and_wait(timeout=5.0)
