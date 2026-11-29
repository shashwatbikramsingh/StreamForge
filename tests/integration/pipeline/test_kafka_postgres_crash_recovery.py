"""
Integration test harness for consumer crash and restart recovery.
Specification: Day 9 Milestone 2 — Consumer Crash & Restart Recovery.

Verifies:
- Scenario A: Crash during active multi-table database transaction (processed_events + rides),
  verifying complete transaction rollback, stationary Kafka offsets, and full at-least-once recovery.
- Scenario B: Crash after database transaction commit but before Kafka offset commit,
  verifying database durability, Kafka at-least-once replay, database deduplication via idempotency,
  duplicate counter accounting, and zero duplicate rows.
- Scenario C: Crash after Kafka offset commit confirmation,
  verifying durable committed offsets, replacement consumer resuming strictly from committed offsets,
  zero event replay, zero duplicate counter increments, and 100% data consistency.
- Subprocess lifecycle management, Windows TerminateProcess (Popen.kill()) hard termination,
  PostgreSQL catalog inspection (pg_stat_activity), and partition-aware offset accounting.
"""

from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import pytest
import confluent_kafka
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from streamforge.config.settings import get_settings
from streamforge.producer.generator import RideEventGenerator
from streamforge.producer.publisher import EventPublisher
from streamforge.storage.postgres_repository import PostgresRepository

CRASH_WORKER_SCRIPT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "helpers", "crash_worker.py")
)


# -------------------------------------------------------------------------
# Subprocess IPC Controller
# -------------------------------------------------------------------------

class CrashWorkerController:
    """Manages the lifecycle, IPC signals, and termination of crash_worker.py."""

    def __init__(
        self,
        scenario: str,
        topic: str,
        group_id: str,
        batch_size: int = 10,
        run_id: Optional[str] = None,
        poll_timeout: float = 10.0,
        app_name: Optional[str] = None,
        target_messages: int = 0,
    ):
        self.scenario = scenario
        self.topic = topic
        self.group_id = group_id
        self.batch_size = batch_size
        self.run_id = run_id or f"run-{uuid.uuid4().hex[:6]}"
        self.poll_timeout = poll_timeout
        self.app_name = app_name or f"streamforge-{self.scenario}-{self.run_id}"
        self.target_messages = target_messages

        self.stdout_lines: List[str] = []
        self.stderr_lines: List[str] = []
        self._signal_queue: queue.Queue[str] = queue.Queue()
        self.observed_event_ids: List[str] = []

        cmd = [
            sys.executable,
            "-u",  # Unbuffered stdout/stderr
            CRASH_WORKER_SCRIPT,
            "--scenario", self.scenario,
            "--topic", self.topic,
            "--group-id", self.group_id,
            "--batch-size", str(self.batch_size),
            "--run-id", self.run_id,
            "--poll-timeout", str(self.poll_timeout),
            "--app-name", self.app_name,
            "--target-messages", str(self.target_messages),
        ]

        child_env = os.environ.copy()
        child_env["PGAPPNAME"] = self.app_name

        self.proc = subprocess.Popen(
            cmd,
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
                signal_name = cleaned[len("SIGNAL:"):]
                self._signal_queue.put(signal_name)
                if signal_name.startswith("OBSERVED_EVENT_ID:"):
                    self.observed_event_ids.append(signal_name[len("OBSERVED_EVENT_ID:"):].strip())
        self.proc.stdout.close()

    def _drain_stderr(self) -> None:
        if self.proc.stderr is None:
            return
        for line in iter(self.proc.stderr.readline, ""):
            self.stderr_lines.append(line.strip())
        self.proc.stderr.close()

    def wait_for_signal(self, expected_signal: str, timeout: float = 15.0) -> bool:
        """Wait for expected IPC signal on stdout."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            remaining = max(0.01, deadline - time.time())
            try:
                sig = self._signal_queue.get(timeout=min(remaining, 0.1))
                if sig == expected_signal or expected_signal in sig:
                    return True
            except queue.Empty:
                pass
            if self.proc.poll() is not None:
                return False
        return False

    def kill_and_wait(self, timeout: float = 5.0) -> int:
        """
        Hard process kill using TerminateProcess() on Windows.
        Ensures child is dead without graceful shutdown or context cleanup.
        """
        if self.proc.poll() is None:
            self.proc.kill()
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            return self.proc.wait(timeout=2.0)

    def wait(self, timeout: float = 15.0) -> int:
        """Wait for normal process exit."""
        return self.proc.wait(timeout=timeout)

    def get_observed_event_ids(self) -> List[str]:
        """Return all observed event IDs reported via structured IPC."""
        return list(self.observed_event_ids)


# -------------------------------------------------------------------------
# PostgreSQL Test Trigger Management for Scenario A
# -------------------------------------------------------------------------

def install_sleep_trigger_on_rides(
    repo: PostgresRepository,
    app_name_prefix: str,
    sleep_seconds: int = 20,
) -> None:
    """
    Install AFTER INSERT/UPDATE trigger on rides that executes pg_sleep()
    if the connection's application_name matches app_name_prefix.
    """
    with repo._connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(f"""
                    CREATE OR REPLACE FUNCTION streamforge_test_sleep_rides() RETURNS trigger AS $$
                    BEGIN
                        IF current_setting('application_name', true) LIKE '{app_name_prefix}%' THEN
                            PERFORM pg_sleep({sleep_seconds});
                        END IF;
                        RETURN NULL;
                    END;
                    $$ LANGUAGE plpgsql;
                """)
                cur.execute("""
                    DROP TRIGGER IF EXISTS trg_streamforge_sleep_rides ON rides;
                    CREATE TRIGGER trg_streamforge_sleep_rides
                    AFTER INSERT OR UPDATE ON rides
                    FOR EACH STATEMENT EXECUTE FUNCTION streamforge_test_sleep_rides();
                """)


def drop_sleep_trigger_on_rides(repo: PostgresRepository) -> None:
    """Safely drop the test sleep trigger and function on rides."""
    with repo._connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER IF EXISTS trg_streamforge_sleep_rides ON rides;")
                cur.execute("DROP FUNCTION IF EXISTS streamforge_test_sleep_rides();")


def wait_for_active_sleeping_backend(
    repo: PostgresRepository,
    app_name: str,
    timeout: float = 15.0,
) -> Optional[Dict[str, Any]]:
    """
    Poll pg_stat_activity to detect backend actively sleeping inside rides projection insert.
    Requires:
    - application_name == app_name
    - state == 'active'
    - wait_event == 'PgSleep'
    - xact_start IS NOT NULL
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        with repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT pid, state, wait_event_type, wait_event, query, xact_start, application_name
                    FROM pg_stat_activity
                    WHERE application_name = %s
                      AND state = 'active'
                      AND wait_event = 'PgSleep'
                      AND xact_start IS NOT NULL
                      AND pid <> pg_backend_pid();
                """, (app_name,))
                row = cur.fetchone()
                if row:
                    return dict(row)
        time.sleep(0.1)
    return None


def wait_for_backend_exit(repo: PostgresRepository, backend_pid: int, timeout: float = 10.0) -> bool:
    """Wait until the specified PostgreSQL backend PID completely exits."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        with repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) as count FROM pg_stat_activity WHERE pid = %s;", (backend_pid,))
                row = cur.fetchone()
                if row and row["count"] == 0:
                    return True
        time.sleep(0.1)
    return False


# -------------------------------------------------------------------------
# Partition Offset & Watermark Inspection Helpers
# -------------------------------------------------------------------------

def get_consumer_group_offsets(
    topic: str,
    group_id: str,
    partitions: List[int] = [0, 1, 2],
) -> Dict[int, int]:
    """Query broker coordinator for committed offsets of a consumer group."""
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


def get_partition_watermarks(
    topic: str,
    partitions: List[int] = [0, 1, 2],
) -> Dict[int, Tuple[int, int]]:
    """Query broker for low and high watermark offsets per partition."""
    settings = get_settings()
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": f"temp-watermark-{uuid.uuid4().hex[:6]}",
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
# Fixtures
# -------------------------------------------------------------------------

@pytest.fixture(scope="module")
def live_repo():
    repo = PostgresRepository()
    yield repo
    drop_sleep_trigger_on_rides(repo)
    repo.close()


@pytest.fixture(scope="module")
def kafka_admin():
    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    return admin


@pytest.fixture
def isolated_topic(kafka_admin):
    """Hermetic 3-partition Kafka topic for isolation."""
    topic_name = f"streamforge.crash.{uuid.uuid4().hex[:8]}"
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
# Foundation Tests (Step 2A)
# -------------------------------------------------------------------------

def test_crash_worker_script_exists():
    """Verify crash_worker.py exists and is a valid python script."""
    assert os.path.isfile(CRASH_WORKER_SCRIPT)


def test_crash_harness_normal_lifecycle(isolated_topic, live_repo):
    """
    Foundation Check 1: Normal consumer execution.
    Subprocess launches, reports READY, polls published events, commits, and exits code 0.
    """
    topic = isolated_topic
    group_id = f"crash-grp-norm-{uuid.uuid4().hex[:6]}"

    # 1. Publish 5 events
    settings = get_settings()
    generator = RideEventGenerator()
    published_ids: List[str] = []

    def on_del(err, msg):
        assert err is None

    publisher = EventPublisher(settings=settings, delivery_callback=on_del, dry_run=False)
    for _ in range(5):
        evt, _ = generator.generate_ride_requested()
        published_ids.append(evt.event_id)
        publisher.publish(evt, topic=topic)
    publisher.flush(timeout_seconds=10.0)

    controller = CrashWorkerController(
        scenario="normal",
        topic=topic,
        group_id=group_id,
        batch_size=10,
        poll_timeout=10.0,
    )

    try:
        assert controller.wait_for_signal("READY", timeout=10.0)
        assert controller.wait_for_signal("BATCH_COMPLETED", timeout=15.0)

        exit_code = controller.wait(timeout=5.0)
        assert exit_code == 0

        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_ids,),
                )
                assert cur.fetchone()["total"] == 5

    finally:
        controller.kill_and_wait()


def test_crash_harness_ipc_db_committed_signal_and_kill(isolated_topic, live_repo):
    """
    Foundation Check 2: Scenario B signaling and process kill.
    Subprocess launches with --scenario B, reports DB_COMMITTED, and is killed cleanly via Popen.kill().
    """
    topic = isolated_topic
    group_id = f"crash-grp-b-{uuid.uuid4().hex[:6]}"

    settings = get_settings()
    generator = RideEventGenerator()
    published_ids: List[str] = []

    def on_del(err, msg):
        assert err is None

    publisher = EventPublisher(settings=settings, delivery_callback=on_del, dry_run=False)
    for _ in range(3):
        evt, _ = generator.generate_ride_requested()
        published_ids.append(evt.event_id)
        publisher.publish(evt, topic=topic)
    publisher.flush(timeout_seconds=10.0)

    controller = CrashWorkerController(
        scenario="B",
        topic=topic,
        group_id=group_id,
        batch_size=5,
        poll_timeout=10.0,
    )

    try:
        assert controller.wait_for_signal("READY", timeout=10.0)
        assert controller.wait_for_signal("DB_COMMITTED", timeout=15.0)

        assert controller.proc.poll() is None

        exit_code = controller.kill_and_wait(timeout=5.0)
        assert exit_code != 0
        assert controller.proc.poll() is not None

        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_ids,),
                )
                assert cur.fetchone()["total"] == 3

    finally:
        controller.kill_and_wait()


def test_crash_harness_ipc_kafka_committed_signal_and_kill(isolated_topic, live_repo):
    """
    Foundation Check 3: Scenario C signaling and process kill.
    Subprocess launches with --scenario C, reports KAFKA_COMMITTED, and is killed cleanly.
    """
    topic = isolated_topic
    group_id = f"crash-grp-c-{uuid.uuid4().hex[:6]}"

    settings = get_settings()
    generator = RideEventGenerator()
    published_ids: List[str] = []

    def on_del(err, msg):
        assert err is None

    publisher = EventPublisher(settings=settings, delivery_callback=on_del, dry_run=False)
    for _ in range(3):
        evt, _ = generator.generate_ride_requested()
        published_ids.append(evt.event_id)
        publisher.publish(evt, topic=topic)
    publisher.flush(timeout_seconds=10.0)

    controller = CrashWorkerController(
        scenario="C",
        topic=topic,
        group_id=group_id,
        batch_size=5,
        poll_timeout=10.0,
    )

    try:
        assert controller.wait_for_signal("READY", timeout=10.0)
        assert controller.wait_for_signal("KAFKA_COMMITTED", timeout=15.0)

        assert controller.proc.poll() is None

        exit_code = controller.kill_and_wait(timeout=5.0)
        assert exit_code != 0

    finally:
        controller.kill_and_wait()


def test_crash_harness_sleep_trigger_lifecycle(live_repo):
    """
    Foundation Check 4: Sleep trigger creation, pg_stat_activity query, and drop lifecycle on rides.
    """
    try:
        install_sleep_trigger_on_rides(live_repo, app_name_prefix="streamforge-test", sleep_seconds=5)
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT tgname FROM pg_trigger
                    WHERE tgname = 'trg_streamforge_sleep_rides';
                """)
                row = cur.fetchone()
                assert row is not None
                assert row["tgname"] == "trg_streamforge_sleep_rides"

    finally:
        drop_sleep_trigger_on_rides(live_repo)
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT tgname FROM pg_trigger
                    WHERE tgname = 'trg_streamforge_sleep_rides';
                """)
                assert cur.fetchone() is None


# -------------------------------------------------------------------------
# Step 2B: Scenario A Integration Test
# -------------------------------------------------------------------------

def test_scenario_a_crash_during_active_transaction_rolls_back_and_recovers(
    isolated_topic,
    live_repo,
):
    """
    Scenario A: Active Transaction Crash & Restart Recovery.

    1. Produce 20 valid events across 3 Kafka partitions.
    2. Record initial Kafka offsets (uncommitted / invalid).
    3. Install AFTER INSERT/UPDATE sleep trigger on 'rides' scoped to child application_name.
    4. Launch Consumer 1 with --batch-size 10.
    5. Detect PostgreSQL backend sleeping inside the open transaction via pg_stat_activity.
    6. Hard-kill Consumer 1 (Popen.kill / TerminateProcess).
    7. Wait until PostgreSQL backend terminates (socket EOF triggers transaction rollback).
    8. Drop sleep trigger.
    9. Assert 0 rows in processed_events and 0 rows in rides.
    10. Assert Kafka offsets did not advance.
    11. Launch Consumer 2 with the same group.id and --target-messages 20.
    12. Verify 100% recovery: 20 events in processed_events, 20 rides in rides, 0 lag.
    """
    topic = isolated_topic
    run_id = uuid.uuid4().hex[:8]
    group_id = f"streamforge-crash-a-{run_id}"
    app_name_child1 = f"streamforge-crash-A-{run_id}"
    app_name_child2 = f"streamforge-recov-A-{run_id}"

    # -------------------------------------------------------------------------
    # Phase 1 & 2: Produce 20 valid events across 3 partitions
    # -------------------------------------------------------------------------
    settings = get_settings()
    generator = RideEventGenerator()
    published_records: List[Dict[str, Any]] = []

    def on_delivered(err, msg):
        assert err is None, f"Kafka produce failure: {err}"
        payload = json.loads(msg.value().decode("utf-8"))
        published_records.append({
            "event_id": payload["event_id"],
            "ride_id": payload["payload"]["ride_id"],
            "partition": msg.partition(),
            "offset": msg.offset(),
        })

    publisher = EventPublisher(
        settings=settings,
        delivery_callback=on_delivered,
        dry_run=False,
    )

    for _ in range(20):
        unique_ride_id = f"RIDE-SCENARIO-A-{uuid.uuid4().hex[:8].upper()}"
        event, _ = generator.generate_ride_requested(ride_id=unique_ride_id)
        publisher.publish(event, topic=topic)

    unflushed = publisher.flush(timeout_seconds=10.0)
    assert unflushed == 0, f"Publisher flush timed out with {unflushed} unsent messages"
    assert len(published_records) == 20, f"Expected 20 published records, got {len(published_records)}"

    expected_event_ids = [r["event_id"] for r in published_records]
    expected_ride_ids = [r["ride_id"] for r in published_records]

    # Per-partition publication ledger
    published_by_partition = {p: [r for r in published_records if r["partition"] == p] for p in range(3)}
    expected_partition_ends = {
        p: max([r["offset"] for r in published_by_partition[p]] + [-1]) + 1
        for p in range(3)
    }

    # -------------------------------------------------------------------------
    # Phase 3: Record initial group offsets and watermarks
    # -------------------------------------------------------------------------
    initial_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    initial_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    # Initial offsets for a fresh consumer group must be uncommitted (OFFSET_INVALID < 0)
    for p in range(3):
        assert initial_offsets[p] < 0, f"Expected initial offset for partition {p} to be uncommitted, got {initial_offsets[p]}"
        assert initial_watermarks[p][1] == expected_partition_ends[p]

    # -------------------------------------------------------------------------
    # Phase 4: Install projection sleep trigger on rides
    # -------------------------------------------------------------------------
    install_sleep_trigger_on_rides(
        repo=live_repo,
        app_name_prefix=app_name_child1,
        sleep_seconds=6,
    )

    # -------------------------------------------------------------------------
    # Phase 5: Launch Consumer 1 (batch_size=10, scenario="A")
    # -------------------------------------------------------------------------
    controller1 = CrashWorkerController(
        scenario="A",
        topic=topic,
        group_id=group_id,
        batch_size=10,
        run_id=run_id,
        poll_timeout=10.0,
        app_name=app_name_child1,
    )

    try:
        assert controller1.wait_for_signal("READY", timeout=10.0), "Consumer 1 failed to report READY"
        assert controller1.wait_for_signal("TRANSACTION_STARTING", timeout=15.0), "Consumer 1 failed to report TRANSACTION_STARTING"

        # ---------------------------------------------------------------------
        # Phase 6: Detect active sleeping backend in PostgreSQL via pg_stat_activity
        # ---------------------------------------------------------------------
        backend_info = wait_for_active_sleeping_backend(
            repo=live_repo,
            app_name=app_name_child1,
            timeout=15.0,
        )
        assert backend_info is not None, (
            f"Failed to detect active sleeping PostgreSQL backend for app_name '{app_name_child1}' within 15s"
        )
        child_backend_pid = backend_info["pid"]
        assert backend_info["state"] == "active"
        assert backend_info["wait_event"] == "PgSleep"
        assert backend_info["xact_start"] is not None
        assert "rides" in backend_info["query"].lower()

        # ---------------------------------------------------------------------
        # Phase 7: Hard-kill Consumer 1 via Win32 TerminateProcess
        # ---------------------------------------------------------------------
        exit_code1 = controller1.kill_and_wait(timeout=5.0)
        assert exit_code1 != 0, f"Expected non-zero exit code on hard-kill, got {exit_code1}"
        assert controller1.proc.poll() is not None

        # ---------------------------------------------------------------------
        # Phase 8: Wait until PostgreSQL detects socket termination and cleans up
        # ---------------------------------------------------------------------
        backend_exited = wait_for_backend_exit(live_repo, child_backend_pid, timeout=15.0)
        assert backend_exited is True, f"PostgreSQL backend {child_backend_pid} remained active after process kill!"

    finally:
        # Guarantee trigger removal and process kill
        controller1.kill_and_wait()
        drop_sleep_trigger_on_rides(live_repo)

    # -------------------------------------------------------------------------
    # Phase 9 & 10: Critical post-crash assertions
    # -------------------------------------------------------------------------
    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            # 1. Assert ZERO rows in processed_events from the aborted transaction
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            count_events = cur.fetchone()["total"]
            assert count_events == 0, f"Uncommitted transaction leaked {count_events} rows into processed_events!"

            # 2. Assert ZERO rows in rides from the aborted transaction
            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (expected_ride_ids,),
            )
            count_rides = cur.fetchone()["total"]
            assert count_rides == 0, f"Uncommitted transaction leaked {count_rides} rows into rides projection!"

    # 3. Assert Kafka coordinator committed offsets did NOT advance
    post_crash_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    for p in range(3):
        assert post_crash_offsets[p] == initial_offsets[p], (
            f"Kafka offset for partition {p} erroneously advanced during crash! "
            f"Expected {initial_offsets[p]}, got {post_crash_offsets[p]}"
        )

    # -------------------------------------------------------------------------
    # Phase 11: Start Consumer 2 with the SAME group.id for full recovery
    # -------------------------------------------------------------------------
    controller2 = CrashWorkerController(
        scenario="normal",
        topic=topic,
        group_id=group_id,  # Identical consumer group
        batch_size=10,
        run_id=f"recov-{run_id}",
        poll_timeout=10.0,
        app_name=app_name_child2,
        target_messages=20,  # Process all 20 events across batches
    )

    try:
        assert controller2.wait_for_signal("READY", timeout=10.0), f"Consumer 2 failed to report READY: {controller2.stderr_lines}"
        assert controller2.wait_for_signal("TARGET_REACHED", timeout=30.0), (
            f"Consumer 2 timed out reaching target 20 messages. "
            f"Stdout: {controller2.stdout_lines}, Stderr: {controller2.stderr_lines}"
        )

        exit_code2 = controller2.wait(timeout=10.0)
        assert exit_code2 == 0, f"Consumer 2 exited with error code {exit_code2}"

    finally:
        controller2.kill_and_wait()

    # -------------------------------------------------------------------------
    # Phase 12 & 13: Final complete recovery verification
    # -------------------------------------------------------------------------
    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            # 1. Exactly 20 events persisted
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            assert cur.fetchone()["total"] == 20

            # 2. Exactly 20 distinct events (zero duplicate rows)
            cur.execute(
                "SELECT COUNT(DISTINCT event_id) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            assert cur.fetchone()["total"] == 20

            # 3. Exactly 20 rides created
            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (expected_ride_ids,),
            )
            assert cur.fetchone()["total"] == 20

    # 4. Verify ride projections are structurally valid and consistent
    for ride_id in expected_ride_ids:
        ride = live_repo.get_ride(ride_id)
        assert ride is not None, f"Ride projection missing for {ride_id}"
        assert ride["status"] == "ride.requested"
        assert ride["status_rank"] == 1
        assert ride["estimated_fare"] > 0

    # 5. Verify final Kafka committed offsets match log end offsets (0 residual lag)
    final_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    final_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    for p in range(3):
        expected_end = expected_partition_ends[p]
        assert final_offsets[p] == expected_end, (
            f"Final committed offset mismatch on partition {p}: expected {expected_end}, got {final_offsets[p]}"
        )
        assert final_watermarks[p][1] == expected_end
        # Residual lag = high watermark - committed offset == 0
        lag = final_watermarks[p][1] - final_offsets[p]
        assert lag == 0, f"Residual Kafka lag detected on partition {p}: {lag}"


# -------------------------------------------------------------------------
# Step 2C: Scenario B Integration Test
# -------------------------------------------------------------------------

def test_scenario_b_crash_after_db_commit_before_kafka_commit(
    isolated_topic,
    live_repo,
):
    """
    Scenario B: Post-Database-Commit Crash & Idempotent Replay Recovery.

    Verifies the fundamental distributed systems split-brain scenario:
    PostgreSQL has durably committed a batch of events, but the consumer
    process is killed BEFORE committing Kafka offsets to the broker coordinator.

    Lifecycle:
    1. Produce 20 valid events across 3 Kafka partitions in isolated topic.
    2. Record initial Kafka offsets (uncommitted / invalid) and high watermarks.
    3. Launch Consumer 1 with --scenario B and --batch-size 10.
    4. Wait for Consumer 1 to durably commit the first batch to PostgreSQL
       and emit SIGNAL:DB_COMMITTED.
    5. Intercept state before Kafka commit:
       - Assert first batch of 10 events is durably in processed_events.
       - Assert corresponding 10 ride projections exist in rides.
       - Assert Kafka committed offsets are STILL UNCOMMITTED (stationary).
    6. Hard-kill Consumer 1 via Win32 TerminateProcess (Popen.kill()).
    7. Verify durability post-kill:
       - The 10 events remain in processed_events.
       - The 10 projections remain in rides.
       - Kafka offsets remain uncommitted.
    8. Record baseline duplicates_ignored counter.
    9. Launch Consumer 2 (Recovery Worker) with SAME group.id, --scenario normal,
       and --target-messages 20.
    10. Consumer 2 replays the topic from offset 0:
        - Re-polls the 10 previously committed events.
        - PostgreSQL deduplicates all 10 events via ON CONFLICT DO NOTHING.
        - duplicates_ignored counter increments by exactly 10.
        - Consumer 2 polls and persists the remaining 10 new events.
        - Consumer 2 commits all offsets to Kafka.
    11. Verify final consistency:
        - Exactly 20 total rows in processed_events (zero duplicates).
        - Exactly 20 distinct event_ids.
        - Exactly 20 valid ride projections in rides.
        - duplicates_ignored counter incremented by exactly 10.
        - Final Kafka committed offsets match log high watermarks (0 residual lag).
    """
    topic = isolated_topic
    run_id = uuid.uuid4().hex[:8]
    group_id = f"streamforge-crash-b-{run_id}"
    app_name_child1 = f"streamforge-crash-B-{run_id}"
    app_name_child2 = f"streamforge-recov-B-{run_id}"

    # -------------------------------------------------------------------------
    # Phase 1 & 2: Produce 20 valid events across 3 partitions
    # -------------------------------------------------------------------------
    settings = get_settings()
    generator = RideEventGenerator()
    published_records: List[Dict[str, Any]] = []

    def on_delivered(err, msg):
        assert err is None, f"Kafka produce failure: {err}"
        payload = json.loads(msg.value().decode("utf-8"))
        published_records.append({
            "event_id": payload["event_id"],
            "ride_id": payload["payload"]["ride_id"],
            "partition": msg.partition(),
            "offset": msg.offset(),
        })

    publisher = EventPublisher(
        settings=settings,
        delivery_callback=on_delivered,
        dry_run=False,
    )

    for _ in range(20):
        unique_ride_id = f"RIDE-SCENARIO-B-{uuid.uuid4().hex[:8].upper()}"
        event, _ = generator.generate_ride_requested(ride_id=unique_ride_id)
        publisher.publish(event, topic=topic)

    unflushed = publisher.flush(timeout_seconds=10.0)
    assert unflushed == 0, f"Publisher flush timed out with {unflushed} unsent messages"
    assert len(published_records) == 20, f"Expected 20 published records, got {len(published_records)}"

    expected_event_ids = [r["event_id"] for r in published_records]
    expected_ride_ids = [r["ride_id"] for r in published_records]

    # Per-partition publication ledger
    published_by_partition = {p: [r for r in published_records if r["partition"] == p] for p in range(3)}
    expected_partition_ends = {
        p: max([r["offset"] for r in published_by_partition[p]] + [-1]) + 1
        for p in range(3)
    }

    # -------------------------------------------------------------------------
    # Phase 3: Record initial group offsets and watermarks
    # -------------------------------------------------------------------------
    initial_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    initial_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    # Initial offsets for a fresh consumer group must be uncommitted (OFFSET_INVALID < 0)
    for p in range(3):
        assert initial_offsets[p] < 0, (
            f"Expected initial offset for partition {p} to be uncommitted, got {initial_offsets[p]}"
        )
        assert initial_watermarks[p][1] == expected_partition_ends[p]

    # -------------------------------------------------------------------------
    # Phase 4: Launch Consumer 1 (batch_size=10, scenario="B")
    # -------------------------------------------------------------------------
    controller1 = CrashWorkerController(
        scenario="B",
        topic=topic,
        group_id=group_id,
        batch_size=10,
        run_id=run_id,
        poll_timeout=10.0,
        app_name=app_name_child1,
    )

    try:
        assert controller1.wait_for_signal("READY", timeout=10.0), "Consumer 1 failed to report READY"
        assert controller1.wait_for_signal("DB_COMMITTED", timeout=15.0), "Consumer 1 failed to report DB_COMMITTED"
        assert controller1.proc.poll() is None, "Consumer 1 terminated prematurely before external kill"

        # ---------------------------------------------------------------------
        # Phase 5: Intercept and verify intermediate state (DB committed, Kafka uncommitted)
        # ---------------------------------------------------------------------
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                # 1. Assert exactly 10 events durably committed to processed_events
                cur.execute(
                    "SELECT event_id, ride_id FROM processed_events WHERE event_id = ANY(%s);",
                    (expected_event_ids,),
                )
                db_batch1_events = cur.fetchall()
                persisted_count_1 = len(db_batch1_events)
                assert persisted_count_1 == 10, (
                    f"Expected exactly 10 events persisted by Consumer 1, got {persisted_count_1}"
                )

                # 2. Assert exactly 10 corresponding ride projections exist in rides
                cur.execute(
                    "SELECT ride_id FROM rides WHERE ride_id = ANY(%s);",
                    (expected_ride_ids,),
                )
                db_batch1_rides = cur.fetchall()
                assert len(db_batch1_rides) == persisted_count_1, (
                    f"Expected {persisted_count_1} rides in projection, got {len(db_batch1_rides)}"
                )

        # 3. Assert Kafka committed offsets did NOT advance
        mid_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
        for p in range(3):
            assert mid_offsets[p] == initial_offsets[p], (
                f"Kafka offset for partition {p} erroneously advanced during DB commit! "
                f"Expected {initial_offsets[p]}, got {mid_offsets[p]}"
            )

        # ---------------------------------------------------------------------
        # Phase 6: Hard-kill Consumer 1 via Win32 TerminateProcess
        # ---------------------------------------------------------------------
        exit_code1 = controller1.kill_and_wait(timeout=5.0)
        assert exit_code1 != 0, f"Expected non-zero exit code on hard-kill, got {exit_code1}"
        assert controller1.proc.poll() is not None

    finally:
        controller1.kill_and_wait()

    # -------------------------------------------------------------------------
    # Phase 7: Confirm durability post-crash
    # -------------------------------------------------------------------------
    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            assert cur.fetchone()["total"] == persisted_count_1, "Persisted events lost after process kill!"

            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (expected_ride_ids,),
            )
            assert cur.fetchone()["total"] == persisted_count_1, "Projections lost after process kill!"

    post_kill_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    for p in range(3):
        assert post_kill_offsets[p] == initial_offsets[p], (
            f"Kafka offset for partition {p} changed after process kill! "
            f"Expected {initial_offsets[p]}, got {post_kill_offsets[p]}"
        )

    # -------------------------------------------------------------------------
    # Phase 8: Record baseline duplicate counter before Consumer 2 starts
    # -------------------------------------------------------------------------
    pre_recovery_duplicates = live_repo.get_counter("duplicates_ignored")

    # -------------------------------------------------------------------------
    # Phase 9: Launch Consumer 2 (Recovery Worker)
    # -------------------------------------------------------------------------
    controller2 = CrashWorkerController(
        scenario="normal",
        topic=topic,
        group_id=group_id,  # Identical consumer group
        batch_size=10,
        run_id=f"recov-{run_id}",
        poll_timeout=10.0,
        app_name=app_name_child2,
        target_messages=20,  # Process all 20 events (replayed + remaining)
    )

    try:
        assert controller2.wait_for_signal("READY", timeout=10.0), (
            f"Consumer 2 failed to report READY: {controller2.stderr_lines}"
        )
        assert controller2.wait_for_signal("TARGET_REACHED", timeout=30.0), (
            f"Consumer 2 timed out reaching target 20 messages. "
            f"Stdout: {controller2.stdout_lines}, Stderr: {controller2.stderr_lines}"
        )

        exit_code2 = controller2.wait(timeout=10.0)
        assert exit_code2 == 0, f"Consumer 2 exited with error code {exit_code2}"

    finally:
        controller2.kill_and_wait()

    # -------------------------------------------------------------------------
    # Phase 10: Final consistency, idempotency, and offset verifications
    # -------------------------------------------------------------------------
    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            # 1. Exactly 20 events persisted in processed_events
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            assert cur.fetchone()["total"] == 20

            # 2. Exactly 20 distinct events (zero duplicate rows)
            cur.execute(
                "SELECT COUNT(DISTINCT event_id) as total FROM processed_events WHERE event_id = ANY(%s);",
                (expected_event_ids,),
            )
            assert cur.fetchone()["total"] == 20

            # 3. Exactly 20 rides created
            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (expected_ride_ids,),
            )
            assert cur.fetchone()["total"] == 20

    # 4. Projections are valid
    for ride_id in expected_ride_ids:
        ride = live_repo.get_ride(ride_id)
        assert ride is not None, f"Ride projection missing for {ride_id}"
        assert ride["status"] == "ride.requested"
        assert ride["status_rank"] == 1
        assert ride["estimated_fare"] > 0

    # 5. Idempotent deduplication counter proof
    post_recovery_duplicates = live_repo.get_counter("duplicates_ignored")
    duplicates_delta = post_recovery_duplicates - pre_recovery_duplicates
    assert duplicates_delta == persisted_count_1, (
        f"Expected duplicates_ignored to increment by exactly {persisted_count_1}, "
        f"got delta of {duplicates_delta} (pre={pre_recovery_duplicates}, post={post_recovery_duplicates})"
    )

    # 6. Final Kafka committed offsets match log end offsets (0 residual lag)
    final_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    final_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    for p in range(3):
        expected_end = expected_partition_ends[p]
        assert final_offsets[p] == expected_end, (
            f"Final committed offset mismatch on partition {p}: expected {expected_end}, got {final_offsets[p]}"
        )
        assert final_watermarks[p][1] == expected_end
        lag = final_watermarks[p][1] - final_offsets[p]
        assert lag == 0, f"Residual Kafka lag detected on partition {p}: {lag}"


# -------------------------------------------------------------------------
# Step 2D: Scenario C Integration Test
# -------------------------------------------------------------------------

def test_scenario_c_crash_after_kafka_commit_before_restart(
    isolated_topic,
    live_repo,
):
    """
    Scenario C: Post-Kafka-Commit Crash & Committed-Offset Recovery.

    Verifies the post-offset-commit process termination scenario:
    PostgreSQL has durably committed a batch of events, and Kafka offsets
    have been synchronously committed to and confirmed by the broker coordinator.
    The consumer process is then killed immediately.

    Objective:
    Prove that Kafka persists the committed position, that replacement
    Consumer 2 resumes strictly from the committed offsets (no replay of
    committed events), that duplicate counter remains unchanged (delta == 0),
    that only remaining uncommitted events are processed, and that final
    database state reaches 100% consistency with zero lag.

    Lifecycle:
    1. Produce 20 valid events across 3 partitions into an isolated topic.
    2. Maintain event ledger mapping event_id -> {partition, offset, ride_id}.
    3. Record initial uncommitted Kafka offsets (-1001) and watermarks.
    4. Launch Consumer 1 with --scenario C and --batch-size 10.
    5. Wait for Consumer 1 to commit DB, commit Kafka offsets, and emit
       SIGNAL:KAFKA_COMMITTED.
    6. Verify Consumer 1 is still alive.
    7. Capture committed offsets from Kafka coordinator before crash.
    8. Verify Consumer 1's batch exists in PostgreSQL (10 rows).
    9. Calculate expected remaining event IDs using partition committed offsets:
       expected_remaining_ids = {
           eid for eid, loc in event_ledger.items()
           if loc["offset"] >= max(0, committed_offsets.get(loc["partition"], 0))
       }
    10. Hard-kill Consumer 1 (Popen.kill / TerminateProcess).
    11. Verify committed Kafka offsets post-crash remain identical to pre-crash.
    12. Record baseline duplicates_ignored counter.
    13. Launch Consumer 2 (Recovery Worker) with SAME group.id, --scenario normal,
        --batch-size 10, and --target-messages len(expected_remaining_ids) (10).
    14. Consumer 2 resumes from committed offsets and processes remaining events.
    15. Verify observed event IDs from Consumer 2 structured IPC:
        assert set(recovery_observed_ids) == expected_remaining_ids
        assert not (set(recovery_observed_ids) & committed_event_ids)
    16. Verify duplicates_ignored delta == 0 (zero replays).
    17. Verify total database rows == 20, distinct event_ids == 20, rides == 20.
    18. Verify final Kafka committed offsets match high watermarks (lag == 0).
    """
    topic = isolated_topic
    run_id = uuid.uuid4().hex[:8]
    group_id = f"streamforge-crash-c-{run_id}"
    app_name_child1 = f"streamforge-crash-C-{run_id}"
    app_name_child2 = f"streamforge-recov-C-{run_id}"

    # -------------------------------------------------------------------------
    # Phase 1 & 2: Produce 20 valid events and maintain event ledger
    # -------------------------------------------------------------------------
    settings = get_settings()
    generator = RideEventGenerator()
    event_ledger: Dict[str, Dict[str, Any]] = {}

    def on_delivered(err, msg):
        assert err is None, f"Kafka produce failure: {err}"
        payload = json.loads(msg.value().decode("utf-8"))
        eid = payload["event_id"]
        rid = payload["payload"]["ride_id"]
        event_ledger[eid] = {
            "partition": msg.partition(),
            "offset": msg.offset(),
            "ride_id": rid,
        }

    publisher = EventPublisher(
        settings=settings,
        delivery_callback=on_delivered,
        dry_run=False,
    )

    for _ in range(20):
        unique_ride_id = f"RIDE-SCENARIO-C-{uuid.uuid4().hex[:8].upper()}"
        event, _ = generator.generate_ride_requested(ride_id=unique_ride_id)
        publisher.publish(event, topic=topic)

    unflushed = publisher.flush(timeout_seconds=10.0)
    assert unflushed == 0, f"Publisher flush timed out with {unflushed} unsent messages"
    assert len(event_ledger) == 20, f"Expected 20 published records, got {len(event_ledger)}"

    all_event_ids = set(event_ledger.keys())
    all_ride_ids = set(loc["ride_id"] for loc in event_ledger.values())

    # Per-partition publication ledger
    published_by_partition = {
        p: [loc for loc in event_ledger.values() if loc["partition"] == p]
        for p in range(3)
    }
    expected_partition_ends = {
        p: max([loc["offset"] for loc in published_by_partition[p]] + [-1]) + 1
        for p in range(3)
    }

    # -------------------------------------------------------------------------
    # Phase 3: Record initial group offsets and watermarks
    # -------------------------------------------------------------------------
    initial_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    initial_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    for p in range(3):
        assert initial_offsets[p] < 0, (
            f"Expected initial offset for partition {p} to be uncommitted, got {initial_offsets[p]}"
        )
        assert initial_watermarks[p][1] == expected_partition_ends[p]

    # -------------------------------------------------------------------------
    # Phase 4: Launch Consumer 1 (batch_size=10, scenario="C")
    # -------------------------------------------------------------------------
    controller1 = CrashWorkerController(
        scenario="C",
        topic=topic,
        group_id=group_id,
        batch_size=10,
        run_id=run_id,
        poll_timeout=10.0,
        app_name=app_name_child1,
    )

    try:
        assert controller1.wait_for_signal("READY", timeout=10.0), "Consumer 1 failed to report READY"
        assert controller1.wait_for_signal("KAFKA_COMMITTED", timeout=15.0), "Consumer 1 failed to report KAFKA_COMMITTED"
        assert controller1.proc.poll() is None, "Consumer 1 terminated prematurely before external kill"

        # ---------------------------------------------------------------------
        # Phase 5: Capture committed offsets and intermediate state BEFORE crash
        # ---------------------------------------------------------------------
        committed_offsets_after_c1 = get_consumer_group_offsets(topic, group_id, [0, 1, 2])

        # Verify that Consumer 1 committed its batch of 10 messages across partitions
        total_committed_c1 = sum(
            max(0, committed_offsets_after_c1[p])
            for p in range(3)
            if committed_offsets_after_c1[p] > 0
        )
        assert total_committed_c1 == 10, (
            f"Expected 10 total committed offsets from Consumer 1, got {total_committed_c1}: {committed_offsets_after_c1}"
        )

        # Verify PostgreSQL contains the first batch
        with live_repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT event_id, ride_id FROM processed_events WHERE event_id = ANY(%s);",
                    (list(all_event_ids),),
                )
                db_c1_rows = cur.fetchall()
                assert len(db_c1_rows) == 10, f"Expected exactly 10 rows in DB for batch 1, got {len(db_c1_rows)}"
                committed_event_ids = set(r["event_id"] for r in db_c1_rows)
                assert committed_event_ids.issubset(all_event_ids)

                cur.execute(
                    "SELECT ride_id FROM rides WHERE ride_id = ANY(%s);",
                    (list(all_ride_ids),),
                )
                db_c1_rides = cur.fetchall()
                assert len(db_c1_rides) == 10, f"Expected 10 rides in DB for batch 1, got {len(db_c1_rides)}"

        # Verify at least some messages remain uncommitted in the topic
        total_remaining_messages = sum(
            initial_watermarks[p][1] - max(0, committed_offsets_after_c1[p])
            for p in range(3)
        )
        assert total_remaining_messages == 10, (
            f"Expected 10 remaining messages in topic, got {total_remaining_messages}"
        )

        # Calculate expected remaining event IDs using partition committed offsets
        expected_remaining_ids = {
            eid
            for eid, loc in event_ledger.items()
            if loc["offset"] >= max(0, committed_offsets_after_c1.get(loc["partition"], 0))
        }
        assert len(expected_remaining_ids) == 10, (
            f"Expected 10 uncommitted remaining event IDs, got {len(expected_remaining_ids)}"
        )
        assert not (expected_remaining_ids & committed_event_ids), (
            f"Overlap detected between committed IDs and expected remaining IDs: {expected_remaining_ids & committed_event_ids}"
        )
        assert expected_remaining_ids | committed_event_ids == all_event_ids

        # ---------------------------------------------------------------------
        # Phase 6: Hard-kill Consumer 1 via Win32 TerminateProcess
        # ---------------------------------------------------------------------
        exit_code1 = controller1.kill_and_wait(timeout=10.0)
        assert exit_code1 != 0, f"Expected non-zero exit code on hard-kill, got {exit_code1}"
        assert controller1.proc.poll() is not None

    finally:
        controller1.kill_and_wait()

    # -------------------------------------------------------------------------
    # Phase 7: Verify committed offsets and database durability POST-CRASH
    # -------------------------------------------------------------------------
    post_crash_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    for p in range(3):
        assert post_crash_offsets[p] == committed_offsets_after_c1[p], (
            f"Committed offset for partition {p} changed after crash! "
            f"Expected {committed_offsets_after_c1[p]}, got {post_crash_offsets[p]}"
        )

    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (list(all_event_ids),),
            )
            assert cur.fetchone()["total"] == 10, "Committed events lost after crash!"

            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (list(all_ride_ids),),
            )
            assert cur.fetchone()["total"] == 10, "Committed rides lost after crash!"

    # -------------------------------------------------------------------------
    # Phase 8: Record baseline duplicate counter before Consumer 2 starts
    # -------------------------------------------------------------------------
    pre_recovery_duplicates = live_repo.get_counter("duplicates_ignored")

    # -------------------------------------------------------------------------
    # Phase 9: Launch Consumer 2 (Recovery Worker)
    # -------------------------------------------------------------------------
    target_recovery_count = len(expected_remaining_ids)  # Exactly 10
    controller2 = CrashWorkerController(
        scenario="normal",
        topic=topic,
        group_id=group_id,  # Identical consumer group
        batch_size=10,
        run_id=f"recov-{run_id}",
        poll_timeout=10.0,
        app_name=app_name_child2,
        target_messages=target_recovery_count,  # Target strictly remaining events
    )

    try:
        assert controller2.wait_for_signal("READY", timeout=10.0), (
            f"Consumer 2 failed to report READY: {controller2.stderr_lines}"
        )
        assert controller2.wait_for_signal("TARGET_REACHED", timeout=30.0), (
            f"Consumer 2 timed out reaching target {target_recovery_count} messages. "
            f"Stdout: {controller2.stdout_lines}, Stderr: {controller2.stderr_lines}"
        )

        exit_code2 = controller2.wait(timeout=10.0)
        assert exit_code2 == 0, f"Consumer 2 exited with error code {exit_code2}"

    finally:
        controller2.kill_and_wait()

    # -------------------------------------------------------------------------
    # Phase 10: Critical verification of recovered event IDs via structured IPC
    # -------------------------------------------------------------------------
    recovery_observed_ids = controller2.get_observed_event_ids()
    assert len(recovery_observed_ids) == target_recovery_count, (
        f"Expected Consumer 2 to observe exactly {target_recovery_count} events, got {len(recovery_observed_ids)}"
    )
    assert set(recovery_observed_ids) == expected_remaining_ids, (
        f"Mismatch between Consumer 2 observed IDs and expected remaining IDs! "
        f"Diff: {set(recovery_observed_ids) ^ expected_remaining_ids}"
    )
    assert not (set(recovery_observed_ids) & committed_event_ids), (
        f"Consumer 2 erroneously replayed already-committed events: "
        f"{set(recovery_observed_ids) & committed_event_ids}"
    )

    # -------------------------------------------------------------------------
    # Phase 11: Duplicate counter verification (MUST NOT INCREASE)
    # -------------------------------------------------------------------------
    post_recovery_duplicates = live_repo.get_counter("duplicates_ignored")
    duplicates_delta = post_recovery_duplicates - pre_recovery_duplicates
    assert duplicates_delta == 0, (
        f"Duplicate counter increased during committed-offset recovery! "
        f"Expected delta 0, got {duplicates_delta} (pre={pre_recovery_duplicates}, post={post_recovery_duplicates})"
    )

    # -------------------------------------------------------------------------
    # Phase 12: Final consistency, table row count, and projection verifications
    # -------------------------------------------------------------------------
    with live_repo._connection() as conn:
        with conn.cursor() as cur:
            # 1. Exactly 20 events persisted in processed_events
            cur.execute(
                "SELECT COUNT(*) as total FROM processed_events WHERE event_id = ANY(%s);",
                (list(all_event_ids),),
            )
            assert cur.fetchone()["total"] == 20

            # 2. Exactly 20 distinct events (zero duplicate rows)
            cur.execute(
                "SELECT COUNT(DISTINCT event_id) as total FROM processed_events WHERE event_id = ANY(%s);",
                (list(all_event_ids),),
            )
            assert cur.fetchone()["total"] == 20

            # 3. Exactly 20 rides created
            cur.execute(
                "SELECT COUNT(*) as total FROM rides WHERE ride_id = ANY(%s);",
                (list(all_ride_ids),),
            )
            assert cur.fetchone()["total"] == 20

    # 4. Projections are valid
    for ride_id in all_ride_ids:
        ride = live_repo.get_ride(ride_id)
        assert ride is not None, f"Ride projection missing for {ride_id}"
        assert ride["status"] == "ride.requested"
        assert ride["status_rank"] == 1
        assert ride["estimated_fare"] > 0

    # 5. Final Kafka committed offsets match log end offsets (0 residual lag)
    final_offsets = get_consumer_group_offsets(topic, group_id, [0, 1, 2])
    final_watermarks = get_partition_watermarks(topic, [0, 1, 2])

    for p in range(3):
        expected_end = expected_partition_ends[p]
        assert final_offsets[p] == expected_end, (
            f"Final committed offset mismatch on partition {p}: expected {expected_end}, got {final_offsets[p]}"
        )
        assert final_watermarks[p][1] == expected_end
        lag = final_watermarks[p][1] - final_offsets[p]
        assert lag == 0, f"Residual Kafka lag detected on partition {p}: {lag}"
