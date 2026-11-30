"""
StreamForge — Advanced Fault Injection & Chaos Engineering Suite.
Specification: Day 9 Milestone 4 — Step 4B: PostgreSQL Transient Outage & In-Process Automatic Recovery.

Validates that when the live PostgreSQL container (streamforge-postgres) is abruptly
stopped during an active multi-partition ingestion batch:
1. The consumer worker process stays alive without crashing or restarting (PID unchanged).
2. The DatabaseRetryPolicy intercepts the socket termination / connection error.
3. The consumer executes bounded exponential backoff with full jitter and retries.
4. When the PostgreSQL container is restarted, the worker's connection pool re-establishes
   connectivity and completes the pending multi-table atomic transaction.
5. All 10 events across all 3 partitions are committed with zero duplicates.
6. Kafka consumer coordinator offsets are committed ONLY AFTER PostgreSQL durability is confirmed.
7. Final residual Kafka lag across all partitions is zero.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple

import confluent_kafka
import psycopg
from psycopg.rows import dict_row
import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from streamforge.config.settings import get_settings
from streamforge.producer.generator import RideEventGenerator
from streamforge.storage.postgres_repository import PostgresRepository

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [test-outage:%(process)d] [%(levelname)s] %(message)s",
)
logger = logging.getLogger("streamforge.test_outage")

OUTAGE_WORKER_SCRIPT = os.path.abspath(
    os.path.join(
        os.path.dirname(__file__),
        "helpers",
        "outage_worker.py",
    )
)


# -------------------------------------------------------------------------
# Subprocess Controller for Outage Worker
# -------------------------------------------------------------------------

class OutageWorkerController:
    """Manages subprocess lifecycle, thread-safe signal tracking, and commands for outage_worker.py."""

    def __init__(
        self,
        topic: str,
        group_id: str,
        worker_id: str = "W1",
        batch_size: int = 10,
        poll_timeout: float = 1.0,
        app_name: Optional[str] = None,
        max_retries: int = 4,
        initial_backoff: float = 0.5,
        backoff_multiplier: float = 1.5,
        max_backoff: float = 2.0,
        pool_timeout: float = 1.0,
        connect_timeout: int = 2,
    ):
        self.topic = topic
        self.group_id = group_id
        self.worker_id = worker_id
        self.batch_size = batch_size
        self.poll_timeout = poll_timeout
        self.app_name = app_name or f"streamforge-outage-{worker_id}-{uuid.uuid4().hex[:6]}"
        self.max_retries = max_retries
        self.initial_backoff = initial_backoff
        self.backoff_multiplier = backoff_multiplier
        self.max_backoff = max_backoff
        self.pool_timeout = pool_timeout
        self.connect_timeout = connect_timeout

        self.stdout_lines: List[str] = []
        self.stderr_lines: List[str] = []

        self._signal_lock = threading.Lock()
        self._signal_cond = threading.Condition(self._signal_lock)
        self._received_signals: Dict[str, List[Dict[str, Any]]] = {}

        cmd = [
            sys.executable,
            "-u",
            OUTAGE_WORKER_SCRIPT,
            "--topic", self.topic,
            "--group-id", self.group_id,
            "--worker-id", self.worker_id,
            "--batch-size", str(self.batch_size),
            "--poll-timeout", str(self.poll_timeout),
            "--app-name", self.app_name,
            "--max-retries", str(self.max_retries),
            "--initial-backoff", str(self.initial_backoff),
            "--backoff-multiplier", str(self.backoff_multiplier),
            "--max-backoff", str(self.max_backoff),
            "--pool-timeout", str(self.pool_timeout),
            "--connect-timeout", str(self.connect_timeout),
        ]

        child_env = os.environ.copy()
        child_env["PGAPPNAME"] = self.app_name

        logger.info("Spawning outage worker subprocess: %s", " ".join(cmd))
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=child_env,
        )

        self.pid = self.proc.pid
        logger.info("Outage worker spawned with PID: %d", self.pid)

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
                with self._signal_lock:
                    self._received_signals.setdefault(sig_name, []).append(payload)
                    self._signal_cond.notify_all()

        self.proc.stdout.close()

    def _drain_stderr(self) -> None:
        if self.proc.stderr is None:
            return
        for line in iter(self.proc.stderr.readline, ""):
            self.stderr_lines.append(line.strip())
        self.proc.stderr.close()

    def wait_for_signal(self, signal_name: str, timeout: float = 20.0, index: int = 0) -> Optional[Dict[str, Any]]:
        """Wait for the N-th occurrence (0-indexed) of a specific signal from this worker."""
        deadline = time.time() + timeout
        with self._signal_lock:
            while time.time() < deadline:
                items = self._received_signals.get(signal_name, [])
                if len(items) > index:
                    return items[index]
                remaining = max(0.01, deadline - time.time())
                self._signal_cond.wait(timeout=remaining)
                if self.proc.poll() is not None:
                    # Final check before giving up on dead process
                    items = self._received_signals.get(signal_name, [])
                    if len(items) > index:
                        return items[index]
                    break
        return None

    def get_signals(self, signal_name: str) -> List[Dict[str, Any]]:
        """Retrieve snapshot of all received payloads for a signal."""
        with self._signal_lock:
            return list(self._received_signals.get(signal_name, []))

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
        """Hard tree-kill process and all child processes on Windows."""
        try:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.proc.pid)], capture_output=True)
        except Exception:
            pass
        if self.proc.poll() is None:
            try:
                self.proc.kill()
            except Exception:
                pass
        return self.proc.wait(timeout=timeout)


# -------------------------------------------------------------------------
# Docker Container & PostgreSQL Management Helpers
# -------------------------------------------------------------------------

def ensure_postgres_healthy(timeout: float = 15.0) -> None:
    """Ensure streamforge-postgres container is running and accepting connections."""
    res = subprocess.run(
        ["docker", "exec", "streamforge-postgres", "pg_isready", "-U", "postgres", "-d", "streamforge"],
        capture_output=True,
    )
    if res.returncode != 0:
        logger.warning("streamforge-postgres not healthy. Starting container...")
        subprocess.run(["docker", "start", "streamforge-postgres"], check=True, capture_output=True)
        wait_for_postgres_ready(timeout=timeout)


def stop_postgres_container(timeout_sec: int = 1) -> None:
    """Abruptly stop streamforge-postgres container with SIGTERM."""
    logger.info("Executing: docker stop -t %d streamforge-postgres", timeout_sec)
    subprocess.run(
        ["docker", "stop", "-t", str(timeout_sec), "streamforge-postgres"],
        check=True,
        capture_output=True,
    )
    logger.info("streamforge-postgres stopped.")


def start_postgres_container() -> None:
    """Start streamforge-postgres container."""
    logger.info("Executing: docker start streamforge-postgres")
    subprocess.run(
        ["docker", "start", "streamforge-postgres"],
        check=True,
        capture_output=True,
    )
    logger.info("streamforge-postgres start issued.")


def wait_for_postgres_ready(timeout: float = 15.0) -> None:
    """Poll pg_isready until PostgreSQL is ready to accept connections."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = subprocess.run(
            ["docker", "exec", "streamforge-postgres", "pg_isready", "-U", "postgres", "-d", "streamforge"],
            capture_output=True,
        )
        if res.returncode == 0:
            logger.info("PostgreSQL is ready and accepting connections.")
            return
        time.sleep(0.1)
    raise TimeoutError(f"PostgreSQL container did not become ready within {timeout}s")


def install_pause_trigger_on_rides(repo: Optional[PostgresRepository] = None, app_name: str = "", lock_id: int = 0) -> None:
    """Install statement trigger on rides to block queries from app_name on advisory lock."""
    settings = get_settings()
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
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
    logger.info("Installed pause trigger on rides for app_name=%s, lock_id=%d", app_name, lock_id)
    logger.info("Installed pause trigger on rides for app_name=%s, lock_id=%d", app_name, lock_id)


def drop_pause_trigger_on_rides(repo: Optional[PostgresRepository] = None) -> None:
    """Safely drop the pause trigger and function on rides using a fresh autocommit connection."""
    settings = get_settings()
    try:
        with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("DROP TRIGGER IF EXISTS trg_streamforge_pause_rides ON rides;")
                cur.execute("DROP FUNCTION IF EXISTS streamforge_test_pause_rides();")
        logger.info("Dropped pause trigger and function on rides.")
    except Exception as e:
        logger.warning("Error dropping pause trigger on rides: %s", e)


def wait_for_paused_backend(
    app_name: str,
    timeout: float = 20.0,
) -> Optional[Dict[str, Any]]:
    """Poll pg_stat_activity on a dedicated autocommit connection to detect backend actively waiting on advisory lock."""
    settings = get_settings()
    deadline = time.time() + timeout
    with psycopg.connect(settings.postgres_dsn, autocommit=True, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            while time.time() < deadline:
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


def query_group_committed_offsets(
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
# Pytest Fixtures
# -------------------------------------------------------------------------

@pytest.fixture(scope="module")
def live_repo():
    ensure_postgres_healthy()
    repo = PostgresRepository()
    yield repo
    ensure_postgres_healthy()
    drop_pause_trigger_on_rides(repo)
    repo.close()


@pytest.fixture(scope="module")
def kafka_admin():
    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    return admin


# -------------------------------------------------------------------------
# Step 4B: PostgreSQL Transient Outage & In-Process Recovery Test
# -------------------------------------------------------------------------

def test_postgres_transient_outage_recovers_without_restarting_consumer(live_repo, kafka_admin):
    """
    Step 4B: Live transient PostgreSQL outage verification.

    1. Publish 10 events across 3 Kafka partitions (P0: 4, P1: 3, P2: 3).
    2. Hold advisory lock from parent session and install trigger on 'rides' matching worker's application_name.
    3. Launch consumer worker subprocess (W1) with bounded connection pool and DatabaseRetryPolicy.
    4. Worker polls 10 events, begins batch transaction, and pauses inside trigger waiting for advisory lock.
    5. Parent confirms worker backend is blocked in pg_stat_activity with wait_event='advisory'.
    6. Parent executes 'docker stop -t 1 streamforge-postgres' to drop PostgreSQL abruptly.
    7. Worker's active connection drops, throwing psycopg.OperationalError.
    8. DatabaseRetryPolicy catches OperationalError, calculates exponential backoff with full jitter,
       and emits SIGNAL:DB_RETRYING without terminating or halting the worker process.
    9. Parent immediately executes 'docker start streamforge-postgres' and waits for pg_isready.
    10. Parent drops the pause trigger on rides.
    11. Worker retry attempt re-establishes connection to PostgreSQL, persists all 10 events atomically,
        updates ride projections, and emits SIGNAL:DB_RETRY_SUCCEEDED and SIGNAL:DB_COMMITTED.
    12. Worker commits Kafka offsets to broker (SIGNAL:OFFSET_COMMIT_SUCCESS).
    13. Worker finishes batch (SIGNAL:BATCH_COMPLETED).
    14. Parent verifies:
        - Worker process PID remained constant throughout (zero restarts).
        - Worker exit code is 0 (no crashes).
        - No worker halt occurred.
        - Exactly 10 unique events in processed_events and 10 rides in rides table.
        - 0 duplicate rows.
        - Residual Kafka consumer lag is 0 across all 3 partitions.
    """
    settings = get_settings()
    topic = f"streamforge.outage.{uuid.uuid4().hex[:8]}"
    group_id = f"group-outage-{uuid.uuid4().hex[:8]}"
    lock_id = 987654
    app_name = f"streamforge-outage-{uuid.uuid4().hex[:6]}"

    # Step 1: Create isolated topic with 3 partitions
    print(f"\n>>> STEP 1: Creating topic {topic}...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    # Step 2: Ensure PostgreSQL is healthy and acquire parent advisory lock
    print(f">>> STEP 2: Acquiring advisory lock {lock_id}...", flush=True)
    ensure_postgres_healthy()
    lock_conn = psycopg.connect(settings.postgres_dsn)
    with lock_conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s);", (lock_id,))
    logger.info("Parent acquired advisory lock %d on session connection.", lock_id)

    install_pause_trigger_on_rides(live_repo, app_name=app_name, lock_id=lock_id)

    controller: Optional[OutageWorkerController] = None

    try:
        # Step 3: Publish 10 events across all 3 partitions
        print(">>> STEP 3: Publishing 10 events...", flush=True)
        producer = confluent_kafka.Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        generator = RideEventGenerator()
        partition_counts = {0: 4, 1: 3, 2: 3}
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
        assert unflushed == 0, f"Failed to flush {unflushed} Kafka messages!"
        assert len(published_event_ids) == 10
        print(">>> Published 10 events across partitions 0, 1, 2.", flush=True)

        # Step 4: Launch OutageWorkerController
        print(f">>> STEP 4: Launching OutageWorkerController (app_name={app_name})...", flush=True)
        controller = OutageWorkerController(
            topic=topic,
            group_id=group_id,
            worker_id="W1",
            batch_size=10,
            poll_timeout=1.0,
            app_name=app_name,
            max_retries=4,
            initial_backoff=0.5,
            backoff_multiplier=1.5,
            max_backoff=2.0,
            pool_timeout=1.0,
            connect_timeout=2,
        )

        initial_proc_pid = controller.pid
        assert initial_proc_pid > 0

        # Step 5: Wait for READY and DB_CONNECTION_READY
        print(">>> STEP 5: Waiting for READY and DB_CONNECTION_READY...", flush=True)
        ready_payload = controller.wait_for_signal("READY", timeout=20.0)
        assert ready_payload is not None, "Worker failed to emit READY signal!"
        worker_pid = ready_payload["pid"]
        assert worker_pid > 0
        print(f">>> Worker READY with pid={worker_pid}", flush=True)

        db_conn_payload = controller.wait_for_signal("DB_CONNECTION_READY", timeout=20.0)
        assert db_conn_payload is not None, "Worker failed to emit DB_CONNECTION_READY signal!"
        assert db_conn_payload["pid"] == worker_pid
        print(">>> Worker DB_CONNECTION_READY confirmed.", flush=True)

        # Step 6: Wait for BATCH_POLLED and DB_TRANSACTION_ACTIVE
        print(">>> STEP 6: Waiting for BATCH_POLLED and DB_TRANSACTION_ACTIVE...", flush=True)
        polled_payload = controller.wait_for_signal("BATCH_POLLED", timeout=20.0)
        assert polled_payload is not None, "Worker failed to poll batch!"
        assert polled_payload["count"] == 10
        print(">>> Worker BATCH_POLLED 10 messages.", flush=True)

        tx_payload = controller.wait_for_signal("DB_TRANSACTION_ACTIVE", timeout=20.0)
        assert tx_payload is not None, "Worker failed to enter DB transaction!"
        assert tx_payload["count"] == 10
        print(">>> Worker DB_TRANSACTION_ACTIVE confirmed.", flush=True)

        # Step 7: Detect backend blocked on advisory lock in pg_stat_activity
        print(f">>> STEP 7: Detecting paused backend for app_name={app_name}...", flush=True)
        paused_backend = wait_for_paused_backend(app_name=app_name, timeout=20.0)
        assert paused_backend is not None, f"Worker backend was not detected waiting on advisory lock: {paused_backend}"
        print(f">>> Worker backend detected paused: pid={paused_backend.get('pid')}", flush=True)

        # Step 8: Abruptly stop PostgreSQL container while worker is in active transaction
        print(">>> STEP 8: Fault injection - stopping streamforge-postgres...", flush=True)
        stop_postgres_container(timeout_sec=1)
        print(">>> streamforge-postgres container stopped successfully.", flush=True)

        # Close parent lock_conn as its TCP socket was terminated by server shutdown
        try:
            lock_conn.close()
        except Exception:
            pass

        # Step 9: Verify worker catches OperationalError and emits DB_RETRYING
        print(">>> STEP 9: Waiting for DB_RETRYING signal...", flush=True)
        retry_payload = controller.wait_for_signal("DB_RETRYING", timeout=20.0)
        assert retry_payload is not None, "Worker failed to emit DB_RETRYING signal during database outage!"
        print(f">>> Worker emitted DB_RETRYING: attempt={retry_payload.get('attempt')}, error={retry_payload.get('error')}", flush=True)
        logger.info(
            "Worker intercepted outage: attempt=%d, backoff=%.4fs, error_type=%s, error=%s",
            retry_payload.get("attempt"),
            retry_payload.get("backoff"),
            retry_payload.get("error_type"),
            retry_payload.get("error"),
        )
        assert retry_payload["attempt"] >= 1
        assert (
            retry_payload["error_type"] in ("AdminShutdown", "OperationalError", "ConnectionException")
            or "terminating connection" in retry_payload["error"].lower()
            or "connection" in retry_payload["error"].lower()
            or retry_payload.get("sqlstate") in ("57P01", "08006", "57P03")
        )

        # Invariant: worker process PID must remain identical (no crash / restart)
        assert controller.proc.poll() is None, "Worker process crashed instead of retrying in-process!"
        assert controller.pid == initial_proc_pid

        # Step 10: Immediately restore PostgreSQL container
        print(">>> STEP 10: Recovery - starting streamforge-postgres container...", flush=True)
        start_postgres_container()
        wait_for_postgres_ready(timeout=20.0)
        print(">>> PostgreSQL restored and ready.", flush=True)

        # Cleanly drop pause trigger on rides so retry completes unhindered
        drop_pause_trigger_on_rides(live_repo)

        # Step 11: Wait for DB_RETRY_SUCCEEDED, DB_COMMITTED, OFFSET_COMMIT_SUCCESS, BATCH_COMPLETED
        print(">>> STEP 11: Waiting for DB_RETRY_SUCCEEDED, DB_COMMITTED, OFFSET_COMMIT_SUCCESS...", flush=True)
        retry_succ_payload = controller.wait_for_signal("DB_RETRY_SUCCEEDED", timeout=25.0)
        assert retry_succ_payload is not None, "Worker failed to emit DB_RETRY_SUCCEEDED after DB recovery!"
        print(f">>> Worker DB_RETRY_SUCCEEDED after {retry_succ_payload['attempts']} attempts.", flush=True)

        db_commit_payload = controller.wait_for_signal("DB_COMMITTED", timeout=20.0)
        assert db_commit_payload is not None, "Worker failed to emit DB_COMMITTED signal!"
        assert db_commit_payload["accepted"] == 10
        assert db_commit_payload["duplicates"] == 0
        print(">>> Worker DB_COMMITTED confirmed.", flush=True)

        offset_commit_payload = controller.wait_for_signal("OFFSET_COMMIT_SUCCESS", timeout=20.0)
        assert offset_commit_payload is not None, "Worker failed to commit Kafka offsets after DB commit!"
        assert offset_commit_payload["message_count"] == 10
        print(">>> Worker OFFSET_COMMIT_SUCCESS confirmed.", flush=True)

        batch_completed_payload = controller.wait_for_signal("BATCH_COMPLETED", timeout=20.0)
        assert batch_completed_payload is not None, "Worker failed to complete batch!"
        assert batch_completed_payload["accepted"] == 10
        print(">>> Worker BATCH_COMPLETED confirmed.", flush=True)

        # Invariant: worker process is still alive with identical PID
        assert controller.proc.poll() is None, "Worker process unexpectedly exited!"
        assert controller.pid == initial_proc_pid
        assert len(controller.get_signals("WORKER_HALTED")) == 0, "Worker erroneously halted!"

        # Step 12: Stop worker cleanly
        print(">>> STEP 12: Stopping worker cleanly...", flush=True)
        exit_code = controller.stop_and_wait(timeout=10.0)
        assert exit_code == 0, f"Worker exited with non-zero code: {exit_code}"
        stopped_payload = controller.wait_for_signal("STOPPED", timeout=5.0)
        if stopped_payload:
            assert stopped_payload["pid"] == worker_pid
        print(">>> Worker stopped cleanly with exit code 0.", flush=True)

        # Step 13: Verify PostgreSQL persistence contracts & zero duplicates
        print(">>> STEP 13: Verifying PostgreSQL durability...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                # 1. Exactly 10 processed events
                cur.execute(
                    "SELECT event_id, ride_id, source_partition, source_offset FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                rows = cur.fetchall()
                assert len(rows) == 10, f"Expected 10 persisted events, found {len(rows)}"

                # 2. Exactly 10 rides in rides table
                cur.execute(
                    "SELECT ride_id, status FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                ride_rows = cur.fetchall()
                assert len(ride_rows) == 10, f"Expected 10 rides, found {len(ride_rows)}"
                for r in ride_rows:
                    assert r["status"] == "ride.requested"

                # 3. 0 dead letter events
                cur.execute(
                    "SELECT COUNT(*) AS total FROM dead_letter_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                dlq_count = cur.fetchone()["total"]
                assert dlq_count == 0, f"Expected 0 DLQ entries, got {dlq_count}"
        print(">>> PostgreSQL durability verified (10 events, 10 rides, 0 DLQ).", flush=True)

        # Step 14: Verify Kafka coordinator offsets and 0 residual lag
        logger.info("Verifying Kafka offset advancement and zero residual lag...")
        committed_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        watermarks = query_partition_watermarks(topic, [0, 1, 2])

        logger.info("Committed offsets: %s", committed_offsets)
        logger.info("Watermarks (low, high): %s", watermarks)

        total_lag = 0
        for p in [0, 1, 2]:
            high_watermark = watermarks[p][1]
            committed_offset = committed_offsets[p]
            assert committed_offset == high_watermark, (
                f"Partition {p} committed offset mismatch: expected {high_watermark}, got {committed_offset}"
            )
            lag = high_watermark - committed_offset
            total_lag += lag

        assert total_lag == 0, f"Expected 0 total Kafka lag, got {total_lag}"
        logger.info("Total residual Kafka lag: 0 across all 3 partitions.")

    finally:
        # Hermetic cleanup
        if controller:
            if controller.proc.poll() is None:
                controller.kill_and_wait(timeout=3.0)

        # Always ensure PostgreSQL is running and healthy
        ensure_postgres_healthy()
        drop_pause_trigger_on_rides(live_repo)

        # Delete test Kafka topic
        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)


# -------------------------------------------------------------------------
# Step 4C: PostgreSQL Prolonged Outage & Retry Exhaustion Test
# -------------------------------------------------------------------------

def test_postgres_prolonged_outage_exhausts_retries_and_recovers(live_repo, kafka_admin):
    """
    Step 4C: Live prolonged PostgreSQL outage verification.

    Validates that when PostgreSQL remains unavailable until retries are exhausted:
    1. Consumer 1 executes exactly the configured retry budget (4 retries, 5 total attempts)
       with exponential backoff and AWS Full Jitter.
    2. Each retry records attempt_number, total_attempts, exception_class, sqlstate, and backoff.
    3. When retries are exhausted, Consumer 1 emits SIGNAL:DB_RETRY_EXHAUSTED.
    4. Consumer 1 enters fail-stop halted state (SIGNAL:WORKER_HALTED) and terminates without crashing.
    5. Consumer 1 emits zero OFFSET_COMMIT_SUCCESS signals; Kafka committed offsets remain unchanged (-1001).
    6. Consumer 1 process never restarts (0 restarts).
    7. When PostgreSQL is restored, database verification confirms Consumer 1's aborted transaction
       left zero rows in processed_events, rides, and DLQ.
    8. Consumer 2 launches with the same consumer group and topic, polls the uncommitted batch from offset 0,
       persists all 10 events idempotently, commits Kafka offsets, and achieves zero residual lag.
    """
    settings = get_settings()
    topic = f"streamforge.outage.{uuid.uuid4().hex[:8]}"
    group_id = f"group-prolonged-{uuid.uuid4().hex[:8]}"
    lock_id = 987655
    c1_app_name = f"sf-outage-c1-{uuid.uuid4().hex[:6]}"
    c2_app_name = f"sf-outage-c2-{uuid.uuid4().hex[:6]}"

    # Step 1: Create isolated topic with 3 partitions
    print(f"\n>>> [4C] STEP 1: Creating topic {topic}...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    # Step 2: Ensure PostgreSQL is healthy and acquire parent advisory lock
    print(f">>> [4C] STEP 2: Acquiring advisory lock {lock_id}...", flush=True)
    ensure_postgres_healthy()
    lock_conn = psycopg.connect(settings.postgres_dsn)
    with lock_conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s);", (lock_id,))
    logger.info("Parent acquired advisory lock %d on session connection.", lock_id)

    install_pause_trigger_on_rides(live_repo, app_name=c1_app_name, lock_id=lock_id)

    c1: Optional[OutageWorkerController] = None
    c2: Optional[OutageWorkerController] = None

    try:
        # Step 3: Publish 10 events across all 3 partitions
        print(">>> [4C] STEP 3: Publishing 10 events across 3 partitions...", flush=True)
        producer = confluent_kafka.Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        generator = RideEventGenerator()
        partition_counts = {0: 4, 1: 3, 2: 3}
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
        assert unflushed == 0, f"Failed to flush {unflushed} Kafka messages!"
        assert len(published_event_ids) == 10
        print(">>> [4C] Published 10 events across partitions 0, 1, 2.", flush=True)

        # Step 4: Record initial uncommitted offsets & watermarks before Consumer 1
        initial_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        watermarks_initial = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4C] Initial committed offsets: {initial_offsets}", flush=True)
        print(f">>> [4C] Partition watermarks: {watermarks_initial}", flush=True)
        # In confluent-kafka, uncommitted offsets for a fresh group are OFFSET_INVALID (-1001)
        for p in [0, 1, 2]:
            assert initial_offsets[p] in (-1001, -1), f"Expected uncommitted offset on partition {p}, got {initial_offsets[p]}"

        # Step 5: Launch Consumer 1 with identical retry configuration
        print(f">>> [4C] STEP 5: Launching Consumer 1 (app_name={c1_app_name})...", flush=True)
        c1 = OutageWorkerController(
            topic=topic,
            group_id=group_id,
            worker_id="C1",
            batch_size=10,
            poll_timeout=1.0,
            app_name=c1_app_name,
            max_retries=4,
            initial_backoff=0.5,
            backoff_multiplier=1.5,
            max_backoff=2.0,
            pool_timeout=1.0,
            connect_timeout=2,
        )

        c1_initial_pid = c1.pid
        assert c1_initial_pid > 0

        ready_payload = c1.wait_for_signal("READY", timeout=20.0)
        assert ready_payload is not None, "Consumer 1 failed to emit READY signal!"
        c1_worker_pid = ready_payload["pid"]
        print(f">>> [4C] Consumer 1 READY with pid={c1_worker_pid}", flush=True)

        db_conn_payload = c1.wait_for_signal("DB_CONNECTION_READY", timeout=20.0)
        assert db_conn_payload is not None, "Consumer 1 failed to emit DB_CONNECTION_READY signal!"
        assert db_conn_payload["pid"] == c1_worker_pid

        polled_payload = c1.wait_for_signal("BATCH_POLLED", timeout=20.0)
        assert polled_payload is not None, "Consumer 1 failed to poll batch!"
        assert polled_payload["count"] == 10
        print(">>> [4C] Consumer 1 BATCH_POLLED 10 messages.", flush=True)

        tx_payload = c1.wait_for_signal("DB_TRANSACTION_ACTIVE", timeout=20.0)
        assert tx_payload is not None, "Consumer 1 failed to enter DB transaction!"
        assert tx_payload["count"] == 10

        # Step 6: Detect Consumer 1 paused backend waiting on advisory lock
        print(f">>> [4C] STEP 6: Detecting paused backend for app_name={c1_app_name}...", flush=True)
        paused_backend = wait_for_paused_backend(app_name=c1_app_name, timeout=20.0)
        assert paused_backend is not None, f"Consumer 1 backend was not detected waiting on advisory lock: {paused_backend}"
        print(f">>> [4C] Consumer 1 backend detected paused: pid={paused_backend.get('pid')}", flush=True)

        # Step 7: Inject PROLONGED Outage (PostgreSQL stays DOWN until retries exhausted)
        print(">>> [4C] STEP 7: Fault injection - stopping streamforge-postgres container...", flush=True)
        stop_postgres_container(timeout_sec=1)
        print(">>> [4C] streamforge-postgres container stopped. Keeping database DOWN for retry exhaustion...", flush=True)

        # Close parent lock_conn as server closed socket
        try:
            lock_conn.close()
        except Exception:
            pass

        # Step 8: Wait for Consumer 1 retry exhaustion and fail-stop
        print(">>> [4C] STEP 8: Waiting for Consumer 1 retry exhaustion...", flush=True)
        exhausted_payload = c1.wait_for_signal("DB_RETRY_EXHAUSTED", timeout=30.0)
        assert exhausted_payload is not None, "Consumer 1 failed to emit DB_RETRY_EXHAUSTED signal!"
        print(f">>> [4C] Captured DB_RETRY_EXHAUSTED: {exhausted_payload}", flush=True)

        halted_payload = c1.wait_for_signal("WORKER_HALTED", timeout=15.0)
        assert halted_payload is not None, "Consumer 1 failed to emit WORKER_HALTED signal!"
        print(f">>> [4C] Captured WORKER_HALTED: reason={halted_payload.get('reason')}", flush=True)

        # Wait for Consumer 1 process to exit
        c1_exit_code = c1.proc.wait(timeout=10.0)
        assert c1_exit_code != 0, f"Consumer 1 unexpectedly exited with success code: {c1_exit_code}"
        print(f">>> [4C] Consumer 1 exited with expected failure code: {c1_exit_code}", flush=True)

        # Invariants on Consumer 1 failure:
        # A. Exactly 4 retries performed (5 total attempts: 1 initial attempt + 4 retries)
        c1_retries = c1.get_signals("DB_RETRYING")
        assert len(c1_retries) == 4, f"Expected exactly 4 retries, got {len(c1_retries)}"
        print(f">>> [4C] Verified exactly {len(c1_retries)} retries performed by Consumer 1.", flush=True)

        for idx, retry_sig in enumerate(c1_retries, start=1):
            print(
                f"    [Retry {idx}/4] attempt_number={retry_sig.get('attempt_number')}, "
                f"total_attempts={retry_sig.get('total_attempts')}, "
                f"exception={retry_sig.get('exception_class')}, "
                f"sqlstate={retry_sig.get('sqlstate')}, "
                f"backoff={retry_sig.get('backoff_seconds'):.4f}s"
            )
            assert retry_sig["attempt_number"] == idx
            assert retry_sig["backoff_seconds"] > 0
            assert retry_sig["exception_class"] in ("AdminShutdown", "OperationalError", "ConnectionException", "PoolTimeout")

        # First failure was AdminShutdown (SQLSTATE 57P01) from docker stop
        assert c1_retries[0]["exception_class"] == "AdminShutdown"
        assert c1_retries[0]["sqlstate"] == "57P01"

        # Subsequent failures while container was down were connection-refused OperationalErrors or PoolTimeouts
        assert c1_retries[-1]["exception_class"] in ("OperationalError", "PoolTimeout")

        # B. Consumer 1 must NEVER commit offsets
        c1_offset_commits = c1.get_signals("OFFSET_COMMIT_SUCCESS")
        assert len(c1_offset_commits) == 0, f"Consumer 1 erroneously committed offsets: {c1_offset_commits}"
        c1_db_commits = c1.get_signals("DB_COMMITTED")
        assert len(c1_db_commits) == 0, f"Consumer 1 erroneously emitted DB_COMMITTED: {c1_db_commits}"

        # C. Consumer 1 process never restarted (0 restarts)
        assert c1.pid == c1_initial_pid

        # Step 9: Verify Kafka committed offsets remain completely stationary
        print(">>> [4C] STEP 9: Verifying Kafka committed offsets are stationary...", flush=True)
        offsets_after_c1 = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        print(f">>> [4C] Committed offsets after Consumer 1 failure: {offsets_after_c1}", flush=True)
        assert offsets_after_c1 == initial_offsets, (
            f"Kafka offsets advanced during Consumer 1 failure! Expected {initial_offsets}, got {offsets_after_c1}"
        )
        print(">>> [4C] Confirmed zero offset advancement during failure.", flush=True)

        # Step 10: Restore PostgreSQL container & verify zero partial writes in database
        print(">>> [4C] STEP 10: Restoring streamforge-postgres container...", flush=True)
        start_postgres_container()
        wait_for_postgres_ready(timeout=20.0)
        print(">>> [4C] PostgreSQL container restored and ready.", flush=True)

        # Verify transaction rollback: database left 0 rows before Consumer 2 starts
        print(">>> [4C] Verifying database rollback: zero rows before Consumer 2 recovery...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Partial writes found in processed_events before recovery!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Partial writes found in rides before recovery!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM dead_letter_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Unintended DLQ entries found before recovery!"
        print(">>> [4C] Confirmed zero rows in database (transaction rolled back cleanly).", flush=True)

        # Cleanly drop pause trigger before launching Consumer 2
        drop_pause_trigger_on_rides()

        # Step 11: Launch Consumer 2 (Cold Recovery)
        print(f">>> [4C] STEP 11: Launching Consumer 2 (cold recovery, app_name={c2_app_name})...", flush=True)
        c2 = OutageWorkerController(
            topic=topic,
            group_id=group_id,
            worker_id="C2",
            batch_size=10,
            poll_timeout=1.0,
            app_name=c2_app_name,
            max_retries=4,
            initial_backoff=0.5,
            backoff_multiplier=1.5,
            max_backoff=2.0,
            pool_timeout=1.0,
            connect_timeout=2,
        )

        assert c2.pid != c1.pid, "Consumer 2 must run as a distinct process!"

        c2_ready = c2.wait_for_signal("READY", timeout=20.0)
        assert c2_ready is not None, "Consumer 2 failed to emit READY signal!"
        c2_worker_pid = c2_ready["pid"]
        assert c2_worker_pid != c1_worker_pid, "Consumer 2 worker PID must differ from Consumer 1!"
        print(f">>> [4C] Consumer 2 READY with fresh pid={c2_worker_pid}", flush=True)

        c2_db_conn = c2.wait_for_signal("DB_CONNECTION_READY", timeout=20.0)
        assert c2_db_conn is not None, "Consumer 2 failed to emit DB_CONNECTION_READY signal!"

        # Consumer 2 reprocesses all 10 uncommitted events from offset 0
        c2_polled = c2.wait_for_signal("BATCH_POLLED", timeout=20.0)
        assert c2_polled is not None, "Consumer 2 failed to poll uncommitted batch!"
        assert c2_polled["count"] == 10
        print(">>> [4C] Consumer 2 successfully polled all 10 uncommitted messages from offset 0.", flush=True)

        c2_tx = c2.wait_for_signal("DB_TRANSACTION_ACTIVE", timeout=20.0)
        assert c2_tx is not None, "Consumer 2 failed to enter DB transaction!"
        assert c2_tx["count"] == 10

        c2_committed = c2.wait_for_signal("DB_COMMITTED", timeout=20.0)
        assert c2_committed is not None, "Consumer 2 failed to commit database transaction!"
        assert c2_committed["accepted"] == 10
        assert c2_committed["duplicates"] == 0
        print(">>> [4C] Consumer 2 committed 10 accepted events to PostgreSQL (0 duplicates).", flush=True)

        c2_offset = c2.wait_for_signal("OFFSET_COMMIT_SUCCESS", timeout=20.0)
        assert c2_offset is not None, "Consumer 2 failed to commit Kafka offsets!"
        assert c2_offset["message_count"] == 10
        print(">>> [4C] Consumer 2 successfully committed Kafka offsets for all 10 messages.", flush=True)

        c2_batch = c2.wait_for_signal("BATCH_COMPLETED", timeout=20.0)
        assert c2_batch is not None, "Consumer 2 failed to complete batch!"
        assert c2_batch["accepted"] == 10

        c2_exit = c2.stop_and_wait(timeout=10.0)
        assert c2_exit == 0, f"Consumer 2 exited with non-zero code: {c2_exit}"
        print(">>> [4C] Consumer 2 stopped cleanly with exit code 0.", flush=True)

        # Step 12: Verify final PostgreSQL persistence & zero duplicate rows
        print(">>> [4C] STEP 12: Verifying final database persistence...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                # 1. Exactly 10 processed events
                cur.execute(
                    "SELECT event_id, ride_id, source_partition, source_offset FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                event_rows = cur.fetchall()
                assert len(event_rows) == 10, f"Expected 10 persisted events, found {len(event_rows)}"

                # 2. Exactly 10 rides in rides table
                cur.execute(
                    "SELECT ride_id, status FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                ride_rows = cur.fetchall()
                assert len(ride_rows) == 10, f"Expected 10 rides, found {len(ride_rows)}"
                for r in ride_rows:
                    assert r["status"] == "ride.requested"

                # 3. 0 dead letter events
                cur.execute(
                    "SELECT COUNT(*) AS total FROM dead_letter_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Unintended events found in DLQ!"
        print(">>> [4C] Final database persistence verified: 10 events, 10 rides, 0 duplicates, 0 DLQ.", flush=True)

        # Step 13: Verify Kafka coordinator committed offsets and zero residual lag
        print(">>> [4C] STEP 13: Verifying final Kafka committed offsets and zero lag...", flush=True)
        final_committed_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        final_watermarks = query_partition_watermarks(topic, [0, 1, 2])

        print(f">>> [4C] Final committed offsets: {final_committed_offsets}", flush=True)
        print(f">>> [4C] Final watermarks: {final_watermarks}", flush=True)

        total_lag = 0
        for p in [0, 1, 2]:
            high_watermark = final_watermarks[p][1]
            committed_offset = final_committed_offsets[p]
            assert committed_offset == high_watermark, (
                f"Partition {p} committed offset mismatch: expected {high_watermark}, got {committed_offset}"
            )
            lag = high_watermark - committed_offset
            total_lag += lag

        assert total_lag == 0, f"Expected 0 total Kafka lag, got {total_lag}"
        print(">>> [4C] Final residual Kafka lag: 0 across all 3 partitions.", flush=True)

    finally:
        # Hermetic cleanup
        if c1 and c1.proc.poll() is None:
            c1.kill_and_wait(timeout=3.0)
        if c2 and c2.proc.poll() is None:
            c2.kill_and_wait(timeout=3.0)

        # Always restore PostgreSQL container even on assertion failure
        ensure_postgres_healthy()
        drop_pause_trigger_on_rides()

        # Clean up Kafka topic
        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)
