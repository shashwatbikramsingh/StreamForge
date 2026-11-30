"""
Integration Tests for Kafka Broker Interruption & Recovery (Milestone 4, Step 4D).

Validates StreamForge resilience against Apache Kafka (single-node KRaft) broker outages:
1. Experiment A (test_producer_outage_delivery_recovery):
   Producer enqueue vs broker acknowledgment decoupling during Kafka outage,
   followed by idempotent delivery upon broker restoration.
2. Experiment B (test_consumer_commit_broker_outage_halts_and_recovers):
   Critical durability boundary: PostgreSQL transaction commits, Kafka goes DOWN before
   offset commit, synchronous commit fails, worker halts fail-stop without advancing offsets,
   broker restored, replacement consumer safely replays and deduplicates without data loss.
3. Experiment C (test_consumer_fetch_broker_interruption_recovers):
   Idle consumer survives Kafka broker drop, reconnects automatically upon restoration,
   and resumes fetching without crashing or restarting.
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
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import confluent_kafka
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg
from psycopg.rows import dict_row
import pytest

from streamforge.config.settings import get_settings
from streamforge.producer.generator import RideEventGenerator
from streamforge.events.schemas import RideEvent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("streamforge.test_kafka_broker_outage")

WORKER_SCRIPT = Path(__file__).parent / "helpers" / "kafka_outage_worker.py"


# -------------------------------------------------------------------------
# Subprocess IPC Controller
# -------------------------------------------------------------------------

class KafkaOutageWorkerController:
    """Controls an isolated kafka_outage_worker.py subprocess via stdin commands and stdout structured signals."""

    def __init__(
        self,
        mode: str,
        topic: str,
        worker_id: str,
        group_id: Optional[str] = None,
        seed: int = 42,
        batch_size: int = 10,
        poll_timeout: float = 0.5,
        target_events: Optional[int] = None,
        max_batches: Optional[int] = None,
        app_name: Optional[str] = None,
        max_retries: int = 4,
        initial_backoff: float = 0.5,
        backoff_multiplier: float = 1.5,
        max_backoff: float = 2.0,
        pool_timeout: float = 1.0,
        connect_timeout: int = 2,
    ):
        self.mode = mode
        self.topic = topic
        self.worker_id = worker_id
        self.group_id = group_id
        self.app_name = app_name
        self._received_signals: Dict[str, List[Dict[str, Any]]] = {}
        self._cond = threading.Condition()

        cmd = [
            sys.executable,
            "-u",
            str(WORKER_SCRIPT),
            "--mode", mode,
            "--worker-id", worker_id,
            "--topic", topic,
            "--seed", str(seed),
            "--batch-size", str(batch_size),
            "--poll-timeout", str(poll_timeout),
        ]
        if group_id:
            cmd.extend(["--group-id", group_id])
        if target_events:
            cmd.extend(["--target-events", str(target_events)])
        if max_batches:
            cmd.extend(["--max-batches", str(max_batches)])
        if app_name:
            cmd.extend([
                "--app-name", app_name,
                "--max-retries", str(max_retries),
                "--initial-backoff", str(initial_backoff),
                "--backoff-multiplier", str(backoff_multiplier),
                "--max-backoff", str(max_backoff),
                "--pool-timeout", str(pool_timeout),
                "--connect-timeout", str(connect_timeout),
            ])

        child_env = os.environ.copy()
        if app_name:
            child_env["PGAPPNAME"] = app_name

        logger.info("Spawning kafka_outage_worker subprocess: %s", " ".join(cmd))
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

        self.t_stdout = threading.Thread(target=self._read_stdout, daemon=True)
        self.t_stderr = threading.Thread(target=self._read_stderr, daemon=True)
        self.t_stdout.start()
        self.t_stderr.start()

    def _read_stdout(self) -> None:
        try:
            for line in iter(self.proc.stdout.readline, ""):
                line_str = line.strip()
                if not line_str:
                    continue
                if line_str.startswith("SIGNAL:"):
                    raw = line_str[len("SIGNAL:"):]
                    if ":" in raw:
                        sig_name, payload_json = raw.split(":", 1)
                        try:
                            payload = json.loads(payload_json)
                        except Exception:
                            payload = {"raw": payload_json}
                    else:
                        sig_name = raw
                        payload = {}
                    with self._cond:
                        self._received_signals.setdefault(sig_name, []).append(payload)
                        self._cond.notify_all()
                else:
                    logger.debug("[worker:%s:stdout] %s", self.worker_id, line_str)
        except Exception as e:
            logger.debug("[worker:%s:stdout:err] %s", self.worker_id, e)

    def _read_stderr(self) -> None:
        try:
            for line in iter(self.proc.stderr.readline, ""):
                line_str = line.strip()
                if line_str:
                    logger.info("[worker:%s:stderr] %s", self.worker_id, line_str)
                    print(f"[{self.worker_id}:stderr] {line_str}", flush=True)
        except Exception:
            pass
            pass

    def wait_for_signal(self, signal_name: str, timeout: float = 15.0) -> Optional[Dict[str, Any]]:
        """Wait for a signal to arrive; returns latest payload or None on timeout."""
        deadline = time.time() + timeout
        with self._cond:
            while time.time() < deadline:
                if signal_name in self._received_signals and self._received_signals[signal_name]:
                    return self._received_signals[signal_name][-1]
                remaining = max(0.01, deadline - time.time())
                self._cond.wait(timeout=remaining)
            return None

    def get_signals(self, signal_name: str) -> List[Dict[str, Any]]:
        with self._cond:
            return list(self._received_signals.get(signal_name, []))

    def send_command(self, cmd: str) -> None:
        if self.proc.stdin and self.proc.poll() is None:
            self.proc.stdin.write(f"{cmd}\n")
            self.proc.stdin.flush()
            logger.info("Sent command to worker %s: %s", self.worker_id, cmd)

    def stop_and_wait(self, timeout: float = 5.0) -> int:
        self.send_command("STOP")
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return self.kill_and_wait(timeout=3.0)

    def kill_and_wait(self, timeout: float = 5.0) -> int:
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
# Docker Container & KRaft Management Helpers
# -------------------------------------------------------------------------

def ensure_kafka_healthy(timeout: float = 45.0) -> None:
    """Ensure streamforge-kafka container is running and broker metadata is queryable."""
    res = subprocess.run(
        ["docker", "exec", "streamforge-kafka", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"],
        capture_output=True,
    )
    if res.returncode != 0:
        logger.warning("streamforge-kafka is not responding. Starting container...")
        subprocess.run(["docker", "start", "streamforge-kafka"], check=True, capture_output=True)
        wait_for_kafka_ready(timeout=timeout)


def stop_kafka_container(timeout_sec: int = 1) -> None:
    """Abruptly stop streamforge-kafka container using SIGTERM/SIGKILL."""
    logger.info("Executing: docker stop -t %d streamforge-kafka", timeout_sec)
    subprocess.run(
        ["docker", "stop", "-t", str(timeout_sec), "streamforge-kafka"],
        check=True,
        capture_output=True,
    )
    logger.info("streamforge-kafka stopped.")


def start_kafka_container() -> None:
    """Start streamforge-kafka container."""
    logger.info("Executing: docker start streamforge-kafka")
    subprocess.run(
        ["docker", "start", "streamforge-kafka"],
        check=True,
        capture_output=True,
    )
    logger.info("streamforge-kafka start command issued.")


def wait_for_kafka_ready(timeout: float = 45.0) -> None:
    """Poll Kafka broker until metadata query succeeds and host port 9092 accepts client traffic."""
    settings = get_settings()
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers, "socket.timeout.ms": 1000})
            md = admin.list_topics(timeout=1.5)
            if md and md.brokers:
                logger.info("Kafka KRaft broker is ready and accepting connections (%d brokers).", len(md.brokers))
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise TimeoutError(f"Kafka KRaft broker did not become ready within {timeout}s")


def query_group_committed_offsets(
    group_id: str,
    topic: str,
    partitions: List[int] = [0, 1, 2],
    timeout: float = 20.0,
) -> Dict[int, int]:
    """Query broker coordinator for committed offsets of a consumer group with retries."""
    settings = get_settings()
    deadline = time.time() + timeout
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
    })
    try:
        tps = [confluent_kafka.TopicPartition(topic, p) for p in partitions]
        last_exc = None
        while time.time() < deadline:
            try:
                committed_tps = consumer.committed(tps, timeout=3.0)
                return {tp.partition: tp.offset for tp in committed_tps}
            except confluent_kafka.KafkaException as exc:
                last_exc = exc
                time.sleep(0.5)
        if last_exc:
            raise last_exc
        raise TimeoutError("Timed out querying committed offsets")
    finally:
        consumer.close()


def query_partition_watermarks(
    topic: str,
    partitions: List[int] = [0, 1, 2],
    timeout: float = 20.0,
) -> Dict[int, Tuple[int, int]]:
    """Query broker for low and high watermark offsets per partition with retries."""
    settings = get_settings()
    deadline = time.time() + timeout
    consumer = confluent_kafka.Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": f"temp-watermark-{uuid.uuid4().hex[:6]}",
        "enable.auto.commit": False,
    })
    try:
        last_exc = None
        while time.time() < deadline:
            try:
                watermarks: Dict[int, Tuple[int, int]] = {}
                for p in partitions:
                    low, high = consumer.get_watermark_offsets(
                        confluent_kafka.TopicPartition(topic, p),
                        timeout=3.0,
                    )
                    watermarks[p] = (low, high)
                return watermarks
            except confluent_kafka.KafkaException as exc:
                last_exc = exc
                time.sleep(0.5)
        if last_exc:
            raise last_exc
        raise TimeoutError("Timed out querying partition watermarks")
    finally:
        consumer.close()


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


def wait_for_postgres_ready(timeout: float = 20.0) -> None:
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


def install_pause_trigger_on_rides(app_name: str, lock_id: int) -> None:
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


def drop_pause_trigger_on_rides() -> None:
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


def wait_for_paused_backend(app_name: str, timeout: float = 20.0) -> Optional[Dict[str, Any]]:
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


@pytest.fixture(scope="module")
def kafka_admin():
    settings = get_settings()
    ensure_kafka_healthy()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    yield admin
    ensure_kafka_healthy()


# -------------------------------------------------------------------------
# Step 4D — Experiment A: Producer Delivery Recovery During Broker Outage
# -------------------------------------------------------------------------

def test_producer_outage_delivery_recovery(kafka_admin):
    """
    Step 4D — Experiment A: Producer Delivery Recovery During Kafka Broker Outage.

    Proves:
    1. EventPublisher with enable.idempotence=True and message.timeout.ms=60000 accepts
       10 messages into local client-side memory buffer while Kafka broker is DOWN.
    2. enqueued_count reaches 10 immediately; acknowledged_count remains 0 during the outage.
    3. No messages are prematurely dropped or reported failed (failed_count == 0).
    4. When Kafka broker is restored, publisher.flush() successfully drains all 10 messages,
       dispatches delivery callbacks, and achieves exactly 10 broker acknowledgments.
    5. Direct partition inspection confirms all 10 events are durable in Kafka with zero duplicates.
    """
    settings = get_settings()
    topic = f"streamforge.outage.broker.{uuid.uuid4().hex[:8]}"

    print(f"\n>>> [4D-A] STEP 1: Creating topic {topic} with 3 partitions...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    producer_ctrl: Optional[KafkaOutageWorkerController] = None

    try:
        # Step 2: Ensure Kafka is healthy and launch producer subprocess
        print(">>> [4D-A] STEP 2: Ensuring Kafka healthy and launching producer...", flush=True)
        ensure_kafka_healthy()
        producer_ctrl = KafkaOutageWorkerController(
            mode="producer",
            topic=topic,
            worker_id="P1",
        )

        ready_sig = producer_ctrl.wait_for_signal("READY", timeout=10.0)
        assert ready_sig is not None, "Producer failed to emit READY signal!"
        print(f">>> [4D-A] Producer READY with pid={ready_sig['pid']}", flush=True)

        # Step 3: Warm up producer metadata while Kafka is healthy
        print(">>> [4D-A] STEP 3: Warming up producer metadata...", flush=True)
        producer_ctrl.send_command("WARMUP")
        warmup_sig = producer_ctrl.wait_for_signal("WARMED_UP", timeout=10.0)
        assert warmup_sig is not None, "Producer failed to complete warmup!"
        assert warmup_sig["remaining"] == 0
        assert warmup_sig["acknowledged_count"] == 1
        print(">>> [4D-A] Producer metadata warmed up successfully (1 warmup event acknowledged).", flush=True)

        # Step 4: Fault injection — Stop streamforge-kafka container abruptly
        print(">>> [4D-A] STEP 4: Stopping streamforge-kafka container abruptly...", flush=True)
        stop_kafka_container(timeout_sec=1)
        print(">>> [4D-A] streamforge-kafka stopped. Verifying broker is unreachable...", flush=True)

        # Verify broker is actually offline
        try:
            admin_offline = AdminClient({
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "socket.timeout.ms": 500,
            })
            admin_offline.list_topics(timeout=0.5)
            is_broker_down = False
        except Exception:
            is_broker_down = True
        assert is_broker_down, "Expected Kafka broker to be unreachable after docker stop!"
        print(">>> [4D-A] Confirmed Kafka broker is offline.", flush=True)

        # Step 5: Enqueue 10 events while broker is unavailable
        print(">>> [4D-A] STEP 5: Enqueuing 10 events with broker DOWN...", flush=True)
        producer_ctrl.send_command("ENQUEUE 10")
        enqueue_sig = producer_ctrl.wait_for_signal("ENQUEUED", timeout=10.0)
        assert enqueue_sig is not None, "Producer failed to enqueue messages!"
        print(f">>> [4D-A] Enqueue signal received: {enqueue_sig}", flush=True)

        # Verify invariants while broker is down:
        # Enqueued count must be 11 (1 warmup + 10 batch)
        assert enqueue_sig["requested"] == 10
        assert enqueue_sig["enqueued_count"] == 11
        # Acknowledged count must still be 1 (only warmup was acked; batch has 0 ACKs)
        assert enqueue_sig["acknowledged_count"] == 1
        assert enqueue_sig["failed_count"] == 0

        # Poll status explicitly to ensure poll(0) didn't spuriously drop messages
        producer_ctrl.send_command("CHECK_STATUS")
        status_sig = producer_ctrl.wait_for_signal("STATUS", timeout=5.0)
        assert status_sig is not None
        assert status_sig["enqueued_count"] == 11
        assert status_sig["acknowledged_count"] == 1
        assert status_sig["failed_count"] == 0
        print(">>> [4D-A] Invariants verified with broker DOWN: enqueued=11, acknowledged=1, failed=0.", flush=True)

        # Step 6: Restore streamforge-kafka container
        print(">>> [4D-A] STEP 6: Restoring streamforge-kafka container...", flush=True)
        start_kafka_container()
        wait_for_kafka_ready(timeout=45.0)
        print(">>> [4D-A] Kafka container restored and metadata ready.", flush=True)

        # Step 7: Flush producer and wait for delivery callbacks
        print(">>> [4D-A] STEP 7: Flushing producer queue after broker restoration...", flush=True)
        producer_ctrl.send_command("FLUSH 30.0")
        flush_sig = producer_ctrl.wait_for_signal("FLUSHED", timeout=35.0)
        assert flush_sig is not None, "Producer failed to emit FLUSHED signal after restoration!"
        print(f">>> [4D-A] Flushed signal received: {flush_sig}", flush=True)

        # Verify post-restoration delivery results:
        # 1. 0 messages remaining in buffer
        assert flush_sig["remaining"] == 0, f"Expected 0 remaining messages, got {flush_sig['remaining']}"
        # 2. Exactly 11 total acknowledged messages (1 warmup + 10 batch)
        assert flush_sig["acknowledged_count"] == 11, f"Expected 11 acknowledged messages, got {flush_sig['acknowledged_count']}"
        # 3. Exactly 0 delivery failures
        assert flush_sig["failed_count"] == 0, f"Expected 0 delivery failures, got {flush_sig['failed_count']}"
        assert flush_sig["delivery_failures_count"] == 0

        producer_exit = producer_ctrl.stop_and_wait(timeout=5.0)
        assert producer_exit == 0, f"Producer exited with non-zero exit code: {producer_exit}"
        print(">>> [4D-A] Producer stopped cleanly with exit code 0.", flush=True)

        # Step 8: Verify Kafka broker durable state across all 3 partitions
        print(">>> [4D-A] STEP 8: Inspecting partition watermarks in Kafka...", flush=True)
        watermarks = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4D-A] Partition watermarks: {watermarks}", flush=True)
        total_persisted_messages = sum(high - low for low, high in watermarks.values())
        assert total_persisted_messages == 11, f"Expected 11 total persisted messages in Kafka, got {total_persisted_messages}"
        print(">>> [4D-A] Verified exactly 11 messages (1 warmup + 10 batch) persisted in Kafka topic.", flush=True)

    finally:
        if producer_ctrl and producer_ctrl.proc.poll() is None:
            producer_ctrl.kill_and_wait(timeout=3.0)

        # Guarantee Kafka container is healthy
        ensure_kafka_healthy()

        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)


# -------------------------------------------------------------------------
# Step 4D — Experiment B: Kafka Outage During Consumer Offset Commitment
# -------------------------------------------------------------------------

def test_consumer_commit_broker_outage_halts_and_recovers(kafka_admin):
    """
    Step 4D — Experiment B: Kafka Outage During Consumer Offset Commitment.

    Critical durability boundary verification:
    1. 10 events published across 3 partitions (P0: 4, P1: 3, P2: 3).
    2. Consumer 1 polls 10 events and atomically commits to PostgreSQL (SIGNAL:DB_COMMITTED).
    3. Consumer 1 intercepts right before synchronous offset commit (SIGNAL:OFFSET_COMMIT_READY).
    4. Parent abruptly stops streamforge-kafka container.
    5. Parent signals Consumer 1 to proceed with offset commit (PROCEED_COMMIT).
    6. Consumer 1's commit attempt against offline broker fails (SIGNAL:OFFSET_COMMIT_FAILURE).
    7. Consumer 1 enters fail-stop halted state (SIGNAL:WORKER_HALTED, _halted=True) and exits with code 1.
    8. Parent restores Kafka container.
    9. Kafka coordinator committed offsets verified completely stationary at -1001 (uncommitted).
    10. Consumer 2 (cold replacement) launches with the same consumer group and topic.
    11. Consumer 2 replays all 10 uncommitted events from offset 0, deduplicates against PostgreSQL
        (10 duplicates handled, 0 duplicate rows inserted), and commits Kafka offsets.
    12. Final database state: exactly 10 processed events, 10 rides, 0 DLQ, 0 duplicate rows.
    13. Final Kafka state: committed offsets match partition high watermarks; residual lag is 0.
    """
    settings = get_settings()
    topic = f"streamforge.outage.commit.{uuid.uuid4().hex[:8]}"
    group_id = f"group-commit-outage-{uuid.uuid4().hex[:8]}"
    generator = RideEventGenerator()

    print(f"\n>>> [4D-B] STEP 1: Creating topic {topic} with 3 partitions...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    c1: Optional[KafkaOutageWorkerController] = None
    c2: Optional[KafkaOutageWorkerController] = None

    try:
        # Step 2: Publish 10 events across all 3 partitions
        print(">>> [4D-B] STEP 2: Publishing 10 events across 3 partitions...", flush=True)
        producer = confluent_kafka.Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        partition_counts = {0: 4, 1: 3, 2: 3}
        published_event_ids: List[str] = []
        published_ride_ids: List[str] = []

        for p, count in partition_counts.items():
            for _ in range(count):
                evt, _ = generator.generate_ride_requested()
                published_event_ids.append(evt.event_id)
                published_ride_ids.append(evt.ride_id)
                payload_bytes = json.dumps(evt.to_kafka_dict()).encode("utf-8")
                key_bytes = evt.ride_id.encode("utf-8")
                producer.produce(topic=topic, partition=p, key=key_bytes, value=payload_bytes)

        producer.flush(timeout=10.0)
        print(f">>> [4D-B] Published 10 events across partitions 0, 1, 2.", flush=True)

        initial_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        initial_watermarks = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4D-B] Initial committed offsets: {initial_offsets}", flush=True)
        print(f">>> [4D-B] Initial watermarks: {initial_watermarks}", flush=True)
        assert initial_offsets == {0: -1001, 1: -1001, 2: -1001}

        # Step 3: Launch Consumer 1 in consumer_commit mode
        print(">>> [4D-B] STEP 3: Launching Consumer 1...", flush=True)
        c1 = KafkaOutageWorkerController(
            mode="consumer_commit",
            topic=topic,
            group_id=group_id,
            worker_id="C1",
            batch_size=10,
            poll_timeout=1.0,
            max_batches=1,
        )

        c1_ready = c1.wait_for_signal("READY", timeout=10.0)
        assert c1_ready is not None, "Consumer 1 failed to emit READY signal!"
        c1_pid = c1_ready["pid"]
        print(f">>> [4D-B] Consumer 1 READY with pid={c1_pid}", flush=True)

        # Step 4: Consumer 1 commits to PostgreSQL
        print(">>> [4D-B] STEP 4: Waiting for Consumer 1 DB_COMMITTED signal...", flush=True)
        c1_db = c1.wait_for_signal("DB_COMMITTED", timeout=20.0)
        assert c1_db is not None, "Consumer 1 failed to commit batch to PostgreSQL!"
        assert c1_db["accepted"] == 10
        assert c1_db["duplicates"] == 0
        print(">>> [4D-B] Consumer 1 successfully committed 10 events to PostgreSQL.", flush=True)

        # Step 5: Consumer 1 pauses right before Kafka offset commit
        print(">>> [4D-B] STEP 5: Waiting for Consumer 1 OFFSET_COMMIT_READY signal...", flush=True)
        c1_commit_ready = c1.wait_for_signal("OFFSET_COMMIT_READY", timeout=10.0)
        assert c1_commit_ready is not None, "Consumer 1 failed to pause at OFFSET_COMMIT_READY!"
        print(f">>> [4D-B] Consumer 1 intercepted before offset commit: {c1_commit_ready}", flush=True)

        # Step 6: Fault injection — Stop streamforge-kafka container abruptly
        print(">>> [4D-B] STEP 6: Fault injection - stopping streamforge-kafka container...", flush=True)
        stop_kafka_container(timeout_sec=1)
        print(">>> [4D-B] SIGNAL:KAFKA_STOPPED - streamforge-kafka stopped. Unblocking Consumer 1 commit...", flush=True)

        # Step 7: Signal Consumer 1 to proceed with actual synchronous Kafka commit against dead broker
        c1.send_command("PROCEED_COMMIT")

        # Step 8: Consumer 1 commit must fail, trigger fail-stop, and halt
        print(">>> [4D-B] STEP 8: Waiting for Consumer 1 commit failure and fail-stop halt...", flush=True)
        c1_fail = c1.wait_for_signal("OFFSET_COMMIT_FAILURE", timeout=25.0)
        assert c1_fail is not None, "Consumer 1 failed to emit OFFSET_COMMIT_FAILURE!"
        print(f">>> [4D-B] Captured OFFSET_COMMIT_FAILURE: {c1_fail}", flush=True)

        c1_halted = c1.wait_for_signal("WORKER_HALTED", timeout=10.0)
        assert c1_halted is not None, "Consumer 1 failed to emit WORKER_HALTED signal!"
        print(f">>> [4D-B] Captured WORKER_HALTED: reason={c1_halted['reason']}", flush=True)

        c1_exit = c1.proc.wait(timeout=15.0)
        assert c1_exit == 1, f"Consumer 1 expected exit code 1, got {c1_exit}"
        print(f">>> [4D-B] Consumer 1 exited cleanly with expected error code {c1_exit}.", flush=True)

        # Invariants on Consumer 1 failure:
        assert len(c1.get_signals("OFFSET_COMMIT_SUCCESS")) == 0, "Consumer 1 erroneously reported offset commit success!"

        # Step 9: Restore streamforge-kafka container
        print(">>> [4D-B] STEP 9: Restoring streamforge-kafka container...", flush=True)
        start_kafka_container()
        wait_for_kafka_ready(timeout=45.0)
        print(">>> [4D-B] Kafka container restored and metadata ready.", flush=True)

        # Step 10: Verify Kafka committed offsets remain completely stationary
        print(">>> [4D-B] STEP 10: Verifying Kafka committed offsets are stationary...", flush=True)
        offsets_after_c1 = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        print(f">>> [4D-B] Committed offsets after Consumer 1 failure: {offsets_after_c1}", flush=True)
        assert offsets_after_c1 == initial_offsets, (
            f"Kafka offsets advanced during Consumer 1 failure! Expected {initial_offsets}, got {offsets_after_c1}"
        )
        print(">>> [4D-B] Confirmed zero offset advancement during failure.", flush=True)

        # Step 11: Launch Consumer 2 (cold replacement)
        print(">>> [4D-B] STEP 11: Launching Consumer 2 (cold recovery)...", flush=True)
        c2 = KafkaOutageWorkerController(
            mode="consumer_fetch",
            topic=topic,
            group_id=group_id,
            worker_id="C2",
            batch_size=10,
            poll_timeout=1.0,
            target_events=10,
        )

        assert c2.pid != c1_pid, "Consumer 2 must run as a distinct process!"
        c2_ready = c2.wait_for_signal("READY", timeout=15.0)
        assert c2_ready is not None, "Consumer 2 failed to emit READY signal!"
        print(f">>> [4D-B] Consumer 2 READY with fresh pid={c2_ready['pid']}", flush=True)

        # Consumer 2 reprocesses the uncommitted batch from offset 0
        c2_stopped = c2.wait_for_signal("STOPPED", timeout=30.0)
        assert c2_stopped is not None, "Consumer 2 failed to reach target events and stop!"
        print(f">>> [4D-B] Consumer 2 reached target events and stopped: {c2_stopped}", flush=True)

        c2_exit = c2.proc.wait(timeout=5.0)
        assert c2_exit == 0, f"Consumer 2 exited with non-zero code: {c2_exit}"
        print(">>> [4D-B] Consumer 2 stopped cleanly with exit code 0.", flush=True)

        # Step 12: Verify final PostgreSQL persistence & zero duplicate rows
        print(">>> [4D-B] STEP 12: Verifying final database persistence...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Expected 10 persisted events in processed_events!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Expected 10 rides in rides table!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM dead_letter_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Unintended DLQ entries found!"
        print(">>> [4D-B] Database persistence verified: 10 events, 10 rides, 0 duplicates, 0 DLQ.", flush=True)

        # Step 13: Verify Kafka coordinator committed offsets and zero residual lag
        print(">>> [4D-B] STEP 13: Verifying final Kafka committed offsets and zero lag...", flush=True)
        final_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        final_watermarks = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4D-B] Final committed offsets: {final_offsets}", flush=True)
        print(f">>> [4D-B] Final watermarks: {final_watermarks}", flush=True)

        total_lag = 0
        for p in [0, 1, 2]:
            high_watermark = final_watermarks[p][1]
            committed_offset = final_offsets[p]
            assert committed_offset == high_watermark, (
                f"Partition {p} committed offset mismatch: expected {high_watermark}, got {committed_offset}"
            )
            total_lag += high_watermark - committed_offset

        assert total_lag == 0, f"Expected 0 total Kafka lag, got {total_lag}"
        print(">>> [4D-B] Final residual Kafka lag: 0 across all 3 partitions.", flush=True)

    finally:
        if c1 and c1.proc.poll() is None:
            c1.kill_and_wait(timeout=3.0)
        if c2 and c2.proc.poll() is None:
            c2.kill_and_wait(timeout=3.0)

        ensure_kafka_healthy()

        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)


# -------------------------------------------------------------------------
# Step 4D — Experiment C: Consumer Fetch Interruption & Recovery
# -------------------------------------------------------------------------

def test_consumer_fetch_broker_interruption_recovers(kafka_admin):
    """
    Step 4D — Experiment C: Consumer Fetch Interruption & Automatic Recovery.

    Proves:
    1. Idle consumer starts, subscribes to topic, and polls without crashing.
    2. Broker is stopped for 3-5 seconds while consumer is actively polling.
    3. Consumer process remains alive (PID unchanged, zero crashes, zero restarts).
    4. Broker is restored.
    5. 5 events are published to the topic.
    6. Consumer automatically reconnects to broker, polls all 5 events, persists them to PostgreSQL,
       and commits Kafka offsets cleanly.
    7. Residual Kafka lag is 0 across all 3 partitions.
    """
    settings = get_settings()
    topic = f"streamforge.outage.fetch.{uuid.uuid4().hex[:8]}"
    group_id = f"group-fetch-outage-{uuid.uuid4().hex[:8]}"
    generator = RideEventGenerator()

    print(f"\n>>> [4D-C] STEP 1: Creating topic {topic} with 3 partitions...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    consumer_ctrl: Optional[KafkaOutageWorkerController] = None

    try:
        # Step 2: Launch idle consumer in consumer_fetch mode
        print(">>> [4D-C] STEP 2: Launching idle consumer...", flush=True)
        ensure_kafka_healthy()
        consumer_ctrl = KafkaOutageWorkerController(
            mode="consumer_fetch",
            topic=topic,
            group_id=group_id,
            worker_id="C_FETCH",
            batch_size=10,
            poll_timeout=0.5,
            target_events=5,
        )

        ready_sig = consumer_ctrl.wait_for_signal("READY", timeout=10.0)
        assert ready_sig is not None, "Consumer failed to emit READY signal!"
        initial_pid = ready_sig["pid"]
        print(f">>> [4D-C] Consumer READY with pid={initial_pid}", flush=True)

        # Allow consumer to join group and enter idle poll loop
        time.sleep(2.0)

        # Step 3: Stop streamforge-kafka container for 3-5 seconds
        print(">>> [4D-C] STEP 3: Stopping streamforge-kafka container for 3 seconds...", flush=True)
        stop_kafka_container(timeout_sec=1)
        time.sleep(3.0)

        # Verify consumer process survived the broker drop
        assert consumer_ctrl.proc.poll() is None, "Consumer process died during broker outage!"
        print(f">>> [4D-C] Consumer process survived outage (PID={consumer_ctrl.pid} still alive).", flush=True)

        # Step 4: Restore streamforge-kafka container
        print(">>> [4D-C] STEP 4: Restoring streamforge-kafka container...", flush=True)
        start_kafka_container()
        wait_for_kafka_ready(timeout=45.0)
        print(">>> [4D-C] Kafka container restored and ready.", flush=True)

        # Verify consumer process is still alive after restoration
        assert consumer_ctrl.proc.poll() is None, "Consumer process crashed after broker restoration!"
        print(">>> [4D-C] Consumer process confirmed alive after broker recovery.", flush=True)

        # Step 5: Publish 5 events across partitions
        print(">>> [4D-C] STEP 5: Publishing 5 events to topic...", flush=True)
        producer = confluent_kafka.Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        published_event_ids: List[str] = []
        partitions_distribution = [0, 1, 2, 0, 1]
        for p in partitions_distribution:
            evt, _ = generator.generate_ride_requested()
            published_event_ids.append(evt.event_id)
            producer.produce(
                topic=topic,
                partition=p,
                key=evt.ride_id.encode("utf-8"),
                value=json.dumps(evt.to_kafka_dict()).encode("utf-8"),
            )
        producer.flush(timeout=10.0)
        print(">>> [4D-C] Published 5 events across partitions [0, 1, 2].", flush=True)

        # Step 6: Wait for consumer to poll, process, commit, and finish target_events=5
        print(">>> [4D-C] STEP 6: Waiting for consumer to process batch and complete...", flush=True)
        stopped_sig = consumer_ctrl.wait_for_signal("STOPPED", timeout=60.0)
        assert stopped_sig is not None, "Consumer failed to process all 5 events and stop!"
        print(f">>> [4D-C] Consumer reached target events and stopped: {stopped_sig}", flush=True)

        consumer_exit = consumer_ctrl.proc.wait(timeout=5.0)
        assert consumer_exit == 0, f"Consumer exited with non-zero code: {consumer_exit}"
        print(">>> [4D-C] Consumer stopped cleanly with exit code 0.", flush=True)

        # Step 7: Verify database persistence
        print(">>> [4D-C] STEP 7: Verifying database persistence...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 5, "Expected 5 persisted events in database!"
        print(">>> [4D-C] Database persistence verified: 5 events, 0 duplicates.", flush=True)

        # Step 8: Verify Kafka offsets and zero residual lag
        print(">>> [4D-C] STEP 8: Verifying Kafka offsets and zero lag...", flush=True)
        final_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        final_watermarks = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4D-C] Final committed offsets: {final_offsets}", flush=True)
        print(f">>> [4D-C] Final watermarks: {final_watermarks}", flush=True)

        total_lag = 0
        for p in [0, 1, 2]:
            high = final_watermarks[p][1]
            committed = final_offsets[p]
            if high == 0 and committed == -1001:
                effective_committed = 0
            else:
                effective_committed = committed
            assert effective_committed == high, (
                f"Partition {p} committed offset mismatch: expected {high}, got {committed}"
            )
            total_lag += high - effective_committed

        assert total_lag == 0, f"Expected 0 total Kafka lag, got {total_lag}"
        print(">>> [4D-C] Final residual Kafka lag: 0 across all 3 partitions.", flush=True)

    finally:
        if consumer_ctrl and consumer_ctrl.proc.poll() is None:
            consumer_ctrl.kill_and_wait(timeout=3.0)

        ensure_kafka_healthy()

        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)


# -------------------------------------------------------------------------
# Step 4E: Combined Infrastructure Chaos Test
# -------------------------------------------------------------------------

def test_combined_postgres_and_kafka_outage_recovery(kafka_admin):
    """
    Step 4E: Combined Infrastructure Chaos Test.

    Verification sequence:
    1. Topic provisioned with 3 partitions; 10 events published (P0: 4, P1: 3, P2: 3).
    2. Hold advisory lock from parent session and install pause trigger on rides for app_name.
    3. Launch Consumer 1 in consumer_commit mode with app_name.
    4. Consumer 1 polls 10 events, begins batch transaction, blocks in rides trigger.
    5. Parent detects blocked backend via wait_for_paused_backend.
    6. Fault injection 1: PostgreSQL container stopped (docker stop -t 1 streamforge-postgres).
    7. Consumer 1 encounters broken connection (AdminShutdown/OperationalError) and begins retries.
    8. Parent captures SIGNAL:DB_RETRYING.
    9. Recovery 1: Parent restarts PostgreSQL (docker start streamforge-postgres) and waits for ready.
    10. Parent drops pause trigger on rides so retries proceed to completion.
    11. Consumer 1 connection pool recovers; transaction commits all 10 events to PostgreSQL.
    12. Consumer 1 emits SIGNAL:DB_RETRY_SUCCEEDED and SIGNAL:DB_COMMITTED (accepted=10, duplicates=0).
    13. Consumer 1 pauses right before synchronous Kafka offset commit (SIGNAL:OFFSET_COMMIT_READY).
    14. Fault injection 2: Kafka container stopped (docker stop -t 1 streamforge-kafka).
    15. Parent signals Consumer 1 to proceed with offset commit (PROCEED_COMMIT).
    16. Consumer 1's synchronous commit fails against dead broker (_WAIT_COORD, -180).
    17. Consumer 1 sets _halted=True, emits SIGNAL:WORKER_HALTED, and exits with code 1.
    18. Parent asserts Consumer 1 never emitted SIGNAL:OFFSET_COMMIT_SUCCESS.
    19. Parent confirms all 10 records remain durable in PostgreSQL.
    20. Recovery 2: Parent restarts Kafka container and waits for ready.
    21. Parent queries group committed offsets: confirms stationary at {0: -1001, 1: -1001, 2: -1001}.
    22. Consumer 2 (cold replacement, fresh PID) launches with same group and topic.
    23. Consumer 2 replays all 10 uncommitted events from offset 0.
    24. Database idempotency detects all 10 as duplicates (duplicates=10, accepted=0).
    25. Consumer 2 commits Kafka offsets and cleanly exits 0 (SIGNAL:STOPPED).
    26. Final invariants:
        - processed_events: 10 rows
        - rides: 10 rows
        - dead_letter_events: 0 rows
        - duplicate rows inserted: 0
        - final committed offsets match partition high watermarks
        - final residual Kafka lag is 0 across all 3 partitions.
    """
    settings = get_settings()
    topic = f"streamforge.outage.combined.{uuid.uuid4().hex[:8]}"
    group_id = f"group-combined-outage-{uuid.uuid4().hex[:8]}"
    app_name = f"streamforge-combined-{uuid.uuid4().hex[:6]}"
    lock_id = 998811
    generator = RideEventGenerator()

    # Guarantee both services healthy before test begins
    ensure_postgres_healthy()
    ensure_kafka_healthy()
    drop_pause_trigger_on_rides()

    print(f"\n>>> [4E] STEP 1: Creating topic {topic} with 3 partitions...", flush=True)
    fs = kafka_admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    fs[topic].result(timeout=10.0)
    time.sleep(1.0)

    # Step 2: Publish 10 events across 3 partitions
    print(">>> [4E] STEP 2: Publishing 10 events across 3 partitions...", flush=True)
    producer = confluent_kafka.Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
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
    producer.flush(timeout=10.0)
    print(">>> [4E] Published 10 events across partitions [0, 1, 2].", flush=True)

    initial_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
    initial_watermarks = query_partition_watermarks(topic, [0, 1, 2])
    print(f">>> [4E] Initial committed offsets: {initial_offsets}", flush=True)
    print(f">>> [4E] Initial watermarks: {initial_watermarks}", flush=True)
    assert initial_offsets == {0: -1001, 1: -1001, 2: -1001}

    c1: Optional[KafkaOutageWorkerController] = None
    c2: Optional[KafkaOutageWorkerController] = None
    advisory_conn: Optional[psycopg.Connection] = None

    try:
        # Step 3: Hold advisory lock and install pause trigger on rides
        print(">>> [4E] STEP 3: Installing pause trigger on rides and acquiring advisory lock...", flush=True)
        advisory_conn = psycopg.connect(settings.postgres_dsn, autocommit=True)
        with advisory_conn.cursor() as cur:
            cur.execute(f"SELECT pg_advisory_lock({lock_id});")
        print(f">>> [4E] Acquired advisory lock {lock_id}.", flush=True)

        install_pause_trigger_on_rides(app_name=app_name, lock_id=lock_id)

        # Step 4: Launch Consumer 1 in consumer_commit mode with app_name
        print(">>> [4E] STEP 4: Launching Consumer 1 (consumer_commit mode)...", flush=True)
        c1 = KafkaOutageWorkerController(
            mode="consumer_commit",
            topic=topic,
            group_id=group_id,
            worker_id="C1",
            batch_size=10,
            poll_timeout=1.0,
            max_batches=1,
            app_name=app_name,
            max_retries=4,
            initial_backoff=0.5,
            backoff_multiplier=1.5,
            max_backoff=2.0,
            connect_timeout=2,
        )

        c1_ready = c1.wait_for_signal("READY", timeout=15.0)
        assert c1_ready is not None, "Consumer 1 failed to emit READY signal!"
        c1_pid = c1_ready["pid"]
        print(f">>> [4E] Consumer 1 READY with pid={c1_pid}", flush=True)

        # Step 5: Detect Consumer 1 paused inside active database transaction
        print(">>> [4E] STEP 5: Waiting for Consumer 1 backend to pause on advisory lock...", flush=True)
        paused_backend = wait_for_paused_backend(app_name=app_name, timeout=20.0)
        assert paused_backend is not None, "Consumer 1 backend never entered paused advisory lock state!"
        print(f">>> [4E] Consumer 1 backend confirmed paused: pid={paused_backend['pid']}, state={paused_backend['state']}", flush=True)

        # Step 6: Inject Fault 1 — Stop streamforge-postgres container abruptly
        print(">>> [4E] STEP 6: Fault injection 1 - stopping streamforge-postgres...", flush=True)
        stop_postgres_container(timeout_sec=1)
        print(">>> [4E] SIGNAL:POSTGRES_STOPPED - streamforge-postgres stopped.", flush=True)

        # Step 7: Capture Consumer 1 DB_RETRYING signal
        print(">>> [4E] STEP 7: Waiting for Consumer 1 DB_RETRYING signal...", flush=True)
        c1_retry = c1.wait_for_signal("DB_RETRYING", timeout=20.0)
        assert c1_retry is not None, "Consumer 1 failed to emit DB_RETRYING signal!"
        print(f">>> [4E] Captured DB_RETRYING: attempt={c1_retry['attempt']}, error={c1_retry['error']}", flush=True)

        # Step 8: Restore streamforge-postgres container
        print(">>> [4E] STEP 8: Restoring streamforge-postgres container...", flush=True)
        start_postgres_container()
        wait_for_postgres_ready(timeout=20.0)
        print(">>> [4E] PostgreSQL container restored and ready.", flush=True)

        # Drop pause trigger so retried transaction can proceed to completion
        drop_pause_trigger_on_rides()

        # Step 9: Verify Consumer 1 retry succeeds and commits to PostgreSQL
        print(">>> [4E] STEP 9: Waiting for Consumer 1 DB_RETRY_SUCCEEDED and DB_COMMITTED...", flush=True)
        c1_db_success = c1.wait_for_signal("DB_RETRY_SUCCEEDED", timeout=25.0)
        assert c1_db_success is not None, "Consumer 1 failed to emit DB_RETRY_SUCCEEDED!"
        print(f">>> [4E] Captured DB_RETRY_SUCCEEDED: {c1_db_success}", flush=True)

        c1_db = c1.wait_for_signal("DB_COMMITTED", timeout=15.0)
        assert c1_db is not None, "Consumer 1 failed to commit batch to PostgreSQL!"
        assert c1_db["accepted"] == 10
        assert c1_db["duplicates"] == 0
        print(">>> [4E] Consumer 1 successfully committed 10 events to PostgreSQL after DB recovery.", flush=True)

        # Step 10: Consumer 1 intercepts right before synchronous Kafka offset commit
        print(">>> [4E] STEP 10: Waiting for Consumer 1 OFFSET_COMMIT_READY signal...", flush=True)
        c1_commit_ready = c1.wait_for_signal("OFFSET_COMMIT_READY", timeout=15.0)
        assert c1_commit_ready is not None, "Consumer 1 failed to pause at OFFSET_COMMIT_READY!"
        print(f">>> [4E] Consumer 1 intercepted before offset commit: {c1_commit_ready}", flush=True)

        # Step 11: Inject Fault 2 — Stop streamforge-kafka container abruptly
        print(">>> [4E] STEP 11: Fault injection 2 - stopping streamforge-kafka...", flush=True)
        stop_kafka_container(timeout_sec=1)
        print(">>> [4E] SIGNAL:KAFKA_STOPPED - streamforge-kafka stopped.", flush=True)

        # Step 12: Signal Consumer 1 to proceed with actual synchronous Kafka commit against offline broker
        print(">>> [4E] STEP 12: Releasing Consumer 1 barrier (PROCEED_COMMIT)...", flush=True)
        c1.send_command("PROCEED_COMMIT")

        # Step 13: Consumer 1 commit must fail, trigger fail-stop, and halt
        print(">>> [4E] STEP 13: Waiting for Consumer 1 commit failure and fail-stop halt...", flush=True)
        c1_fail = c1.wait_for_signal("OFFSET_COMMIT_FAILURE", timeout=25.0)
        assert c1_fail is not None, "Consumer 1 failed to emit OFFSET_COMMIT_FAILURE!"
        print(f">>> [4E] Captured OFFSET_COMMIT_FAILURE: {c1_fail}", flush=True)

        c1_halted = c1.wait_for_signal("WORKER_HALTED", timeout=10.0)
        assert c1_halted is not None, "Consumer 1 failed to emit WORKER_HALTED signal!"
        print(f">>> [4E] Captured WORKER_HALTED: reason={c1_halted['reason']}", flush=True)

        c1_exit = c1.proc.wait(timeout=15.0)
        assert c1_exit == 1, f"Consumer 1 expected exit code 1, got {c1_exit}"
        print(f">>> [4E] Consumer 1 exited cleanly with expected error code {c1_exit}.", flush=True)

        # Invariant: offset commit success was never emitted by Consumer 1
        assert len(c1.get_signals("OFFSET_COMMIT_SUCCESS")) == 0, "Consumer 1 erroneously reported offset commit success!"

        # Step 14: Verify PostgreSQL durability before Kafka restoration
        print(">>> [4E] STEP 14: Verifying PostgreSQL durability while Kafka is down...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Committed events were lost in PostgreSQL!"
                cur.execute(
                    "SELECT COUNT(*) AS total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Committed rides were lost in PostgreSQL!"
        print(">>> [4E] Confirmed: All 10 records remain durable in PostgreSQL.", flush=True)

        # Step 15: Restore streamforge-kafka container
        print(">>> [4E] STEP 15: Restoring streamforge-kafka container...", flush=True)
        start_kafka_container()
        wait_for_kafka_ready(timeout=45.0)
        print(">>> [4E] Kafka container restored and metadata ready.", flush=True)

        # Step 16: Verify Kafka committed offsets remain completely stationary
        print(">>> [4E] STEP 16: Verifying Kafka committed offsets are stationary...", flush=True)
        offsets_after_c1 = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        print(f">>> [4E] Committed offsets after Consumer 1 failure: {offsets_after_c1}", flush=True)
        assert offsets_after_c1 == initial_offsets, (
            f"Kafka offsets advanced during Consumer 1 failure! Expected {initial_offsets}, got {offsets_after_c1}"
        )
        print(">>> [4E] Confirmed zero premature offset advancement.", flush=True)

        # Step 17: Launch Consumer 2 (cold replacement)
        print(">>> [4E] STEP 17: Launching Consumer 2 (cold recovery replay)...", flush=True)
        c2 = KafkaOutageWorkerController(
            mode="consumer_fetch",
            topic=topic,
            group_id=group_id,
            worker_id="C2",
            batch_size=10,
            poll_timeout=1.0,
            target_events=10,
        )

        assert c2.pid != c1_pid, "Consumer 2 must run as a distinct process!"
        c2_ready = c2.wait_for_signal("READY", timeout=15.0)
        assert c2_ready is not None, "Consumer 2 failed to emit READY signal!"
        print(f">>> [4E] Consumer 2 READY with fresh pid={c2_ready['pid']}", flush=True)

        # Consumer 2 reprocesses the uncommitted batch from offset 0
        c2_stopped = c2.wait_for_signal("STOPPED", timeout=30.0)
        assert c2_stopped is not None, "Consumer 2 failed to process all 10 events and stop!"
        print(f">>> [4E] Consumer 2 completed recovery replay and stopped: {c2_stopped}", flush=True)

        c2_exit = c2.proc.wait(timeout=5.0)
        assert c2_exit == 0, f"Consumer 2 exited with non-zero code: {c2_exit}"
        print(">>> [4E] Consumer 2 stopped cleanly with exit code 0.", flush=True)

        # Step 18: Audit final PostgreSQL invariants
        print(">>> [4E] STEP 18: Auditing final database invariants...", flush=True)
        with psycopg.connect(settings.postgres_dsn, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS total FROM processed_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Expected exactly 10 persisted events!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM rides WHERE ride_id = ANY(%s);",
                    (published_ride_ids,),
                )
                assert cur.fetchone()["total"] == 10, "Expected exactly 10 persisted rides!"

                cur.execute(
                    "SELECT COUNT(*) AS total FROM dead_letter_events WHERE event_id = ANY(%s);",
                    (published_event_ids,),
                )
                assert cur.fetchone()["total"] == 0, "Unintended DLQ entries found!"
        print(">>> [4E] Database audit passed: 10 processed events, 10 rides, 0 duplicate rows, 0 DLQ.", flush=True)

        # Step 19: Audit final Kafka committed offsets and zero lag
        print(">>> [4E] STEP 19: Auditing final Kafka committed offsets and zero lag...", flush=True)
        final_offsets = query_group_committed_offsets(group_id, topic, [0, 1, 2])
        final_watermarks = query_partition_watermarks(topic, [0, 1, 2])
        print(f">>> [4E] Final committed offsets: {final_offsets}", flush=True)
        print(f">>> [4E] Final watermarks: {final_watermarks}", flush=True)

        total_lag = 0
        for p in [0, 1, 2]:
            high_watermark = final_watermarks[p][1]
            committed_offset = final_offsets[p]
            assert committed_offset == high_watermark, (
                f"Partition {p} committed offset mismatch: expected {high_watermark}, got {committed_offset}"
            )
            total_lag += high_watermark - committed_offset

        assert total_lag == 0, f"Expected 0 total Kafka lag, got {total_lag}"
        print(">>> [4E] Final residual Kafka lag: 0 across all 3 partitions.", flush=True)

    finally:
        # Hermetic cleanup
        if advisory_conn and not advisory_conn.closed:
            try:
                with advisory_conn.cursor() as cur:
                    cur.execute(f"SELECT pg_advisory_unlock({lock_id});")
                advisory_conn.close()
            except Exception:
                pass

        if c1 and c1.proc.poll() is None:
            c1.kill_and_wait(timeout=3.0)
        if c2 and c2.proc.poll() is None:
            c2.kill_and_wait(timeout=3.0)

        ensure_postgres_healthy()
        drop_pause_trigger_on_rides()

        ensure_kafka_healthy()
        try:
            kafka_admin.delete_topics([topic]).get(topic).result(timeout=5.0)
            logger.info("Deleted test topic: %s", topic)
        except Exception as e:
            logger.warning("Could not delete test topic %s: %s", topic, e)
