"""
StreamForge — Kafka Outage Harness Worker Subprocess.
Specification: Day 9 Milestone 4 — Advanced Fault Injection & Chaos Engineering (Step 4D).

Implements an instrumented subprocess worker supporting three failure modes:
1. 'producer': Validates producer delivery guarantees, local enqueue vs broker ACK decoupling,
   and idempotent reconnect/flush during Kafka broker interruption (Experiment A).
2. 'consumer_commit': Intercepts the critical boundary immediately after PostgreSQL commit
   and before Kafka offset commit, injecting broker failure and verifying fail-stop halting (Experiment B).
3. 'consumer_fetch': Validates idle consumer survival, broker reconnection, and seamless fetch resumption
   without crashing across broker outages (Experiment C).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar

import psycopg
from psycopg.rows import dict_row

from streamforge.config.settings import get_settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.producer.generator import RideEventGenerator
from streamforge.processor.engine import StreamProcessor
from streamforge.producer.publisher import EventPublisher
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.retry import DatabaseRetryPolicy, RetryConfig

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [kafka-outage-worker:%(process)d] [%(levelname)s] %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("streamforge.kafka_outage_worker")

T = TypeVar("T")


class InstrumentedDatabaseRetryPolicy(DatabaseRetryPolicy):
    """Subclasses DatabaseRetryPolicy to instrument retry callbacks with IPC signals."""

    def __init__(
        self,
        on_retry: Optional[Callable[[int, int, float, Exception], None]] = None,
        on_success: Optional[Callable[[int], None]] = None,
        on_exhausted: Optional[Callable[[int, int, Exception], None]] = None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.on_retry = on_retry
        self.on_success = on_success
        self.on_exhausted = on_exhausted

    def execute(self, operation: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        attempts = 0
        while True:
            try:
                result = operation(*args, **kwargs)
                if attempts > 0 and self.on_success:
                    self.on_success(attempts)
                return result
            except Exception as exc:
                is_transient = self.classifier(exc)
                if not is_transient:
                    logger.debug(
                        "Non-transient or ambiguous database error (%s: %s). Failing fast without retry.",
                        type(exc).__name__,
                        exc,
                    )
                    raise

                if attempts >= self.config.max_retries:
                    logger.error(
                        "Database transaction retries exhausted after %d retries (%d total attempts). Last error (%s): %s",
                        attempts,
                        attempts + 1,
                        type(exc).__name__,
                        exc,
                    )
                    if self.on_exhausted:
                        self.on_exhausted(attempts, attempts + 1, exc)
                    raise

                backoff = self.config.calculate_backoff(
                    retry_index=attempts,
                    random_uniform=self.random_uniform,
                )
                attempts += 1
                logger.warning(
                    "Transient database error on attempt %d/%d (retry %d/%d) (%s: %s). Retrying in %.4fs...",
                    attempts + 1,
                    self.config.max_retries + 1,
                    attempts,
                    self.config.max_retries,
                    type(exc).__name__,
                    exc,
                    backoff,
                )
                if self.on_retry:
                    self.on_retry(attempts, attempts + 1, backoff, exc)
                self.sleep_fn(backoff)


def emit_signal(signal_name: str, payload: Optional[Dict[str, Any]] = None) -> None:
    """Flush deterministic structured synchronization signal to stdout for parent IPC."""
    if payload is not None:
        sys.stdout.write(f"SIGNAL:{signal_name}:{json.dumps(payload)}\n")
    else:
        sys.stdout.write(f"SIGNAL:{signal_name}\n")
    sys.stdout.flush()
    logger.info("Emitted IPC signal: SIGNAL:%s (payload=%s)", signal_name, payload)


# -------------------------------------------------------------------------
# Mode 1: Producer Delivery Worker (Experiment A)
# -------------------------------------------------------------------------

def run_producer_mode(args: argparse.Namespace) -> int:
    """Run producer mode: enqueue vs ack decoupling during broker outage."""
    settings = get_settings()
    generator = RideEventGenerator(seed=args.seed)

    producer_config = {
        "enable.idempotence": True,
        "message.timeout.ms": 60000,
        "linger.ms": 5,
    }

    delivery_acks: List[Dict[str, Any]] = []
    delivery_failures: List[Dict[str, Any]] = []

    def on_delivery(err: Optional[Exception], msg: Any) -> None:
        if err is not None:
            failure_info = {
                "error": str(err),
                "error_type": type(err).__name__,
            }
            delivery_failures.append(failure_info)
            emit_signal("DELIVERY_FAILED", failure_info)
        else:
            ack_info = {
                "topic": msg.topic() if hasattr(msg, "topic") else args.topic,
                "partition": msg.partition() if hasattr(msg, "partition") else 0,
                "offset": msg.offset() if hasattr(msg, "offset") else -1,
            }
            delivery_acks.append(ack_info)
            emit_signal("DELIVERY_ACK", ack_info)

    publisher = EventPublisher(
        settings=settings,
        delivery_callback=on_delivery,
        dry_run=False,
        producer_config=producer_config,
    )

    emit_signal("READY", {"worker_id": args.worker_id, "pid": os.getpid(), "mode": "producer"})

    # Listen on stdin for parent commands
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        parts = line.split()
        cmd = parts[0].upper()

        if cmd == "WARMUP":
            # Publish 1 warmup event while Kafka is healthy to warm metadata
            warmup_event, _ = generator.generate_ride_requested()
            publisher.publish(warmup_event, topic=args.topic)
            remaining = publisher.flush(timeout_seconds=10.0)
            emit_signal(
                "WARMED_UP",
                {
                    "event_id": warmup_event.event_id,
                    "remaining": remaining,
                    "acknowledged_count": publisher.acknowledged_count,
                    "failed_count": publisher.failed_count,
                },
            )

        elif cmd == "ENQUEUE":
            # Enqueue N events without blocking flush (only poll(0))
            count = int(parts[1]) if len(parts) > 1 else 10
            event_ids: List[str] = []
            ride_ids: List[str] = []
            for _ in range(count):
                evt, _ = generator.generate_ride_requested()
                event_ids.append(evt.event_id)
                ride_ids.append(evt.ride_id)
                publisher.publish(evt, topic=args.topic)

            emit_signal(
                "ENQUEUED",
                {
                    "requested": count,
                    "enqueued_count": publisher.enqueued_count,
                    "published_count": publisher.published_count,
                    "acknowledged_count": publisher.acknowledged_count,
                    "failed_count": publisher.failed_count,
                    "event_ids": event_ids,
                    "ride_ids": ride_ids,
                },
            )

        elif cmd == "CHECK_STATUS":
            # Drain callbacks without network wait
            if publisher._producer:
                publisher._producer.poll(0)
            emit_signal(
                "STATUS",
                {
                    "enqueued_count": publisher.enqueued_count,
                    "published_count": publisher.published_count,
                    "acknowledged_count": publisher.acknowledged_count,
                    "failed_count": publisher.failed_count,
                    "delivery_acks_count": len(delivery_acks),
                    "delivery_failures_count": len(delivery_failures),
                },
            )

        elif cmd == "FLUSH":
            # Full blocking flush to drain remaining messages after broker restoration
            timeout = float(parts[1]) if len(parts) > 1 else 30.0
            remaining = publisher.flush(timeout_seconds=timeout)
            emit_signal(
                "FLUSHED",
                {
                    "remaining": remaining,
                    "enqueued_count": publisher.enqueued_count,
                    "published_count": publisher.published_count,
                    "acknowledged_count": publisher.acknowledged_count,
                    "failed_count": publisher.failed_count,
                    "delivery_acks_count": len(delivery_acks),
                    "delivery_failures_count": len(delivery_failures),
                },
            )

        elif cmd == "STOP":
            emit_signal("STOPPED", {"worker_id": args.worker_id, "pid": os.getpid()})
            break

    return 0


# -------------------------------------------------------------------------
# Mode 2: Consumer Offset Commit Worker (Experiment B)
# -------------------------------------------------------------------------

def run_consumer_commit_mode(args: argparse.Namespace) -> int:
    """Run consumer commit mode: intercepts boundary between DB commit and Kafka offset commit."""
    settings = get_settings()

    if getattr(args, "app_name", None):
        base_dsn = settings.postgres_dsn
        separator = "&" if "?" in base_dsn else "?"
        dsn = f"{base_dsn}{separator}connect_timeout={getattr(args, 'connect_timeout', 2)}&application_name={args.app_name}"
        retry_config = RetryConfig(
            max_retries=getattr(args, "max_retries", 4),
            initial_backoff=getattr(args, "initial_backoff", 0.5),
            backoff_multiplier=getattr(args, "backoff_multiplier", 1.5),
            max_backoff=getattr(args, "max_backoff", 2.0),
            jitter=True,
        )

        def on_retry(retry_number: int, total_attempts_so_far: int, backoff: float, exc: Exception) -> None:
            emit_signal(
                "DB_RETRYING",
                {
                    "worker_id": args.worker_id,
                    "attempt": retry_number,
                    "attempt_number": retry_number,
                    "total_attempts": total_attempts_so_far,
                    "backoff": backoff,
                    "backoff_seconds": backoff,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                    "sqlstate": getattr(exc, "sqlstate", None),
                },
            )

        def on_success(retries_performed: int) -> None:
            emit_signal(
                "DB_RETRY_SUCCEEDED",
                {
                    "worker_id": args.worker_id,
                    "attempts": retries_performed,
                    "retries_performed": retries_performed,
                    "total_attempts": retries_performed + 1,
                },
            )

        def on_exhausted(retries_performed: int, total_attempts: int, exc: Exception) -> None:
            emit_signal(
                "DB_RETRY_EXHAUSTED",
                {
                    "worker_id": args.worker_id,
                    "retry_count": retries_performed,
                    "total_attempts": total_attempts,
                    "final_error": str(exc),
                    "final_error_type": type(exc).__name__,
                    "sqlstate": getattr(exc, "sqlstate", None),
                },
            )

        retry_policy = InstrumentedDatabaseRetryPolicy(
            config=retry_config,
            on_retry=on_retry,
            on_success=on_success,
            on_exhausted=on_exhausted,
        )
        repo = PostgresRepository(dsn=dsn, retry_policy=retry_policy)
    else:
        repo = PostgresRepository()

    processor = StreamProcessor(repository=repo)

    proceed_commit_event = threading.Event()
    stop_requested = threading.Event()

    consumer_config = {
        "auto.offset.reset": "earliest",
        "group.id": args.group_id,
        "client.id": f"{args.worker_id}-{os.getpid()}",
        "session.timeout.ms": 6000,
        "max.poll.interval.ms": 300000,
        "socket.timeout.ms": 2000,
    }

    worker = StreamConsumerWorker(
        topic=args.topic,
        processor=processor,
        consumer_config=consumer_config,
        dry_run=False,
    )

    # Intercept process_batch to emit DB_COMMITTED
    orig_process_batch = processor.process_batch

    def instrumented_process_batch(raw_items: List[Any]) -> Any:
        res = orig_process_batch(raw_items)
        emit_signal(
            "DB_COMMITTED",
            {
                "worker_id": args.worker_id,
                "accepted": res.accepted_count,
                "duplicates": res.duplicate_count,
                "quarantined": res.quarantined_count,
            },
        )
        return res

    processor.process_batch = instrumented_process_batch

    # Intercept _commit_batch_offsets to pause right before Kafka commit
    orig_commit_batch_offsets = worker._commit_batch_offsets

    def instrumented_commit_batch_offsets(target_offsets: Dict[Tuple[str, int], int], message_count: int = 0) -> None:
        target_dict = {f"{t}:{p}": o for (t, p), o in target_offsets.items()}
        emit_signal(
            "OFFSET_COMMIT_READY",
            {
                "worker_id": args.worker_id,
                "target_offsets": target_dict,
                "message_count": message_count,
            },
        )
        logger.info("Paused before offset commit. Waiting for PROCEED_COMMIT signal...")
        proceed_commit_event.wait()
        logger.info("Proceeding with actual synchronous Kafka offset commit...")
        try:
            orig_commit_batch_offsets(target_offsets, message_count=message_count)
            emit_signal(
                "OFFSET_COMMIT_SUCCESS",
                {
                    "worker_id": args.worker_id,
                    "target_offsets": target_dict,
                    "message_count": message_count,
                },
            )
        except Exception as exc:
            emit_signal(
                "OFFSET_COMMIT_FAILURE",
                {
                    "worker_id": args.worker_id,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                    "target_offsets": target_dict,
                },
            )
            raise

    worker._commit_batch_offsets = instrumented_commit_batch_offsets

    # stdin listener thread
    def stdin_listener() -> None:
        try:
            while True:
                line = sys.stdin.readline()
                if not line:
                    break
                cmd = line.strip()
                if not cmd:
                    continue
                cmd_upper = cmd.split()[0].upper()
                if cmd_upper == "PROCEED_COMMIT":
                    logger.info("Received PROCEED_COMMIT from parent stdin.")
                    proceed_commit_event.set()
                elif cmd_upper == "STOP":
                    logger.info("Received STOP from parent stdin.")
                    stop_requested.set()
                    proceed_commit_event.set()
                    break
        except Exception as e:
            logger.error("stdin_listener exception: %s", e)

    t_stdin = threading.Thread(target=stdin_listener, daemon=True)
    t_stdin.start()

    emit_signal("READY", {"worker_id": args.worker_id, "pid": os.getpid(), "mode": "consumer_commit"})

    try:
        while not stop_requested.is_set():
            batch_res = worker.poll_and_process_batch(
                max_batch_size=args.batch_size,
                timeout_seconds=args.poll_timeout,
            )
            if batch_res is not None:
                committed = dict(worker.committed_offsets) if isinstance(worker.committed_offsets, dict) else {}
                emit_signal(
                    "BATCH_COMPLETED",
                    {
                        "worker_id": args.worker_id,
                        "accepted": batch_res.accepted_count,
                        "duplicates": batch_res.duplicate_count,
                        "quarantined": batch_res.quarantined_count,
                        "committed_offsets": committed,
                    },
                )
                if args.max_batches is not None:
                    break

        emit_signal("STOPPED", {"worker_id": args.worker_id, "pid": os.getpid()})
        return 0

    except Exception as exc:
        logger.error("Unhandled exception in consumer_commit worker: %s", exc, exc_info=True)
        if getattr(worker, "_halted", False):
            emit_signal(
                "WORKER_HALTED",
                {
                    "worker_id": args.worker_id,
                    "reason": getattr(worker, "_halt_reason", str(exc)),
                    "error": str(exc),
                    "type": type(exc).__name__,
                },
            )
        emit_signal(
            "ERROR",
            {
                "worker_id": args.worker_id,
                "error": str(exc),
                "type": type(exc).__name__,
            },
        )
        return 1

    finally:
        worker.close()
        repo.close()


# -------------------------------------------------------------------------
# Mode 3: Consumer Fetch Worker (Experiment C)
# -------------------------------------------------------------------------

def run_consumer_fetch_mode(args: argparse.Namespace) -> int:
    """Run consumer fetch mode: verifies survival and recovery across broker disconnect."""
    settings = get_settings()
    repo = PostgresRepository()
    processor = StreamProcessor(repository=repo)
    stop_requested = threading.Event()

    consumer_config = {
        "auto.offset.reset": "earliest",
        "group.id": args.group_id,
        "client.id": f"{args.worker_id}-{os.getpid()}",
        "session.timeout.ms": 10000,
        "max.poll.interval.ms": 300000,
        "socket.timeout.ms": 2000,
    }

    worker = StreamConsumerWorker(
        topic=args.topic,
        processor=processor,
        consumer_config=consumer_config,
        dry_run=False,
    )

    def stdin_listener() -> None:
        try:
            while True:
                line = sys.stdin.readline()
                if not line:
                    break
                cmd = line.strip()
                if not cmd:
                    continue
                cmd_upper = cmd.split()[0].upper()
                if cmd_upper == "STOP":
                    logger.info("Received STOP from parent stdin.")
                    stop_requested.set()
                    break
        except Exception as e:
            logger.error("stdin_listener exception: %s", e)

    t_stdin = threading.Thread(target=stdin_listener, daemon=True)
    t_stdin.start()

    emit_signal("READY", {"worker_id": args.worker_id, "pid": os.getpid(), "mode": "consumer_fetch"})

    batches_processed = 0
    total_accepted = 0
    total_duplicates = 0
    total_processed = 0

    try:
        while not stop_requested.is_set():
            batch_res = worker.poll_and_process_batch(
                max_batch_size=args.batch_size,
                timeout_seconds=args.poll_timeout,
            )
            if batch_res is not None and len(batch_res.results) > 0:
                batches_processed += 1
                total_accepted += batch_res.accepted_count
                total_duplicates += batch_res.duplicate_count
                total_processed = total_accepted + total_duplicates
                committed = dict(worker.committed_offsets) if isinstance(worker.committed_offsets, dict) else {}
                emit_signal(
                    "BATCH_COMPLETED",
                    {
                        "worker_id": args.worker_id,
                        "accepted": batch_res.accepted_count,
                        "total_accepted": total_accepted,
                        "duplicates": batch_res.duplicate_count,
                        "total_duplicates": total_duplicates,
                        "total_processed": total_processed,
                        "committed_offsets": committed,
                        "batches_processed": batches_processed,
                    },
                )
                if args.target_events is not None and total_processed >= args.target_events:
                    logger.info("Reached target_events (%d). Exiting loop.", args.target_events)
                    break

        emit_signal("STOPPED", {"worker_id": args.worker_id, "pid": os.getpid()})
        return 0

    except Exception as exc:
        logger.error("Unhandled exception in consumer_fetch worker: %s", exc, exc_info=True)
        if getattr(worker, "_halted", False):
            emit_signal(
                "WORKER_HALTED",
                {
                    "worker_id": args.worker_id,
                    "reason": getattr(worker, "_halt_reason", str(exc)),
                    "error": str(exc),
                    "type": type(exc).__name__,
                },
            )
        emit_signal(
            "ERROR",
            {
                "worker_id": args.worker_id,
                "error": str(exc),
                "type": type(exc).__name__,
            },
        )
        return 1

    finally:
        worker.close()
        repo.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Kafka Outage Test Subprocess Worker")
    parser.add_argument("--mode", choices=["producer", "consumer_commit", "consumer_fetch"], required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group-id", default=None)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--poll-timeout", type=float, default=0.5)
    parser.add_argument("--max-batches", type=int, default=None)
    parser.add_argument("--target-events", type=int, default=None)
    parser.add_argument("--app-name", default=None, help="PostgreSQL application_name")
    parser.add_argument("--max-retries", type=int, default=4, help="Database retry max_retries")
    parser.add_argument("--initial-backoff", type=float, default=0.5, help="Retry initial backoff")
    parser.add_argument("--backoff-multiplier", type=float, default=1.5, help="Retry backoff multiplier")
    parser.add_argument("--max-backoff", type=float, default=2.0, help="Retry max backoff")
    parser.add_argument("--pool-timeout", type=float, default=1.0, help="ConnectionPool acquisition timeout")
    parser.add_argument("--connect-timeout", type=int, default=2, help="libpq connect_timeout parameter")

    args = parser.parse_args()

    if args.mode == "producer":
        return run_producer_mode(args)
    elif args.mode == "consumer_commit":
        return run_consumer_commit_mode(args)
    elif args.mode == "consumer_fetch":
        return run_consumer_fetch_mode(args)
    else:
        logger.error("Unknown mode: %s", args.mode)
        return 1


if __name__ == "__main__":
    sys.exit(main())
