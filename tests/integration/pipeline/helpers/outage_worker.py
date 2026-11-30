"""
StreamForge — Outage Harness Worker Subprocess.
Specification: Day 9 Milestone 4 — Advanced Fault Injection & Chaos Engineering (Step 4B).

Executes an isolated StreamForge consumer worker process with instrumented database retry
signaling, bounded pool timeouts, and stdout IPC synchronization.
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

from psycopg.rows import dict_row
import psycopg_pool

from streamforge.config.settings import get_settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.retry import DatabaseRetryPolicy, RetryConfig, is_transient_database_error

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [outage-worker:%(process)d] [%(levelname)s] %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("streamforge.outage_worker")

T = TypeVar("T")


def emit_signal(signal_name: str, payload: Optional[Dict[str, Any]] = None) -> None:
    """Flush deterministic structured synchronization signal to stdout for parent IPC."""
    if payload is not None:
        sys.stdout.write(f"SIGNAL:{signal_name}:{json.dumps(payload)}\n")
    else:
        sys.stdout.write(f"SIGNAL:{signal_name}\n")
    sys.stdout.flush()
    logger.info("Emitted IPC signal: SIGNAL:%s (payload=%s)", signal_name, payload)


class InstrumentedDatabaseRetryPolicy(DatabaseRetryPolicy):
    """
    Subclasses production DatabaseRetryPolicy to instrument retry attempts and
    success/exhaustion callbacks with IPC notification while executing genuine production logic.
    """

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


class OutageConsumerWorker(StreamConsumerWorker):
    """
    Subclasses StreamConsumerWorker to instrument offset commit events
    for parent IPC synchronization.
    """

    def __init__(self, worker_id: str, *args, **kwargs):
        self.worker_id = worker_id
        super().__init__(*args, **kwargs)

    def _commit_batch_offsets(
        self,
        target_offsets: Dict[Tuple[str, int], int],
        message_count: int,
    ) -> None:
        try:
            super()._commit_batch_offsets(target_offsets, message_count)
            emit_signal(
                "OFFSET_COMMIT_SUCCESS",
                {
                    "worker_id": self.worker_id,
                    "target_offsets": {
                        f"{t}:{p}": off for (t, p), off in target_offsets.items()
                    },
                    "message_count": message_count,
                },
            )
        except Exception as e:
            emit_signal(
                "OFFSET_COMMIT_FAILURE",
                {
                    "worker_id": self.worker_id,
                    "error": str(e),
                    "type": type(e).__name__,
                    "target_offsets": {
                        f"{t}:{p}": off for (t, p), off in target_offsets.items()
                    },
                },
            )
            raise


def main() -> int:
    parser = argparse.ArgumentParser(description="StreamForge Outage Worker Subprocess")
    parser.add_argument("--topic", required=True, help="Kafka topic to consume from")
    parser.add_argument("--group-id", required=True, help="Kafka consumer group ID")
    parser.add_argument("--worker-id", default="W1", help="Worker identifier (e.g. W1)")
    parser.add_argument("--batch-size", type=int, default=10, help="Consumer batch size")
    parser.add_argument("--poll-timeout", type=float, default=1.0, help="Poll timeout in seconds")
    parser.add_argument("--app-name", default="streamforge-outage-worker", help="PostgreSQL application_name")
    parser.add_argument("--max-retries", type=int, default=4, help="Database retry max_retries")
    parser.add_argument("--initial-backoff", type=float, default=0.5, help="Retry initial backoff")
    parser.add_argument("--backoff-multiplier", type=float, default=1.5, help="Retry backoff multiplier")
    parser.add_argument("--max-backoff", type=float, default=2.0, help="Retry max backoff")
    parser.add_argument("--pool-timeout", type=float, default=1.0, help="ConnectionPool acquisition timeout")
    parser.add_argument("--connect-timeout", type=int, default=2, help="libpq connect_timeout parameter")
    parser.add_argument("--max-batches", type=int, default=None, help="Stop after N batches if specified")

    args = parser.parse_args()

    settings = get_settings()
    base_dsn = settings.postgres_dsn
    separator = "&" if "?" in base_dsn else "?"
    dsn = f"{base_dsn}{separator}connect_timeout={args.connect_timeout}&application_name={args.app_name}"

    retry_config = RetryConfig(
        max_retries=args.max_retries,
        initial_backoff=args.initial_backoff,
        backoff_multiplier=args.backoff_multiplier,
        max_backoff=args.max_backoff,
        jitter=True,
    )

    def on_retry(retry_number: int, total_attempts_so_far: int, backoff: float, exc: Exception) -> None:
        emit_signal(
            "DB_RETRYING",
            {
                "worker_id": args.worker_id,
                "attempt": retry_number,  # preserved for backward compatibility with 4B
                "attempt_number": retry_number,
                "total_attempts": total_attempts_so_far,
                "backoff": backoff,
                "backoff_seconds": backoff,
                "error": str(exc),
                "error_type": type(exc).__name__,
                "exception_class": type(exc).__name__,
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
                "retries_performed": retries_performed,
                "total_attempts": total_attempts,
                "attempt_number": retries_performed,
                "final_error": str(exc),
                "error": str(exc),
                "exception_class": type(exc).__name__,
                "error_type": type(exc).__name__,
                "sqlstate": getattr(exc, "sqlstate", None),
            },
        )

    retry_policy = InstrumentedDatabaseRetryPolicy(
        config=retry_config,
        on_retry=on_retry,
        on_success=on_success,
        on_exhausted=on_exhausted,
    )

    pool = psycopg_pool.ConnectionPool(
        conninfo=dsn,
        min_size=1,
        max_size=5,
        timeout=args.pool_timeout,
        kwargs={"row_factory": dict_row},
        open=True,
    )

    repo = PostgresRepository(
        pool=pool,
        dsn=dsn,
        retry_policy=retry_policy,
    )

    # Validate DB connection and emit readiness
    try:
        with repo._connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        emit_signal(
            "DB_CONNECTION_READY",
            {
                "worker_id": args.worker_id,
                "app_name": args.app_name,
                "pid": os.getpid(),
            },
        )
    except Exception as e:
        logger.error("Initial DB connection failed: %s", e)
        emit_signal("ERROR", {"worker_id": args.worker_id, "error": str(e), "stage": "db_init"})
        return 1

    processor = StreamProcessor(repository=repo)

    # Instrument processor.process_batch to emit DB_TRANSACTION_ACTIVE and DB_COMMITTED
    orig_process_batch = processor.process_batch

    def instrumented_process_batch(raw_items: List[Any]):
        emit_signal(
            "BATCH_POLLED",
            {
                "worker_id": args.worker_id,
                "count": len(raw_items),
            },
        )
        emit_signal(
            "DB_TRANSACTION_ACTIVE",
            {
                "worker_id": args.worker_id,
                "count": len(raw_items),
            },
        )
        result = orig_process_batch(raw_items)
        emit_signal(
            "DB_COMMITTED",
            {
                "worker_id": args.worker_id,
                "count": len(raw_items),
                "accepted": getattr(result, "accepted_count", 0),
                "duplicates": getattr(result, "duplicate_count", 0),
            },
        )
        return result

    processor.process_batch = instrumented_process_batch

    consumer_config = {
        "group.id": args.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 2000,
        "max.poll.interval.ms": 60000,
    }

    worker = OutageConsumerWorker(
        worker_id=args.worker_id,
        processor=processor,
        topic=args.topic,
        consumer_config=consumer_config,
        dry_run=False,
    )

    stop_requested = threading.Event()

    def stdin_listener():
        try:
            while True:
                line = sys.stdin.readline()
                if not line:
                    break
                cmd = line.strip()
                if not cmd:
                    continue
                if cmd == "STOP":
                    logger.info("Received STOP command from stdin.")
                    stop_requested.set()
                    break
        except Exception as e:
            logger.error("stdin_listener exception: %s", e, exc_info=True)

    t_stdin = threading.Thread(target=stdin_listener, daemon=True)
    t_stdin.start()

    emit_signal("READY", {"worker_id": args.worker_id, "pid": os.getpid()})

    batches_processed = 0

    try:
        while not stop_requested.is_set():
            batch_res = worker.poll_and_process_batch(
                max_batch_size=args.batch_size,
                timeout_seconds=args.poll_timeout,
            )
            if batch_res is not None:
                batches_processed += 1
                committed = dict(worker.committed_offsets) if isinstance(worker.committed_offsets, dict) else {}
                emit_signal(
                    "BATCH_COMPLETED",
                    {
                        "worker_id": args.worker_id,
                        "accepted": batch_res.accepted_count,
                        "duplicates": batch_res.duplicate_count,
                        "quarantined": batch_res.quarantined_count,
                        "results_count": len(batch_res.results),
                        "committed_offsets": committed,
                        "batches_processed": batches_processed,
                    },
                )
                if args.max_batches is not None and batches_processed >= args.max_batches:
                    logger.info("Reached max_batches (%d). Exiting loop.", args.max_batches)
                    break

        emit_signal("STOPPED", {"worker_id": args.worker_id, "pid": os.getpid()})
        return 0

    except Exception as exc:
        logger.error("Unhandled exception in outage worker: %s", exc, exc_info=True)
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
        pool.close()


if __name__ == "__main__":
    sys.exit(main())
