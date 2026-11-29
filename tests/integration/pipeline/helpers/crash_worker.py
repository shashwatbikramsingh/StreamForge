"""
StreamForge — Crash Harness Worker Subprocess.
Specification: Day 9 Milestone 2 — Consumer Crash & Restart Recovery.

Executes an isolated StreamForge consumer worker process with deterministically
injected crash-point interceptors and stdout IPC signaling.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

from streamforge.config.settings import get_settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.postgres_repository import PostgresRepository

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [crash-worker:%(process)d] [%(levelname)s] %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("streamforge.crash_worker")


def emit_signal(signal_name: str) -> None:
    """Flush deterministic synchronization signal to stdout for parent IPC."""
    sys.stdout.write(f"SIGNAL:{signal_name}\n")
    sys.stdout.flush()
    logger.info("Emitted IPC signal: SIGNAL:%s", signal_name)


def main() -> int:
    parser = argparse.ArgumentParser(description="StreamForge Crash Worker Subprocess")
    parser.add_argument(
        "--scenario",
        choices=["normal", "A", "B", "C"],
        default="normal",
        help="Crash scenario: 'normal' (no crash), 'A' (in-tx), 'B' (post-db), 'C' (post-kafka)",
    )
    parser.add_argument("--topic", required=True, help="Kafka topic to consume from")
    parser.add_argument("--group-id", required=True, help="Kafka consumer group ID")
    parser.add_argument("--batch-size", type=int, default=10, help="Consumer batch size")
    parser.add_argument("--run-id", default="default-run", help="Unique test run identifier")
    parser.add_argument("--poll-timeout", type=float, default=10.0, help="Poll timeout in seconds")
    parser.add_argument("--app-name", default=None, help="PostgreSQL application_name identifier")
    parser.add_argument(
        "--target-messages",
        type=int,
        default=0,
        help="If > 0, consumer loops until this total number of messages are processed and committed",
    )

    args = parser.parse_args()
    app_name = args.app_name or f"streamforge-worker-{args.scenario}-{args.run_id}"
    os.environ["PGAPPNAME"] = app_name

    logger.info(
        "Starting crash worker: scenario=%s topic=%s group=%s batch_size=%d target=%d app_name=%s (PID: %d)",
        args.scenario,
        args.topic,
        args.group_id,
        args.batch_size,
        args.target_messages,
        app_name,
        os.getpid(),
    )

    settings = get_settings()
    dsn_with_app = f"{settings.postgres_dsn}?application_name={app_name}"
    repo = PostgresRepository(dsn=dsn_with_app)
    processor = StreamProcessor(repository=repo)

    consumer_config = {
        "group.id": args.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 1000,
    }

    worker = StreamConsumerWorker(
        processor=processor,
        topic=args.topic,
        consumer_config=consumer_config,
        dry_run=False,
    )

    # -------------------------------------------------------------------------
    # Structured IPC Observation Interceptor
    # -------------------------------------------------------------------------

    base_process_batch = processor.process_batch

    def reporting_process_batch(raw_items: List[Any]):
        for item in raw_items:
            eid = None
            if hasattr(item, "raw_payload") and isinstance(item.raw_payload, dict):
                eid = item.raw_payload.get("event_id")
            elif (
                hasattr(item, "deserialization_result")
                and item.deserialization_result
                and getattr(item.deserialization_result, "payload", None)
            ):
                eid = item.deserialization_result.payload.get("event_id")
            if eid:
                emit_signal(f"OBSERVED_EVENT_ID:{eid}")
        return base_process_batch(raw_items)

    processor.process_batch = reporting_process_batch

    # -------------------------------------------------------------------------
    # Scenario Interceptors
    # -------------------------------------------------------------------------

    if args.scenario == "B":
        # Scenario B: Crash AFTER PostgreSQL transaction commits, BEFORE Kafka commit
        orig_process_batch = processor.process_batch

        def intercept_process_batch(raw_items: List[Any]):
            logger.info("Executing processor.process_batch (PostgreSQL commit boundary)...")
            res = orig_process_batch(raw_items)
            # At this point, PostgreSQL transaction is durably committed!
            emit_signal("DB_COMMITTED")
            logger.info("DB transaction committed. Subprocess blocking awaiting external kill...")
            # Block indefinitely so worker never reaches _commit_batch_offsets()
            while True:
                time.sleep(1.0)
            return res

        processor.process_batch = intercept_process_batch  # type: ignore[assignment]

    elif args.scenario == "C":
        # Scenario C: Crash AFTER Kafka offset commit succeeds
        orig_commit_batch = worker._commit_batch_offsets

        def intercept_commit_batch(
            target_offsets: Dict[Tuple[str, int], int],
            message_count: int,
        ):
            logger.info("Executing worker._commit_batch_offsets (Kafka broker commit boundary)...")
            result = orig_commit_batch(target_offsets, message_count)
            # At this point, Kafka broker has confirmed offset commit!
            emit_signal("KAFKA_COMMITTED")
            logger.info("Kafka offsets committed. Subprocess blocking awaiting external kill...")
            # Block indefinitely
            while True:
                time.sleep(1.0)
            return result

        worker._commit_batch_offsets = intercept_commit_batch  # type: ignore[assignment]

    elif args.scenario == "A":
        # Scenario A: Crash DURING active database transaction
        orig_process_batch_a = processor.process_batch

        def intercept_process_batch_a(raw_items: List[Any]):
            emit_signal("TRANSACTION_STARTING")
            logger.info("Handoff to processor.process_batch. PostgreSQL trigger will sleep on rides insert...")
            return orig_process_batch_a(raw_items)

        processor.process_batch = intercept_process_batch_a  # type: ignore[assignment]

    # Signal ready for message consumption
    emit_signal("READY")

    try:
        if args.target_messages > 0:
            logger.info("Starting multi-batch loop for target of %d messages...", args.target_messages)
            total_processed = 0
            deadline = time.time() + (args.poll_timeout * 5.0)

            while total_processed < args.target_messages and time.time() < deadline:
                batch_res = worker.poll_and_process_batch(
                    max_batch_size=args.batch_size,
                    timeout_seconds=args.poll_timeout,
                )
                if batch_res is None:
                    continue
                count_in_batch = len(batch_res.results)
                total_processed += count_in_batch
                logger.info(
                    "Processed batch of %d items (accumulated: %d/%d)",
                    count_in_batch,
                    total_processed,
                    args.target_messages,
                )

            if total_processed >= args.target_messages:
                emit_signal("TARGET_REACHED")
                emit_signal("BATCH_COMPLETED")
                return 0
            else:
                logger.warning(
                    "Timed out before reaching target: processed %d/%d messages",
                    total_processed,
                    args.target_messages,
                )
                emit_signal("TARGET_TIMEOUT")
                return 1

        else:
            # Single-batch mode
            logger.info("Polling batch of up to %d messages from Kafka...", args.batch_size)
            batch_result = worker.poll_and_process_batch(
                max_batch_size=args.batch_size,
                timeout_seconds=args.poll_timeout,
            )

            if batch_result is None:
                emit_signal("NO_MESSAGES")
                logger.warning("No messages polled within timeout (%0.1fs)", args.poll_timeout)
                return 0

            logger.info(
                "Batch processing completed successfully: accepted=%d duplicates=%d quarantined=%d",
                batch_result.accepted_count,
                batch_result.duplicate_count,
                batch_result.quarantined_count,
            )
            emit_signal("BATCH_COMPLETED")
            return 0

    except Exception as exc:
        logger.error("Unhandled exception in crash worker: %s", exc, exc_info=True)
        emit_signal(f"ERROR:{type(exc).__name__}")
        return 1

    finally:
        worker.close()
        repo.close()


if __name__ == "__main__":
    sys.exit(main())
