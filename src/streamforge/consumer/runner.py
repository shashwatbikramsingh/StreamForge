"""Runnable StreamForge Kafka consumer daemon with graceful shutdown."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import logging
import signal
import sys
import threading
import time
from typing import Any, Optional

from streamforge.config.settings import Settings, get_settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import EventRepository

logger = logging.getLogger("streamforge.consumer.runner")


@dataclass(frozen=True)
class ConsumerRunSummary:
    """Summary of one consumer loop execution."""

    batches_executed: int
    events_accepted: int
    events_duplicate: int
    events_quarantined: int
    halted_on_error: bool
    halt_reason: Optional[str] = None


def wait_for_database(
    repository: Any,
    stop_event: threading.Event,
    timeout_seconds: float = 30.0,
    retry_interval: float = 1.0,
) -> bool:
    """Wait until repository.ping() succeeds or timeout/stop_event expires."""
    if not hasattr(repository, "ping"):
        return True

    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while not stop_event.is_set():
        try:
            if repository.ping(timeout_seconds=2.0):
                return True
        except Exception as exc:
            logger.debug("Database ping raised error during startup wait: %s", exc)

        if time.monotonic() >= deadline:
            return False
        stop_event.wait(timeout=retry_interval)
    return False


def run_consumer_loop(
    settings: Optional[Settings] = None,
    repository: Optional[EventRepository] = None,
    worker: Optional[StreamConsumerWorker] = None,
    batch_size: int = 50,
    poll_timeout_seconds: float = 0.5,
    dry_run: bool = False,
    max_batches: Optional[int] = None,
    wait_for_db_seconds: float = 30.0,
    stop_event: Optional[threading.Event] = None,
) -> ConsumerRunSummary:
    """
    Execute the StreamConsumerWorker batch polling loop with graceful shutdown.

    Maintains strict fail-stop semantics: on any unhandled processing or offset
    commit error, closes cleanly without advancing offsets and marks halted_on_error=True.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if poll_timeout_seconds < 0:
        raise ValueError("poll_timeout_seconds must be non-negative")
    if max_batches is not None and max_batches < 0:
        raise ValueError("max_batches must be non-negative")

    app_settings = settings or get_settings()
    shutdown_event = stop_event or threading.Event()
    owns_repo = repository is None
    owns_worker = worker is None

    repo = repository or PostgresRepository(
        dsn=app_settings.postgres_dsn,
        min_size=app_settings.postgres_min_connections,
        max_size=app_settings.postgres_max_connections,
    )

    batches_executed = 0
    events_accepted = 0
    events_duplicate = 0
    events_quarantined = 0
    halted_on_error = False
    halt_reason: Optional[str] = None
    active_worker = worker

    try:
        if not dry_run and wait_for_db_seconds > 0:
            if not wait_for_database(
                repo,
                stop_event=shutdown_event,
                timeout_seconds=wait_for_db_seconds,
            ):
                if shutdown_event.is_set():
                    return ConsumerRunSummary(0, 0, 0, 0, False, None)
                raise RuntimeError(
                    f"PostgreSQL failed readiness check within {wait_for_db_seconds}s"
                )

        if active_worker is None:
            processor = StreamProcessor(repository=repo)
            active_worker = StreamConsumerWorker(
                processor=processor,
                topic=app_settings.kafka_topic_rides,
                settings=app_settings,
                dry_run=dry_run,
            )

        logger.info(
            "Consumer runner active (topic=%s, group=%s, batch_size=%d, dry_run=%s)",
            app_settings.kafka_topic_rides,
            app_settings.kafka_consumer_group,
            batch_size,
            dry_run,
        )

        while not shutdown_event.is_set():
            if max_batches is not None and batches_executed >= max_batches:
                break

            result = active_worker.poll_and_process_batch(
                max_batch_size=batch_size,
                timeout_seconds=poll_timeout_seconds,
            )
            batches_executed += 1

            if result is not None:
                events_accepted += result.accepted_count
                events_duplicate += result.duplicate_count
                events_quarantined += result.quarantined_count
                logger.info(
                    "Processed batch: accepted=%d duplicate=%d quarantined=%d total_committed=%d",
                    result.accepted_count,
                    result.duplicate_count,
                    result.quarantined_count,
                    active_worker.messages_committed,
                )
    except Exception as exc:
        halted_on_error = True
        halt_reason = str(exc)
        logger.error("Consumer runner halted due to error: %s", exc, exc_info=True)
    finally:
        if owns_worker and active_worker is not None:
            try:
                active_worker.close()
            except Exception as exc:
                logger.warning("Error closing consumer worker: %s", exc)
        if owns_repo and hasattr(repo, "close"):
            try:
                repo.close()
            except Exception as exc:
                logger.warning("Error closing repository: %s", exc)

    return ConsumerRunSummary(
        batches_executed=batches_executed,
        events_accepted=events_accepted,
        events_duplicate=events_duplicate,
        events_quarantined=events_quarantined,
        halted_on_error=halted_on_error,
        halt_reason=halt_reason,
    )


def main() -> None:
    """CLI entry point for running the canonical StreamForge Kafka consumer."""
    settings = get_settings()
    parser = argparse.ArgumentParser(
        description="StreamForge Kafka Consumer Daemon"
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=50,
        help="Maximum Kafka messages per batch (default: 50)",
    )
    parser.add_argument(
        "--poll-timeout",
        type=float,
        default=0.5,
        help="Kafka batch poll timeout in seconds (default: 0.5)",
    )
    parser.add_argument(
        "--wait-for-db",
        type=float,
        default=30.0,
        help="Seconds to wait for PostgreSQL readiness on startup (default: 30.0)",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Optional finite batch limit before exiting cleanly",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run in dry-run simulation mode without Kafka broker",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default=settings.log_level,
        help="Logging level",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; initiating graceful consumer shutdown...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    summary = run_consumer_loop(
        settings=settings,
        batch_size=args.batch_size,
        poll_timeout_seconds=args.poll_timeout,
        dry_run=args.dry_run,
        max_batches=args.max_batches,
        wait_for_db_seconds=args.wait_for_db,
        stop_event=stop_event,
    )

    logger.info(
        "Consumer stopped (batches=%d, accepted=%d, duplicate=%d, quarantined=%d, halted=%s)",
        summary.batches_executed,
        summary.events_accepted,
        summary.events_duplicate,
        summary.events_quarantined,
        summary.halted_on_error,
    )
    sys.exit(1 if summary.halted_on_error else 0)


if __name__ == "__main__":
    main()
