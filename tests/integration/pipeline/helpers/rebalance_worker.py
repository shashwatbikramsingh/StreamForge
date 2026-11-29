"""
StreamForge — Rebalance Harness Worker Subprocess.
Specification: Day 9 Milestone 3 — Kafka Rebalance Handling & Dynamic Consumer Groups.

Launches an isolated StreamConsumerWorker with test-only wrapper callbacks
instrumented on stdout for deterministic parent IPC synchronization.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
import time
from typing import Any, Dict, List, Optional

from streamforge.config.settings import get_settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.postgres_repository import PostgresRepository

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [rebalance-worker:%(process)d] [%(levelname)s] %(message)s",
    stream=sys.stderr,
)
logger = logging.getLogger("streamforge.rebalance_worker")


def emit_signal(signal_name: str, payload: Optional[Dict[str, Any]] = None) -> None:
    """Flush deterministic structured synchronization signal to stdout for parent IPC."""
    if payload is not None:
        sys.stdout.write(f"SIGNAL:{signal_name}:{json.dumps(payload)}\n")
    else:
        sys.stdout.write(f"SIGNAL:{signal_name}\n")
    sys.stdout.flush()
    logger.info("Emitted IPC signal: SIGNAL:%s (payload=%s)", signal_name, payload)


class RebalanceInstrumentedWorker(StreamConsumerWorker):
    """
    Subclasses production StreamConsumerWorker to instrument rebalance callbacks
    with IPC notification while executing 100% genuine production logic.
    """

    def __init__(self, consumer_id: str, pause_consumption: bool = False, *args, **kwargs):
        self.consumer_id = consumer_id
        self.pause_consumption = pause_consumption
        self._resume_requested = False
        super().__init__(*args, **kwargs)

    def _on_partitions_assigned(self, consumer: Any, partitions: List[Any]) -> None:
        # Call production method first
        super()._on_partitions_assigned(consumer, partitions)

        plist = [
            {
                "topic": getattr(p, "topic", self.topic),
                "partition": getattr(p, "partition", p),
            }
            for p in partitions
        ]
        assigned = [
            {"topic": t, "partition": p}
            for (t, p) in sorted(list(self.assigned_partitions))
        ]
        emit_signal(
            "ASSIGNED",
            {
                "consumer_id": self.consumer_id,
                "partitions": plist,
                "assigned": assigned,
            },
        )

        if self.pause_consumption and self._consumer is not None and partitions:
            try:
                self._consumer.pause(partitions)
                emit_signal(
                    "CONSUMPTION_PAUSED",
                    {
                        "consumer_id": self.consumer_id,
                        "partitions": plist,
                    },
                )
            except Exception as e:
                logger.warning("Error pausing consumption on consumer %s: %s", self.consumer_id, e)

    def _on_partitions_revoked(self, consumer: Any, partitions: List[Any]) -> None:
        # Call production method first
        super()._on_partitions_revoked(consumer, partitions)

        plist = [
            {
                "topic": getattr(p, "topic", self.topic),
                "partition": getattr(p, "partition", p),
            }
            for p in partitions
        ]
        assigned = [
            {"topic": t, "partition": p}
            for (t, p) in sorted(list(self.assigned_partitions))
        ]
        emit_signal(
            "REVOKED",
            {
                "consumer_id": self.consumer_id,
                "partitions": plist,
                "assigned": assigned,
            },
        )

    def _on_partitions_lost(self, consumer: Any, partitions: List[Any]) -> None:
        # Call production method first
        super()._on_partitions_lost(consumer, partitions)

        plist = [
            {
                "topic": getattr(p, "topic", self.topic),
                "partition": getattr(p, "partition", p),
            }
            for p in partitions
        ]
        assigned = [
            {"topic": t, "partition": p}
            for (t, p) in sorted(list(self.assigned_partitions))
        ]
        emit_signal(
            "LOST",
            {
                "consumer_id": self.consumer_id,
                "partitions": plist,
                "assigned": assigned,
            },
        )

    def poll_and_process_batch(
        self,
        max_batch_size: int = 50,
        timeout_seconds: float = 0.1,
        **kwargs,
    ) -> Optional[Any]:
        if self._resume_requested:
            self._resume_requested = False
            self.pause_consumption = False
            if self._consumer is not None and self.assigned_partitions:
                import confluent_kafka
                tps = [
                    confluent_kafka.TopicPartition(t, p)
                    for (t, p) in self.assigned_partitions
                ]
                try:
                    self._consumer.resume(tps)
                    logger.info("Main thread resumed consumption on partitions: %s", tps)
                except Exception as e:
                    logger.error("Error resuming partitions on consumer %s: %s", self.consumer_id, e)
                emit_signal(
                    "CONSUMPTION_RESUMED",
                    {
                        "consumer_id": self.consumer_id,
                        "resumed_partitions": [p.partition for p in tps],
                    },
                )

        if self.pause_consumption:
            if self._consumer is not None:
                try:
                    self._consumer.poll(timeout=timeout_seconds)
                except Exception:
                    pass
            return None

        result = super().poll_and_process_batch(
            max_batch_size=max_batch_size,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )
        if result is not None:
            emit_signal(
                "BATCH_POLLED",
                {
                    "consumer_id": self.consumer_id,
                    "count": len(result.results),
                },
            )
        return result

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
                    "consumer_id": self.consumer_id,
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
                    "consumer_id": self.consumer_id,
                    "error": str(e),
                    "type": type(e).__name__,
                    "target_offsets": {
                        f"{t}:{p}": off for (t, p), off in target_offsets.items()
                    },
                },
            )
            raise


def main() -> int:
    parser = argparse.ArgumentParser(description="StreamForge Rebalance Worker Subprocess")
    parser.add_argument("--topic", required=True, help="Kafka topic to consume from")
    parser.add_argument("--group-id", required=True, help="Kafka consumer group ID")
    parser.add_argument("--consumer-id", required=True, help="Logical consumer ID (e.g. C1, C2)")
    parser.add_argument("--batch-size", type=int, default=10, help="Consumer batch size")
    parser.add_argument("--poll-timeout", type=float, default=0.5, help="Poll timeout in seconds")
    parser.add_argument("--session-timeout-ms", type=int, default=6000, help="Kafka session timeout ms")
    parser.add_argument("--heartbeat-interval-ms", type=int, default=1000, help="Kafka heartbeat interval ms")
    parser.add_argument("--max-poll-interval-ms", type=int, default=None, help="Kafka max.poll.interval.ms")
    parser.add_argument("--pause-consumption", action="store_true", help="Pause message delivery upon assignment until RESUME command")
    parser.add_argument("--app-name", default=None, help="PostgreSQL application_name identifier")

    args = parser.parse_args()
    app_name = args.app_name or f"streamforge-rebalance-{args.consumer_id}"
    os.environ["PGAPPNAME"] = app_name

    logger.info(
        "Starting rebalance worker: id=%s topic=%s group=%s batch_size=%d poll_timeout=%0.2fs (PID: %d)",
        args.consumer_id,
        args.topic,
        args.group_id,
        args.batch_size,
        args.poll_timeout,
        os.getpid(),
    )

    settings = get_settings()
    dsn_with_app = f"{settings.postgres_dsn}?application_name={app_name}"
    repo = PostgresRepository(dsn=dsn_with_app)
    processor = StreamProcessor(repository=repo)

    session_timeout_ms = max(6000, args.session_timeout_ms)
    max_poll_interval_ms = args.max_poll_interval_ms
    if max_poll_interval_ms is not None and max_poll_interval_ms < session_timeout_ms:
        max_poll_interval_ms = session_timeout_ms

    consumer_config = {
        "group.id": args.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": session_timeout_ms,
        "heartbeat.interval.ms": args.heartbeat_interval_ms,
        "partition.assignment.strategy": "cooperative-sticky",
        "group.protocol": "classic",
    }
    if max_poll_interval_ms is not None:
        consumer_config["max.poll.interval.ms"] = max_poll_interval_ms

    worker = RebalanceInstrumentedWorker(
        consumer_id=args.consumer_id,
        pause_consumption=args.pause_consumption,
        processor=processor,
        topic=args.topic,
        consumer_config=consumer_config,
        dry_run=False,
    )

    # Instrument processor.process_batch to emit SIGNAL:DB_TRANSACTION_ACTIVE and SIGNAL:DB_COMMITTED
    orig_process_batch = processor.process_batch

    def instrumented_process_batch(raw_items: List[Any]):
        emit_signal(
            "DB_TRANSACTION_ACTIVE",
            {
                "consumer_id": args.consumer_id,
                "count": len(raw_items),
            },
        )
        result = orig_process_batch(raw_items)
        emit_signal(
            "DB_COMMITTED",
            {
                "consumer_id": args.consumer_id,
                "count": len(raw_items),
                "accepted": getattr(result, "accepted_count", 0),
                "duplicates": getattr(result, "duplicate_count", 0),
            },
        )
        return result

    processor.process_batch = instrumented_process_batch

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
                elif cmd == "RESUME":
                    logger.info("Received RESUME command from stdin.")
                    worker._resume_requested = True
                elif cmd == "SNAPSHOT":
                    assigned = [
                        {"topic": t, "partition": p}
                        for (t, p) in sorted(list(worker.assigned_partitions))
                    ]
                    emit_signal(
                        "ASSIGNMENT_SNAPSHOT",
                        {
                            "consumer_id": args.consumer_id,
                            "assigned": assigned,
                        },
                    )
        except Exception as e:
            logger.error("stdin_listener exception: %s", e, exc_info=True)

    t_stdin = threading.Thread(target=stdin_listener, daemon=True)
    t_stdin.start()

    emit_signal("READY", {"consumer_id": args.consumer_id, "pid": os.getpid()})

    try:
        while not stop_requested.is_set():
            batch_res = worker.poll_and_process_batch(
                max_batch_size=args.batch_size,
                timeout_seconds=args.poll_timeout,
            )
            if batch_res is not None:
                committed = {
                    f"{t}:{p}": off
                    for (t, p), off in worker.committed_offsets.items()
                } if isinstance(worker.committed_offsets, dict) else {}
                emit_signal(
                    "BATCH_COMPLETED",
                    {
                        "consumer_id": args.consumer_id,
                        "accepted": batch_res.accepted_count,
                        "duplicates": batch_res.duplicate_count,
                        "quarantined": batch_res.quarantined_count,
                        "results_count": len(batch_res.results),
                        "committed_offsets": worker.committed_offsets,
                    },
                )

        emit_signal("STOPPED", {"consumer_id": args.consumer_id})
        return 0

    except Exception as exc:
        logger.error("Unhandled exception in rebalance worker: %s", exc, exc_info=True)
        if getattr(worker, "_halted", False):
            emit_signal(
                "WORKER_HALTED",
                {
                    "consumer_id": args.consumer_id,
                    "reason": worker._halt_reason,
                    "error": str(exc),
                    "type": type(exc).__name__,
                },
            )
        emit_signal("ERROR", {"consumer_id": args.consumer_id, "error": str(exc), "type": type(exc).__name__})
        return 1

    finally:
        worker.close()
        repo.close()


if __name__ == "__main__":
    sys.exit(main())
