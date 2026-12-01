"""Unit tests for the canonical StreamForge consumer daemon runner."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone

from streamforge.config.settings import Settings
from streamforge.consumer.runner import ConsumerRunSummary, run_consumer_loop
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.processor.engine import StreamProcessor
from streamforge.storage.repository import InMemoryRepository


class FailingProcessor:
    """Stub processor simulating an unhandled database failure."""

    def process_batch(self, _messages):
        raise RuntimeError("Simulated database outage")


def _sample_event_bytes(event_id: str = "EVT-RUNNER-001", ride_id: str = "RIDE-RUNNER-001") -> bytes:
    now = datetime.now(timezone.utc).isoformat()
    return json.dumps(
        {
            "event_id": event_id,
            "event_type": "ride.requested",
            "schema_version": 1,
            "occurred_at": now,
            "produced_at": now,
            "producer": "test-producer",
            "payload": {
                "ride_id": ride_id,
                "rider_id": "usr_1001",
                "pickup_city": "Koramangala",
                "dropoff_city": "Indiranagar",
                "fare_amount": "240.00",
                "currency": "INR",
            },
        }
    ).encode("utf-8")


def test_consumer_runner_processes_batch_and_stops_cleanly():
    """Verify dry-run consumer runner processes injected messages and stops cleanly."""
    repo = InMemoryRepository()
    settings = Settings(environment="test")
    processor = StreamProcessor(repository=repo)
    worker = StreamConsumerWorker(processor=processor, settings=settings, dry_run=True)

    worker.inject_mock_message(_sample_event_bytes("EVT-1001", "RIDE-1001"), offset=0)
    worker.inject_mock_message(_sample_event_bytes("EVT-1001", "RIDE-1001"), offset=1)
    worker.inject_mock_message(b"{invalid-json", offset=2)

    summary = run_consumer_loop(
        settings=settings,
        repository=repo,
        worker=worker,
        batch_size=10,
        poll_timeout_seconds=0.0,
        dry_run=True,
        max_batches=1,
        wait_for_db_seconds=0.0,
    )

    assert isinstance(summary, ConsumerRunSummary)
    assert summary.halted_on_error is False
    assert summary.batches_executed == 1
    assert summary.events_accepted == 1
    assert summary.events_duplicate == 1
    assert summary.events_quarantined == 1
    assert worker.messages_committed == 3


def test_consumer_runner_halts_on_processing_error_without_committing():
    """Verify consumer runner captures unhandled failure and exits fail-stop."""
    repo = InMemoryRepository()
    settings = Settings(environment="test")
    worker = StreamConsumerWorker(processor=FailingProcessor(), settings=settings, dry_run=True)
    worker.inject_mock_message(_sample_event_bytes("EVT-2001", "RIDE-2001"), offset=10)

    summary = run_consumer_loop(
        settings=settings,
        repository=repo,
        worker=worker,
        batch_size=10,
        poll_timeout_seconds=0.0,
        dry_run=True,
        max_batches=5,
        wait_for_db_seconds=0.0,
    )

    assert summary.halted_on_error is True
    assert "Simulated database outage" in (summary.halt_reason or "")
    assert worker.messages_committed == 0


def test_consumer_runner_honors_stop_event():
    """Verify consumer runner exits immediately when stop_event is already set."""
    repo = InMemoryRepository()
    settings = Settings(environment="test")
    processor = StreamProcessor(repository=repo)
    worker = StreamConsumerWorker(processor=processor, settings=settings, dry_run=True)

    stop_event = threading.Event()
    stop_event.set()

    summary = run_consumer_loop(
        settings=settings,
        repository=repo,
        worker=worker,
        dry_run=True,
        wait_for_db_seconds=0.0,
        stop_event=stop_event,
    )

    assert summary.halted_on_error is False
    assert summary.batches_executed == 0
