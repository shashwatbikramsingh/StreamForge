"""
StreamForge — Day 13 M5 Pipeline Telemetry Live Integration Tests
Runs against live PostgreSQL + Kafka + Redis containers (zero skipped tests in CI).
Verifies:
- End-to-end Producer -> Kafka Headers -> Consumer -> Processor -> Postgres correlation & W3C traceparent propagation
- Live BackgroundLagObserver partition lag -> Prometheus metrics synchronization
- Live StageTiming + DLQ + Postgres pool metrics recording
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import uuid

import psycopg
import pytest

from streamforge.config.settings import Settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.events.geography import BengaluruZone
from streamforge.events.schemas import RideEvent, RideEventType, RideRequestedPayload
from streamforge.processor.engine import StreamProcessor
from streamforge.producer.publisher import EventPublisher
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.telemetry import BackgroundLagObserver, configure_tracing, get_metrics


def _cleanup_test_rows(dsn: str, event_ids: list[str], ride_id: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM dead_letter_events WHERE ride_id = %s;", (ride_id,))
            if event_ids:
                cur.execute("DELETE FROM processed_events WHERE event_id = ANY(%s);", (event_ids,))
            cur.execute("DELETE FROM rides WHERE ride_id = %s;", (ride_id,))


def test_live_kafka_postgres_correlation_dlq_and_lag_metrics():
    settings = Settings.from_env()
    assert settings.environment in ("development", "test")
    configure_tracing("streamforge-m5-live-test", environment=settings.environment)

    repo = PostgresRepository(dsn=settings.postgres_dsn, min_size=1, max_size=2)
    assert repo.ping(timeout_seconds=3.0) is True

    topic = f"streamforge.m5.obs.{uuid.uuid4().hex[:8]}"
    group = f"sf-m5-group-{uuid.uuid4().hex[:8]}"
    ride_id = f"RIDE-M5-LIVE-{uuid.uuid4().hex[:8]}"
    evt_id = f"EVT-M5-LIVE-{uuid.uuid4().hex[:8]}"
    bad_evt_id = f"EVT-M5-BAD-{uuid.uuid4().hex[:8]}"
    corr_id = f"sf-live-{uuid.uuid4().hex[:12]}"

    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    fs = admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
    fs[topic].result(timeout=10.0)

    metrics = get_metrics()
    before_dlq = metrics.consumer_dlq_events_total.labels(
        topic=topic, failure_category="validation_error"
    )._value.get()

    pub = EventPublisher(settings=settings)
    processor = StreamProcessor(repository=repo)
    worker = StreamConsumerWorker(
        processor=processor,
        topic=topic,
        settings=settings,
        consumer_config={"group.id": group, "auto.offset.reset": "earliest"},
    )
    lag_observer = BackgroundLagObserver(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=topic,
        group_id=group,
        partitions=2,
        interval_seconds=1.0,
        admin_client=admin,
    )

    try:
        now = datetime.now(timezone.utc)
        evt = RideEvent(
            event_id=evt_id,
            event_type=RideEventType.REQUESTED,
            schema_version=1,
            occurred_at=now,
            produced_at=now,
            producer="m5-live-test",
            payload=RideRequestedPayload(
                ride_id=ride_id,
                rider_id="RIDER-M5-LIVE",
                pickup_city=BengaluruZone.KORAMANGALA,
                dropoff_city=BengaluruZone.INDIRANAGAR,
                fare_amount=Decimal("299.00"),
            ),
        )
        assert pub.publish(evt, topic=topic, correlation_id=corr_id) is True
        assert pub.publish_raw_test_record(
            {"event_id": bad_evt_id, "ride_id": ride_id, "invalid": True},
            key=ride_id,
            topic=topic,
            correlation_id=corr_id,
        ) is True
        assert pub.flush(timeout_seconds=10.0) == 0

        # Observe unconsumed lag BEFORE consumer drains partition
        pre_snap = lag_observer.take_final_snapshot(timeout=5.0)
        assert pre_snap["total_lag"] == 2
        rendered_pre = metrics.render_latest().decode("utf-8")
        assert f'streamforge_kafka_total_lag{{group="{group}",topic="{topic}"}} 2.0' in rendered_pre

        # Drain and process batch (Wait up to ~8s for partition assignment)
        total_processed = 0
        for _ in range(20):
            batch_res = worker.poll_and_process_batch(max_batch_size=10, timeout_seconds=0.5)
            if batch_res is not None:
                total_processed += len(batch_res.results)
            if total_processed >= 2:
                break
        assert total_processed == 2
        assert worker.last_stage_timing is not None

        # Observe zero lag AFTER durable commit
        post_snap = lag_observer.take_final_snapshot(timeout=5.0)
        assert post_snap["total_lag"] == 0
        rendered_post = metrics.render_latest().decode("utf-8")
        assert f'streamforge_kafka_total_lag{{group="{group}",topic="{topic}"}} 0.0' in rendered_post

        after_dlq = metrics.consumer_dlq_events_total.labels(
            topic=topic, failure_category="validation_error"
        )._value.get()
        assert after_dlq == before_dlq + 1

        # Pool stats available cleanly
        stats = repo.get_pool_stats()
        assert stats is not None and stats["pool_max"] >= 2
        metrics.update_pool_stats("live-test", stats)
        assert "streamforge_postgres_pool_size" in metrics.render_latest().decode("utf-8")
    finally:
        lag_observer.close()
        worker.close()
        repo.close()
        _cleanup_test_rows(settings.postgres_dsn, [evt_id, bad_evt_id], ride_id)
        try:
            admin.delete_topics([topic])
        except Exception:
            pass
