"""
StreamForge — Day 13 M5 Observability & Distributed Tracing Unit Tests
Covers:
- M5.1: Structured JSON logging, contextvars enrichment, secret/DSN/JWT redaction
- M5.2: Correlation ID sanitization, Kafka header W3C traceparent + correlation propagation
- M5.3: Bounded Prometheus metrics, StageTiming/BackgroundLagObserver integration, /metrics RBAC
- M5.4/M5.5: Provisioned Grafana dashboards & Prometheus alert rules validation
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import io
import json
import logging
from pathlib import Path
import secrets
from typing import Any, Dict, List

from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
import pytest

from streamforge.api import create_app
from streamforge.api.auth import hash_password
from streamforge.config.settings import Settings
from streamforge.consumer.worker import StreamConsumerWorker
from streamforge.events.geography import BengaluruZone
from streamforge.events.schemas import RideEvent, RideEventType, RideRequestedPayload
from streamforge.processor.engine import StreamProcessor
from streamforge.producer.publisher import EventPublisher
from streamforge.storage.repository import InMemoryRepository
from streamforge.storage.retry import DatabaseRetryPolicy, RetryConfig
from streamforge.telemetry import (
    BackgroundLagObserver,
    JsonFormatter,
    REDACTED_VALUE,
    SecretRedactingFilter,
    StreamForgeMetrics,
    bind_telemetry_context,
    configure_tracing,
    get_metrics,
    redact_secrets,
    sanitize_correlation_id,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _make_sample_event(event_id: str = "EVT-M5-001", ride_id: str = "RIDE-M5-001") -> RideEvent:
    now = datetime.now(timezone.utc)
    return RideEvent(
        event_id=event_id,
        event_type=RideEventType.REQUESTED,
        schema_version=1,
        occurred_at=now,
        produced_at=now,
        producer="streamforge-m5-test",
        payload=RideRequestedPayload(
            ride_id=ride_id,
            rider_id="RIDER-M5-1",
            pickup_city=BengaluruZone.KORAMANGALA,
            dropoff_city=BengaluruZone.WHITEFIELD,
            fare_amount=Decimal("425.00"),
        ),
    )


# -----------------------------------------------------------------------------
# M5.1: Structured JSON Logging & Secret Redaction
# -----------------------------------------------------------------------------

def test_json_formatter_includes_standard_fields_and_contextvars():
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.addFilter(SecretRedactingFilter())
    handler.setFormatter(JsonFormatter(service_name="streamforge-consumer"))

    test_logger = logging.getLogger("streamforge.m5.test_json")
    test_logger.handlers = [handler]
    test_logger.propagate = False
    test_logger.setLevel(logging.INFO)

    with bind_telemetry_context(
        service="streamforge-consumer",
        correlation_id="sf-corr-12345",
        trace_id="0123456789abcdef0123456789abcdef",
        span_id="0123456789abcdef",
        event_id="EVT-LOG-1",
        ride_id="RIDE-LOG-1",
        topic="streamforge.rides.v1",
        partition=2,
        offset=41,
    ):
        test_logger.info("Persisted batch cleanly", extra={"duration_ms": 14.5})

    record = json.loads(stream.getvalue().strip())
    assert record["timestamp"].endswith("Z")
    assert record["level"] == "INFO"
    assert record["service"] == "streamforge-consumer"
    assert record["logger"] == "streamforge.m5.test_json"
    assert record["message"] == "Persisted batch cleanly"
    assert record["correlation_id"] == "sf-corr-12345"
    assert record["trace_id"] == "0123456789abcdef0123456789abcdef"
    assert record["span_id"] == "0123456789abcdef"
    assert record["event_id"] == "EVT-LOG-1"
    assert record["ride_id"] == "RIDE-LOG-1"
    assert record["topic"] == "streamforge.rides.v1"
    assert record["partition"] == 2
    assert record["offset"] == 41
    assert record["duration_ms"] == 14.5


def test_secret_redaction_strips_dsn_jwt_api_keys_and_passwords():
    raw_pg = "postgresql://streamforge_writer:SuperSecretDbPass!9@postgres:5432/streamforge"
    raw_redis = "redis://:RedisSecretPass!123@redis:6379/0"
    sig_part = f"sig{secrets.token_hex(6)}"
    raw_jwt = f"Bearer {'eyJ' + 'a'*10}.{'eyJ' + 'b'*10}.{sig_part}"
    dyn_secret = secrets.token_hex(12)
    raw_kv = f"password=MyTopSecretPass api_auth_secret={dyn_secret}"

    assert "SuperSecretDbPass!9" not in redact_secrets(raw_pg)
    assert REDACTED_VALUE in redact_secrets(raw_pg)
    assert "RedisSecretPass!123" not in redact_secrets(raw_redis)
    assert sig_part not in redact_secrets(raw_jwt)
    assert "MyTopSecretPass" not in redact_secrets(raw_kv)
    assert dyn_secret not in redact_secrets(raw_kv)

    nested = redact_secrets({"api_key": "raw-secret-key", "nested": {"cookie": "sf_session=abc", "safe": "ok"}})
    assert nested["api_key"] == REDACTED_VALUE
    assert nested["nested"]["cookie"] == REDACTED_VALUE
    assert nested["nested"]["safe"] == "ok"


# -----------------------------------------------------------------------------
# M5.2: Correlation IDs & W3C OpenTelemetry Propagation Across Kafka
# -----------------------------------------------------------------------------

class _HeaderCapturingProducer:
    def __init__(self):
        self.records: List[Dict[str, Any]] = []

    def produce(self, topic: str, key: bytes, value: bytes, headers=None, on_delivery=None):
        self.records.append({"topic": topic, "key": key, "value": value, "headers": headers})
        if on_delivery:
            on_delivery(None, None)

    def poll(self, _timeout: float):
        return 0

    def flush(self, timeout: float = 5.0):
        return 0


def test_correlation_and_w3c_trace_propagate_producer_to_consumer_preserving_stage_timing():
    exporter = InMemorySpanExporter()
    provider = configure_tracing("streamforge-m5-test", environment="test")
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    exporter.clear()

    mock_prod = _HeaderCapturingProducer()
    settings = Settings(environment="test")
    pub = EventPublisher(settings=settings, producer=mock_prod, dry_run=False)

    event = _make_sample_event("EVT-TRACE-001", "RIDE-TRACE-001")
    corr_id = "sf-e2e-trace-check-001"
    assert pub.publish(event, correlation_id=corr_id) is True
    assert len(mock_prod.records) == 1

    produced = mock_prod.records[0]
    hdr_dict = {k: v.decode("utf-8") for k, v in produced["headers"]}
    assert hdr_dict["correlation_id"] == corr_id
    assert hdr_dict["event_id"] == "EVT-TRACE-001"
    assert hdr_dict["ride_id"] == "RIDE-TRACE-001"
    assert "traceparent" in hdr_dict
    producer_trace_id = hdr_dict["traceparent"].split("-")[1]

    # Consume same bytes + Kafka headers cleanly via StreamConsumerWorker (dry_run queue)
    repo = InMemoryRepository()
    processor = StreamProcessor(repository=repo)
    worker = StreamConsumerWorker(processor=processor, settings=settings, dry_run=True)
    worker.inject_mock_message(
        payload_bytes=produced["value"],
        topic=produced["topic"],
        partition=0,
        offset=7,
        key=produced["key"],
        headers=produced["headers"],
    )

    batch_res = worker.poll_and_process_batch(max_batch_size=10, timeout_seconds=0.1)
    assert batch_res is not None
    assert batch_res.accepted_count == 1
    # StageTiming invariant preserved
    assert worker.last_stage_timing is not None
    assert worker.last_stage_timing.total_processing_ms >= 0.0

    # Verify child consumer span shares identical W3C trace_id with producer span
    finished_spans = exporter.get_finished_spans()
    names = [s.name for s in finished_spans]
    assert "kafka.produce" in names
    assert "kafka.consume_batch" in names
    produce_span = next(s for s in finished_spans if s.name == "kafka.produce")
    consume_span = next(s for s in finished_spans if s.name == "kafka.consume_batch")
    assert f"{produce_span.context.trace_id:032x}" == producer_trace_id
    assert f"{consume_span.context.trace_id:032x}" == producer_trace_id


def test_sanitize_correlation_id_prevents_log_injection():
    assert sanitize_correlation_id("sf-valid-corr_01") == "sf-valid-corr_01"
    assert sanitize_correlation_id("bad\r\ninjected") is None
    assert sanitize_correlation_id("has space!") is None
    assert sanitize_correlation_id("") is None


def test_fastapi_correlation_headers_prometheus_metrics_and_auth_protection():
    repo = InMemoryRepository()
    # 1. Test environment: /metrics exposed cleanly + X-Correlation-ID & traceparent echoed
    app_dev = create_app(settings=Settings(environment="test"), repository=repo)
    with TestClient(app_dev) as client:
        r_ok = client.get("/api/v1/metrics/overview", headers={"X-Correlation-ID": "sf-ui-req-99"})
        assert r_ok.status_code == 200
        assert r_ok.headers["x-correlation-id"] == "sf-ui-req-99"
        assert "traceparent" in r_ok.headers

        # Unsafe correlation header sanitized and replaced safely
        r_bad_corr = client.get("/health/live", headers={"X-Correlation-ID": "evil\nlog-forge"})
        assert r_bad_corr.status_code == 200
        assert r_bad_corr.headers["x-correlation-id"].startswith("sf-")

        r_metrics = client.get("/metrics")
        assert r_metrics.status_code == 200
        body = r_metrics.text
        assert "streamforge_http_requests_total" in body
        assert "streamforge_http_request_duration_seconds" in body
        assert 'path="/api/v1/metrics/overview"' in body
        # Ensure high-cardinality identifiers NEVER appear as Prometheus label names
        for forbidden_label in ("event_id=", "ride_id=", "correlation_id=", "trace_id="):
            assert forbidden_label not in body

    # 2. Production environment: /metrics enforces M4 RBAC (health:read) when metrics_require_auth defaults True
    pw_hash = hash_password("PromOpPass!2026")
    prod_settings = Settings(
        environment="production",
        postgres_user="streamforge_reader",
        postgres_password="StrongDbPass!9876",
        api_cors_origins="https://dashboard.streamforge.example",
        api_allowed_hosts="api.streamforge.example,testserver",
        auth_enabled=True,
        api_auth_secret="s3cure-pr0d-auth-signing-key-at-least-32-chars!",
        api_keys="prom:prom-scrape-key-secret:limited",
        auth_users=f"operator:{pw_hash}:analyst",
        rate_limit_enabled=False,
        redis_password="StrongRedisPass!9876",
    )
    app_prod = create_app(settings=prod_settings, repository=repo)
    with TestClient(app_prod, base_url="https://api.streamforge.example") as c_prod:
        assert c_prod.get("/metrics").status_code == 401
        assert c_prod.get("/metrics", headers={"X-API-Key": "prom-scrape-key-secret"}).status_code == 200


# -----------------------------------------------------------------------------
# M5.3 / M5.4 / M5.5: Bounded Metrics, Lag Observer, Retry Counters, Dashboards & Alerts
# -----------------------------------------------------------------------------

def test_prometheus_collectors_have_strictly_bounded_labels():
    m = StreamForgeMetrics()
    for collector in m.registry._collector_to_names:
        labelnames = getattr(collector, "_labelnames", ())
        for label in labelnames:
            assert label not in {"event_id", "ride_id", "correlation_id", "trace_id", "span_id"}


def test_lag_snapshot_and_retry_policy_record_metrics():
    metrics = get_metrics()
    metrics.record_lag_snapshot(
        "streamforge.rides.v1",
        "streamforge-consumer-group",
        {
            "total_lag": 17,
            "by_partition": {
                0: {"lag": 5, "highwater": 105, "effective_offset": 100},
                1: {"lag": 12, "highwater": 212, "effective_offset": 200},
            },
        },
    )
    rendered = metrics.render_latest().decode("utf-8")
    assert 'streamforge_kafka_total_lag{group="streamforge-consumer-group",topic="streamforge.rides.v1"} 17.0' in rendered
    assert 'streamforge_kafka_partition_lag{group="streamforge-consumer-group",partition="1",topic="streamforge.rides.v1"} 12.0' in rendered

    before_retries = metrics.postgres_retries_total.labels(outcome="retry")._value.get()
    policy = DatabaseRetryPolicy(
        config=RetryConfig(max_retries=2, initial_backoff=0.001, max_backoff=0.01, jitter=False),
        sleep_fn=lambda _s: None,
        classifier=lambda _e: True,
    )
    attempts = {"n": 0}

    def _flaky():
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise ConnectionError("transient blip")
        return "ok"

    assert policy.execute(_flaky) == "ok"
    after_retries = metrics.postgres_retries_total.labels(outcome="retry")._value.get()
    assert after_retries == before_retries + 1


def test_grafana_dashboards_and_prometheus_alert_rules_valid():
    dash_dir = REPO_ROOT / "monitoring" / "grafana" / "dashboards"
    expected_files = {
        "streamforge-overview.json",
        "streamforge-pipeline.json",
        "streamforge-kafka.json",
        "streamforge-postgres.json",
        "streamforge-api.json",
    }
    assert expected_files.issubset({p.name for p in dash_dir.glob("*.json")})
    for fname in expected_files:
        doc = json.loads((dash_dir / fname).read_text(encoding="utf-8"))
        assert len(doc["panels"]) >= 5
        for panel in doc["panels"]:
            assert panel["datasource"]["uid"] == "prometheus"
            assert len(panel["targets"]) >= 1

    alerts_text = (REPO_ROOT / "monitoring" / "prometheus" / "alerts.yml").read_text(encoding="utf-8")
    for alert_name in (
        "ApiUnavailable",
        "PostgresDown",
        "RedisUnavailable",
        "ConsumerHalted",
        "KafkaConsumerLagHigh",
        "DlqGrowthDetected",
        "ApiHighErrorRate",
        "HighProcessingLatency",
    ):
        assert alert_name in alerts_text
