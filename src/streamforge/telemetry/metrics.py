"""
StreamForge — Bounded-Cardinality Prometheus Metrics Registry (Day 13 M5.3)

Strictly enforces low-cardinality labels (method, path template, status_code,
event_type, topic, partition, outcome, failure_category, operation, stage).
NEVER places `event_id`, `ride_id`, `correlation_id`, or `trace_id` into metric labels.
"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import logging
import threading
from typing import Any, Dict, Optional

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

logger = logging.getLogger("streamforge.telemetry.metrics")

_DEFAULT_LATENCY_BUCKETS = (0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class StreamForgeMetrics:
    """Centralized bounded-label Prometheus collectors across all StreamForge services."""

    def __init__(self, registry: Optional[CollectorRegistry] = None):
        self.registry = registry or CollectorRegistry(auto_describe=True)

        # HTTP API Metrics
        self.http_requests_total = Counter(
            "streamforge_http_requests_total",
            "Total HTTP requests processed by FastAPI",
            labelnames=("method", "path", "status_code"),
            registry=self.registry,
        )
        self.http_request_duration_seconds = Histogram(
            "streamforge_http_request_duration_seconds",
            "HTTP request latency distribution in seconds",
            labelnames=("method", "path"),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.http_errors_total = Counter(
            "streamforge_http_errors_total",
            "HTTP 4xx/5xx error responses by status class",
            labelnames=("method", "path", "status_class"),
            registry=self.registry,
        )

        # Producer Metrics
        self.producer_events_enqueued_total = Counter(
            "streamforge_producer_events_enqueued_total",
            "Total ride events enqueued to Kafka producer",
            labelnames=("topic", "event_type"),
            registry=self.registry,
        )
        self.producer_events_acknowledged_total = Counter(
            "streamforge_producer_events_acknowledged_total",
            "Total Kafka events acknowledged by broker",
            labelnames=("topic",),
            registry=self.registry,
        )
        self.producer_events_failed_total = Counter(
            "streamforge_producer_events_failed_total",
            "Total producer enqueue or delivery failures",
            labelnames=("topic", "reason"),
            registry=self.registry,
        )
        self.producer_publish_duration_seconds = Histogram(
            "streamforge_producer_publish_duration_seconds",
            "Producer enqueue/publish call duration in seconds",
            labelnames=("topic",),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )

        # Consumer & Processor Metrics (preserves StageTiming & consumer invariants)
        self.consumer_events_total = Counter(
            "streamforge_consumer_events_total",
            "Total events processed by outcome",
            labelnames=("topic", "outcome"),
            registry=self.registry,
        )
        self.consumer_dlq_events_total = Counter(
            "streamforge_consumer_dlq_events_total",
            "Total events routed to Dead Letter Queue by failure category",
            labelnames=("topic", "failure_category"),
            registry=self.registry,
        )
        self.consumer_batches_total = Counter(
            "streamforge_consumer_batches_total",
            "Total Kafka consumer batches processed",
            labelnames=("outcome",),
            registry=self.registry,
        )
        self.consumer_stage_duration_seconds = Histogram(
            "streamforge_consumer_stage_duration_seconds",
            "Consumer StageTiming phase durations in seconds",
            labelnames=("stage",),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.consumer_e2e_latency_seconds = Histogram(
            "streamforge_consumer_e2e_latency_seconds",
            "End-to-end event ingestion latency (ingested_at - produced_at) in seconds",
            labelnames=("topic",),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.consumer_halted = Gauge(
            "streamforge_consumer_halted",
            "1 if consumer worker halted fail-stop on uncommitted error, 0 otherwise",
            labelnames=("topic",),
            registry=self.registry,
        )

        # Kafka Lag Observer Metrics (fed from BackgroundLagObserver)
        self.kafka_partition_lag = Gauge(
            "streamforge_kafka_partition_lag",
            "Kafka consumer group lag per partition",
            labelnames=("topic", "group", "partition"),
            registry=self.registry,
        )
        self.kafka_partition_highwater = Gauge(
            "streamforge_kafka_partition_highwater",
            "Kafka partition latest/highwater offset",
            labelnames=("topic", "partition"),
            registry=self.registry,
        )
        self.kafka_partition_committed_offset = Gauge(
            "streamforge_kafka_partition_committed_offset",
            "Kafka consumer group effective committed offset per partition",
            labelnames=("topic", "group", "partition"),
            registry=self.registry,
        )
        self.kafka_total_lag = Gauge(
            "streamforge_kafka_total_lag",
            "Total Kafka consumer group lag across all partitions",
            labelnames=("topic", "group"),
            registry=self.registry,
        )
        self.kafka_lag_observer_failures_total = Counter(
            "streamforge_kafka_lag_observer_failures_total",
            "Total BackgroundLagObserver sampling failures",
            labelnames=("topic", "group"),
            registry=self.registry,
        )

        # PostgreSQL Pool & Retry Metrics
        self.postgres_pool_size = Gauge(
            "streamforge_postgres_pool_size",
            "PostgreSQL connection pool counts by state",
            labelnames=("service", "state"),
            registry=self.registry,
        )
        self.postgres_up = Gauge(
            "streamforge_postgres_up",
            "1 if PostgreSQL readiness ping succeeded, 0 otherwise",
            labelnames=("service",),
            registry=self.registry,
        )
        self.postgres_query_duration_seconds = Histogram(
            "streamforge_postgres_query_duration_seconds",
            "PostgreSQL repository operation duration in seconds",
            labelnames=("operation",),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.postgres_retries_total = Counter(
            "streamforge_postgres_retries_total",
            "PostgreSQL transient retry outcomes",
            labelnames=("outcome",),
            registry=self.registry,
        )

        # Redis Metrics
        self.redis_operations_total = Counter(
            "streamforge_redis_operations_total",
            "Total Redis operations by operation type and outcome",
            labelnames=("operation", "status"),
            registry=self.registry,
        )
        self.redis_operation_duration_seconds = Histogram(
            "streamforge_redis_operation_duration_seconds",
            "Redis operation latency in seconds",
            labelnames=("operation",),
            buckets=_DEFAULT_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self.redis_up = Gauge(
            "streamforge_redis_up",
            "1 if Redis ping succeeded, 0 otherwise",
            registry=self.registry,
        )

    def record_stage_timing(self, timing: Any) -> None:
        """Observe StageTiming millisecond breakdown into seconds histograms."""
        if timing is None:
            return
        self.consumer_stage_duration_seconds.labels(stage="poll").observe(max(0.0, float(timing.poll_ms)) / 1000.0)
        self.consumer_stage_duration_seconds.labels(stage="validation").observe(
            max(0.0, float(timing.validation_ms)) / 1000.0
        )
        self.consumer_stage_duration_seconds.labels(stage="db_persist").observe(
            max(0.0, float(timing.db_persist_ms)) / 1000.0
        )
        self.consumer_stage_duration_seconds.labels(stage="offset_commit").observe(
            max(0.0, float(timing.offset_commit_ms)) / 1000.0
        )
        self.consumer_stage_duration_seconds.labels(stage="total").observe(
            max(0.0, float(timing.total_processing_ms)) / 1000.0
        )

    def record_lag_snapshot(self, topic: str, group: str, snapshot: Dict[str, Any]) -> None:
        """Update per-partition and total Kafka lag gauges from BackgroundLagObserver output."""
        if not snapshot:
            return
        total_lag = int(snapshot.get("total_lag", 0))
        self.kafka_total_lag.labels(topic=topic, group=group).set(total_lag)
        by_partition = snapshot.get("by_partition", {})
        for part_id, pdata in by_partition.items():
            part_label = str(part_id)
            self.kafka_partition_lag.labels(topic=topic, group=group, partition=part_label).set(
                int(pdata.get("lag", 0))
            )
            self.kafka_partition_highwater.labels(topic=topic, partition=part_label).set(
                int(pdata.get("highwater", 0))
            )
            self.kafka_partition_committed_offset.labels(topic=topic, group=group, partition=part_label).set(
                int(pdata.get("effective_offset", 0))
            )

    def update_pool_stats(self, service: str, stats: Optional[Dict[str, Any]]) -> None:
        """Update PostgreSQL connection pool gauges from psycopg_pool.ConnectionPool.get_stats()."""
        if not stats:
            return
        pool_min = int(stats.get("pool_min", 0))
        pool_max = int(stats.get("pool_max", 0))
        pool_size = int(stats.get("pool_size", 0))
        pool_available = int(stats.get("pool_available", 0))
        requests_waiting = int(stats.get("requests_waiting", 0))
        in_use = max(0, pool_size - pool_available)

        self.postgres_pool_size.labels(service=service, state="min").set(pool_min)
        self.postgres_pool_size.labels(service=service, state="max").set(pool_max)
        self.postgres_pool_size.labels(service=service, state="current").set(pool_size)
        self.postgres_pool_size.labels(service=service, state="available").set(pool_available)
        self.postgres_pool_size.labels(service=service, state="in_use").set(in_use)
        self.postgres_pool_size.labels(service=service, state="waiting").set(requests_waiting)

    def render_latest(self) -> bytes:
        """Serialize all registered Prometheus metrics in text exposition format."""
        return generate_latest(self.registry)


_GLOBAL_METRICS: Optional[StreamForgeMetrics] = None
_METRICS_LOCK = threading.Lock()


def get_metrics() -> StreamForgeMetrics:
    """Return process-wide singleton StreamForgeMetrics instance."""
    global _GLOBAL_METRICS
    if _GLOBAL_METRICS is None:
        with _METRICS_LOCK:
            if _GLOBAL_METRICS is None:
                _GLOBAL_METRICS = StreamForgeMetrics()
    return _GLOBAL_METRICS


class WorkerMetricsServer:
    """Lightweight daemon HTTP server exposing /metrics and /health for background workers."""

    def __init__(self, metrics: StreamForgeMetrics, host: str = "0.0.0.0", port: int = 9101):
        self.metrics = metrics
        self.host = host
        self.port = port
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> int:
        metrics_ref = self.metrics

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                if self.path.startswith("/metrics"):
                    body = metrics_ref.render_latest()
                    self.send_response(200)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif self.path.startswith("/health"):
                    body = b'{"status":"ok"}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                # Silence verbose BaseHTTPRequestHandler stderr logging
                return

        self._server = ThreadingHTTPServer((self.host, self.port), _Handler)
        actual_port = int(self._server.server_address[1])
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name=f"streamforge-metrics-http-{actual_port}",
            daemon=True,
        )
        self._thread.start()
        logger.info("Worker Prometheus metrics server listening on %s:%d", self.host, actual_port)
        return actual_port

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)
            self._thread = None


def start_worker_metrics_server(
    port: int = 9101,
    host: str = "0.0.0.0",
    metrics: Optional[StreamForgeMetrics] = None,
) -> WorkerMetricsServer:
    """Start background HTTP server exposing Prometheus /metrics."""
    srv = WorkerMetricsServer(metrics=metrics or get_metrics(), host=host, port=port)
    srv.start()
    return srv
