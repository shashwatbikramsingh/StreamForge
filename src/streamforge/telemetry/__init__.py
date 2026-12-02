"""
StreamForge Telemetry Package.

Provides decoupled, production-grade observability components:
- Out-of-band Kafka partition lag observation (`BackgroundLagObserver`)
- Correlation & W3C trace context propagation (`contextvars` + Kafka/HTTP headers)
- Centralized JSON structured logging with secret redaction
- OpenTelemetry SDK distributed tracing
- Bounded-cardinality Prometheus metrics registry
"""

from streamforge.telemetry.context import (
    CORRELATION_HEADER,
    KAFKA_CORRELATION_HEADER,
    TRACEPARENT_HEADER,
    bind_telemetry_context,
    extract_kafka_headers,
    generate_correlation_id,
    get_current_context,
    inject_kafka_headers,
    sanitize_correlation_id,
)
from streamforge.telemetry.lag_observer import (
    BackgroundLagObserver,
    calculate_partition_lag,
)
from streamforge.telemetry.logging import (
    REDACTED_VALUE,
    JsonFormatter,
    SecretRedactingFilter,
    configure_structured_logging,
    redact_secrets,
)
from streamforge.telemetry.metrics import (
    StreamForgeMetrics,
    WorkerMetricsServer,
    get_metrics,
    start_worker_metrics_server,
)
from streamforge.telemetry.tracing import (
    configure_tracing,
    format_traceparent,
    get_tracer,
    trace_span,
)

__all__ = [
    "BackgroundLagObserver",
    "CORRELATION_HEADER",
    "JsonFormatter",
    "KAFKA_CORRELATION_HEADER",
    "REDACTED_VALUE",
    "SecretRedactingFilter",
    "StreamForgeMetrics",
    "TRACEPARENT_HEADER",
    "WorkerMetricsServer",
    "bind_telemetry_context",
    "calculate_partition_lag",
    "configure_structured_logging",
    "configure_tracing",
    "extract_kafka_headers",
    "format_traceparent",
    "generate_correlation_id",
    "get_current_context",
    "get_metrics",
    "get_tracer",
    "inject_kafka_headers",
    "redact_secrets",
    "sanitize_correlation_id",
    "start_worker_metrics_server",
    "trace_span",
]
