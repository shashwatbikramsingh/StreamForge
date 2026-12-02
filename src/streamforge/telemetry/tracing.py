"""
StreamForge — OpenTelemetry SDK & W3C Distributed Tracing (Day 13 M5.2)

Configures OpenTelemetry TracerProvider, optional OTLP/HTTP trace export
(when `OTEL_EXPORTER_OTLP_ENDPOINT` is set), and contextvar synchronization
so every span exposes `trace_id` and `span_id` into structured JSON logs.
"""

from __future__ import annotations

from contextlib import contextmanager
import logging
from typing import Any, Dict, Iterator, Optional

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter
from opentelemetry.trace import SpanKind, Status, StatusCode

from streamforge.telemetry.context import bind_telemetry_context

logger = logging.getLogger("streamforge.telemetry.tracing")

_CONFIGURED_SERVICE: Optional[str] = None


def configure_tracing(
    service_name: str,
    environment: str = "development",
    otlp_endpoint: Optional[str] = None,
    extra_exporter: Optional[SpanExporter] = None,
    force: bool = False,
) -> TracerProvider:
    """
    Initialize global OpenTelemetry TracerProvider idempotently.
    Exports spans over OTLP/HTTP when `otlp_endpoint` is provided.
    """
    global _CONFIGURED_SERVICE
    current_provider = trace.get_tracer_provider()
    if isinstance(current_provider, TracerProvider):
        if extra_exporter is not None:
            current_provider.add_span_processor(BatchSpanProcessor(extra_exporter))
        _CONFIGURED_SERVICE = service_name
        return current_provider

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.version": "0.1.0",
            "deployment.environment": environment,
        }
    )
    provider = TracerProvider(resource=resource)

    endpoint = (otlp_endpoint or "").strip()
    if endpoint:
        exporter = OTLPSpanExporter(endpoint=endpoint, timeout=3.0)
        provider.add_span_processor(BatchSpanProcessor(exporter))
        logger.info("Configured OpenTelemetry OTLP exporter for service '%s'", service_name)

    if extra_exporter is not None:
        provider.add_span_processor(BatchSpanProcessor(extra_exporter))

    trace.set_tracer_provider(provider)
    _CONFIGURED_SERVICE = service_name
    return provider


def get_tracer(name: str = "streamforge") -> trace.Tracer:
    """Return an OpenTelemetry tracer handle."""
    return trace.get_tracer(name)


def format_traceparent(trace_id_int: int, span_id_int: int, sampled: bool = True) -> str:
    """Format canonical W3C `traceparent` header value."""
    flags = "01" if sampled else "00"
    return f"00-{trace_id_int:032x}-{span_id_int:016x}-{flags}"


@contextmanager
def trace_span(
    span_name: str,
    attributes: Optional[Dict[str, Any]] = None,
    parent_context: Optional[Any] = None,
    kind: SpanKind = SpanKind.INTERNAL,
    tracer_name: str = "streamforge",
) -> Iterator[trace.Span]:
    """
    Open an OpenTelemetry span, bind `trace_id`/`span_id` into telemetry contextvars,
    attach bounded span attributes, and record exceptions cleanly.
    """
    tracer = get_tracer(tracer_name)
    with tracer.start_as_current_span(span_name, context=parent_context, kind=kind) as span:
        if attributes:
            for k, v in attributes.items():
                if v is not None:
                    span.set_attribute(str(k), v if isinstance(v, (bool, int, float, str)) else str(v))

        sc = span.get_span_context()
        ctx_kwargs: Dict[str, Any] = {}
        if sc is not None and sc.trace_id:
            ctx_kwargs["trace_id"] = f"{sc.trace_id:032x}"
            ctx_kwargs["span_id"] = f"{sc.span_id:016x}"

        with bind_telemetry_context(**ctx_kwargs):
            try:
                yield span
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)[:256]))
                raise
