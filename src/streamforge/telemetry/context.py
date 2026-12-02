"""
StreamForge — Correlation & Distributed Trace Context (Day 13 M5.2)

Defines process-async-safe `contextvars` storage and header codecs separating:
- `correlation_id`: End-to-end business workflow / request correlation key
  across Frontend -> FastAPI and Producer -> Kafka -> Consumer -> Storage.
- `trace_id` / `span_id`: W3C Trace Context (OpenTelemetry) 128-bit trace ID
  and 64-bit span ID linking causal distributed parent-child spans.
- `event_id` / `ride_id`: Immutable domain entity identifiers (NEVER used as
  Prometheus metric labels to prevent cardinality explosion).
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar, Token
import re
from typing import Any, Dict, Iterator, List, Optional, Tuple
import uuid

from opentelemetry import propagate

CORRELATION_HEADER = "x-correlation-id"
KAFKA_CORRELATION_HEADER = "correlation_id"
TRACEPARENT_HEADER = "traceparent"
TRACESTATE_HEADER = "tracestate"

_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,128}$")

service_name_var: ContextVar[Optional[str]] = ContextVar("sf_service_name", default=None)
correlation_id_var: ContextVar[Optional[str]] = ContextVar("sf_correlation_id", default=None)
trace_id_var: ContextVar[Optional[str]] = ContextVar("sf_trace_id", default=None)
span_id_var: ContextVar[Optional[str]] = ContextVar("sf_span_id", default=None)
event_id_var: ContextVar[Optional[str]] = ContextVar("sf_event_id", default=None)
ride_id_var: ContextVar[Optional[str]] = ContextVar("sf_ride_id", default=None)
topic_var: ContextVar[Optional[str]] = ContextVar("sf_topic", default=None)
partition_var: ContextVar[Optional[int]] = ContextVar("sf_partition", default=None)
offset_var: ContextVar[Optional[int]] = ContextVar("sf_offset", default=None)

_FIELD_TO_VAR: Dict[str, ContextVar[Any]] = {
    "service": service_name_var,
    "correlation_id": correlation_id_var,
    "trace_id": trace_id_var,
    "span_id": span_id_var,
    "event_id": event_id_var,
    "ride_id": ride_id_var,
    "topic": topic_var,
    "partition": partition_var,
    "offset": offset_var,
}


def generate_correlation_id() -> str:
    """Return a globally unique StreamForge correlation identifier."""
    return f"sf-{uuid.uuid4().hex}"


def sanitize_correlation_id(raw: Optional[str]) -> Optional[str]:
    """Validate untrusted correlation IDs to prevent header/log injection."""
    if not raw or not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if _SAFE_ID_RE.match(cleaned):
        return cleaned
    return None


def get_current_context() -> Dict[str, Any]:
    """Return all non-None telemetry context fields for the active execution flow."""
    out: Dict[str, Any] = {}
    for field, var in _FIELD_TO_VAR.items():
        val = var.get()
        if val is not None:
            out[field] = val
    return out


@contextmanager
def bind_telemetry_context(**kwargs: Any) -> Iterator[Dict[str, Any]]:
    """Temporarily bind telemetry context fields and restore previous values on exit."""
    tokens: List[Tuple[ContextVar[Any], Token[Any]]] = []
    for key, val in kwargs.items():
        var = _FIELD_TO_VAR.get(key)
        if var is not None and val is not None:
            tokens.append((var, var.set(val)))
    try:
        yield get_current_context()
    finally:
        for var, tok in reversed(tokens):
            var.reset(tok)


def inject_kafka_headers(
    correlation_id: Optional[str] = None,
    event_id: Optional[str] = None,
    ride_id: Optional[str] = None,
    extra_headers: Optional[Dict[str, str]] = None,
) -> List[Tuple[str, bytes]]:
    """
    Build Kafka message headers carrying correlation context and W3C traceparent.
    Uses active OpenTelemetry span context plus contextvars fallbacks.
    """
    headers: Dict[str, str] = {}
    if extra_headers:
        for k, v in extra_headers.items():
            if v is not None:
                headers[str(k)] = str(v)

    corr = sanitize_correlation_id(correlation_id) or correlation_id_var.get()
    if corr:
        headers[KAFKA_CORRELATION_HEADER] = corr
        headers[CORRELATION_HEADER] = corr

    ev_id = event_id or event_id_var.get()
    if ev_id:
        headers["event_id"] = str(ev_id)

    rd_id = ride_id or ride_id_var.get()
    if rd_id:
        headers["ride_id"] = str(rd_id)

    # Inject W3C traceparent/tracestate from active OpenTelemetry span
    propagate.inject(headers)

    return [(k, v.encode("utf-8")) for k, v in headers.items()]


def normalize_headers_dict(raw_headers: Any) -> Dict[str, str]:
    """Normalize Kafka header representations (list of pairs or dict) to lowercase dict."""
    out: Dict[str, str] = {}
    if not raw_headers:
        return out
    items = raw_headers.items() if isinstance(raw_headers, dict) else raw_headers
    for entry in items:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            continue
        raw_key, raw_val = entry
        if raw_key is None or raw_val is None:
            continue
        key = (
            raw_key.decode("utf-8", errors="replace")
            if isinstance(raw_key, (bytes, bytearray))
            else str(raw_key)
        ).strip().lower()
        val = (
            raw_val.decode("utf-8", errors="replace")
            if isinstance(raw_val, (bytes, bytearray))
            else str(raw_val)
        ).strip()
        if key:
            out[key] = val
    return out


def extract_kafka_headers(raw_headers: Any) -> Dict[str, Any]:
    """
    Extract correlation metadata and W3C OpenTelemetry parent context from Kafka headers.
    Returns dict with `correlation_id`, `event_id`, `ride_id`, `traceparent`, and `otel_context`.
    """
    normalized = normalize_headers_dict(raw_headers)
    corr = sanitize_correlation_id(
        normalized.get(KAFKA_CORRELATION_HEADER) or normalized.get(CORRELATION_HEADER)
    )
    otel_context = propagate.extract(normalized)
    traceparent = normalized.get(TRACEPARENT_HEADER)
    trace_id: Optional[str] = None
    span_id: Optional[str] = None
    if traceparent:
        parts = traceparent.split("-")
        if len(parts) == 4 and len(parts[1]) == 32 and len(parts[2]) == 16:
            trace_id = parts[1]
            span_id = parts[2]

    return {
        "correlation_id": corr,
        "event_id": normalized.get("event_id"),
        "ride_id": normalized.get("ride_id"),
        "traceparent": traceparent,
        "trace_id": trace_id,
        "span_id": span_id,
        "otel_context": otel_context,
    }
