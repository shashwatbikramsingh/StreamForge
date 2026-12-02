"""
StreamForge — Centralized Structured JSON Logging & Secret Redaction (Day 13 M5.1)

Provides:
- Single-line JSON formatting across Producer, Consumer, Processor, Storage, and FastAPI.
- Consistent contextual fields: timestamp, level, service, logger, correlation_id,
  trace_id, span_id, event_id, ride_id, duration_ms, topic, partition, offset.
- Recursive & regex-based redaction so credentials, JWTs, API keys, cookies, and
  DSN passwords can never appear in logs.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import re
import sys
from typing import Any, Dict, FrozenSet, Optional

from streamforge.telemetry.context import get_current_context, service_name_var

REDACTED_VALUE = "***REDACTED***"

_SENSITIVE_KEYS: FrozenSet[str] = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "api_auth_secret",
        "api_key",
        "api_keys",
        "x-api-key",
        "authorization",
        "access_token",
        "refresh_token",
        "token",
        "jwt",
        "cookie",
        "set-cookie",
        "sf_session",
        "postgres_password",
        "redis_password",
        "dsn",
        "postgres_dsn",
        "redis_url",
        "database_url",
    }
)

_DSN_CRED_RE = re.compile(r"((?:postgres(?:ql)?|rediss?|amqp|kafka)://[^:/\s@]+:)([^@\s]+)(@)")
_REDIS_CRED_RE = re.compile(r"(rediss?://:)([^@\s]+)(@)")
_BEARER_RE = re.compile(r"(?i)\b(Bearer|ApiKey)\s+[A-Za-z0-9._~+/=-]{6,}")
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(password|passwd|secret|api_auth_secret|api_key|x-api-key|access_token|token|sf_session|redis_password|postgres_password)"
    r"(\s*[=:]\s*)([^\s,;'\")\}]+)"
)

_DEFAULT_RECORD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys())
_OPTIONAL_CONTEXT_FIELDS = (
    "correlation_id",
    "trace_id",
    "span_id",
    "event_id",
    "ride_id",
    "duration_ms",
    "topic",
    "partition",
    "offset",
)


def redact_secrets(value: Any) -> Any:
    """Recursively redact sensitive credentials, tokens, and DSN passwords."""
    if isinstance(value, str):
        sanitized = _DSN_CRED_RE.sub(r"\1" + REDACTED_VALUE + r"\3", value)
        sanitized = _REDIS_CRED_RE.sub(r"\1" + REDACTED_VALUE + r"\3", sanitized)
        sanitized = _BEARER_RE.sub(lambda m: f"{m.group(1)} {REDACTED_VALUE}", sanitized)
        sanitized = _JWT_RE.sub(REDACTED_VALUE, sanitized)
        sanitized = _KV_SECRET_RE.sub(lambda m: f"{m.group(1)}{m.group(2)}{REDACTED_VALUE}", sanitized)
        return sanitized
    if isinstance(value, dict):
        redacted_dict: Dict[str, Any] = {}
        for k, v in value.items():
            key_lower = str(k).strip().lower()
            if key_lower in _SENSITIVE_KEYS or any(
                tok in key_lower for tok in ("password", "secret", "api_key", "token", "cookie", "authorization")
            ):
                redacted_dict[str(k)] = REDACTED_VALUE
            else:
                redacted_dict[str(k)] = redact_secrets(v)
        return redacted_dict
    if isinstance(value, (list, tuple)):
        converted = [redact_secrets(item) for item in value]
        return tuple(converted) if isinstance(value, tuple) else converted
    return value


class SecretRedactingFilter(logging.Filter):
    """Logging filter sanitizing message strings, arguments, and extra record attributes."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_secrets(record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = redact_secrets(record.args)
            elif isinstance(record.args, tuple):
                record.args = tuple(redact_secrets(arg) for arg in record.args)
        for attr in list(vars(record).keys()):
            if attr in _DEFAULT_RECORD_ATTRS or attr == "message":
                continue
            val = getattr(record, attr)
            if attr.lower() in _SENSITIVE_KEYS:
                setattr(record, attr, REDACTED_VALUE)
            else:
                setattr(record, attr, redact_secrets(val))
        return True


class JsonFormatter(logging.Formatter):
    """Structured single-line JSON log formatter enriched from telemetry contextvars."""

    def __init__(self, service_name: str = "streamforge"):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        ctx = get_current_context()
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        service = getattr(record, "service", None) or ctx.get("service") or service_name_var.get() or self.service_name

        payload: Dict[str, Any] = {
            "timestamp": ts,
            "level": record.levelname,
            "service": service,
            "logger": record.name,
            "message": redact_secrets(record.getMessage()),
        }

        for field in _OPTIONAL_CONTEXT_FIELDS:
            val = getattr(record, field, None)
            if val is None:
                val = ctx.get(field)
            if val is not None:
                payload[field] = redact_secrets(val) if isinstance(val, str) else val

        for attr, val in vars(record).items():
            if attr in _DEFAULT_RECORD_ATTRS or attr in _OPTIONAL_CONTEXT_FIELDS or attr in ("message", "asctime", "service"):
                continue
            if attr.lower() in _SENSITIVE_KEYS:
                payload[attr] = REDACTED_VALUE
            elif val is not None:
                payload[attr] = redact_secrets(val)

        if record.exc_info and record.exc_info[0] is not None:
            exc_type, exc_val, _ = record.exc_info
            payload["error"] = {
                "type": exc_type.__name__,
                "message": redact_secrets(str(exc_val)) if exc_val else "",
            }

        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_structured_logging(
    service_name: str,
    level: str = "INFO",
    json_format: bool = True,
) -> None:
    """Configure root logging handlers with secret redaction and JSON formatting."""
    service_name_var.set(service_name)
    numeric_level = getattr(logging, str(level).upper(), logging.INFO)

    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setLevel(numeric_level)
    handler.addFilter(SecretRedactingFilter())

    if json_format:
        handler.setFormatter(JsonFormatter(service_name=service_name))
    else:
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )

    root = logging.getLogger()
    root.handlers = [
        h for h in root.handlers if "LogCaptureHandler" in type(h).__name__
    ]
    root.setLevel(numeric_level)
    root.addHandler(handler)

    # Align noisy third-party loggers cleanly
    for lib_logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access", "fastapi"):
        lib_logger = logging.getLogger(lib_logger_name)
        lib_logger.handlers.clear()
        lib_logger.propagate = True
