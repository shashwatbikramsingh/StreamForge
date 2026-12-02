"""
StreamForge — Redis-Backed Distributed Rate Limiter (Day 12 M4.2)

Implements atomic sliding/fixed-window counting in Redis via Lua scripting
with configurable per-identity / per-IP quotas, standard X-RateLimit-* and
Retry-After headers, health-probe exemptions, and explicit fail-closed/fail-open
handling when Redis is unavailable.
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import math
import time
from typing import Any, Optional

from fastapi import Request, status
from fastapi.responses import JSONResponse

from streamforge.api.auth import resolve_request_principal
from streamforge.api.schemas.health import ErrorResponse
from streamforge.config.settings import Settings
from streamforge.telemetry.metrics import get_metrics

logger = logging.getLogger("streamforge.api.rate_limit")

_EXEMPT_PATHS = frozenset({"/health", "/health/live", "/health/ready", "/metrics"})

# Atomic INCR + PEXPIRE + PTTL Lua script to avoid multi-command race conditions.
_RATE_LIMIT_LUA = """
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[1]))
end
local ttl = redis.call("PTTL", KEYS[1])
return {current, ttl}
"""


@dataclass(frozen=True)
class RateLimitDecision:
    """Result of one distributed rate-limit evaluation."""

    allowed: bool
    limit: int
    remaining: int
    reset_epoch: int
    retry_after_seconds: int


def _extract_client_ip(request: Request) -> str:
    forwarded_for = request.headers.get("x-forwarded-for")
    if forwarded_for:
        first_ip = forwarded_for.split(",")[0].strip()
        if first_ip:
            return first_ip
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


class RedisRateLimiter:
    """Distributed fixed-window rate limiter backed by Redis."""

    def __init__(self, redis_client: Optional[Any], settings: Settings):
        self.redis_client = redis_client
        self.settings = settings

    def _bucket_for_request(self, request: Request) -> tuple[str, int]:
        path = request.url.path
        if request.method.upper() == "POST" and path == "/api/v1/auth/login":
            return "auth_login", self.settings.rate_limit_auth_requests
        return "api", self.settings.rate_limit_requests

    def _identity_for_request(self, request: Request) -> str:
        principal = getattr(request.state, "auth_principal", None)
        if principal is None and self.settings.is_auth_enabled:
            resolved, _ = resolve_request_principal(request)
            principal = resolved
        if principal is not None and principal.subject != "dev-anonymous":
            return f"id:{principal.subject}"
        return f"ip:{_extract_client_ip(request)}"

    def check(self, request: Request) -> RateLimitDecision:
        """Evaluate rate limit for an incoming HTTP request."""
        bucket, limit = self._bucket_for_request(request)
        window_sec = int(self.settings.rate_limit_window_seconds)
        window_ms = window_sec * 1000
        now_sec = int(time.time())
        window_slot = now_sec // window_sec
        reset_epoch = (window_slot + 1) * window_sec

        if self.redis_client is None:
            raise RuntimeError("Redis rate-limiter client is not initialized")

        identity = self._identity_for_request(request)
        redis_key = f"sf:rl:{bucket}:{identity}:{window_slot}"
        metrics = get_metrics()
        t0 = time.perf_counter()

        try:
            result = self.redis_client.eval(_RATE_LIMIT_LUA, 1, redis_key, window_ms)
            metrics.redis_operations_total.labels(operation="rate_limit", status="ok").inc()
            metrics.redis_operation_duration_seconds.labels(operation="rate_limit").observe(
                max(0.0, time.perf_counter() - t0)
            )
        except Exception:
            metrics.redis_operations_total.labels(operation="rate_limit", status="error").inc()
            metrics.redis_operation_duration_seconds.labels(operation="rate_limit").observe(
                max(0.0, time.perf_counter() - t0)
            )
            raise
        current_count = int(result[0])
        pttl_ms = int(result[1]) if len(result) > 1 and result[1] is not None else window_ms
        retry_after = max(1, math.ceil(max(pttl_ms, 1000) / 1000.0))

        allowed = current_count <= limit
        remaining = max(0, limit - current_count)
        return RateLimitDecision(
            allowed=allowed,
            limit=limit,
            remaining=remaining,
            reset_epoch=reset_epoch,
            retry_after_seconds=retry_after,
        )


def is_rate_limit_exempt(request: Request) -> bool:
    """Return True if the request should bypass rate limiting."""
    if request.method.upper() == "OPTIONS":
        return True
    return request.url.path in _EXEMPT_PATHS


def build_rate_limit_exceeded_response(decision: RateLimitDecision) -> JSONResponse:
    """Construct standardized HTTP 429 response with Retry-After and X-RateLimit headers."""
    from datetime import datetime, timezone

    err = ErrorResponse(
        error="Too Many Requests",
        detail="Rate limit exceeded. Retry after the specified delay.",
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        timestamp=datetime.now(timezone.utc),
    )
    return JSONResponse(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        content=err.model_dump(mode="json"),
        headers={
            "Retry-After": str(decision.retry_after_seconds),
            "X-RateLimit-Limit": str(decision.limit),
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": str(decision.reset_epoch),
        },
    )
