"""
StreamForge — FastAPI Analytics Service Application Factory
Specification: streamforge_docs/api.md, RULES.md, and Day 12 M4 Security Hardening
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
import logging
import time
from typing import Any, Optional, Set
from urllib.parse import urlparse

from fastapi import FastAPI, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from opentelemetry import propagate
from opentelemetry.trace import SpanKind
from prometheus_client import CONTENT_TYPE_LATEST
import redis
from starlette.exceptions import HTTPException as StarletteHTTPException

from streamforge.api.auth import (
    AuthService,
    RevocationBackendUnavailableError,
    SESSION_COOKIE_NAME,
    resolve_request_principal,
)
from streamforge.api.rate_limit import (
    RedisRateLimiter,
    build_rate_limit_exceeded_response,
    is_rate_limit_exempt,
)
from streamforge.api.routers import api_v1_router, root_router
from streamforge.api.schemas.health import ErrorResponse
from streamforge.config.settings import Settings, get_settings
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import EventRepository
from streamforge.telemetry import (
    CORRELATION_HEADER,
    bind_telemetry_context,
    configure_structured_logging,
    configure_tracing,
    format_traceparent,
    generate_correlation_id,
    get_metrics,
    sanitize_correlation_id,
    trace_span,
)

logger = logging.getLogger("streamforge.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan context manager.
    Manages initialization and graceful teardown of application-owned resources
    (PostgreSQL repository and Redis client).
    """
    settings: Settings = getattr(app.state, "settings", None) or get_settings()

    # Startup: PostgreSQL repository
    if getattr(app.state, "repository", None) is None:
        logger.info("[lifespan] Initializing application-owned PostgresRepository...")
        try:
            repo = PostgresRepository(
                dsn=settings.postgres_dsn,
                min_size=settings.postgres_min_connections,
                max_size=settings.postgres_max_connections,
            )
            app.state.repository = repo
            app.state.owns_repository = True
            logger.info("[lifespan] Application-owned PostgresRepository initialized.")
        except Exception as exc:
            logger.warning("[lifespan] Could not initialize PostgresRepository on startup: %s", exc)
            app.state.repository = None
            app.state.owns_repository = False
    else:
        logger.info("[lifespan] Pre-injected repository detected; application will not manage its lifecycle.")

    # Startup: Redis client (for rate limiting & token revocation)
    if getattr(app.state, "redis_client", None) is None and (
        settings.is_rate_limit_enabled or settings.is_auth_enabled
    ):
        try:
            client = redis.Redis.from_url(
                settings.redis_url,
                decode_responses=True,
                socket_connect_timeout=1.5,
                socket_timeout=1.5,
            )
            app.state.redis_client = client
            app.state.owns_redis = True
            logger.info("[lifespan] Application-owned Redis client initialized.")
        except Exception as exc:
            logger.warning("[lifespan] Could not initialize Redis client on startup: %s", exc)
            app.state.redis_client = None
            app.state.owns_redis = False

    # Refresh auth_service & rate_limiter with initialized redis_client
    app.state.auth_service = AuthService(
        settings=settings,
        redis_client=getattr(app.state, "redis_client", None),
    )
    app.state.rate_limiter = RedisRateLimiter(
        redis_client=getattr(app.state, "redis_client", None),
        settings=settings,
    )

    yield

    # Shutdown: Redis client
    if getattr(app.state, "owns_redis", False) and getattr(app.state, "redis_client", None) is not None:
        try:
            app.state.redis_client.close()
        except Exception as exc:
            logger.warning("[lifespan] Error closing Redis client: %s", exc)

    # Shutdown: PostgreSQL repository
    if getattr(app.state, "owns_repository", False) and app.state.repository is not None:
        logger.info("[lifespan] Gracefully closing application-owned PostgresRepository...")
        try:
            if hasattr(app.state.repository, "close"):
                app.state.repository.close()
            logger.info("[lifespan] Application-owned PostgresRepository closed successfully.")
        except Exception as exc:
            logger.error("[lifespan] Error closing PostgresRepository: %s", exc)
    else:
        logger.info("[lifespan] External/injected repository preserved without closing.")


def create_app(
    settings: Optional[Settings] = None,
    repository: Optional[EventRepository] = None,
    redis_client: Optional[Any] = None,
) -> FastAPI:
    """
    Factory creating a hardened FastAPI application instance.
    Supports pre-injected test settings, repositories, and Redis clients.
    """
    app_settings = settings or get_settings()

    if app_settings.environment != "test":
        configure_structured_logging(
            service_name=app_settings.otel_service_name or "streamforge-api",
            level=app_settings.log_level,
            json_format=app_settings.log_json,
        )
    if app_settings.otel_enabled:
        configure_tracing(
            service_name=app_settings.otel_service_name or "streamforge-api",
            environment=app_settings.environment,
            otlp_endpoint=app_settings.otel_exporter_otlp_endpoint,
        )

    app = FastAPI(
        title="StreamForge Analytics API",
        description="Production-grade REST API exposing real-time streaming analytics, aggregations, and operational metrics.",
        version="0.1.0",
        docs_url="/docs" if app_settings.docs_enabled else None,
        redoc_url="/redoc" if app_settings.docs_enabled else None,
        openapi_url="/openapi.json" if app_settings.docs_enabled else None,
        lifespan=lifespan,
    )

    # Attach application state
    app.state.settings = app_settings
    if repository is not None:
        app.state.repository = repository
        app.state.owns_repository = False
    else:
        app.state.repository = None
        app.state.owns_repository = True

    if redis_client is not None:
        app.state.redis_client = redis_client
        app.state.owns_redis = False
    else:
        app.state.redis_client = None
        app.state.owns_redis = True

    app.state.auth_service = AuthService(
        settings=app_settings,
        redis_client=app.state.redis_client,
    )
    app.state.rate_limiter = RedisRateLimiter(
        redis_client=app.state.redis_client,
        settings=app_settings,
    )

    # -------------------------------------------------------------------------
    # Middleware Stack (Added inner-to-outer; Starlette executes outer-to-inner)
    # -------------------------------------------------------------------------

    @app.middleware("http")
    async def rate_limit_middleware(request: Request, call_next):
        if app_settings.is_rate_limit_enabled and not is_rate_limit_exempt(request):
            limiter: RedisRateLimiter = getattr(request.app.state, "rate_limiter", None) or RedisRateLimiter(
                redis_client=getattr(request.app.state, "redis_client", None),
                settings=app_settings,
            )
            try:
                decision = limiter.check(request)
            except RevocationBackendUnavailableError:
                err = ErrorResponse(
                    error="Service Unavailable",
                    detail="Authentication revocation backend temporarily unavailable.",
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    timestamp=datetime.now(timezone.utc),
                )
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    content=err.model_dump(mode="json"),
                )
            except Exception as exc:
                logger.warning("Redis rate limiter error (%s): %s", app_settings.rate_limit_failure_policy, exc)
                if app_settings.rate_limit_failure_policy == "fail_closed":
                    err = ErrorResponse(
                        error="Service Unavailable",
                        detail="Rate limiting backend temporarily unavailable.",
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        timestamp=datetime.now(timezone.utc),
                    )
                    return JSONResponse(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        content=err.model_dump(mode="json"),
                    )
                decision = None

            if decision is not None:
                if not decision.allowed:
                    return build_rate_limit_exceeded_response(decision)
                response = await call_next(request)
                response.headers["X-RateLimit-Limit"] = str(decision.limit)
                response.headers["X-RateLimit-Remaining"] = str(decision.remaining)
                response.headers["X-RateLimit-Reset"] = str(decision.reset_epoch)
                return response

        return await call_next(request)

    def _trusted_origins_for_request(request: Request) -> Set[str]:
        trusted: Set[str] = {
            o.strip().rstrip("/").lower()
            for o in app_settings.cors_origins_list
            if o.strip() and "*" not in o
        }
        host_header = request.headers.get("host", "").strip().lower()
        if host_header:
            trusted.add(f"{request.url.scheme.lower()}://{host_header}")
            forwarded_proto = request.headers.get("x-forwarded-proto", "").strip().lower()
            if forwarded_proto in ("http", "https"):
                trusted.add(f"{forwarded_proto}://{host_header}")
        return trusted

    @app.middleware("http")
    async def csrf_origin_middleware(request: Request, call_next):
        if request.method.upper() in {"POST", "PUT", "PATCH", "DELETE"}:
            trusted_origins = _trusted_origins_for_request(request)
            origin_header = request.headers.get("origin")
            referer_header = request.headers.get("referer")
            sec_fetch_site = request.headers.get("sec-fetch-site", "").strip().lower()
            has_session_cookie = bool(request.cookies.get(SESSION_COOKIE_NAME))
            has_token_header = bool(
                request.headers.get("authorization") or request.headers.get("x-api-key")
            )
            has_csrf_header = bool(
                request.headers.get("x-requested-with") or request.headers.get("x-csrf-token")
            )

            csrf_error: Optional[str] = None
            if origin_header is not None:
                norm_origin = origin_header.strip().rstrip("/").lower()
                if norm_origin == "null" or norm_origin not in trusted_origins:
                    csrf_error = "CSRF validation failed: untrusted Origin."
            elif referer_header is not None:
                parsed_ref = urlparse(referer_header.strip())
                ref_origin = (
                    f"{parsed_ref.scheme.lower()}://{parsed_ref.netloc.lower()}"
                    if parsed_ref.scheme and parsed_ref.netloc
                    else ""
                )
                if not ref_origin or ref_origin not in trusted_origins:
                    csrf_error = "CSRF validation failed: untrusted Referer."
            elif sec_fetch_site == "cross-site" and not has_token_header:
                csrf_error = "CSRF validation failed: cross-site request rejected."
            elif (
                has_session_cookie
                and not has_token_header
                and not has_csrf_header
                and app_settings.environment in ("staging", "production")
            ):
                csrf_error = "CSRF validation failed: missing Origin or CSRF protection header."

            if csrf_error is not None:
                err = ErrorResponse(
                    error="Forbidden",
                    detail=csrf_error,
                    status_code=status.HTTP_403_FORBIDDEN,
                    timestamp=datetime.now(timezone.utc),
                )
                return JSONResponse(
                    status_code=status.HTTP_403_FORBIDDEN,
                    content=err.model_dump(mode="json"),
                )

        return await call_next(request)

    @app.middleware("http")
    async def security_headers_middleware(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        response.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
        if request.url.path.startswith("/api/v1/"):
            response.headers.setdefault("Cache-Control", "no-store")
        forwarded_proto = request.headers.get("x-forwarded-proto", "").lower()
        if app_settings.environment == "production" or forwarded_proto == "https" or request.url.scheme == "https":
            response.headers.setdefault(
                "Strict-Transport-Security",
                "max-age=31536000; includeSubDomains",
            )
        return response

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        corr_id = (
            sanitize_correlation_id(request.headers.get(CORRELATION_HEADER))
            or generate_correlation_id()
        )
        request.state.correlation_id = corr_id

        parent_ctx = propagate.extract(dict(request.headers))
        t_start = time.perf_counter()
        metrics = get_metrics()

        with bind_telemetry_context(service="streamforge-api", correlation_id=corr_id):
            with trace_span(
                f"HTTP {request.method}",
                parent_context=parent_ctx,
                kind=SpanKind.SERVER,
                attributes={
                    "http.request.method": request.method,
                    "url.path": request.url.path,
                    "correlation_id": corr_id,
                },
            ) as span:
                response = await call_next(request)
                duration_sec = max(0.0, time.perf_counter() - t_start)
                duration_ms = round(duration_sec * 1000.0, 3)

                route_obj = request.scope.get("route")
                raw_route_path = getattr(route_obj, "path", None)
                if raw_route_path:
                    if request.url.path.startswith("/api/v1/") and not raw_route_path.startswith("/api/v1"):
                        route_path = f"/api/v1{raw_route_path}"
                    else:
                        route_path = raw_route_path
                else:
                    route_path = "unmatched"
                status_code = int(response.status_code)
                span.update_name(f"{request.method} {route_path}")
                span.set_attribute("http.route", route_path)
                span.set_attribute("http.response.status_code", status_code)

                if app_settings.metrics_enabled and route_path != "/metrics":
                    metrics.http_requests_total.labels(
                        method=request.method,
                        path=route_path,
                        status_code=str(status_code),
                    ).inc()
                    metrics.http_request_duration_seconds.labels(
                        method=request.method,
                        path=route_path,
                    ).observe(duration_sec)
                    if status_code >= 400:
                        status_class = "4xx" if status_code < 500 else "5xx"
                        metrics.http_errors_total.labels(
                            method=request.method,
                            path=route_path,
                            status_class=status_class,
                        ).inc()

                response.headers.setdefault("X-Correlation-ID", corr_id)
                sc = span.get_span_context()
                if sc is not None and sc.trace_id:
                    response.headers.setdefault(
                        "traceparent",
                        format_traceparent(sc.trace_id, sc.span_id),
                    )

                logger.info(
                    "HTTP %s %s -> %d",
                    request.method,
                    route_path,
                    status_code,
                    extra={
                        "duration_ms": duration_ms,
                        "http_method": request.method,
                        "http_route": route_path,
                        "status_code": status_code,
                    },
                )
                return response

    # Strict CORS Configuration
    origins = app_settings.cors_origins_list
    has_wildcard = "*" in origins
    allow_credentials = False if has_wildcard or not origins else True
    effective_origins = origins if origins else ["http://localhost:5173", "http://localhost:4173"]

    app.add_middleware(
        CORSMiddleware,
        allow_origins=effective_origins,
        allow_credentials=allow_credentials,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "X-API-Key",
            "X-Correlation-ID",
            "traceparent",
            "X-Requested-With",
            "X-CSRF-Token",
        ],
        expose_headers=[
            "X-RateLimit-Limit",
            "X-RateLimit-Remaining",
            "X-RateLimit-Reset",
            "Retry-After",
            "X-Correlation-ID",
            "traceparent",
        ],
    )

    # Host-header validation (outermost middleware)
    allowed_hosts = app_settings.allowed_hosts_list or ["localhost", "127.0.0.1", "testserver"]
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=allowed_hosts)

    # -------------------------------------------------------------------------
    # Unified Error Handlers (RULES.md compliant — never leak secrets/traces)
    # -------------------------------------------------------------------------
    @app.exception_handler(RevocationBackendUnavailableError)
    async def revocation_unavailable_handler(request: Request, exc: RevocationBackendUnavailableError):
        err = ErrorResponse(
            error="Service Unavailable",
            detail="Authentication revocation backend temporarily unavailable.",
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            timestamp=datetime.now(timezone.utc),
        )
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content=err.model_dump(mode="json"),
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        detail_msg = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
        error_name = {
            404: "Not Found",
            400: "Bad Request",
            401: "Unauthorized",
            403: "Forbidden",
            405: "Method Not Allowed",
            429: "Too Many Requests",
            503: "Service Unavailable",
        }.get(exc.status_code, "HTTP Error")

        err = ErrorResponse(
            error=error_name,
            detail=detail_msg,
            status_code=exc.status_code,
            timestamp=datetime.now(timezone.utc),
        )
        return JSONResponse(
            status_code=exc.status_code,
            content=err.model_dump(mode="json"),
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        err = ErrorResponse(
            error="Validation Error",
            detail=exc.errors(),
            status_code=422,
            timestamp=datetime.now(timezone.utc),
        )
        return JSONResponse(
            status_code=422,
            content=err.model_dump(mode="json"),
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception):
        logger.exception("Unhandled internal exception during request %s %s: %s", request.method, request.url.path, exc)
        err = ErrorResponse(
            error="Internal Server Error",
            detail="An unexpected error occurred while processing the request.",
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            timestamp=datetime.now(timezone.utc),
        )
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=err.model_dump(mode="json"),
        )

    # -------------------------------------------------------------------------
    # Register Routers & Prometheus Metrics Endpoint
    # -------------------------------------------------------------------------
    @app.get("/metrics", include_in_schema=False)
    def prometheus_metrics(request: Request) -> Response:
        """Expose bounded-cardinality Prometheus metrics for scraping."""
        if not app_settings.metrics_enabled:
            return JSONResponse(
                status_code=status.HTTP_404_NOT_FOUND,
                content={"detail": "Metrics disabled"},
            )

        require_auth = (
            app_settings.metrics_require_auth
            if app_settings.metrics_require_auth is not None
            else (app_settings.environment in ("staging", "production") and app_settings.is_auth_enabled)
        )
        if require_auth:
            principal, supplied = resolve_request_principal(request)
            if not supplied or principal is None:
                return JSONResponse(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    content={"error": "Unauthorized", "detail": "Metrics scrape requires authentication"},
                    headers={"WWW-Authenticate": "Bearer"},
                )
            if "health:read" not in principal.scopes:
                return JSONResponse(
                    status_code=status.HTTP_403_FORBIDDEN,
                    content={"error": "Forbidden", "detail": "Missing required scope 'health:read'"},
                )

        metrics = get_metrics()
        repo = getattr(request.app.state, "repository", None)
        if repo is not None:
            try:
                is_pg_up = bool(repo.ping(timeout_seconds=1.5))
            except Exception:
                is_pg_up = False
            metrics.postgres_up.labels(service="api").set(1 if is_pg_up else 0)
            if hasattr(repo, "get_pool_stats"):
                metrics.update_pool_stats("api", repo.get_pool_stats())

        rclient = getattr(request.app.state, "redis_client", None)
        if rclient is not None:
            try:
                is_r_up = bool(rclient.ping())
            except Exception:
                is_r_up = False
            metrics.redis_up.set(1 if is_r_up else 0)

        return Response(content=metrics.render_latest(), media_type=CONTENT_TYPE_LATEST)

    app.include_router(root_router)
    app.include_router(api_v1_router)

    return app
