"""
StreamForge â€” FastAPI Analytics Service Application Factory
Specification: streamforge_docs/api.md and streamforge_docs/RULES.md
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from streamforge.api.routers import root_router, api_v1_router
from streamforge.api.schemas.health import ErrorResponse
from streamforge.config.settings import Settings, get_settings
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import EventRepository

logger = logging.getLogger("streamforge.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan context manager.
    Manages initialization and graceful teardown of application-owned resources.
    Distinguishes between application-owned resources vs pre-injected test mocks.
    """
    settings: Settings = getattr(app.state, "settings", None) or get_settings()

    # Startup phase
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

    yield

    # Shutdown phase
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
) -> FastAPI:
    """
    Factory creating a configured FastAPI application instance.
    Supports pre-injected test settings and repositories for isolated execution.
    """
    app_settings = settings or get_settings()

    app = FastAPI(
        title="StreamForge Analytics API",
        description="Production-grade REST API exposing real-time streaming analytics, aggregations, and operational metrics.",
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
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

    # -------------------------------------------------------------------------
    # Secure CORS Configuration (Mandatory correction 3)
    # -------------------------------------------------------------------------
    origins = app_settings.cors_origins_list
    has_wildcard = "*" in origins
    allow_credentials = False if has_wildcard or not origins else True
    effective_origins = origins if origins else ["http://localhost:5173", "http://localhost:4173"]

    app.add_middleware(
        CORSMiddleware,
        allow_origins=effective_origins,
        allow_credentials=allow_credentials,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["*"],
    )

    # -------------------------------------------------------------------------
    # Unified Error Handlers (RULES.md compliant)
    # -------------------------------------------------------------------------
    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        detail_msg = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
        error_name = {
            404: "Not Found",
            400: "Bad Request",
            401: "Unauthorized",
            403: "Forbidden",
            405: "Method Not Allowed",
            503: "Service Unavailable",
        }.get(exc.status_code, "HTTP Error")

        err = ErrorResponse(
            error=error_name,
            detail=detail_msg,
            status_code=exc.status_code,
            timestamp=datetime.now(timezone.utc),
        )
        return JSONResponse(status_code=exc.status_code, content=err.model_dump(mode="json"))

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
    # Register Routers
    # -------------------------------------------------------------------------
    app.include_router(root_router)
    app.include_router(api_v1_router)

    return app
