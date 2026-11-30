"""
StreamForge â€” API Dependency Injection
Specification: streamforge_docs/api.md Section 6
"""

from __future__ import annotations

from typing import Any, Generator
from fastapi import Depends, Request

from streamforge.config.settings import Settings, get_settings
from streamforge.storage.repository import EventRepository
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.api.services.analytics import AnalyticsService


def get_app_settings() -> Settings:
    """Dependency provider for application settings."""
    return get_settings()


def get_repository(request: Request) -> EventRepository:
    """
    Dependency provider for the storage repository.
    Retrieves the repository initialized during application lifespan or pre-injected.
    """
    repo = getattr(request.app.state, "repository", None)
    if repo is None:
        settings = getattr(request.app.state, "settings", None) or get_settings()
        repo = PostgresRepository(
            dsn=settings.postgres_dsn,
            min_size=settings.postgres_min_connections,
            max_size=settings.postgres_max_connections,
        )
        request.app.state.repository = repo
        request.app.state.owns_repository = True
    return repo


def get_db_connection(
    repo: EventRepository = Depends(get_repository),
) -> Generator[Any, None, None]:
    """
    Dependency provider borrowing a connection from the repository's public interface.
    Guarantees connection return to the pool upon generator completion.
    """
    if hasattr(repo, "connection"):
        with repo.connection() as conn:
            yield conn
    else:
        yield None


def get_analytics_service(
    repo: EventRepository = Depends(get_repository),
) -> AnalyticsService:
    """Dependency provider for AnalyticsService."""
    return AnalyticsService(repository=repo)
