"""
StreamForge â€” Milestone 1: Live PostgreSQL API Foundation Integration Test
Specification: streamforge_docs/api.md and streamforge_docs/RULES.md
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.config.settings import get_settings
from streamforge.storage.postgres_repository import PostgresRepository


def _is_postgres_reachable() -> bool:
    try:
        repo = PostgresRepository()
        healthy = repo.ping(timeout_seconds=2.0)
        repo.close()
        return healthy
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _is_postgres_reachable(),
    reason="PostgreSQL container is not reachable for live integration test",
)


def test_live_analytics_api_health_ready():
    """Verify live FastAPI application factory connects to PostgreSQL and passes /health/ready."""
    app = create_app()
    with TestClient(app) as client:
        # Liveness check
        live_res = client.get("/health/live")
        assert live_res.status_code == 200
        assert live_res.json()["status"] == "ok"

        # General health check
        health_res = client.get("/health")
        assert health_res.status_code == 200
        assert health_res.json()["status"] == "ok"

        # Real PostgreSQL readiness probe
        ready_res = client.get("/health/ready")
        assert ready_res.status_code == 200
        data = ready_res.json()
        assert data["status"] == "ready"
        assert data["database"] == "connected"
        assert data["service"] == "streamforge-analytics-api"
