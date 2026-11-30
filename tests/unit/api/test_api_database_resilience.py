"""
StreamForge â€” Milestone 4.3: Database Reliability & Outage Resilience Tests
Specification: streamforge_docs/RULES.md Section 8 and streamforge_docs/api.md Section 3
"""

from __future__ import annotations

from unittest.mock import MagicMock
import pytest
from fastapi.testclient import TestClient
from psycopg.errors import AdminShutdown, OperationalError
from psycopg_pool import PoolTimeout

from streamforge.api import create_app
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import InMemoryRepository


# -------------------------------------------------------------------------
# 1. Pool Timeout Simulation & Clean 503 Handling
# -------------------------------------------------------------------------

def test_connection_pool_timeout_produces_clean_503():
    """Verify pool exhaustion (PoolTimeout) produces HTTP 503 with clean error format."""
    mock_repo = MagicMock(spec=PostgresRepository)
    mock_repo.read_only_connection.side_effect = PoolTimeout("Connection pool timed out waiting for available connection")
    mock_repo.connection.side_effect = mock_repo.read_only_connection.side_effect

    app = create_app(repository=mock_repo)
    with TestClient(app) as client:
        res = client.get("/api/v1/metrics/overview")
        assert res.status_code == 503
        data = res.json()
        assert data["error"] == "Service Unavailable"
        assert "timed out" not in data["detail"].lower()  # Sanitized


# -------------------------------------------------------------------------
# 2. Unexpected PostgreSQL Server Exceptions
# -------------------------------------------------------------------------

@pytest.mark.parametrize(
    "pg_exception",
    [
        AdminShutdown("FATAL: 57P01 terminating connection due to administrator command"),
        OperationalError("connection closed abruptly by server"),
        RuntimeError("Unexpected driver crash during query execution"),
    ],
)
def test_postgres_exceptions_translated_to_503(pg_exception: Exception):
    """Verify unexpected low-level database errors return sanitized 503 across endpoints."""
    mock_repo = MagicMock(spec=PostgresRepository)
    mock_repo.read_only_connection.side_effect = pg_exception
    mock_repo.connection.side_effect = pg_exception

    app = create_app(repository=mock_repo)
    with TestClient(app) as client:
        # Check multiple endpoints
        endpoints = [
            "/api/v1/metrics/overview",
            "/api/v1/metrics/events-over-time",
            "/api/v1/metrics/ride-status",
            "/api/v1/metrics/top-routes",
            "/api/v1/metrics/pipeline",
            "/api/v1/events",
        ]
        for ep in endpoints:
            res = client.get(ep)
            assert res.status_code == 503
            assert res.json()["error"] == "Service Unavailable"


# -------------------------------------------------------------------------
# 3. Transient Failure & Recovery Testing
# -------------------------------------------------------------------------

def test_transient_database_outage_recovers_cleanly():
    """Verify that after a simulated outage, subsequent requests succeed when database recovers."""
    from contextlib import contextmanager
    state = {"fail": True}
    mock_repo = MagicMock(spec=PostgresRepository)

    @contextmanager
    def flaky_read_only():
        if state["fail"]:
            raise OperationalError("Connection to database lost temporarily")
        conn = MagicMock()
        cur = MagicMock()
        cur.fetchone.side_effect = [
            {"total_events": 0},
            {
                "completed_rides": 0,
                "cancelled_terminal_rides": 0,
                "eligible_terminal_rides": 0,
                "active_rides": 0,
                "completed_fare_total": 0,
            },
        ]
        conn.cursor.return_value.__enter__.return_value = cur
        yield conn

    mock_repo.read_only_connection.side_effect = flaky_read_only
    mock_repo.connection.side_effect = flaky_read_only

    app = create_app(repository=mock_repo)

    with TestClient(app) as client:
        # 1. Outage request -> 503
        res1 = client.get("/api/v1/metrics/overview")
        assert res1.status_code == 503

        # 2. Database recovers -> 200
        state["fail"] = False
        res2 = client.get("/api/v1/metrics/overview")
        assert res2.status_code == 200
        assert res2.json()["total_events"] == 0


# -------------------------------------------------------------------------
# 4. Liveness vs. Readiness Complete Separation
# -------------------------------------------------------------------------

def test_liveness_succeeds_even_when_database_is_dead():
    """Verify /health/live succeeds (200 OK) even when database is completely down."""
    dead_repo = MagicMock(spec=PostgresRepository)
    dead_repo.ping.return_value = False
    dead_repo.connection.side_effect = OperationalError("Database completely unreachable")
    dead_repo.read_only_connection.side_effect = dead_repo.connection.side_effect

    app = create_app(repository=dead_repo)
    with TestClient(app) as client:
        # Liveness checks process health only -> 200 OK
        live_res = client.get("/health/live")
        assert live_res.status_code == 200
        assert live_res.json()["status"] == "ok"

        # Readiness checks storage dependency -> 503 Service Unavailable
        ready_res = client.get("/health/ready")
        assert ready_res.status_code == 503
        assert ready_res.json()["status"] == "degraded"
