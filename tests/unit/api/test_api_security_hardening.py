"""
StreamForge â€” Milestone 4.2: Security Hardening & Read-Only Enforcement Tests
Specification: streamforge_docs/RULES.md Section 5 and streamforge_docs/api.md Section 7
"""

from __future__ import annotations

from unittest.mock import MagicMock
import pytest
from fastapi.testclient import TestClient
import psycopg
from psycopg.errors import ReadOnlySqlTransaction

from streamforge.api import create_app
from streamforge.config.settings import Settings
from streamforge.storage.postgres_repository import PostgresRepository
from streamforge.storage.repository import InMemoryRepository


@pytest.fixture
def test_repo() -> InMemoryRepository:
    return InMemoryRepository()


# -------------------------------------------------------------------------
# 1. SQL Injection Resistance Tests
# -------------------------------------------------------------------------

@pytest.mark.parametrize(
    "sql_payload",
    [
        "'; DROP TABLE rides; --",
        "' OR '1'='1",
        "1; SELECT pg_sleep(5); --",
        "UNION SELECT null, null, null --",
        "admin'--",
        "'; UPDATE pipeline_counters SET metric_value = 0; --",
    ],
)
def test_sql_injection_on_string_parameters_is_neutralized(test_repo: InMemoryRepository, sql_payload: str):
    """
    Verify SQL injection attempts on query parameters (event_type, time_basis, interval)
    are safely rejected by parameter validation or parameterized safely.
    """
    settings = Settings(environment="test")
    app = create_app(settings=settings, repository=test_repo)
    with TestClient(app) as client:
        # 1. Injected time_basis
        res_basis = client.get(f"/api/v1/metrics/overview?time_basis={sql_payload}")
        assert res_basis.status_code == 400
        assert "time_basis" in res_basis.json()["detail"]

        # 2. Injected interval
        res_int = client.get(f"/api/v1/metrics/events-over-time?interval={sql_payload}")
        assert res_int.status_code == 400
        assert "Interval must be one of" in res_int.json()["detail"]

        # 3. Injected event_type on events endpoint
        res_ev = client.get(f"/api/v1/events?event_type={sql_payload}")
        assert res_ev.status_code == 200  # Safely parameterized, returns empty list
        assert res_ev.json() == []

        # 4. Injected event_type on events-over-time
        res_eot = client.get(f"/api/v1/metrics/events-over-time?event_type={sql_payload}")
        assert res_eot.status_code == 200
        assert res_eot.json()["buckets"] == []


@pytest.mark.parametrize(
    "malicious_datetime",
    [
        "2026-11-30T10:00:00Z'; DROP TABLE rides; --",
        "' OR 1=1 --",
        "2026-11-30' UNION SELECT 1 --",
    ],
)
def test_sql_injection_on_datetime_parameters_rejected_with_422(test_repo: InMemoryRepository, malicious_datetime: str):
    """Verify non-ISO datetime injections fail schema parsing with HTTP 422."""
    settings = Settings(environment="test")
    app = create_app(settings=settings, repository=test_repo)
    with TestClient(app) as client:
        res = client.get(f"/api/v1/metrics/overview?from={malicious_datetime}")
        assert res.status_code == 422
        assert res.json()["error"] == "Validation Error"


# -------------------------------------------------------------------------
# 2. Engine-Level Read-Only Transaction Enforcement (Requirement B)
# -------------------------------------------------------------------------

def test_read_only_connection_blocks_database_mutation():
    """
    Verify read_only_connection enforces PostgreSQL read-only transaction semantics:
    1. A mutation in read_only_connection is rejected by PostgreSQL with ReadOnlySqlTransaction.
    2. The failed transaction is rolled back by the context manager.
    3. The pooled connection is returned in a clean state (read_only restored).
    4. A subsequent normal ingestion write and counter increment still succeed.
    Runs strictly against an isolated disposable PostgreSQL database.
    """
    from datetime import datetime, timezone
    from decimal import Decimal
    from streamforge.events.schemas import RideEvent, RideEventType, RideRequestedPayload
    from tests.disposable_postgres import create_disposable_database, drop_disposable_database

    disposable = create_disposable_database(prefix="streamforge_ro_test", initialize_schema=True)
    repo = PostgresRepository(dsn=disposable.pg_dsn)
    try:
        # 1 & 2. Mutation attempt fails and is rolled back
        with repo.read_only_connection() as conn:
            assert conn.read_only is True
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS num;")
                assert cur.fetchone()["num"] == 1

                with pytest.raises(ReadOnlySqlTransaction):
                    cur.execute("UPDATE pipeline_counters SET metric_value = 0 WHERE metric_key = 'test_key';")

        # 3. Connection returned in clean state
        with repo.connection() as write_conn:
            assert write_conn.read_only is not True

        # 4. Subsequent normal pipeline write and counter increment succeed
        event = RideEvent(
            event_id="ro-recovery-evt-1",
            event_type=RideEventType.REQUESTED,
            occurred_at=datetime.now(timezone.utc),
            produced_at=datetime.now(timezone.utc),
            producer="test-producer",
            payload=RideRequestedPayload(
                ride_id="ro-recovery-ride-1",
                rider_id="rider-ro-1",
                pickup_city="Koramangala",
                dropoff_city="Indiranagar",
                fare_amount=Decimal("250.00"),
            ),
        )
        res = repo.persist_event_and_projection(event)
        assert res.status in ("accepted", "duplicate")

        counter_val = repo.increment_counter("ro_test_counter", delta=1)
        assert counter_val >= 1
    finally:
        repo.close()
        drop_disposable_database(disposable)


# -------------------------------------------------------------------------
# 3. CORS Security Verification
# -------------------------------------------------------------------------

def test_cors_allowed_origin_receives_headers(test_repo: InMemoryRepository):
    """Verify configured CORS origin receives Access-Control-Allow-Origin."""
    settings = Settings(environment="test", cors_origins="http://localhost:5173,http://localhost:4173")
    app = create_app(settings=settings, repository=test_repo)
    with TestClient(app) as client:
        res = client.options(
            "/api/v1/metrics/overview",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert res.status_code == 200
        assert res.headers.get("access-control-allow-origin") == "http://localhost:5173"
        assert res.headers.get("access-control-allow-credentials") == "true"


def test_cors_unauthorized_origin_rejected(test_repo: InMemoryRepository):
    """Verify unauthorized origin does not receive Access-Control-Allow-Origin."""
    settings = Settings(environment="test", cors_origins="http://localhost:5173")
    app = create_app(settings=settings, repository=test_repo)
    with TestClient(app) as client:
        res = client.options(
            "/api/v1/metrics/overview",
            headers={
                "Origin": "http://malicious-site.com",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert res.headers.get("access-control-allow-origin") is None


# -------------------------------------------------------------------------
# 4. Sensitive Information Leakage Protection
# -------------------------------------------------------------------------

def test_error_handlers_never_leak_sensitive_details():
    """Verify error responses never leak DSNs, passwords, server paths, or tracebacks."""
    faulty_repo = MagicMock(spec=PostgresRepository)
    # Simulate an internal driver crash containing sensitive connection strings
    faulty_repo.connection.side_effect = RuntimeError(
        "FATAL: password authentication failed for user 'postgres' "
        "at postgresql://postgres:super_secret_pw@10.0.0.1:5432/streamforge"
    )
    faulty_repo.read_only_connection.side_effect = faulty_repo.connection.side_effect

    app = create_app(repository=faulty_repo)
    with TestClient(app) as client:
        res = client.get("/api/v1/metrics/overview")
        assert res.status_code == 503
        data = res.json()
        assert data["error"] == "Service Unavailable"
        # Verify complete sanitization
        body_text = str(data)
        assert "super_secret_pw" not in body_text
        assert "10.0.0.1" not in body_text
        assert "postgresql://" not in body_text
        assert "Traceback" not in body_text
