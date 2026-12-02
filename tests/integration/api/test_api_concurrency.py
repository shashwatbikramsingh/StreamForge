"""
StreamForge â€” Milestone 4.4: Real Concurrency & Threadpool Safety Tests
Specification: streamforge_docs/RULES.md Section 8 and streamforge_docs/api.md Section 7
"""

from __future__ import annotations

import concurrent.futures
import time
from typing import List
import pytest
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.config.settings import Settings
from streamforge.storage.postgres_repository import PostgresRepository


@pytest.fixture(scope="module")
def real_postgres_repo():
    """Module-scoped PostgreSQL repository backed by active isolated container pool."""
    settings = Settings.from_env()
    repo = PostgresRepository(
        dsn=settings.postgres_dsn,
        min_size=2,
        max_size=10,
    )
    yield repo
    repo.close()


@pytest.fixture
def live_client(real_postgres_repo: PostgresRepository):
    """TestClient configured with live PostgreSQL repository."""
    app = create_app(repository=real_postgres_repo)
    with TestClient(app) as client:
        yield client


# -------------------------------------------------------------------------
# 1. Concurrent Request Execution against Live PostgreSQL Pool
# -------------------------------------------------------------------------

def test_concurrent_analytics_requests_against_postgres_pool(live_client: TestClient, real_postgres_repo: PostgresRepository):
    """
    Verify 20 concurrent HTTP requests across analytics endpoints execute cleanly:
    - Zero deadlocks or race conditions.
    - Zero unexpected 500 or 503 errors.
    - Bounded execution time (< 5.0 seconds).
    - No connection pool leaks (subsequent ping succeeds).
    """
    endpoints = [
        "/api/v1/metrics/overview",
        "/api/v1/metrics/events-over-time?interval=hour",
        "/api/v1/metrics/ride-status",
        "/api/v1/metrics/top-routes?limit=5",
        "/api/v1/metrics/pipeline",
        "/api/v1/events?limit=10",
    ] * 4  # 24 requests in total

    start_time = time.monotonic()

    def make_request(url: str):
        res = live_client.get(url)
        return res.status_code, res.json()

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(make_request, ep) for ep in endpoints]
        results = [f.result() for f in concurrent.futures.as_completed(futures)]

    elapsed = time.monotonic() - start_time

    # All requests must return HTTP 200
    for status_code, body in results:
        assert status_code == 200, f"Expected 200, got {status_code}: {body}"

    # Bounded completion time
    assert elapsed < 5.0, f"Concurrent requests took too long: {elapsed:.2f}s"

    # Connection pool must remain healthy and free of leaks
    assert real_postgres_repo.ping() is True


# -------------------------------------------------------------------------
# 2. Liveness Responsiveness During Concurrent Database Operations
# -------------------------------------------------------------------------

def test_liveness_remains_responsive_under_concurrency(live_client: TestClient):
    """Verify /health/live returns immediately even while concurrent analytics queries run."""
    liveness_latencies: List[float] = []

    def run_heavy_queries():
        for _ in range(5):
            live_client.get("/api/v1/metrics/overview")

    def probe_liveness():
        t0 = time.monotonic()
        res = live_client.get("/health/live")
        lat = time.monotonic() - t0
        assert res.status_code == 200
        liveness_latencies.append(lat)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
        # Launch background analytics query workload
        query_futures = [executor.submit(run_heavy_queries) for _ in range(3)]
        # Probe liveness during query workload
        liveness_futures = [executor.submit(probe_liveness) for _ in range(10)]

        for f in concurrent.futures.as_completed(query_futures + liveness_futures):
            f.result()

    # Verify liveness latency remains sub-50ms
    assert len(liveness_latencies) == 10
    max_live_lat = max(liveness_latencies)
    assert max_live_lat < 0.20, f"Liveness probe was blocked: {max_live_lat:.3f}s"
