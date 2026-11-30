"""
StreamForge â€” Milestone 1: API Foundation Unit Tests
Specification: streamforge_docs/api.md and streamforge_docs/RULES.md
"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock
import pytest
from fastapi import APIRouter, Depends, HTTPException
from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.api.dependencies import get_app_settings, get_repository
from streamforge.config.settings import Settings
from streamforge.storage.repository import InMemoryRepository


@pytest.fixture
def test_settings() -> Settings:
    return Settings(
        environment="test",
        api_cors_origins="http://localhost:5173,http://localhost:3000",
    )


@pytest.fixture
def mock_repo() -> MagicMock:
    repo = MagicMock(spec=InMemoryRepository)
    repo.ping.return_value = True
    return repo


@pytest.fixture
def client(test_settings: Settings, mock_repo: MagicMock) -> TestClient:
    app = create_app(settings=test_settings, repository=mock_repo)
    with TestClient(app) as test_client:
        yield test_client


# -------------------------------------------------------------------------
# 1. Application Factory & Configuration
# -------------------------------------------------------------------------

def test_app_factory_creates_app_with_metadata(test_settings: Settings):
    app = create_app(settings=test_settings)
    assert app.title == "StreamForge Analytics API"
    assert app.version == "0.1.0"
    assert app.docs_url == "/docs"
    assert app.redoc_url == "/redoc"
    assert app.openapi_url == "/openapi.json"


# -------------------------------------------------------------------------
# 2. Health & Liveness Endpoints
# -------------------------------------------------------------------------

def test_health_general_endpoint(client: TestClient):
    """Verify GET /health returns 200 OK with valid liveness payload."""
    res = client.get("/health")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "ok"
    assert data["service"] == "streamforge-analytics-api"
    assert "timestamp" in data
    # Parse timestamp to ensure valid ISO-8601
    ts = datetime.fromisoformat(data["timestamp"])
    assert ts.tzinfo is not None


def test_health_live_endpoint(client: TestClient):
    """Verify GET /health/live returns 200 OK for orchestration."""
    res = client.get("/health/live")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "ok"
    assert data["service"] == "streamforge-analytics-api"


# -------------------------------------------------------------------------
# 3. Readiness Probe & Failure Handling (HTTP 503)
# -------------------------------------------------------------------------

def test_health_ready_healthy(client: TestClient, mock_repo: MagicMock):
    """Verify GET /health/ready returns 200 OK when storage is healthy."""
    mock_repo.ping.return_value = True
    res = client.get("/health/ready")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "ready"
    assert data["database"] == "connected"
    assert data["service"] == "streamforge-analytics-api"
    mock_repo.ping.assert_called_once()


def test_health_ready_degraded_returns_503(client: TestClient, mock_repo: MagicMock):
    """Verify GET /health/ready returns 503 Service Unavailable when storage ping fails."""
    mock_repo.ping.return_value = False
    res = client.get("/health/ready")
    assert res.status_code == 503
    data = res.json()
    assert data["status"] == "degraded"
    assert data["database"] == "disconnected"
    assert "detail" in data


def test_liveness_remains_healthy_when_readiness_is_degraded(client: TestClient, mock_repo: MagicMock):
    """
    Mandatory correction 5: Readiness must be independent from liveness.
    When database is down, readiness returns 503, but liveness must still return 200!
    """
    mock_repo.ping.return_value = False
    ready_res = client.get("/health/ready")
    assert ready_res.status_code == 503

    live_res = client.get("/health/live")
    assert live_res.status_code == 200
    assert live_res.json()["status"] == "ok"


def test_health_ready_handles_unexpected_storage_exception(client: TestClient, mock_repo: MagicMock):
    """Verify that an exception raised by repo.ping() degrades safely to 503 rather than crashing."""
    mock_repo.ping.side_effect = RuntimeError("Database connection timed out")
    res = client.get("/health/ready")
    assert res.status_code == 503
    data = res.json()
    assert data["status"] == "degraded"
    assert data["database"] == "disconnected"


# -------------------------------------------------------------------------
# 4. Application Lifecycle Ownership (Mandatory Correction 4)
# -------------------------------------------------------------------------

def test_lifecycle_does_not_close_pre_injected_repository(test_settings: Settings):
    """
    Application must NOT close an externally injected repository.
    """
    external_repo = MagicMock()
    app = create_app(settings=test_settings, repository=external_repo)

    with TestClient(app):
        # Inside running app
        assert app.state.owns_repository is False

    # After lifespan shutdown
    external_repo.close.assert_not_called()


def test_lifecycle_closes_application_owned_repository(test_settings: Settings):
    """
    Application MUST close repository instances that it created itself.
    """
    app = create_app(settings=test_settings)
    assert app.state.owns_repository is True

    owned_repo_mock = MagicMock()
    with TestClient(app):
        # Simulate app created repository during lifespan
        app.state.repository = owned_repo_mock
        app.state.owns_repository = True

    # After lifespan shutdown
    owned_repo_mock.close.assert_called_once()


# -------------------------------------------------------------------------
# 5. Dependency Overrides
# -------------------------------------------------------------------------

def test_dependency_override_works(test_settings: Settings):
    """Verify FastAPI dependency overrides work cleanly for testing."""
    custom_repo = MagicMock(spec=InMemoryRepository)
    custom_repo.ping.return_value = True

    app = create_app(settings=test_settings)
    app.dependency_overrides[get_repository] = lambda: custom_repo

    with TestClient(app) as test_client:
        res = test_client.get("/health/ready")
        assert res.status_code == 200
        assert res.json()["database"] == "connected"
        custom_repo.ping.assert_called_once()


# -------------------------------------------------------------------------
# 6. Structured Error Handling
# -------------------------------------------------------------------------

def test_error_handler_404_not_found(client: TestClient):
    """Verify 404 returns unified ErrorResponse structure."""
    res = client.get("/non_existent_endpoint_xyz")
    assert res.status_code == 404
    data = res.json()
    assert data["error"] == "Not Found"
    assert data["status_code"] == 404
    assert "timestamp" in data
    assert "detail" in data


def test_error_handler_500_internal_error(test_settings: Settings):
    """Verify unhandled internal exceptions return clean 500 without leaking stack traces."""
    app = create_app(settings=test_settings)
    faulty_router = APIRouter()

    @faulty_router.get("/test/broken")
    def broken_route():
        raise ValueError("Sensitive internal database driver exception: secret_password_123")

    app.include_router(faulty_router)

    with TestClient(app, raise_server_exceptions=False) as faulty_client:
        res = faulty_client.get("/test/broken")
        assert res.status_code == 500
        data = res.json()
        assert data["error"] == "Internal Server Error"
        assert data["status_code"] == 500
        # Check that sensitive raw error is NOT leaked to clients
        assert "secret_password_123" not in data["detail"]


# -------------------------------------------------------------------------
# 7. Secure CORS Configuration (Mandatory Correction 3)
# -------------------------------------------------------------------------

def test_cors_preflight_for_allowed_origin(client: TestClient):
    """Verify CORS preflight succeeds for allowed origin."""
    headers = {
        "Origin": "http://localhost:5173",
        "Access-Control-Request-Method": "GET",
    }
    res = client.options("/health", headers=headers)
    assert res.status_code == 200
    assert res.headers.get("access-control-allow-origin") == "http://localhost:5173"
    assert res.headers.get("access-control-allow-credentials") == "true"


def test_cors_disallows_credentials_on_wildcard():
    """Verify wildcard CORS disables credentials for security."""
    wildcard_settings = Settings(
        environment="test",
        api_cors_origins="*",
    )
    app = create_app(settings=wildcard_settings)
    with TestClient(app) as wildcard_client:
        headers = {
            "Origin": "http://evil.com",
            "Access-Control-Request-Method": "GET",
        }
        res = wildcard_client.options("/health", headers=headers)
        # Should not allow credentials when wildcard is present
        assert res.headers.get("access-control-allow-credentials") != "true"
