"""
StreamForge — Day 12 M4 Security Hardening Unit Tests
Covers: AuthN, RBAC AuthZ, Cookie/JWT Sessions, Redis Rate Limiting,
Production Secrets Validation, TrustedHost, Strict CORS, and Security Headers.
"""

from __future__ import annotations

import concurrent.futures
import time
from typing import Any, Dict, List
from fastapi.testclient import TestClient
import jwt
import pytest

from streamforge.api import create_app
from streamforge.api.auth import hash_password
from streamforge.config.settings import Settings
from streamforge.storage.repository import InMemoryRepository

_STRONG_SECRET = "s3cure-pr0d-auth-signing-key-at-least-32-chars!"
_STRONG_DB_PW = "StrongDbPass!9876"
_STRONG_REDIS_PW = "StrongRedisPass!9876"


class FakeRedis:
    """Thread-safe in-memory Redis stub supporting eval Lua fixed-window rate limits & setex/exists."""

    def __init__(self, fail_on_eval: bool = False, fail_on_revocation: bool = False):
        import threading

        self._lock = threading.Lock()
        self._counters: Dict[str, int] = {}
        self._ttls: Dict[str, int] = {}
        self._kv: Dict[str, tuple[str, float]] = {}
        self.fail_on_eval = fail_on_eval
        self.fail_on_revocation = fail_on_revocation

    def eval(self, _script: str, _numkeys: int, key: str, window_ms: int):
        if self.fail_on_eval:
            raise ConnectionError("Simulated Redis outage")
        with self._lock:
            val = self._counters.get(key, 0) + 1
            self._counters[key] = val
            if val == 1:
                self._ttls[key] = int(window_ms)
            return [val, self._ttls[key]]

    def setex(self, key: str, ttl_seconds: int, value: str) -> bool:
        if self.fail_on_revocation:
            raise ConnectionError("Simulated Redis outage during revocation write")
        with self._lock:
            self._kv[key] = (value, time.time() + ttl_seconds)
            return True

    def exists(self, key: str) -> int:
        if self.fail_on_revocation:
            raise ConnectionError("Simulated Redis outage during revocation check")
        with self._lock:
            item = self._kv.get(key)
            if item is None:
                return 0
            _, expires_at = item
            if time.time() >= expires_at:
                del self._kv[key]
                return 0
            return 1


def _prod_settings(**overrides: Any) -> Settings:
    pw_hash = hash_password("OperatorPass!2026")
    base = dict(
        environment="production",
        postgres_user="streamforge_reader",
        postgres_password=_STRONG_DB_PW,
        api_cors_origins="https://dashboard.streamforge.example",
        api_allowed_hosts="api.streamforge.example,testserver",
        auth_enabled=True,
        api_auth_secret=_STRONG_SECRET,
        api_keys="limited-svc:key-limited-secret:limited,viewer-svc:key-viewer-secret:viewer,admin-svc:key-admin-secret:admin",
        auth_users=f"operator:{pw_hash}:analyst",
        rate_limit_enabled=True,
        rate_limit_requests=20,
        rate_limit_window_seconds=60,
        rate_limit_auth_requests=5,
        rate_limit_failure_policy="fail_closed",
        redis_password=_STRONG_REDIS_PW,
    )
    base.update(overrides)
    return Settings(**base)


# -----------------------------------------------------------------------------
# 1. Authentication & RBAC Authorization
# -----------------------------------------------------------------------------

def test_unauthenticated_requests_rejected_while_liveness_stays_public():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    app = create_app(settings=_prod_settings(), repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        # Liveness probes stay public
        assert client.get("/health").status_code == 200
        assert client.get("/health/live").status_code == 200

        # Readiness probe stays reachable for orchestrators but redacts detail in production
        ready_res = client.get("/health/ready")
        assert ready_res.status_code == 200
        assert ready_res.json()["detail"] is None

        # Protected routes return 401 with WWW-Authenticate header
        for path in ("/api/v1/metrics/overview", "/api/v1/events", "/api/v1/events/recent"):
            res = client.get(path)
            assert res.status_code == 401
            assert res.headers.get("www-authenticate") == "Bearer"


def test_invalid_api_key_and_tampered_or_expired_jwt_rejected():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    app = create_app(settings=_prod_settings(), repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        # Bad API key
        assert client.get("/api/v1/metrics/overview", headers={"X-API-Key": "wrong-key"}).status_code == 401

        # Tampered JWT signature
        forged = jwt.encode(
            {"sub": "attacker", "role": "admin", "iat": int(time.time()), "exp": int(time.time()) + 300, "jti": "1"},
            "wrong-signing-key-000000000000000000000",
            algorithm="HS256",
        )
        assert client.get("/api/v1/events", headers={"Authorization": f"Bearer {forged}"}).status_code == 401

        # Expired JWT
        expired = jwt.encode(
            {"sub": "user:operator", "role": "admin", "iat": 1000, "exp": 1001, "jti": "2"},
            _STRONG_SECRET,
            algorithm="HS256",
        )
        assert client.get("/api/v1/events", headers={"Authorization": f"Bearer {expired}"}).status_code == 401


def test_rbac_role_scopes_enforce_403_forbidden():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    app = create_app(settings=_prod_settings(), repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        # Limited role -> readiness detail allowed, analytics & events forbidden (403)
        r_ready = client.get("/health/ready", headers={"X-API-Key": "key-limited-secret"})
        assert r_ready.status_code == 200
        assert r_ready.json()["detail"] is not None
        assert client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-limited-secret"}).status_code == 403
        assert client.get("/api/v1/events", headers={"X-API-Key": "key-limited-secret"}).status_code == 403

        # Viewer role -> analytics allowed (200), raw events forbidden (403)
        assert client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-viewer-secret"}).status_code == 200
        assert client.get("/api/v1/events", headers={"X-API-Key": "key-viewer-secret"}).status_code == 403
        assert client.get("/api/v1/events/recent", headers={"X-API-Key": "key-viewer-secret"}).status_code == 403

        # Admin role -> both allowed (200)
        assert client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-admin-secret"}).status_code == 200
        assert client.get("/api/v1/events", headers={"X-API-Key": "key-admin-secret"}).status_code == 200


def test_interactive_login_cookie_session_and_logout_revocation():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    app = create_app(settings=_prod_settings(), repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        # Session initially unauthenticated (200 safe status check)
        s0 = client.get("/api/v1/auth/session")
        assert s0.status_code == 200
        assert s0.json()["auth_enabled"] is True
        assert s0.json()["authenticated"] is False

        # Wrong password rejected
        bad = client.post("/api/v1/auth/login", json={"username": "operator", "password": "wrong"})
        assert bad.status_code == 401

        # Valid login issues HttpOnly + Secure + SameSite=lax cookie + bearer token
        good = client.post(
            "/api/v1/auth/login",
            json={"username": "operator", "password": "OperatorPass!2026"},
            headers={"Origin": "https://dashboard.streamforge.example"},
        )
        assert good.status_code == 200
        data = good.json()
        assert data["authenticated"] is True
        assert data["role"] == "analyst"
        token = data["access_token"]
        set_cookie_hdr = good.headers.get("set-cookie", "").lower()
        assert "httponly" in set_cookie_hdr
        assert "samesite=lax" in set_cookie_hdr
        assert "secure" in set_cookie_hdr

        # Cookie automatically authenticates protected analytics & events routes
        assert client.get("/api/v1/events").status_code == 200

        # Cookie-authenticated state-changing CSRF checks:
        # 1) Untrusted Origin rejected -> 403
        assert (
            client.post("/api/v1/auth/logout", headers={"Origin": "https://evil.attacker.example"}).status_code
            == 403
        )
        # 2) Origin: null rejected -> 403
        assert client.post("/api/v1/auth/logout", headers={"Origin": "null"}).status_code == 403
        # 3) Untrusted Referer rejected -> 403
        assert (
            client.post(
                "/api/v1/auth/logout",
                headers={"Referer": "https://evil.attacker.example/exploit.html"},
            ).status_code
            == 403
        )
        # 4) Cookie request missing Origin, Referer, and custom header in production rejected -> 403
        assert client.post("/api/v1/auth/logout").status_code == 403

        # Valid Origin revokes JTI in Redis and clears cookie -> 200
        out = client.post(
            "/api/v1/auth/logout",
            headers={"Origin": "https://dashboard.streamforge.example"},
        )
        assert out.status_code == 200
        assert out.json()["authenticated"] is False

        # Old bearer token is now revoked and rejected even before expiry
        replay = client.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"})
        assert replay.status_code == 401


def test_jwt_revocation_fail_closed_in_staging_and_production():
    repo = InMemoryRepository()
    working_redis = FakeRedis()
    prod_settings = _prod_settings(rate_limit_enabled=False)
    app_ok = create_app(settings=prod_settings, repository=repo, redis_client=working_redis)

    with TestClient(app_ok, base_url="https://api.streamforge.example") as client_ok:
        login_res = client_ok.post(
            "/api/v1/auth/login",
            json={"username": "operator", "password": "OperatorPass!2026"},
        )
        assert login_res.status_code == 200
        token = login_res.json()["access_token"]

    # Outage on Redis in production -> fail closed (503) even if rate limiting is disabled
    broken_redis = FakeRedis(fail_on_revocation=True)
    app_outage = create_app(settings=prod_settings, repository=repo, redis_client=broken_redis)
    with TestClient(app_outage, base_url="https://api.streamforge.example") as client_outage:
        res = client_outage.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"})
        assert res.status_code == 503

        logout_res = client_outage.post(
            "/api/v1/auth/logout",
            headers={
                "Authorization": f"Bearer {token}",
                "Origin": "https://dashboard.streamforge.example",
            },
        )
        assert logout_res.status_code == 503

    # Missing / unreachable Redis client in staging -> also fails closed (503)
    staging_settings = Settings(
        environment="staging",
        auth_enabled=True,
        api_auth_secret=_STRONG_SECRET,
        auth_users=prod_settings.auth_users,
        api_allowed_hosts="api.streamforge.example,testserver",
        rate_limit_enabled=False,
        redis_host="127.0.0.1",
        redis_port=6399,
    )
    app_no_redis = create_app(settings=staging_settings, repository=repo, redis_client=None)
    with TestClient(app_no_redis, base_url="https://api.streamforge.example") as client_no_redis:
        assert (
            client_no_redis.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code
            == 503
        )

    # Development/test retains process-local fallback when Redis fails
    dev_settings = Settings(
        environment="development",
        auth_enabled=True,
        api_auth_secret=_STRONG_SECRET,
        auth_users=prod_settings.auth_users,
        rate_limit_enabled=False,
    )
    app_dev = create_app(settings=dev_settings, repository=repo, redis_client=broken_redis)
    with TestClient(app_dev) as client_dev:
        dev_login = client_dev.post(
            "/api/v1/auth/login",
            json={"username": "operator", "password": "OperatorPass!2026"},
        )
        assert dev_login.status_code == 200
        dev_token = dev_login.json()["access_token"]
        assert client_dev.get("/api/v1/events", headers={"Authorization": f"Bearer {dev_token}"}).status_code == 200
        assert (
            client_dev.post(
                "/api/v1/auth/logout",
                headers={"X-Requested-With": "StreamForgeUI"},
            ).status_code
            == 200
        )
        assert client_dev.get("/api/v1/events", headers={"Authorization": f"Bearer {dev_token}"}).status_code == 401


def test_multi_instance_jwt_revocation_consistency():
    shared_redis = FakeRedis()
    settings = _prod_settings()
    instance_a = create_app(settings=settings, repository=InMemoryRepository(), redis_client=shared_redis)
    instance_b = create_app(settings=settings, repository=InMemoryRepository(), redis_client=shared_redis)

    with (
        TestClient(instance_a, base_url="https://api.streamforge.example") as client_a,
        TestClient(instance_b, base_url="https://api.streamforge.example") as client_b,
    ):
        login_res = client_a.post(
            "/api/v1/auth/login",
            json={"username": "operator", "password": "OperatorPass!2026"},
        )
        assert login_res.status_code == 200
        token = login_res.json()["access_token"]

        # Valid across instance B before logout
        assert client_b.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 200

        # Logout on instance A persists revocation to Redis
        out_res = client_a.post(
            "/api/v1/auth/logout",
            headers={"X-Requested-With": "StreamForgeUI"},
        )
        assert out_res.status_code == 200

        # Instance B immediately rejects the revoked token
        assert client_b.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 401

        # If Redis subsequently fails, instance B rejects with 503 (never falls back to empty local cache)
        shared_redis.fail_on_eval = True
        shared_redis.fail_on_revocation = True
        assert client_b.get("/api/v1/events", headers={"Authorization": f"Bearer {token}"}).status_code == 503


# -----------------------------------------------------------------------------
# 2. Redis Distributed Rate Limiting
# -----------------------------------------------------------------------------

def test_rate_limiting_enforces_429_and_retry_after_and_exempts_health():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    settings = _prod_settings(rate_limit_requests=3, rate_limit_window_seconds=60)
    app = create_app(settings=settings, repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        headers = {"X-API-Key": "key-viewer-secret"}

        for expected_rem in ("2", "1", "0"):
            res = client.get("/api/v1/metrics/overview", headers=headers)
            assert res.status_code == 200
            assert res.headers["x-ratelimit-limit"] == "3"
            assert res.headers["x-ratelimit-remaining"] == expected_rem
            assert int(res.headers["x-ratelimit-reset"]) > 0

        # 4th request exceeds quota -> 429 + Retry-After
        throttled = client.get("/api/v1/metrics/overview", headers=headers)
        assert throttled.status_code == 429
        assert throttled.json()["error"] == "Too Many Requests"
        assert int(throttled.headers["retry-after"]) >= 1
        assert throttled.headers["x-ratelimit-remaining"] == "0"

        # Different authenticated identity has its own isolated quota
        other = client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-admin-secret"})
        assert other.status_code == 200

        # Health endpoints remain exempt
        for _ in range(5):
            assert client.get("/health/live").status_code == 200
            assert client.get("/health/ready").status_code == 200


def test_rate_limit_concurrent_requests_enforce_exact_quota():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    settings = _prod_settings(rate_limit_requests=5, rate_limit_window_seconds=60)
    app = create_app(settings=settings, repository=repo, redis_client=fake_redis)

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        def call_api(_):
            return client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-viewer-secret"}).status_code

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            codes: List[int] = list(pool.map(call_api, range(12)))

        assert codes.count(200) == 5
        assert codes.count(429) == 7


def test_rate_limit_failure_policies_fail_closed_and_fail_open():
    repo = InMemoryRepository()
    broken_redis = FakeRedis(fail_on_eval=True)

    # Production fail-closed -> 503
    app_closed = create_app(
        settings=_prod_settings(rate_limit_failure_policy="fail_closed"),
        repository=repo,
        redis_client=broken_redis,
    )
    with TestClient(app_closed, base_url="https://api.streamforge.example") as client:
        res = client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-viewer-secret"})
        assert res.status_code == 503

    # Explicit fail-open (staging/dev) -> allows through
    app_open = create_app(
        settings=Settings(
            environment="staging",
            rate_limit_enabled=True,
            rate_limit_failure_policy="fail_open",
            api_keys="viewer-svc:key-viewer-secret:viewer",
        ),
        repository=repo,
        redis_client=broken_redis,
    )
    with TestClient(app_open) as client:
        res = client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-viewer-secret"})
        assert res.status_code == 200


# -----------------------------------------------------------------------------
# 3. Security Middleware, Host Attacks, Docs Restriction & Secrets Validation
# -----------------------------------------------------------------------------

def test_production_disables_docs_rejects_bad_host_and_sets_security_headers():
    repo = InMemoryRepository()
    fake_redis = FakeRedis()
    app = create_app(settings=_prod_settings(), repository=repo, redis_client=fake_redis)

    assert app.docs_url is None
    assert app.redoc_url is None
    assert app.openapi_url is None

    with TestClient(app, base_url="https://api.streamforge.example") as client:
        assert client.get("/docs").status_code == 404
        assert client.get("/openapi.json").status_code == 404

        res = client.get("/api/v1/metrics/overview", headers={"X-API-Key": "key-viewer-secret"})
        assert res.status_code == 200
        assert res.headers["x-content-type-options"] == "nosniff"
        assert res.headers["x-frame-options"] == "DENY"
        assert res.headers["referrer-policy"] == "strict-origin-when-cross-origin"
        assert res.headers["cache-control"] == "no-store"
        assert "max-age=31536000" in res.headers["strict-transport-security"]

        # Host-header attack rejected
        bad_host = client.get("/health/live", headers={"Host": "evil.attacker.com"})
        assert bad_host.status_code == 400


def test_production_settings_fail_fast_on_weak_or_unsafe_config(monkeypatch):
    # 1. Superuser postgres rejected in prod
    with pytest.raises(ValueError, match="postgres"):
        _prod_settings(postgres_user="postgres")

    # 2. Weak DB password rejected in prod
    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        _prod_settings(postgres_password="postgres")

    # 3. Auth disabled rejected in prod
    with pytest.raises(ValueError, match="AUTH_ENABLED"):
        _prod_settings(auth_enabled=False)

    # 4. Short signing secret rejected in prod
    with pytest.raises(ValueError, match="API_AUTH_SECRET"):
        _prod_settings(api_auth_secret="short")

    # 5. Wildcard / insecure CORS rejected in prod
    with pytest.raises(ValueError, match="CORS_ORIGINS"):
        _prod_settings(api_cors_origins="*")
    with pytest.raises(ValueError, match="CORS_ORIGINS"):
        _prod_settings(api_cors_origins="http://localhost:5173")

    # 6. Wildcard Host header rejected in prod
    with pytest.raises(ValueError, match="API_ALLOWED_HOSTS"):
        _prod_settings(api_allowed_hosts="*")

    # 7. Weak Redis password rejected in prod
    with pytest.raises(ValueError, match="REDIS_PASSWORD"):
        _prod_settings(redis_password="")

    # 8. Conflicting STREAMFORGE_ENV vs API_ENVIRONMENT rejected
    monkeypatch.setenv("STREAMFORGE_ENV", "production")
    monkeypatch.setenv("API_ENVIRONMENT", "development")
    with pytest.raises(ValueError, match="Conflicting environment variables"):
        Settings.from_env()
    monkeypatch.delenv("STREAMFORGE_ENV", raising=False)
    monkeypatch.delenv("API_ENVIRONMENT", raising=False)

    # 9. Invalid DATABASE_URL scheme rejected
    monkeypatch.setenv("DATABASE_URL", "mysql://user:pw@host:3306/db")
    with pytest.raises(ValueError, match="Invalid DATABASE_URL scheme"):
        Settings.from_env()
    monkeypatch.delenv("DATABASE_URL", raising=False)

    # 10. Secret masking in str/repr
    s = _prod_settings()
    text = repr(s)
    assert _STRONG_DB_PW not in text
    assert _STRONG_SECRET not in text
    assert _STRONG_REDIS_PW not in text
    assert "key-admin-secret" not in text

    # 11. Scoped service_role allows consumer/producer prod boot without HTTP secrets,
    #     while still enforcing DB least-privilege/password for consumer
    with pytest.raises(ValueError, match="POSTGRES_USER"):
        Settings(
            environment="production",
            service_role="consumer",
            postgres_user="postgres",
            postgres_password=_STRONG_DB_PW,
        )
    consumer_ok = Settings(
        environment="production",
        service_role="consumer",
        postgres_user="streamforge_writer",
        postgres_password=_STRONG_DB_PW,
    )
    assert consumer_ok.service_role == "consumer"
    producer_ok = Settings(environment="production", service_role="producer")
    assert producer_ok.service_role == "producer"
