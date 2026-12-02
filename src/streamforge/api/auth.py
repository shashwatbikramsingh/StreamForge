"""
StreamForge — Authentication, Session Tokens & RBAC Authorization (Day 12 M4.1)

Supports:
- Constant-time server-side API keys (X-API-Key / Authorization: ApiKey ...)
- Short-lived HMAC-SHA256 JWT tokens (Authorization: Bearer ... or HttpOnly sf_session cookie)
- Scrypt password hashing for interactive dashboard operator accounts
- Role-based scope enforcement (limited, viewer, analyst, admin)
- Token revocation on logout (Redis-backed with in-memory fallback)
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import json
import logging
import secrets
import time
from typing import Any, Callable, Dict, FrozenSet, List, Literal, Optional

from fastapi import Depends, HTTPException, Request, status
import jwt

from streamforge.config.settings import Settings, get_settings
from streamforge.telemetry.metrics import get_metrics

logger = logging.getLogger("streamforge.api.auth")

SESSION_COOKIE_NAME = "sf_session"


class RevocationBackendUnavailableError(RuntimeError):
    """Raised when distributed JWT revocation cannot reach Redis in staging/production."""


ROLE_SCOPES: Dict[str, FrozenSet[str]] = {
    "limited": frozenset({"health:read"}),
    "viewer": frozenset({"health:read", "analytics:read"}),
    "analyst": frozenset({"health:read", "analytics:read", "events:read"}),
    "admin": frozenset({"health:read", "analytics:read", "events:read", "admin:read"}),
}


@dataclass(frozen=True)
class AuthPrincipal:
    """Authenticated caller identity and granted scopes."""

    subject: str
    role: str
    scopes: FrozenSet[str]
    auth_method: Literal["api_key", "bearer_jwt", "session_cookie", "anonymous_dev"]
    token_jti: Optional[str] = None
    expires_at: Optional[int] = None


@dataclass(frozen=True)
class _ApiKeyEntry:
    key_id: str
    secret: str
    role: str


@dataclass(frozen=True)
class _UserEntry:
    username: str
    password_spec: str
    role: str


def hash_password(password: str, salt: Optional[bytes] = None) -> str:
    """Hash a password using scrypt for safe storage in AUTH_USERS."""
    if not password:
        raise ValueError("Password must not be empty")
    salt_bytes = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt_bytes,
        n=16384,
        r=8,
        p=1,
        dklen=32,
    )
    return f"scrypt${salt_bytes.hex()}${digest.hex()}"


def verify_password(password: str, stored_spec: str, allow_plaintext: bool = True) -> bool:
    """Verify a candidate password against a scrypt hash or dev plaintext value."""
    if not password or not stored_spec:
        return False
    if stored_spec.startswith("scrypt$"):
        parts = stored_spec.split("$")
        if len(parts) != 3:
            return False
        _, salt_hex, expected_hex = parts
        try:
            salt_bytes = bytes.fromhex(salt_hex)
            expected_bytes = bytes.fromhex(expected_hex)
        except ValueError:
            return False
        derived = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt_bytes,
            n=16384,
            r=8,
            p=1,
            dklen=len(expected_bytes),
        )
        return hmac.compare_digest(derived, expected_bytes)

    if not allow_plaintext:
        return False
    return hmac.compare_digest(password.encode("utf-8"), stored_spec.encode("utf-8"))


def _parse_api_keys(raw: str) -> List[_ApiKeyEntry]:
    raw_s = raw.strip()
    if not raw_s:
        return []
    entries: List[_ApiKeyEntry] = []
    if raw_s.startswith("["):
        data = json.loads(raw_s)
        for item in data:
            role = str(item.get("role", "viewer")).lower()
            if role not in ROLE_SCOPES:
                raise ValueError(f"Unsupported API key role: '{role}'")
            entries.append(
                _ApiKeyEntry(
                    key_id=str(item["key_id"]),
                    secret=str(item["secret"]),
                    role=role,
                )
            )
        return entries

    for chunk in raw_s.split(","):
        part = chunk.strip()
        if not part:
            continue
        bits = part.split(":")
        if len(bits) != 3:
            raise ValueError(
                "API_KEYS entries must follow 'key_id:secret:role' format or JSON array."
            )
        key_id, secret_val, role = (b.strip() for b in bits)
        role_norm = role.lower()
        if role_norm not in ROLE_SCOPES:
            raise ValueError(f"Unsupported API key role: '{role_norm}'")
        if not key_id or not secret_val:
            raise ValueError("API key entry key_id and secret must be non-empty.")
        entries.append(_ApiKeyEntry(key_id=key_id, secret=secret_val, role=role_norm))
    return entries


def _parse_users(raw: str) -> Dict[str, _UserEntry]:
    raw_s = raw.strip()
    if not raw_s:
        return {}
    users: Dict[str, _UserEntry] = {}
    if raw_s.startswith("["):
        data = json.loads(raw_s)
        for item in data:
            role = str(item.get("role", "analyst")).lower()
            if role not in ROLE_SCOPES:
                raise ValueError(f"Unsupported user role: '{role}'")
            uname = str(item["username"]).strip()
            users[uname] = _UserEntry(
                username=uname,
                password_spec=str(item["password"]),
                role=role,
            )
        return users

    for chunk in raw_s.split(","):
        part = chunk.strip()
        if not part:
            continue
        bits = part.split(":")
        if len(bits) != 3:
            raise ValueError(
                "AUTH_USERS entries must follow 'username:password_or_scrypt:role' format or JSON array."
            )
        uname, pw_spec, role = (b.strip() for b in bits)
        role_norm = role.lower()
        if role_norm not in ROLE_SCOPES:
            raise ValueError(f"Unsupported user role: '{role_norm}'")
        if not uname or not pw_spec:
            raise ValueError("AUTH_USERS username and password must be non-empty.")
        users[uname] = _UserEntry(username=uname, password_spec=pw_spec, role=role_norm)
    return users


class AuthService:
    """Stateless/Redis-backed credential verification and token manager."""

    def __init__(self, settings: Settings, redis_client: Optional[Any] = None):
        self.settings = settings
        self.redis_client = redis_client
        self._api_keys = _parse_api_keys(settings.api_keys)
        self._users = _parse_users(settings.auth_users)
        self._revoked_jtis: Dict[str, int] = {}

    @property
    def requires_distributed_revocation(self) -> bool:
        """Staging and production must never rely on process-local revocation."""
        return self.settings.environment in ("staging", "production")

    def authenticate_api_key(self, raw_key: str) -> Optional[AuthPrincipal]:
        """Verify an API key using constant-time comparison across all entries."""
        matched: Optional[_ApiKeyEntry] = None
        for entry in self._api_keys:
            if hmac.compare_digest(raw_key.encode("utf-8"), entry.secret.encode("utf-8")):
                matched = entry
        if matched is None:
            return None
        return AuthPrincipal(
            subject=f"key:{matched.key_id}",
            role=matched.role,
            scopes=ROLE_SCOPES[matched.role],
            auth_method="api_key",
        )

    def authenticate_user(self, username: str, password: str) -> Optional[AuthPrincipal]:
        """Authenticate an interactive dashboard user."""
        entry = self._users.get(username.strip())
        if entry is None:
            # Perform dummy hash verification to reduce username-enumeration timing signal
            verify_password(password, hash_password("dummy-nonmatching-password"))
            return None

        allow_plaintext = self.settings.environment != "production"
        if not verify_password(password, entry.password_spec, allow_plaintext=allow_plaintext):
            return None

        return AuthPrincipal(
            subject=f"user:{entry.username}",
            role=entry.role,
            scopes=ROLE_SCOPES[entry.role],
            auth_method="session_cookie",
        )

    def issue_token(self, principal: AuthPrincipal) -> tuple[str, int]:
        """Issue a signed HS256 JWT token for session or bearer usage."""
        if not self.settings.api_auth_secret:
            raise RuntimeError("api_auth_secret is not configured")
        now = int(time.time())
        exp = now + int(self.settings.auth_session_ttl_seconds)
        jti = secrets.token_urlsafe(16)
        payload = {
            "sub": principal.subject,
            "role": principal.role,
            "iat": now,
            "exp": exp,
            "jti": jti,
        }
        token = jwt.encode(payload, self.settings.api_auth_secret, algorithm="HS256")
        return token, exp

    def revoke_token(self, jti: Optional[str], exp: Optional[int] = None) -> None:
        """Revoke a JWT/session token ID until its expiration."""
        if not jti:
            return
        now = int(time.time())
        ttl = max(60, (exp - now) if exp else self.settings.auth_session_ttl_seconds)
        metrics = get_metrics()

        if self.requires_distributed_revocation:
            if self.redis_client is None:
                metrics.redis_operations_total.labels(operation="revocation_write", status="error").inc()
                raise RevocationBackendUnavailableError(
                    "Distributed token revocation backend unavailable: Redis client is not initialized."
                )
            t0 = time.perf_counter()
            try:
                self.redis_client.setex(f"sf:revoked:{jti}", ttl, "1")
                metrics.redis_operations_total.labels(operation="revocation_write", status="ok").inc()
                metrics.redis_operation_duration_seconds.labels(operation="revocation_write").observe(
                    max(0.0, time.perf_counter() - t0)
                )
            except Exception as exc:
                metrics.redis_operations_total.labels(operation="revocation_write", status="error").inc()
                metrics.redis_operation_duration_seconds.labels(operation="revocation_write").observe(
                    max(0.0, time.perf_counter() - t0)
                )
                logger.error("Failed to record token revocation in Redis (%s): %s", self.settings.environment, exc)
                raise RevocationBackendUnavailableError(
                    "Distributed token revocation backend unavailable."
                ) from exc
            return

        # Development/test fallback: process-local revocation plus best-effort Redis write
        self._revoked_jtis[jti] = now + ttl
        if self.redis_client is not None:
            t0 = time.perf_counter()
            try:
                self.redis_client.setex(f"sf:revoked:{jti}", ttl, "1")
                metrics.redis_operations_total.labels(operation="revocation_write", status="ok").inc()
                metrics.redis_operation_duration_seconds.labels(operation="revocation_write").observe(
                    max(0.0, time.perf_counter() - t0)
                )
            except Exception as exc:
                metrics.redis_operations_total.labels(operation="revocation_write", status="error").inc()
                logger.warning("Failed to record token revocation in Redis (dev/test fallback active): %s", exc)

    def _is_revoked(self, jti: str) -> bool:
        metrics = get_metrics()
        if self.requires_distributed_revocation:
            if self.redis_client is None:
                metrics.redis_operations_total.labels(operation="revocation_check", status="error").inc()
                raise RevocationBackendUnavailableError(
                    "Distributed token revocation check unavailable: Redis client is not initialized."
                )
            t0 = time.perf_counter()
            try:
                revoked = bool(self.redis_client.exists(f"sf:revoked:{jti}"))
                metrics.redis_operations_total.labels(operation="revocation_check", status="ok").inc()
                metrics.redis_operation_duration_seconds.labels(operation="revocation_check").observe(
                    max(0.0, time.perf_counter() - t0)
                )
                return revoked
            except Exception as exc:
                metrics.redis_operations_total.labels(operation="revocation_check", status="error").inc()
                metrics.redis_operation_duration_seconds.labels(operation="revocation_check").observe(
                    max(0.0, time.perf_counter() - t0)
                )
                logger.error("Redis revocation lookup failed in %s: %s", self.settings.environment, exc)
                raise RevocationBackendUnavailableError(
                    "Distributed token revocation check unavailable."
                ) from exc

        now = int(time.time())
        # Prune expired in-memory revocations (development/test only)
        expired = [k for k, v in self._revoked_jtis.items() if v <= now]
        for k in expired:
            del self._revoked_jtis[k]
        if jti in self._revoked_jtis:
            return True
        if self.redis_client is not None:
            t0 = time.perf_counter()
            try:
                revoked = bool(self.redis_client.exists(f"sf:revoked:{jti}"))
                metrics.redis_operations_total.labels(operation="revocation_check", status="ok").inc()
                return revoked
            except Exception as exc:
                metrics.redis_operations_total.labels(operation="revocation_check", status="error").inc()
                logger.warning("Redis revocation lookup failed in %s: %s", self.settings.environment, exc)
        return False

    def verify_token(
        self,
        token: str,
        auth_method: Literal["bearer_jwt", "session_cookie"],
    ) -> Optional[AuthPrincipal]:
        """Verify JWT signature, expiry, role, and revocation status."""
        if not self.settings.api_auth_secret or not token:
            return None
        try:
            decoded = jwt.decode(
                token,
                self.settings.api_auth_secret,
                algorithms=["HS256"],
                options={"require": ["sub", "role", "exp", "iat", "jti"]},
            )
        except jwt.PyJWTError:
            return None

        role = str(decoded.get("role", "")).lower()
        if role not in ROLE_SCOPES:
            return None
        jti = str(decoded.get("jti", ""))
        if not jti or self._is_revoked(jti):
            return None

        return AuthPrincipal(
            subject=str(decoded["sub"]),
            role=role,
            scopes=ROLE_SCOPES[role],
            auth_method=auth_method,
            token_jti=jti,
            expires_at=int(decoded["exp"]),
        )


def get_auth_service(request: Request) -> AuthService:
    """Retrieve or lazily construct the application-scoped AuthService."""
    service = getattr(request.app.state, "auth_service", None)
    if service is None:
        settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
        redis_client = getattr(request.app.state, "redis_client", None)
        service = AuthService(settings=settings, redis_client=redis_client)
        request.app.state.auth_service = service
    return service


def resolve_request_principal(request: Request) -> tuple[Optional[AuthPrincipal], bool]:
    """
    Attempt to extract and verify caller credentials from the request.

    Returns `(principal, credentials_supplied)`.
    Checks `X-API-Key`, `Authorization: ApiKey ...`, `Authorization: Bearer ...`,
    and `sf_session` HttpOnly cookie.
    """
    auth_service = get_auth_service(request)

    api_key_header = request.headers.get("x-api-key")
    auth_header = request.headers.get("authorization", "")

    if api_key_header:
        return auth_service.authenticate_api_key(api_key_header.strip()), True

    if auth_header:
        parts = auth_header.strip().split(" ", 1)
        if len(parts) == 2:
            scheme, credential = parts[0].lower(), parts[1].strip()
            if scheme == "apikey":
                return auth_service.authenticate_api_key(credential), True
            if scheme == "bearer":
                return auth_service.verify_token(credential, auth_method="bearer_jwt"), True
        return None, True

    cookie_token = request.cookies.get(SESSION_COOKIE_NAME)
    if cookie_token:
        return auth_service.verify_token(cookie_token.strip(), auth_method="session_cookie"), True

    return None, False


def get_optional_principal(request: Request) -> Optional[AuthPrincipal]:
    """Dependency returning authenticated principal if present, or dev anonymous when auth disabled."""
    settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
    if not settings.is_auth_enabled:
        return AuthPrincipal(
            subject="dev-anonymous",
            role="admin",
            scopes=ROLE_SCOPES["admin"],
            auth_method="anonymous_dev",
        )
    principal, _ = resolve_request_principal(request)
    if principal is not None:
        request.state.auth_principal = principal
    return principal


def require_scope(required_scope: str) -> Callable[[Request], AuthPrincipal]:
    """FastAPI dependency factory enforcing authentication and RBAC scope authorization."""

    def _dependency(request: Request) -> AuthPrincipal:
        settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
        if not settings.is_auth_enabled:
            principal = AuthPrincipal(
                subject="dev-anonymous",
                role="admin",
                scopes=ROLE_SCOPES["admin"],
                auth_method="anonymous_dev",
            )
            request.state.auth_principal = principal
            return principal

        principal, supplied = resolve_request_principal(request)
        if not supplied:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Authentication required",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if principal is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or expired credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )

        if required_scope not in principal.scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Forbidden: missing required scope '{required_scope}'",
            )

        request.state.auth_principal = principal
        return principal

    return _dependency
