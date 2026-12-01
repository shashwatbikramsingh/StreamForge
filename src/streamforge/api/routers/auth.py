"""
StreamForge — Authentication Session Router (Day 12 M4.1)
Provides cookie-based operator session login/logout and status introspection.
"""

from __future__ import annotations

from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel, Field

from streamforge.api.auth import (
    SESSION_COOKIE_NAME,
    AuthPrincipal,
    AuthService,
    get_auth_service,
    get_optional_principal,
    resolve_request_principal,
)
from streamforge.config.settings import Settings, get_settings

router = APIRouter(prefix="/auth", tags=["Authentication"])


class LoginRequest(BaseModel):
    """Operator interactive login payload."""

    username: str = Field(..., min_length=1, max_length=128)
    password: str = Field(..., min_length=1, max_length=256)


class LoginResponse(BaseModel):
    """Login response issuing HttpOnly session cookie plus short-lived token metadata."""

    authenticated: bool
    subject: str
    role: str
    scopes: List[str]
    expires_in: int
    token_type: str = "bearer"
    access_token: str


class SessionStatusResponse(BaseModel):
    """Safe session status introspection (never leaks secrets)."""

    auth_enabled: bool
    authenticated: bool
    subject: Optional[str] = None
    role: Optional[str] = None
    scopes: List[str] = Field(default_factory=list)


@router.get(
    "/session",
    response_model=SessionStatusResponse,
    summary="Inspect current session authentication status",
)
def get_session_status(
    request: Request,
    principal: Optional[AuthPrincipal] = Depends(get_optional_principal),
) -> SessionStatusResponse:
    """Return current session status without leaking credentials or triggering 401 noise."""
    settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
    if principal is None:
        return SessionStatusResponse(
            auth_enabled=settings.is_auth_enabled,
            authenticated=False,
        )
    return SessionStatusResponse(
        auth_enabled=settings.is_auth_enabled,
        authenticated=True,
        subject=principal.subject,
        role=principal.role,
        scopes=sorted(principal.scopes),
    )


@router.post(
    "/login",
    response_model=LoginResponse,
    summary="Authenticate interactive operator session",
)
def login(
    payload: LoginRequest,
    request: Request,
    response: Response,
    auth_service: AuthService = Depends(get_auth_service),
) -> LoginResponse:
    """Verify operator username/password and issue signed HttpOnly session cookie."""
    settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
    principal = auth_service.authenticate_user(payload.username, payload.password)
    if principal is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )

    token, _exp = auth_service.issue_token(principal)
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=token,
        max_age=settings.auth_session_ttl_seconds,
        httponly=True,
        samesite="lax",
        secure=bool(settings.auth_cookie_secure),
        path="/",
    )
    response.headers["Cache-Control"] = "no-store"

    return LoginResponse(
        authenticated=True,
        subject=principal.subject,
        role=principal.role,
        scopes=sorted(principal.scopes),
        expires_in=settings.auth_session_ttl_seconds,
        access_token=token,
    )


@router.post(
    "/logout",
    response_model=SessionStatusResponse,
    summary="Revoke current session token and clear cookie",
)
def logout(
    request: Request,
    response: Response,
    auth_service: AuthService = Depends(get_auth_service),
) -> SessionStatusResponse:
    """Revoke active JWT/session cookie and instruct browser to clear cookie."""
    settings: Settings = getattr(request.app.state, "settings", None) or get_settings()
    principal, _ = resolve_request_principal(request)
    if principal is not None and principal.token_jti:
        auth_service.revoke_token(principal.token_jti, principal.expires_at)

    response.delete_cookie(
        key=SESSION_COOKIE_NAME,
        path="/",
        httponly=True,
        samesite="lax",
        secure=bool(settings.auth_cookie_secure),
    )
    response.headers["Cache-Control"] = "no-store"
    return SessionStatusResponse(
        auth_enabled=settings.is_auth_enabled,
        authenticated=False,
    )
