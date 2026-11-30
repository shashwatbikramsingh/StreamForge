"""
StreamForge â€” Health & Error API Schemas
Specification: streamforge_docs/api.md and streamforge_docs/RULES.md
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Optional
from pydantic import BaseModel, Field


class HealthStatus(BaseModel):
    """Liveness probe response model."""
    status: str = Field(default="ok", description="Process liveness state ('ok')")
    service: str = Field(default="streamforge-analytics-api", description="Service identifier")
    timestamp: datetime = Field(description="Current UTC timestamp")


class ReadinessStatus(BaseModel):
    """Readiness probe response model verifying external infrastructure dependencies."""
    status: str = Field(description="Readiness state ('ready' or 'degraded')")
    service: str = Field(default="streamforge-analytics-api", description="Service identifier")
    database: str = Field(description="Database connectivity state ('connected' or 'disconnected')")
    timestamp: datetime = Field(description="Current UTC timestamp")
    detail: Optional[str] = Field(default=None, description="Optional diagnostic message (safe, no secrets)")


class ErrorResponse(BaseModel):
    """Standardized API error response format across all endpoints."""
    error: str = Field(description="Short error classification")
    detail: Any = Field(description="Descriptive error detail or validation breakdown")
    status_code: int = Field(description="HTTP status code")
    timestamp: datetime = Field(description="UTC timestamp of error occurrence")
