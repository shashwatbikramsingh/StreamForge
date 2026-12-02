"""
StreamForge — Centralized Settings & Environment Validation
Specification: streamforge_docs/architecture.md, RULES.md, ADR 0001, and Day 12 M4 Security
"""

from __future__ import annotations

import os
from pathlib import Path
import secrets
from typing import Any, Dict, List, Literal, Optional
from urllib.parse import quote_plus, urlparse

from pydantic import BaseModel, Field, field_validator, model_validator

_WEAK_PASSWORDS = frozenset(
    {
        "",
        "postgres",
        "password",
        "admin",
        "root",
        "changeme",
        "secret",
        "streamforge",
        "123456",
        "test",
    }
)


def _read_env_or_file(var_name: str, default: Optional[str] = None) -> Optional[str]:
    """Read an environment variable or its `<VAR>_FILE` Docker secret counterpart."""
    file_path = os.getenv(f"{var_name}_FILE")
    if file_path:
        path = Path(file_path)
        if not path.is_file():
            raise ValueError(f"Secret file for {var_name}_FILE does not exist: {file_path}")
        return path.read_text(encoding="utf-8").strip()
    return os.getenv(var_name, default)


def _parse_bool(raw: Optional[str]) -> Optional[bool]:
    if raw is None or raw == "":
        return None
    val = raw.strip().lower()
    if val in ("true", "1", "yes", "on"):
        return True
    if val in ("false", "0", "no", "off"):
        return False
    raise ValueError(f"Invalid boolean environment value: '{raw}'")


def _validate_database_url(db_url: str) -> Any:
    """Validate PostgreSQL connection URI structure."""
    parsed = urlparse(db_url)
    if parsed.scheme not in ("postgresql", "postgres"):
        raise ValueError(
            f"Invalid DATABASE_URL scheme '{parsed.scheme}'; expected 'postgresql' or 'postgres'."
        )
    if not parsed.hostname:
        raise ValueError("Invalid DATABASE_URL: missing hostname.")
    if not parsed.path or not parsed.path.lstrip("/"):
        raise ValueError("Invalid DATABASE_URL: missing database name.")
    return parsed


class Settings(BaseModel):
    """
    Typed centralized settings with fail-fast production security validation
    and secret redaction.
    """

    # Environment
    environment: str = Field(
        default="development",
        description="Runtime environment (development, test, staging, production)",
    )
    service_role: Literal["all", "api", "consumer", "producer"] = Field(
        default="all",
        description="Runtime service profile for scoped fail-fast production secret validation",
    )
    log_level: str = Field(default="INFO", description="Standard logging level")

    # Kafka Broker Configuration (ADR 0001: KRaft mode)
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Kafka bootstrap broker list",
    )
    kafka_topic_rides: str = Field(
        default="streamforge.rides.v1",
        description="Primary ride event stream topic",
    )
    kafka_topic_dlq: str = Field(
        default="streamforge.dlq.v1",
        description="Dead-letter quarantine topic",
    )
    kafka_consumer_group: str = Field(
        default="streamforge-consumer-group",
        description="Consumer group ID",
    )
    kafka_enable_auto_commit: bool = Field(
        default=False,
        description="Explicit manual offset commit required per ADR 0001",
    )

    # PostgreSQL Database Configuration
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432, ge=1024, le=65535)
    postgres_db: str = Field(default="streamforge")
    postgres_user: str = Field(default="postgres")
    postgres_password: str = Field(default="postgres")
    postgres_min_connections: int = Field(default=2, ge=1)
    postgres_max_connections: int = Field(default=10, ge=2)
    postgres_sslmode: str = Field(default="prefer")
    postgres_statement_timeout_ms: int = Field(default=10000, ge=100, le=300000)

    # FastAPI Read API Configuration
    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000, ge=1024, le=65535)
    api_cors_origins: str = Field(
        default="http://localhost:5173,http://localhost:4173,http://localhost:3000",
        description="Comma-separated list of allowed CORS origins",
    )
    api_allowed_hosts: str = Field(
        default="localhost,127.0.0.1,testserver,api,streamforge-api,*.localhost",
        description="Comma-separated Host header allowlist for TrustedHostMiddleware",
    )
    api_enable_docs: Optional[bool] = Field(
        default=None,
        description="Explicit toggle for OpenAPI/Swagger/ReDoc; disabled by default in production",
    )

    # Authentication & Session Security (M4.1)
    auth_enabled: Optional[bool] = Field(
        default=None,
        description="Enforce authentication on /api/v1/* endpoints (mandatory in staging/production)",
    )
    api_auth_secret: str = Field(
        default="",
        description="HMAC-SHA256 signing key for short-lived bearer/session tokens",
    )
    api_keys: str = Field(
        default="",
        description="Server-side API key specs (key_id:secret:role,... or JSON array)",
    )
    auth_users: str = Field(
        default="",
        description="Server-side interactive dashboard users (username:password_or_scrypt:role,... or JSON)",
    )
    auth_session_ttl_seconds: int = Field(default=3600, ge=60, le=86400)
    auth_cookie_secure: Optional[bool] = Field(
        default=None,
        description="Set Secure flag on session cookies (defaults True in production)",
    )

    # Redis Distributed Rate Limiting (M4.2)
    rate_limit_enabled: Optional[bool] = Field(
        default=None,
        description="Enable Redis-backed distributed rate limiting (defaults True in staging/production)",
    )
    rate_limit_requests: int = Field(default=120, ge=1, le=100000)
    rate_limit_window_seconds: int = Field(default=60, ge=1, le=3600)
    rate_limit_auth_requests: int = Field(default=15, ge=1, le=1000)
    rate_limit_failure_policy: str = Field(
        default="fail_closed",
        description="Behavior if Redis is unreachable: 'fail_closed' (503) or 'fail_open'",
    )
    redis_host: str = Field(default="localhost")
    redis_port: int = Field(default=6379, ge=1024, le=65535)
    redis_db: int = Field(default=0, ge=0, le=15)
    redis_password: str = Field(default="")
    redis_url_override: Optional[str] = Field(default=None)

    # Event Producer Configuration
    producer_target_rate_eps: int = Field(
        default=50,
        ge=1,
        le=100000,
        description="Target synthetic events per second",
    )

    # Observability & Distributed Tracing (Day 13 M5)
    log_json: bool = Field(
        default=True,
        description="Emit structured JSON logs (set LOG_JSON=false for plain console output)",
    )
    metrics_enabled: bool = Field(
        default=True,
        description="Enable Prometheus metrics collection and /metrics endpoints",
    )
    metrics_port: int = Field(
        default=9101,
        ge=1024,
        le=65535,
        description="Prometheus HTTP scrape port for non-API worker processes",
    )
    metrics_require_auth: Optional[bool] = Field(
        default=None,
        description="Require health:read scope on API /metrics (defaults True in staging/production)",
    )
    otel_enabled: bool = Field(
        default=True,
        description="Enable OpenTelemetry distributed tracing spans and W3C propagation",
    )
    otel_exporter_otlp_endpoint: str = Field(
        default="",
        description="OTLP/HTTP trace collector endpoint (e.g., http://otel-collector:4318/v1/traces)",
    )
    otel_service_name: str = Field(
        default="",
        description="Explicit OpenTelemetry service.name override",
    )

    @field_validator("environment")
    @classmethod
    def validate_env_name(cls, v: str) -> str:
        allowed = {"development", "test", "staging", "production"}
        if v.lower() not in allowed:
            raise ValueError(f"Environment must be one of {allowed}, got '{v}'")
        return v.lower()

    @field_validator("rate_limit_failure_policy")
    @classmethod
    def validate_rate_limit_policy(cls, v: str) -> str:
        norm = v.strip().lower()
        if norm not in {"fail_closed", "fail_open"}:
            raise ValueError(
                f"rate_limit_failure_policy must be 'fail_closed' or 'fail_open', got '{v}'"
            )
        return norm

    @model_validator(mode="after")
    def validate_security_posture(self) -> "Settings":
        """Apply environment defaults and enforce fail-fast production security invariants."""
        # Resolve effective auth/rate-limit flags
        if self.auth_enabled is None:
            if self.environment in ("staging", "production"):
                self.auth_enabled = True
            elif self.api_keys.strip() or self.auth_users.strip():
                self.auth_enabled = True
            else:
                self.auth_enabled = False

        if self.rate_limit_enabled is None:
            self.rate_limit_enabled = self.environment in ("staging", "production")

        if self.api_enable_docs is None:
            self.api_enable_docs = self.environment != "production"

        if self.auth_cookie_secure is None:
            self.auth_cookie_secure = self.environment == "production"

        # Ensure ephemeral non-production signing key if auth enabled in dev/test without secret
        if self.environment != "production" and self.auth_enabled and not self.api_auth_secret:
            self.api_auth_secret = secrets.token_urlsafe(32)

        if self.environment == "production":
            errors: List[str] = []
            checks_db = self.service_role in ("all", "api", "consumer")
            checks_api = self.service_role in ("all", "api")

            if checks_db:
                if self.postgres_user.strip().lower() == "postgres":
                    errors.append(
                        "POSTGRES_USER must not be 'postgres' superuser in production; use a least-privilege role."
                    )

                pw = self.postgres_password.strip()
                if pw.lower() in _WEAK_PASSWORDS or len(pw) < 12:
                    errors.append(
                        "POSTGRES_PASSWORD must be at least 12 characters and not a default/weak password in production."
                    )

            if checks_api:
                if not self.auth_enabled:
                    errors.append("AUTH_ENABLED cannot be disabled in production.")

                auth_secret = self.api_auth_secret.strip()
                if auth_secret.lower() in _WEAK_PASSWORDS or len(auth_secret) < 32:
                    errors.append(
                        "API_AUTH_SECRET must be at least 32 characters in production."
                    )

                if not self.api_keys.strip() and not self.auth_users.strip():
                    errors.append(
                        "At least one API key (API_KEYS) or interactive user (AUTH_USERS) must be configured in production."
                    )

                origins = self.cors_origins_list
                if not origins:
                    errors.append("CORS_ORIGINS must not be empty in production.")
                elif any("*" in o for o in origins):
                    errors.append("CORS_ORIGINS must not contain wildcard '*' in production.")
                elif any(
                    "localhost" in o.lower() or "127.0.0.1" in o.lower() or o.lower().startswith("http://")
                    for o in origins
                ):
                    errors.append(
                        "CORS_ORIGINS in production must use explicit HTTPS non-localhost origins."
                    )

                hosts = self.allowed_hosts_list
                if not hosts or any(h == "*" for h in hosts):
                    errors.append(
                        "API_ALLOWED_HOSTS must specify explicit hostnames (no '*') in production."
                    )

                if self.rate_limit_enabled:
                    if not self.redis_url_override:
                        rpw = self.redis_password.strip()
                        if rpw.lower() in _WEAK_PASSWORDS or len(rpw) < 12:
                            errors.append(
                                "REDIS_PASSWORD must be at least 12 characters when rate limiting is enabled in production."
                            )
                    elif "@" not in self.redis_url_override:
                        errors.append(
                            "REDIS_URL must include authentication credentials in production."
                        )

            if errors:
                raise ValueError(
                    "Production configuration security validation failed: " + " | ".join(errors)
                )

        return self

    @property
    def is_auth_enabled(self) -> bool:
        return bool(self.auth_enabled)

    @property
    def is_rate_limit_enabled(self) -> bool:
        return bool(self.rate_limit_enabled)

    @property
    def docs_enabled(self) -> bool:
        return bool(self.api_enable_docs)

    @property
    def postgres_dsn(self) -> str:
        """Construct PostgreSQL connection string."""
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def sqlalchemy_postgres_dsn(self) -> str:
        """Construct SQLAlchemy psycopg3 PostgreSQL connection URI without leaking secrets in logs."""
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        db_name = quote_plus(self.postgres_db)
        return (
            f"postgresql+psycopg://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{db_name}"
            f"?sslmode={quote_plus(self.postgres_sslmode)}"
        )

    @property
    def redis_url(self) -> str:
        """Construct Redis connection URI."""
        if self.redis_url_override:
            return self.redis_url_override
        if self.redis_password:
            return f"redis://:{self.redis_password}@{self.redis_host}:{self.redis_port}/{self.redis_db}"
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"

    @property
    def cors_origins_list(self) -> List[str]:
        """Parsed list of allowed CORS origins, stripped of whitespace."""
        if not self.api_cors_origins:
            return []
        return [o.strip() for o in self.api_cors_origins.split(",") if o.strip()]

    @property
    def allowed_hosts_list(self) -> List[str]:
        """Parsed list of allowed Host headers for TrustedHostMiddleware."""
        if not self.api_allowed_hosts:
            return []
        return [h.strip() for h in self.api_allowed_hosts.split(",") if h.strip()]

    def safe_summary(self) -> Dict[str, Any]:
        """Return a log-safe dictionary with all secrets redacted."""
        return {
            "environment": self.environment,
            "postgres_host": self.postgres_host,
            "postgres_port": self.postgres_port,
            "postgres_db": self.postgres_db,
            "postgres_user": self.postgres_user,
            "postgres_password": "***" if self.postgres_password else "",
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "auth_enabled": self.is_auth_enabled,
            "api_auth_secret": "***" if self.api_auth_secret else "",
            "rate_limit_enabled": self.is_rate_limit_enabled,
            "rate_limit_failure_policy": self.rate_limit_failure_policy,
            "redis_host": self.redis_host,
            "redis_port": self.redis_port,
            "docs_enabled": self.docs_enabled,
        }

    def __repr__(self) -> str:
        return f"Settings({self.safe_summary()})"

    def __str__(self) -> str:
        return self.__repr__()

    @classmethod
    def from_env(cls) -> "Settings":
        """Load settings from current environment variables with conflict & secret checks."""
        sf_env = os.getenv("STREAMFORGE_ENV")
        api_env = os.getenv("API_ENVIRONMENT")
        if sf_env and api_env and sf_env.strip().lower() != api_env.strip().lower():
            raise ValueError(
                f"Conflicting environment variables: STREAMFORGE_ENV='{sf_env}' != API_ENVIRONMENT='{api_env}'"
            )
        env_name = sf_env or api_env or "development"

        db_url = _read_env_or_file("DATABASE_URL")
        parsed_db = _validate_database_url(db_url) if db_url else None

        default_host = parsed_db.hostname if parsed_db and parsed_db.hostname else "localhost"
        default_port = str(parsed_db.port if parsed_db and parsed_db.port else 5432)
        default_db = (
            parsed_db.path.lstrip("/")
            if parsed_db and parsed_db.path and parsed_db.path.lstrip("/")
            else "streamforge"
        )
        default_user = parsed_db.username if parsed_db and parsed_db.username else "postgres"
        default_password = (
            parsed_db.password
            if parsed_db and parsed_db.password is not None
            else "postgres"
        )

        rate_raw = (
            os.getenv("PRODUCER_TARGET_RATE_EPS")
            or os.getenv("GENERATOR_EVENTS_PER_SECOND")
            or "50"
        )

        redis_url = _read_env_or_file("REDIS_URL")
        redis_host = os.getenv("REDIS_HOST", "localhost")
        redis_port = int(os.getenv("REDIS_PORT", "6379"))
        redis_db = int(os.getenv("REDIS_DB", "0"))
        redis_password = _read_env_or_file("REDIS_PASSWORD", "") or ""
        if redis_url:
            parsed_redis = urlparse(redis_url)
            if parsed_redis.scheme not in ("redis", "rediss"):
                raise ValueError(f"Invalid REDIS_URL scheme '{parsed_redis.scheme}'")
            if parsed_redis.hostname:
                redis_host = parsed_redis.hostname
            if parsed_redis.port:
                redis_port = parsed_redis.port
            if parsed_redis.password:
                redis_password = parsed_redis.password

        return cls(
            environment=env_name,
            service_role=os.getenv("STREAMFORGE_SERVICE_ROLE", "all").strip().lower(),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_topic_rides=os.getenv("KAFKA_TOPIC_RIDES")
            or os.getenv("TOPIC_NAME")
            or "streamforge.rides.v1",
            kafka_topic_dlq=os.getenv("KAFKA_TOPIC_DLQ", "streamforge.dlq.v1"),
            kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP")
            or os.getenv("CONSUMER_GROUP")
            or "streamforge-consumer-group",
            postgres_host=os.getenv("POSTGRES_HOST", default_host),
            postgres_port=int(os.getenv("POSTGRES_PORT", default_port)),
            postgres_db=os.getenv("POSTGRES_DB", default_db),
            postgres_user=os.getenv("POSTGRES_USER", default_user),
            postgres_password=_read_env_or_file("POSTGRES_PASSWORD", default_password) or default_password,
            postgres_sslmode=os.getenv("POSTGRES_SSLMODE", "prefer"),
            postgres_statement_timeout_ms=int(os.getenv("POSTGRES_STATEMENT_TIMEOUT_MS", "10000")),
            api_host=os.getenv("API_HOST", "0.0.0.0"),
            api_port=int(os.getenv("API_PORT", "8000")),
            api_cors_origins=os.getenv(
                "CORS_ORIGINS",
                os.getenv(
                    "API_CORS_ORIGINS",
                    "http://localhost:5173,http://localhost:4173,http://localhost:3000",
                ),
            ),
            api_allowed_hosts=os.getenv(
                "API_ALLOWED_HOSTS",
                "localhost,127.0.0.1,testserver,api,streamforge-api,*.localhost",
            ),
            api_enable_docs=_parse_bool(os.getenv("API_ENABLE_DOCS")),
            auth_enabled=_parse_bool(os.getenv("AUTH_ENABLED")),
            api_auth_secret=_read_env_or_file("API_AUTH_SECRET", "") or "",
            api_keys=_read_env_or_file("API_KEYS", "") or "",
            auth_users=_read_env_or_file("AUTH_USERS", "") or "",
            auth_session_ttl_seconds=int(os.getenv("AUTH_SESSION_TTL_SECONDS", "3600")),
            auth_cookie_secure=_parse_bool(os.getenv("AUTH_COOKIE_SECURE")),
            rate_limit_enabled=_parse_bool(os.getenv("RATE_LIMIT_ENABLED")),
            rate_limit_requests=int(os.getenv("RATE_LIMIT_REQUESTS", "120")),
            rate_limit_window_seconds=int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60")),
            rate_limit_auth_requests=int(os.getenv("RATE_LIMIT_AUTH_REQUESTS", "15")),
            rate_limit_failure_policy=os.getenv("RATE_LIMIT_FAILURE_POLICY", "fail_closed"),
            redis_host=redis_host,
            redis_port=redis_port,
            redis_db=redis_db,
            redis_password=redis_password,
            redis_url_override=redis_url,
            producer_target_rate_eps=int(float(rate_raw)),
            log_json=_parse_bool(os.getenv("LOG_JSON")) if os.getenv("LOG_JSON") else True,
            metrics_enabled=(
                _parse_bool(os.getenv("METRICS_ENABLED"))
                if os.getenv("METRICS_ENABLED")
                else True
            ),
            metrics_port=int(os.getenv("METRICS_PORT", "9101")),
            metrics_require_auth=_parse_bool(os.getenv("METRICS_REQUIRE_AUTH")),
            otel_enabled=(
                _parse_bool(os.getenv("OTEL_ENABLED"))
                if os.getenv("OTEL_ENABLED")
                else True
            ),
            otel_exporter_otlp_endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip(),
            otel_service_name=os.getenv("OTEL_SERVICE_NAME", "").strip(),
        )


_cached_settings: Optional[Settings] = None


def get_settings() -> Settings:
    """Singleton provider for validated application settings."""
    global _cached_settings
    if _cached_settings is None:
        _cached_settings = Settings.from_env()
    return _cached_settings
