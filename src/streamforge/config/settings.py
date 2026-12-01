"""
StreamForge — Centralized Settings & Environment Validation
Specification: streamforge_docs/architecture.md, RULES.md, and ADR 0001
"""

import os
from typing import Optional, List
from urllib.parse import urlparse
from pydantic import BaseModel, Field, field_validator


class Settings(BaseModel):
    """
    Typed centralized settings with validation and safe defaults for local KRaft dev.
    """
    # Environment
    environment: str = Field(default="development", description="Runtime environment (development, staging, production)")
    log_level: str = Field(default="INFO", description="Standard logging level")

    # Kafka Broker Configuration (ADR 0001: KRaft mode)
    kafka_bootstrap_servers: str = Field(default="localhost:9092", description="Kafka bootstrap broker list")
    kafka_topic_rides: str = Field(default="streamforge.rides.v1", description="Primary ride event stream topic")
    kafka_topic_dlq: str = Field(default="streamforge.dlq.v1", description="Dead-letter quarantine topic")
    kafka_consumer_group: str = Field(default="streamforge-consumer-group", description="Consumer group ID")
    kafka_enable_auto_commit: bool = Field(default=False, description="Explicit manual offset commit required per ADR 0001")

    # PostgreSQL Database Configuration
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432, ge=1024, le=65535)
    postgres_db: str = Field(default="streamforge")
    postgres_user: str = Field(default="postgres")
    postgres_password: str = Field(default="postgres")
    postgres_min_connections: int = Field(default=2, ge=1)
    postgres_max_connections: int = Field(default=10, ge=2)

    # FastAPI Read API Configuration
    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000, ge=1024, le=65535)
    api_cors_origins: str = Field(
        default="http://localhost:5173,http://localhost:4173,http://localhost:3000",
        description="Comma-separated list of allowed CORS origins",
    )

    # Event Producer Configuration
    producer_target_rate_eps: int = Field(default=50, ge=1, le=100000, description="Target synthetic events per second")

    @field_validator("environment")
    @classmethod
    def validate_env_name(cls, v: str) -> str:
        allowed = {"development", "test", "staging", "production"}
        if v.lower() not in allowed:
            raise ValueError(f"Environment must be one of {allowed}, got '{v}'")
        return v.lower()

    @property
    def postgres_dsn(self) -> str:
        """Construct PostgreSQL connection string."""
        return f"postgresql://{self.postgres_user}:{self.postgres_password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def cors_origins_list(self) -> List[str]:
        """Parsed list of allowed CORS origins, stripped of whitespace."""
        if not self.api_cors_origins:
            return []
        return [o.strip() for o in self.api_cors_origins.split(",") if o.strip()]

    @classmethod
    def from_env(cls) -> "Settings":
        """Load settings from current environment variables."""
        db_url = os.getenv("DATABASE_URL")
        parsed_db = urlparse(db_url) if db_url else None

        default_host = (parsed_db.hostname if parsed_db and parsed_db.hostname else "localhost")
        default_port = str(parsed_db.port if parsed_db and parsed_db.port else 5432)
        default_db = (
            parsed_db.path.lstrip("/")
            if parsed_db and parsed_db.path and parsed_db.path.lstrip("/")
            else "streamforge"
        )
        default_user = (parsed_db.username if parsed_db and parsed_db.username else "postgres")
        default_password = (parsed_db.password if parsed_db and parsed_db.password is not None else "postgres")

        env_name = os.getenv("STREAMFORGE_ENV") or os.getenv("API_ENVIRONMENT") or "development"
        rate_raw = (
            os.getenv("PRODUCER_TARGET_RATE_EPS")
            or os.getenv("GENERATOR_EVENTS_PER_SECOND")
            or "50"
        )

        return cls(
            environment=env_name,
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_topic_rides=os.getenv("KAFKA_TOPIC_RIDES") or os.getenv("TOPIC_NAME") or "streamforge.rides.v1",
            kafka_topic_dlq=os.getenv("KAFKA_TOPIC_DLQ", "streamforge.dlq.v1"),
            kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP") or os.getenv("CONSUMER_GROUP") or "streamforge-consumer-group",
            postgres_host=os.getenv("POSTGRES_HOST", default_host),
            postgres_port=int(os.getenv("POSTGRES_PORT", default_port)),
            postgres_db=os.getenv("POSTGRES_DB", default_db),
            postgres_user=os.getenv("POSTGRES_USER", default_user),
            postgres_password=os.getenv("POSTGRES_PASSWORD", default_password),
            api_host=os.getenv("API_HOST", "0.0.0.0"),
            api_port=int(os.getenv("API_PORT", "8000")),
            api_cors_origins=os.getenv(
                "CORS_ORIGINS",
                os.getenv("API_CORS_ORIGINS", "http://localhost:5173,http://localhost:4173,http://localhost:3000"),
            ),
            producer_target_rate_eps=int(float(rate_raw)),
        )


_cached_settings: Optional[Settings] = None


def get_settings() -> Settings:
    """Singleton provider for validated application settings."""
    global _cached_settings
    if _cached_settings is None:
        _cached_settings = Settings.from_env()
    return _cached_settings
