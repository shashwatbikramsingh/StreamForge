# syntax=docker/dockerfile:1.7
# Multi-stage production Dockerfile for canonical StreamForge Python services
# Targets: api, consumer, producer

FROM python:3.13-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY pyproject.toml ./
COPY src ./src

RUN pip install --upgrade pip \
    && pip install .


FROM python:3.13-slim AS runtime-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH"

# Create non-root service user
RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --shell /usr/sbin/nologin --create-home appuser

WORKDIR /app

COPY --from=builder --chown=appuser:appgroup /opt/venv /opt/venv
COPY --chown=appuser:appgroup alembic.ini ./
COPY --chown=appuser:appgroup alembic ./alembic

USER appuser


FROM runtime-base AS api

ENV STREAMFORGE_SERVICE_ROLE=api
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health/live', timeout=2)"]

CMD ["uvicorn", "streamforge.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers"]


FROM runtime-base AS consumer

ENV STREAMFORGE_SERVICE_ROLE=consumer

HEALTHCHECK --interval=20s --timeout=3s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import pathlib; assert 'streamforge.consumer' in pathlib.Path('/proc/1/cmdline').read_text()"]

CMD ["python", "-m", "streamforge.consumer", "--batch-size", "50", "--poll-timeout", "0.5"]


FROM runtime-base AS producer

ENV STREAMFORGE_SERVICE_ROLE=producer

HEALTHCHECK --interval=20s --timeout=3s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import pathlib; assert 'streamforge.producer' in pathlib.Path('/proc/1/cmdline').read_text()"]

CMD ["python", "-m", "streamforge.producer", "--continuous"]


FROM python:3.13-slim AS backup

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    STREAMFORGE_SERVICE_ROLE=backup \
    STREAMFORGE_BACKUP_DIR=/backups

RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --shell /usr/sbin/nologin --create-home appuser \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && install -d -m 0755 /usr/share/postgresql-common/pgdg \
    && curl -fsSL -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt trixie-pgdg main" > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends postgresql-client-16 \
    && apt-get purge -y --auto-remove curl \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 0700 -o appuser -g appgroup /backups

WORKDIR /app

COPY --from=builder --chown=appuser:appgroup /opt/venv /opt/venv

USER appuser

CMD ["python", "-m", "streamforge.storage.backups", "--help"]
