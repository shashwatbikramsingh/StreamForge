"""Shared disposable PostgreSQL database helper for hermetic integration tests.

Creates isolated temporary PostgreSQL databases (never touching the persistent
``streamforge`` database or its volume data), initializes schema via Alembic
``upgrade head``, grants local least-privilege permissions inside the disposable
database when cluster roles exist, and drops the database cleanly on teardown.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import os
from typing import Iterator, Optional
from urllib.parse import urlparse, urlunparse
import uuid

import psycopg
from psycopg import sql

from streamforge.config import settings as settings_module
from streamforge.config.settings import Settings
from streamforge.storage import migrations as mig


@dataclass(frozen=True)
class DisposableDatabase:
    """Connection metadata for an isolated disposable PostgreSQL test database."""

    db_name: str
    pg_dsn: str
    sqla_url: str
    maintenance_dsn: str


def _maintenance_dsn_from(base_settings: Settings) -> str:
    return (
        f"postgresql://{base_settings.postgres_user}:{base_settings.postgres_password}"
        f"@{base_settings.postgres_host}:{base_settings.postgres_port}/postgres"
    )


def _grant_disposable_role_privileges(pg_dsn: str) -> None:
    """Grant table/sequence permissions inside a disposable DB without mutating cluster roles."""
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM pg_roles
                WHERE rolname IN ('streamforge_writer', 'streamforge_reader');
                """
            )
            if cur.fetchone()[0] != 2:
                return

            statements = (
                "REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC;",
                "GRANT USAGE ON SCHEMA public TO streamforge_writer;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_writer;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_writer;",
                "GRANT SELECT, INSERT, DELETE ON TABLE public.processed_events TO streamforge_writer;",
                "GRANT SELECT, INSERT, UPDATE ON TABLE public.rides TO streamforge_writer;",
                "GRANT SELECT, INSERT ON TABLE public.dead_letter_events TO streamforge_writer;",
                "GRANT SELECT, INSERT, UPDATE ON TABLE public.pipeline_counters TO streamforge_writer;",
                "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO streamforge_writer;",
                "GRANT USAGE ON SCHEMA public TO streamforge_reader;",
                "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM streamforge_reader;",
                "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM streamforge_reader;",
                "GRANT SELECT ON TABLE public.processed_events, public.rides, public.dead_letter_events, public.pipeline_counters TO streamforge_reader;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO streamforge_reader;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO streamforge_writer;",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO streamforge_writer;",
            )
            for stmt in statements:
                cur.execute(stmt)


def create_disposable_database(
    *,
    prefix: str = "streamforge_test",
    initialize_schema: bool = True,
) -> DisposableDatabase:
    """Create a fresh disposable PostgreSQL database and optionally migrate it to head."""
    base_settings = Settings.from_env()
    maintenance_dsn = _maintenance_dsn_from(base_settings)
    db_name = f"{prefix}_{uuid.uuid4().hex[:8]}"

    with psycopg.connect(maintenance_dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))

    pg_dsn = (
        f"postgresql://{base_settings.postgres_user}:{base_settings.postgres_password}"
        f"@{base_settings.postgres_host}:{base_settings.postgres_port}/{db_name}"
    )
    sqla_url = mig.normalize_sqlalchemy_url(pg_dsn)

    db = DisposableDatabase(
        db_name=db_name,
        pg_dsn=pg_dsn,
        sqla_url=sqla_url,
        maintenance_dsn=maintenance_dsn,
    )

    try:
        if initialize_schema:
            mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
            _grant_disposable_role_privileges(pg_dsn)
    except Exception:
        drop_disposable_database(db)
        raise

    return db


def drop_disposable_database(db: DisposableDatabase) -> None:
    """Terminate active backends and drop a disposable PostgreSQL database cleanly."""
    with psycopg.connect(db.maintenance_dsn, autocommit=True) as conn:
        conn.execute(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = %s AND pid <> pg_backend_pid();
            """,
            (db.db_name,),
        )
        conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(db.db_name)))


@contextmanager
def active_disposable_db_env(db: DisposableDatabase) -> Iterator[DisposableDatabase]:
    """Point Settings/get_settings/subprocess env at ``db`` and restore cleanly on exit."""
    prev_pg_db: Optional[str] = os.environ.get("POSTGRES_DB")
    prev_db_url: Optional[str] = os.environ.get("DATABASE_URL")

    os.environ["POSTGRES_DB"] = db.db_name
    if prev_db_url:
        parsed = urlparse(prev_db_url)
        os.environ["DATABASE_URL"] = urlunparse(parsed._replace(path=f"/{db.db_name}"))
    settings_module._cached_settings = None

    try:
        yield db
    finally:
        if prev_pg_db is None:
            os.environ.pop("POSTGRES_DB", None)
        else:
            os.environ["POSTGRES_DB"] = prev_pg_db

        if prev_db_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev_db_url

        settings_module._cached_settings = None
