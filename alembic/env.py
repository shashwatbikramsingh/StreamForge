"""Alembic migration environment for StreamForge."""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

from streamforge.config.settings import get_settings

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name, disable_existing_loggers=False)

target_metadata = None


def resolve_database_url() -> str:
    """Resolve the SQLAlchemy psycopg3 DSN safely without leaking or hardcoding secrets."""
    attr_url = config.attributes.get("sqlalchemy_url")
    if isinstance(attr_url, str) and attr_url.strip():
        return attr_url.strip()

    x_args = context.get_x_argument(as_dictionary=True)
    x_url = x_args.get("db_url")
    if isinstance(x_url, str) and x_url.strip():
        return x_url.strip()

    configured_url = config.get_main_option("sqlalchemy.url")
    if isinstance(configured_url, str) and configured_url.strip():
        return configured_url.strip()

    return get_settings().sqlalchemy_postgres_dsn


def _guard_baseline_downgrade() -> None:
    """Abort any Alembic run before step 1 if planned steps would revert 0001_baseline."""
    mig_ctx = context.get_context()
    orig_fn = mig_ctx._migrations_fn
    if orig_fn is None:
        return

    def _checked_migrations_fn(rev, ctx):
        steps = list(orig_fn(rev, ctx))
        for step in steps:
            step_rev = getattr(getattr(step, "revision", None), "revision", None)
            if getattr(step, "is_downgrade", False) and step_rev == "0001_baseline":
                raise RuntimeError(
                    "Baseline migration '0001_baseline' is irreversible: "
                    "downgrading through 0001_baseline (or to 'base') is disabled."
                )
        return steps

    mig_ctx._migrations_fn = _checked_migrations_fn


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode (SQL emission without live DB connection)."""
    url = resolve_database_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        version_table_schema="public",
    )
    _guard_baseline_downgrade()

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode with explicit engine cleanup."""
    url = resolve_database_url()
    connectable = create_engine(
        url,
        poolclass=pool.NullPool,
        future=True,
    )

    try:
        with connectable.connect() as connection:
            context.configure(
                connection=connection,
                target_metadata=target_metadata,
                compare_type=True,
                transaction_per_migration=True,
                version_table_schema="public",
            )
            _guard_baseline_downgrade()

            with context.begin_transaction():
                context.run_migrations()
    finally:
        connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
