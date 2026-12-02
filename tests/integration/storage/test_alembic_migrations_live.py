"""Live disposable-database integration tests for StreamForge Alembic migrations.

CRITICAL SAFETY:
Every test runs exclusively inside freshly created disposable PostgreSQL
databases (e.g. ``streamforge_m6_mig_<hex>``) that are dropped cleanly during
fixture teardown. The persistent ``streamforge`` database and its volume data
are never modified by these tests.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import uuid

from alembic import command
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
import psycopg
from psycopg import sql
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import ProgrammingError

from streamforge.api.services.analytics import AnalyticsService
from streamforge.config.settings import Settings
from streamforge.events.geography import BengaluruZone
from streamforge.events.schemas import (
    RideCompletedPayload,
    RideEvent,
    RideEventType,
    RideRequestedPayload,
)
from streamforge.storage import migrations as mig
from streamforge.storage.postgres_repository import PostgresRepository
from tests.disposable_postgres import (
    _grant_disposable_role_privileges,
    create_disposable_database,
    drop_disposable_database,
)


_REPO_ROOT = Path(__file__).resolve().parents[3]
_INIT_DB_SQL = _REPO_ROOT / "docker" / "init-db.sql"


def _load_canonical_ddl_without_role_mutations() -> str:
    """Extract canonical table/index/seed SQL from docker/init-db.sql without altering cluster roles."""
    raw = _INIT_DB_SQL.read_text(encoding="utf-8")
    marker = "-- 5. Role-Based Least-Privilege Access"
    if marker in raw:
        return raw.split(marker, 1)[0]
    return raw


@pytest.fixture()
def disposable_db():
    """Create and drop an isolated empty disposable PostgreSQL database per test."""
    db = create_disposable_database(prefix="streamforge_m6_mig", initialize_schema=False)
    try:
        yield {
            "db_name": db.db_name,
            "pg_dsn": db.pg_dsn,
            "sqla_url": db.sqla_url,
        }
    finally:
        drop_disposable_database(db)


def _seed_sample_rows(pg_dsn: str) -> None:
    now = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO rides (
                    ride_id, rider_id, driver_id, pickup_city, dropoff_city,
                    status, status_rank, estimated_fare, requested_at
                )
                VALUES (%s, %s, %s, %s, %s, 'ride.requested', 1, 240.00, %s);
                """,
                ("RIDE-MIG-001", "RIDER-1", "DRIVER-1", "Indiranagar", "Koramangala", now),
            )
            cur.execute(
                """
                INSERT INTO processed_events (
                    event_id, ride_id, event_type, schema_version,
                    occurred_at, produced_at, ingested_at, producer, payload,
                    source_topic, source_partition, source_offset
                )
                VALUES (%s, %s, 'ride.requested', 1, %s, %s, %s, %s, %s::jsonb, %s, 0, 1);
                """,
                (
                    "EVT-MIG-001",
                    "RIDE-MIG-001",
                    now,
                    now + timedelta(milliseconds=5),
                    now + timedelta(milliseconds=25),
                    "test-seed",
                    json.dumps({"event_id": "EVT-MIG-001"}),
                    "streamforge.rides.v1",
                ),
            )
            cur.execute(
                """
                INSERT INTO dead_letter_events (
                    event_id, ride_id, source_topic, source_partition, source_offset,
                    failure_category, failure_reason, payload
                )
                VALUES ('EVT-DLQ-1', 'RIDE-MIG-001', 'streamforge.rides.v1', 0, 2, 'validation_error', 'sample', '{}');
                """
            )
            cur.execute(
                """
                UPDATE pipeline_counters
                SET metric_value = 42
                WHERE metric_key = 'duplicates_ignored';
                """
            )
        conn.commit()


def test_clean_database_bootstrap_upgrade_and_idempotency(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    initial_check = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert initial_check.matches_baseline is False
    assert initial_check.already_versioned is False
    assert initial_check.existing_domain_tables == []

    # Upgrade to baseline + apply role grants -> strict baseline equivalence must pass
    revs_base = mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)
    assert revs_base == [mig.BASELINE_REVISION]
    _grant_disposable_role_privileges(pg_dsn)

    base_check = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert base_check.matches_baseline is True
    assert base_check.already_versioned is True
    assert base_check.current_revisions == [mig.BASELINE_REVISION]

    revs = mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    assert revs == [mig.FORWARD_INGESTED_AT_REVISION]

    post_check = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert post_check.already_versioned is True
    assert post_check.current_revisions == [mig.FORWARD_INGESTED_AT_REVISION]
    assert post_check.extra_indexes == {"processed_events": ["idx_processed_events_ingested_at"]}
    # Strict baseline verification explicitly rejects extra non-baseline indexes
    assert post_check.matches_baseline is False

    # Idempotent re-run at head must succeed cleanly
    revs_again = mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    assert revs_again == [mig.FORWARD_INGESTED_AT_REVISION]

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT metric_key, metric_value FROM public.pipeline_counters ORDER BY metric_key;"
            )
            assert cur.fetchall() == [("duplicates_ignored", 0), ("transient_retries", 0)]


def test_existing_init_db_baseline_adoption_and_data_preservation(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    # Initialize disposable database using docker/init-db.sql DDL + role grants (pre-Alembic state)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(_load_canonical_ddl_without_role_mutations())
    _grant_disposable_role_privileges(pg_dsn)
    _seed_sample_rows(pg_dsn)

    # Guardrail: upgrade must fail safely before baseline adoption
    with pytest.raises(mig.MigrationSafetyError, match="adopt-baseline"):
        mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    verification = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert verification.matches_baseline is True
    assert verification.already_versioned is False
    assert verification.missing_tables == []
    assert verification.unexpected_tables == []
    assert verification.column_mismatches == {}
    assert verification.constraint_mismatches == {}
    assert verification.index_mismatches == {}
    assert verification.missing_indexes == {}
    assert verification.extra_indexes == {}
    assert verification.sequence_mismatches == []
    assert verification.role_mismatches == []

    adopted_revs = mig.adopt_baseline(sqlalchemy_url=sqla_url)
    assert adopted_revs == [mig.BASELINE_REVISION]

    # Re-adopting must fail safely
    with pytest.raises(mig.MigrationSafetyError, match="already tracks"):
        mig.adopt_baseline(sqlalchemy_url=sqla_url)

    # Now upgrade safely applies only 0002_ingested_at_idx and preserves existing rows
    upgraded_revs = mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    assert upgraded_revs == [mig.FORWARD_INGESTED_AT_REVISION]

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM processed_events;")
            assert cur.fetchone()[0] == 1
            cur.execute("SELECT COUNT(*) FROM rides;")
            assert cur.fetchone()[0] == 1
            cur.execute("SELECT COUNT(*) FROM dead_letter_events;")
            assert cur.fetchone()[0] == 1
            cur.execute(
                "SELECT metric_value FROM pipeline_counters WHERE metric_key = 'duplicates_ignored';"
            )
            assert cur.fetchone()[0] == 42


def test_baseline_adoption_refuses_empty_or_drifted_schema(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    # 1. Empty DB refusal
    with pytest.raises(mig.MigrationSafetyError, match="empty"):
        mig.adopt_baseline(sqlalchemy_url=sqla_url)

    # 2. Legacy drifted schema (e.g., UUID-based processed_events without remaining tables)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE processed_events (id UUID PRIMARY KEY, payload TEXT);")

    check = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert check.matches_baseline is False
    assert "rides" in check.missing_tables
    assert "processed_events" in check.column_mismatches

    with pytest.raises(mig.MigrationSafetyError, match="Schema mismatch"):
        mig.adopt_baseline(sqlalchemy_url=sqla_url)


def test_downgrade_reupgrade_and_irreversible_baseline(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    _grant_disposable_role_privileges(pg_dsn)
    _seed_sample_rows(pg_dsn)

    # Revert only 0002 index migration cleanly while keeping data intact
    revs_after_down = mig.downgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)
    assert revs_after_down == [mig.BASELINE_REVISION]

    post_down_check = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert post_down_check.matches_baseline is True
    assert post_down_check.extra_indexes == {}

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.processed_events;")
            assert cur.fetchone()[0] == 1

    # Re-apply head cleanly
    revs_reup = mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    assert revs_reup == [mig.FORWARD_INGESTED_AT_REVISION]

    # Destructive downgrade to base or -2 is blocked unconditionally in wrapper CLI AND raw Alembic
    with pytest.raises(mig.MigrationSafetyError, match="irreversible"):
        mig.downgrade_database(target="base", sqlalchemy_url=sqla_url)

    with pytest.raises(mig.MigrationSafetyError, match="irreversible baseline"):
        mig.downgrade_database(target="-2", sqlalchemy_url=sqla_url)

    cfg = mig.build_alembic_config(sqlalchemy_url=sqla_url)
    with pytest.raises(RuntimeError, match="irreversible"):
        command.downgrade(cfg, "base")

    # Confirm tables, rows, and revision remained completely intact after blocked raw downgrade
    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.FORWARD_INGESTED_AT_REVISION]
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM public.processed_events;")
            assert cur.fetchone()[0] == 1


def test_baseline_verification_rejects_drifted_constraints_defaults_indexes_sequences_and_roles(
    disposable_db,
):
    """Prove verify_baseline_schema rejects subtle schema/role drift before adopt-baseline."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(_load_canonical_ddl_without_role_mutations())
    _grant_disposable_role_privileges(pg_dsn)
    assert mig.verify_baseline_schema(sqlalchemy_url=sqla_url).matches_baseline is True

    # 1. Missing role grant on streamforge_reader -> rejected
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("REVOKE SELECT ON public.rides FROM streamforge_reader;")
    res_role = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_role.matches_baseline is False
    assert res_role.role_mismatches
    with pytest.raises(mig.MigrationSafetyError, match="Refusing to stamp baseline"):
        mig.adopt_baseline(sqlalchemy_url=sqla_url)
    _grant_disposable_role_privileges(pg_dsn)

    # 2. Extra unexpected index -> rejected (extra_indexes included in decision)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE INDEX idx_unexpected_drift ON public.processed_events (producer);")
    res_extra = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_extra.matches_baseline is False
    assert res_extra.extra_indexes == {"processed_events": ["idx_unexpected_drift"]}
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DROP INDEX public.idx_unexpected_drift;")

    # 3. Altered sequence increment -> rejected
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("ALTER SEQUENCE public.processed_events_id_seq INCREMENT BY 2;")
    res_seq = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_seq.matches_baseline is False
    assert res_seq.sequence_mismatches
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("ALTER SEQUENCE public.processed_events_id_seq INCREMENT BY 1;")

    # 4. Partial baseline index definition mismatch -> rejected
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DROP INDEX public.idx_processed_events_ride_id;")
        conn.execute(
            "CREATE INDEX idx_processed_events_ride_id ON public.processed_events (ride_id) "
            "WHERE event_type = 'ride.requested';"
        )
    res_idx_def = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_idx_def.matches_baseline is False
    assert "processed_events" in res_idx_def.index_mismatches
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("DROP INDEX public.idx_processed_events_ride_id;")
        conn.execute("CREATE INDEX idx_processed_events_ride_id ON public.processed_events (ride_id);")

    # 5. Dropped CHECK constraint + column default drift -> rejected
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("ALTER TABLE public.pipeline_counters DROP CONSTRAINT pipeline_counters_metric_value_check;")
        conn.execute("ALTER TABLE public.pipeline_counters ALTER COLUMN metric_value DROP DEFAULT;")
    res_col_con = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_col_con.matches_baseline is False
    assert "pipeline_counters" in res_col_con.constraint_mismatches
    assert "pipeline_counters" in res_col_con.column_mismatches

    # Restore step 5 before checking granular TRUNCATE / sequence privileges
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("ALTER TABLE public.pipeline_counters ALTER COLUMN metric_value SET DEFAULT 0;")
        conn.execute(
            "ALTER TABLE public.pipeline_counters ADD CONSTRAINT pipeline_counters_metric_value_check CHECK (metric_value >= 0);"
        )

    # 6. Extra table privilege (TRUNCATE on reader) -> rejected
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("GRANT TRUNCATE ON public.rides TO streamforge_reader;")
    res_trunc = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_trunc.matches_baseline is False
    assert any("TRUNCATE" in msg for msg in res_trunc.role_mismatches)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("REVOKE TRUNCATE ON public.rides FROM streamforge_reader;")

    # 7. Partial sequence privilege (USAGE without SELECT, or extra UPDATE) -> rejected individually
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("REVOKE SELECT ON SEQUENCE public.processed_events_id_seq FROM streamforge_writer;")
    res_seq_sel = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_seq_sel.matches_baseline is False
    assert any("SELECT on sequence public.processed_events_id_seq" in m for m in res_seq_sel.role_mismatches)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("GRANT SELECT ON SEQUENCE public.processed_events_id_seq TO streamforge_writer;")

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("GRANT UPDATE ON SEQUENCE public.processed_events_id_seq TO streamforge_writer;")
    res_seq_upd = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
    assert res_seq_upd.matches_baseline is False
    assert any("UPDATE on sequence public.processed_events_id_seq" in m for m in res_seq_upd.role_mismatches)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("REVOKE UPDATE ON SEQUENCE public.processed_events_id_seq FROM streamforge_writer;")


def _split_offline_sql_batches(sql_script: str) -> list[str]:
    """Extract executable SQL statements from Alembic offline --sql output (preserving $sf_guard$)."""
    lines = [
        line
        for line in sql_script.splitlines()
        if line.strip() and not line.strip().startswith("--")
    ]
    joined = "\n".join(lines)
    # Split outside DO $sf_guard$ ... $sf_guard$;
    marker_start = "DO $sf_guard$"
    marker_end = "$sf_guard$"
    batches: list[str] = []
    pos = 0
    while pos < len(joined):
        idx = joined.find(marker_start, pos)
        if idx == -1:
            for part in joined[pos:].split(";"):
                s = part.strip()
                if s and s.upper() not in ("BEGIN", "COMMIT"):
                    batches.append(s)
            break
        prefix = joined[pos:idx]
        for part in prefix.split(";"):
            s = part.strip()
            if s and s.upper() not in ("BEGIN", "COMMIT"):
                batches.append(s)
        end_idx = joined.find(marker_end, idx + len(marker_start))
        assert end_idx != -1
        do_block = joined[idx : end_idx + len(marker_end)].strip()
        batches.append(do_block)
        after_end = end_idx + len(marker_end)
        if after_end < len(joined) and joined[after_end : after_end + 1] == ";":
            after_end += 1
        pos = after_end
    return batches


def test_offline_sql_enforces_ownership_and_rejects_conflicting_objects(disposable_db, capsys):
    """Execute generated offline --sql scripts directly to prove guard parity offline."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)
    cfg = mig.build_alembic_config(sqlalchemy_url=sqla_url)

    command.upgrade(cfg, f"{mig.BASELINE_REVISION}:{mig.FORWARD_INGESTED_AT_REVISION}", sql=True)
    upgrade_sql = capsys.readouterr().out
    assert "$sf_guard$" in upgrade_sql
    assert "IF NOT EXISTS" not in upgrade_sql
    assert "CREATE INDEX CONCURRENTLY idx_processed_events_ingested_at" in upgrade_sql

    command.downgrade(cfg, f"{mig.FORWARD_INGESTED_AT_REVISION}:{mig.BASELINE_REVISION}", sql=True)
    downgrade_sql = capsys.readouterr().out
    assert "$sf_guard$" in downgrade_sql
    assert "DROP INDEX CONCURRENTLY IF EXISTS public.idx_processed_events_ingested_at" in downgrade_sql

    # 1. Clean 0001_baseline executes offline upgrade SQL & offline downgrade SQL cleanly
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        for stmt in _split_offline_sql_batches(upgrade_sql):
            conn.execute(stmt)
    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.FORWARD_INGESTED_AT_REVISION]

    # Re-running offline upgrade SQL against existing index must fail visibly (no IF NOT EXISTS)
    with pytest.raises(psycopg.errors.DuplicateTable):
        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            for stmt in _split_offline_sql_batches(upgrade_sql):
                conn.execute(stmt)

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        for stmt in _split_offline_sql_batches(downgrade_sql):
            conn.execute(stmt)
    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.BASELINE_REVISION]

    # 2. Conflicting partial index causes BOTH offline upgrade & downgrade DO guards to abort immediately
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE INDEX idx_processed_events_ingested_at ON public.processed_events (ingested_at) "
            "WHERE event_type = 'ride.requested';"
        )

    upgrade_batches = _split_offline_sql_batches(upgrade_sql)
    with pytest.raises(psycopg.errors.RaiseException, match="Conflicting database object"):
        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            for stmt in upgrade_batches:
                conn.execute(stmt)
    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.BASELINE_REVISION]

    downgrade_batches = _split_offline_sql_batches(downgrade_sql)
    with pytest.raises(psycopg.errors.RaiseException, match="Conflicting database object"):
        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            for stmt in downgrade_batches:
                conn.execute(stmt)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_get_indexdef('public.idx_processed_events_ingested_at'::regclass);")
            assert "WHERE" in cur.fetchone()[0]


def test_concurrent_index_migration_validity_and_offline_sql(disposable_db, capsys):
    """Verify 0002_ingested_at_idx creates a valid non-blocking CONCURRENTLY index and clean offline SQL."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT i.indisvalid, i.indisready
                FROM pg_class c
                JOIN pg_index i ON i.indexrelid = c.oid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = 'idx_processed_events_ingested_at';
                """
            )
            row = cur.fetchone()
            assert row == (True, True)

    cfg = mig.build_alembic_config(sqlalchemy_url=sqla_url)
    command.upgrade(cfg, f"{mig.BASELINE_REVISION}:{mig.FORWARD_INGESTED_AT_REVISION}", sql=True)
    captured = capsys.readouterr()
    assert "IF NOT EXISTS" not in captured.out
    assert "CREATE INDEX CONCURRENTLY idx_processed_events_ingested_at" in captured.out


def test_online_index_collision_fails_visibly_without_if_not_exists(disposable_db, monkeypatch):
    """Prove online upgrade fails loudly on a post-preflight TOCTOU collision (no IF NOT EXISTS)."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE INDEX idx_processed_events_ingested_at "
            "ON public.processed_events (occurred_at);"
        )

    rev_path = _REPO_ROOT / "alembic" / "versions" / "0002_add_processed_events_ingested_at_index.py"
    spec = importlib.util.spec_from_file_location("rev_0002_collision_test", rev_path)
    assert spec is not None and spec.loader is not None
    rev_mod = importlib.util.module_from_spec(spec)
    sys.modules["rev_0002_collision_test"] = rev_mod
    try:
        spec.loader.exec_module(rev_mod)
        # Simulate an unexpected object appearing immediately after _fetch_index_row() returns None
        monkeypatch.setattr(rev_mod, "context", SimpleNamespace(is_offline_mode=lambda: False))
        monkeypatch.setattr(rev_mod, "_fetch_index_row", lambda: None)

        engine = create_engine(sqla_url)
        try:
            with engine.connect() as conn:
                m_ctx = MigrationContext.configure(conn)
                with Operations.context(m_ctx):
                    with pytest.raises(
                        (ProgrammingError, psycopg.errors.DuplicateTable),
                        match="already exists",
                    ):
                        rev_mod.upgrade()
        finally:
            engine.dispose()
    finally:
        sys.modules.pop("rev_0002_collision_test", None)


def test_baseline_verification_rejects_grant_options_and_column_acls(disposable_db):
    """Prove verify_baseline_schema rejects schema/table/sequence WITH GRANT OPTION and column ACLs."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(_load_canonical_ddl_without_role_mutations())
    _grant_disposable_role_privileges(pg_dsn)
    assert mig.verify_baseline_schema(sqlalchemy_url=sqla_url).matches_baseline is True

    drift_cases = [
        (
            "GRANT USAGE ON SCHEMA public TO streamforge_reader WITH GRANT OPTION;",
            "REVOKE GRANT OPTION FOR USAGE ON SCHEMA public FROM streamforge_reader;",
            "USAGE WITH GRANT OPTION on schema public",
        ),
        (
            "GRANT SELECT ON public.rides TO streamforge_reader WITH GRANT OPTION;",
            "REVOKE GRANT OPTION FOR SELECT ON public.rides FROM streamforge_reader;",
            "SELECT WITH GRANT OPTION on public.rides",
        ),
        (
            "GRANT USAGE ON SEQUENCE public.processed_events_id_seq TO streamforge_writer WITH GRANT OPTION;",
            "REVOKE GRANT OPTION FOR USAGE ON SEQUENCE public.processed_events_id_seq FROM streamforge_writer;",
            "USAGE WITH GRANT OPTION on sequence public.processed_events_id_seq",
        ),
        (
            "GRANT UPDATE (payload) ON public.processed_events TO streamforge_reader;",
            "REVOKE UPDATE (payload) ON public.processed_events FROM streamforge_reader;",
            "unexpected column-level ACL on public.processed_events.payload",
        ),
        (
            "GRANT SELECT (ride_id) ON public.processed_events TO streamforge_reader WITH GRANT OPTION;",
            "REVOKE SELECT (ride_id) ON public.processed_events FROM streamforge_reader;",
            "column SELECT WITH GRANT OPTION on public.processed_events.ride_id",
        ),
    ]

    for grant_sql, revoke_sql, expected_fragment in drift_cases:
        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            conn.execute(grant_sql)
        try:
            res = mig.verify_baseline_schema(sqlalchemy_url=sqla_url)
            assert res.matches_baseline is False
            assert any(expected_fragment in msg for msg in res.role_mismatches), (
                f"Expected fragment {expected_fragment!r} not in {res.role_mismatches}"
            )
            with pytest.raises(mig.MigrationSafetyError, match="Refusing to stamp baseline"):
                mig.adopt_baseline(sqlalchemy_url=sqla_url)
        finally:
            with psycopg.connect(pg_dsn, autocommit=True) as conn:
                conn.execute(revoke_sql)
        assert mig.verify_baseline_schema(sqlalchemy_url=sqla_url).matches_baseline is True


def test_baseline_materialized_view_index_collision_fails_and_rolls_back(disposable_db):
    """Prove conflicting index on a materialized view fails baseline upgrade cleanly and rolls back."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE MATERIALIZED VIEW public.mv_existing_rides AS "
            "SELECT 1::bigint AS id, 'RIDE-001'::varchar(64) AS ride_id;"
        )
        conn.execute(
            "CREATE INDEX idx_processed_events_ride_id "
            "ON public.mv_existing_rides(ride_id);"
        )

    with pytest.raises((ProgrammingError, psycopg.errors.DuplicateTable), match="already exists"):
        mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == []

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT tablename
                FROM pg_tables
                WHERE schemaname = 'public'
                  AND tablename IN ('processed_events', 'rides', 'dead_letter_events', 'pipeline_counters');
                """
            )
            assert cur.fetchall() == []

            cur.execute(
                """
                SELECT matviewname
                FROM pg_matviews
                WHERE schemaname = 'public'
                  AND matviewname = 'mv_existing_rides';
                """
            )
            assert cur.fetchone() == ("mv_existing_rides",)

            cur.execute(
                """
                SELECT tablename, pg_get_indexdef('public.idx_processed_events_ride_id'::regclass)
                FROM pg_indexes
                WHERE schemaname = 'public'
                  AND indexname = 'idx_processed_events_ride_id';
                """
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] == "mv_existing_rides"
            assert "mv_existing_rides" in row[1]


def test_invalid_concurrent_index_detected_dropped_and_rebuilt(disposable_db):
    """Verify 0002_ingested_at_idx repairs an existing INVALID index rather than skipping it."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    # Simulate an aborted CREATE INDEX CONCURRENTLY leaving an INVALID index behind
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE INDEX idx_processed_events_ingested_at ON processed_events (ingested_at);"
            )
            cur.execute(
                """
                UPDATE pg_index
                SET indisvalid = false
                WHERE indexrelid = 'idx_processed_events_ingested_at'::regclass;
                """
            )
            cur.execute(
                """
                SELECT indisvalid
                FROM pg_index
                WHERE indexrelid = 'idx_processed_events_ingested_at'::regclass;
                """
            )
            assert cur.fetchone() == (False,)

    revs = mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)
    assert revs == [mig.FORWARD_INGESTED_AT_REVISION]

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT i.indisvalid, i.indisready
                FROM pg_class c
                JOIN pg_index i ON i.indexrelid = c.oid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = 'idx_processed_events_ingested_at';
                """
            )
            assert cur.fetchone() == (True, True)


def test_invalid_index_recovery_refuses_unrelated_conflicting_object(disposable_db):
    """Verify 0002_ingested_at_idx refuses to drop an unrelated conflicting DB object."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    # Create an unrelated INVALID index on a different column (occurred_at) with the same name
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE INDEX idx_processed_events_ingested_at ON processed_events (occurred_at);"
            )
            cur.execute(
                """
                UPDATE pg_index
                SET indisvalid = false
                WHERE indexrelid = 'idx_processed_events_ingested_at'::regclass;
                """
            )

    with pytest.raises(RuntimeError, match="Conflicting database object"):
        mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    # Confirm unrelated index was NOT dropped and revision remains at baseline
    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.BASELINE_REVISION]
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM pg_indexes
                WHERE schemaname = 'public'
                  AND indexname = 'idx_processed_events_ingested_at';
                """
            )
            assert cur.fetchone()[0] == 1


def test_partial_or_altered_index_rejected_on_upgrade_and_downgrade(disposable_db):
    """Verify partial/altered indexes holding the target name are refused on upgrade AND downgrade."""
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    # 1. Partial index on ingested_at (even if invalid) must be refused on upgrade
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE INDEX idx_processed_events_ingested_at ON public.processed_events (ingested_at) "
            "WHERE event_type = 'ride.requested';"
        )
        conn.execute(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'public.idx_processed_events_ingested_at'::regclass;"
        )

    with pytest.raises(RuntimeError, match="Conflicting database object"):
        mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    # 2. If stamped at 0002 with that partial index present, downgrade() must also refuse to drop it
    cfg = mig.build_alembic_config(sqlalchemy_url=sqla_url)
    command.stamp(cfg, mig.FORWARD_INGESTED_AT_REVISION)
    with pytest.raises(RuntimeError, match="Conflicting database object"):
        mig.downgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_get_indexdef('public.idx_processed_events_ingested_at'::regclass);"
            )
            assert "WHERE" in cur.fetchone()[0]


def test_conflicting_search_path_targets_public_schema(disposable_db):
    """Verify explicit public schema qualification prevents search_path hijacking."""
    pg_dsn = disposable_db["pg_dsn"]
    sqla_url = disposable_db["sqla_url"]

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("CREATE SCHEMA rogue_schema;")
        conn.execute(
            "CREATE TABLE rogue_schema.processed_events (id INT PRIMARY KEY, ingested_at TIMESTAMPTZ);"
        )

    sep = "&" if "?" in sqla_url else "?"
    hijacked_url = f"{sqla_url}{sep}options=-csearch_path%3Drogue_schema%2Cpublic"

    revs = mig.upgrade_database(target="head", sqlalchemy_url=hijacked_url)
    assert revs == [mig.FORWARD_INGESTED_AT_REVISION]

    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.alembic_version'), to_regclass('rogue_schema.alembic_version');")
            assert cur.fetchone() == ("alembic_version", None)

            cur.execute(
                "SELECT to_regclass('public.idx_processed_events_ingested_at'), "
                "to_regclass('rogue_schema.idx_processed_events_ingested_at');"
            )
            assert cur.fetchone() == ("idx_processed_events_ingested_at", None)

    revs_down = mig.downgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=hijacked_url)
    assert revs_down == [mig.BASELINE_REVISION]
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.idx_processed_events_ingested_at');")
            assert cur.fetchone()[0] is None


def test_ingested_at_index_changes_postgres_explain_plan(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    # Upgrade to baseline ONLY first (no idx_processed_events_ingested_at)
    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    # Seed 2,500 rows across distinct hours so planner chooses index scan over narrow window
    base_ts = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            rows = [
                (
                    f"EVT-PLAN-{idx:05d}",
                    f"RIDE-PLAN-{idx:05d}",
                    "ride.requested",
                    1,
                    base_ts + timedelta(minutes=idx),
                    base_ts + timedelta(minutes=idx, seconds=1),
                    base_ts + timedelta(minutes=idx, seconds=2),
                    "plan-test",
                    "{}",
                    "streamforge.rides.v1",
                    0,
                    idx,
                )
                for idx in range(2500)
            ]
            cur.executemany(
                """
                INSERT INTO processed_events (
                    event_id, ride_id, event_type, schema_version,
                    occurred_at, produced_at, ingested_at, producer, payload,
                    source_topic, source_partition, source_offset
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s);
                """,
                rows,
            )
        conn.commit()

    window_from = base_ts + timedelta(hours=10)
    window_to = base_ts + timedelta(hours=10, minutes=15)
    explain_sql = """
        EXPLAIN (FORMAT JSON)
        SELECT COUNT(*)
        FROM processed_events
        WHERE ingested_at >= %s AND ingested_at < %s;
    """

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("VACUUM ANALYZE processed_events;")
        with conn.cursor() as cur:
            cur.execute(explain_sql, (window_from, window_to))
            plan_before = json.dumps(cur.fetchone()[0])

    assert "Seq Scan" in plan_before
    assert "idx_processed_events_ingested_at" not in plan_before

    # Apply 0002_ingested_at_idx forward migration
    mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        conn.execute("VACUUM ANALYZE processed_events;")
        with conn.cursor() as cur:
            cur.execute(explain_sql, (window_from, window_to))
            plan_after = json.dumps(cur.fetchone()[0])

    assert "idx_processed_events_ingested_at" in plan_after
    assert any(
        scan in plan_after
        for scan in ("Index Only Scan", "Index Scan", "Bitmap Index Scan")
    )


def test_failed_transactional_migration_rolls_back_cleanly(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    mig.upgrade_database(target=mig.BASELINE_REVISION, sqlalchemy_url=sqla_url)

    engine = create_engine(sqla_url)
    try:
        with pytest.raises(Exception):
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "CREATE INDEX idx_temp_should_rollback ON processed_events (producer);"
                    )
                )
                conn.execute(text("ALTER TABLE non_existent_table ADD COLUMN foo TEXT;"))

        with engine.connect() as conn:
            idx_exists = conn.execute(
                text(
                    "SELECT 1 FROM pg_indexes WHERE tablename = 'processed_events' AND indexname = 'idx_temp_should_rollback';"
                )
            ).fetchone()
            assert idx_exists is None
    finally:
        engine.dispose()

    assert mig.get_current_revisions(sqlalchemy_url=sqla_url) == [mig.BASELINE_REVISION]


def test_alembic_migrated_schema_compatibility_with_repo_analytics_and_roles(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]

    mig.upgrade_database(target="head", sqlalchemy_url=sqla_url)

    # Grant least-privilege permissions inside the disposable DB for existing cluster roles
    # (never alters cluster-level role passwords on running containers)
    with psycopg.connect(pg_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) FROM pg_roles
                WHERE rolname IN ('streamforge_writer', 'streamforge_reader');
                """
            )
            has_roles = cur.fetchone()[0] == 2
            if has_roles:
                cur.execute("GRANT USAGE ON SCHEMA public TO streamforge_writer;")
                cur.execute("GRANT SELECT, INSERT, DELETE ON TABLE processed_events TO streamforge_writer;")
                cur.execute("GRANT SELECT, INSERT, UPDATE ON TABLE rides TO streamforge_writer;")
                cur.execute("GRANT SELECT, INSERT ON TABLE dead_letter_events TO streamforge_writer;")
                cur.execute("GRANT SELECT, INSERT, UPDATE ON TABLE pipeline_counters TO streamforge_writer;")
                cur.execute("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO streamforge_writer;")
                cur.execute("GRANT USAGE ON SCHEMA public TO streamforge_reader;")
                cur.execute(
                    "GRANT SELECT ON TABLE processed_events, rides, dead_letter_events, pipeline_counters TO streamforge_reader;"
                )

    repo = PostgresRepository(dsn=pg_dsn)
    try:
        t0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
        req_event = RideEvent(
            event_id="EVT-COMPAT-001",
            event_type=RideEventType.REQUESTED,
            occurred_at=t0,
            produced_at=t0 + timedelta(milliseconds=10),
            producer="compat-test",
            payload=RideRequestedPayload(
                ride_id="RIDE-COMPAT-001",
                rider_id="RIDER-C1",
                pickup_city=BengaluruZone.KORAMANGALA,
                dropoff_city=BengaluruZone.WHITEFIELD,
                fare_amount=Decimal("350.00"),
            ),
        )
        comp_event = RideEvent(
            event_id="EVT-COMPAT-002",
            event_type=RideEventType.COMPLETED,
            occurred_at=t0 + timedelta(minutes=15),
            produced_at=t0 + timedelta(minutes=15, milliseconds=5),
            producer="compat-test",
            payload=RideCompletedPayload(
                ride_id="RIDE-COMPAT-001",
                driver_id="DRIVER-C1",
                fare_amount=Decimal("380.00"),
                distance_km=Decimal("12.40"),
                duration_seconds=900,
            ),
        )
        res_req = repo.persist_event_and_projection(
            req_event,
            source_topic="streamforge.rides.v1",
            source_partition=0,
            source_offset=10,
            ingested_at=t0 + timedelta(milliseconds=50),
        )
        assert res_req.is_accepted is True
        res_comp = repo.persist_event_and_projection(
            comp_event,
            source_topic="streamforge.rides.v1",
            source_partition=0,
            source_offset=11,
            ingested_at=t0 + timedelta(minutes=15, milliseconds=50),
        )
        assert res_comp.is_accepted is True

        analytics = AnalyticsService(repository=repo)
        overview = analytics.get_metrics_overview(
            from_time=t0 - timedelta(minutes=1),
            to_time=t0 + timedelta(minutes=20),
            time_basis="ingested_at",
        )
        assert overview.total_events == 2
        assert overview.completed_rides == 1
        assert overview.completed_fare_total == Decimal("380.00")

        stats = analytics.get_pipeline_stats()
        assert stats.duplicates_ignored == 0
        assert stats.total_dlq_events == 0

        if has_roles:
            with psycopg.connect(pg_dsn) as role_conn:
                with role_conn.cursor() as cur:
                    cur.execute("SET LOCAL ROLE streamforge_reader;")
                    cur.execute("SELECT COUNT(*) FROM processed_events;")
                    assert cur.fetchone()[0] == 2
    finally:
        repo.close()


def test_migration_cli_end_to_end_on_disposable_db(disposable_db):
    sqla_url = disposable_db["sqla_url"]
    pg_dsn = disposable_db["pg_dsn"]
    base_cmd = [sys.executable, "-m", "streamforge.storage.migrations", "--url", sqla_url]

    res_base = subprocess.run(
        [*base_cmd, "upgrade", "--target", mig.BASELINE_REVISION],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_base.returncode == 0, res_base.stderr
    assert json.loads(res_base.stdout)["current_revisions"] == [mig.BASELINE_REVISION]
    _grant_disposable_role_privileges(pg_dsn)

    res_verify_base = subprocess.run(
        [*base_cmd, "verify-baseline"],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_verify_base.returncode == 0, res_verify_base.stderr
    assert json.loads(res_verify_base.stdout)["matches_baseline"] is True

    res_upgrade = subprocess.run(
        [*base_cmd, "upgrade", "--target", "head"],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_upgrade.returncode == 0, res_upgrade.stderr
    assert json.loads(res_upgrade.stdout)["current_revisions"] == [mig.FORWARD_INGESTED_AT_REVISION]

    res_verify_head = subprocess.run(
        [*base_cmd, "verify-baseline"],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_verify_head.returncode == 1
    head_payload = json.loads(res_verify_head.stdout)
    assert head_payload["matches_baseline"] is False
    assert head_payload["extra_indexes"] == {
        "processed_events": ["idx_processed_events_ingested_at"]
    }

    res_down = subprocess.run(
        [*base_cmd, "downgrade", "--target", mig.BASELINE_REVISION],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_down.returncode == 0, res_down.stderr
    assert json.loads(res_down.stdout)["current_revisions"] == [mig.BASELINE_REVISION]

    res_down_base = subprocess.run(
        [*base_cmd, "downgrade", "--target", "base"],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_down_base.returncode == 2
    assert "irreversible" in res_down_base.stderr
