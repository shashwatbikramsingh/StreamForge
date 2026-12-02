"""Unit tests for StreamForge Alembic migration configuration and safety guards."""

from __future__ import annotations

import configparser
from pathlib import Path
import pytest

from streamforge.config.settings import Settings
from streamforge.storage import migrations as mig


def test_alembic_history_order_and_revisions():
    history = mig.get_migration_history()
    assert [item["revision"] for item in history] == [
        mig.BASELINE_REVISION,
        mig.FORWARD_INGESTED_AT_REVISION,
    ]
    assert history[0]["down_revision"] is None
    assert history[0]["is_head"] is False
    assert history[1]["down_revision"] == mig.BASELINE_REVISION
    assert history[1]["is_head"] is True


def test_alembic_ini_has_no_hardcoded_credentials():
    ini_path = mig.find_alembic_ini()
    parser = configparser.ConfigParser()
    parser.read(ini_path, encoding="utf-8")
    raw_url = parser.get("alembic", "sqlalchemy.url", fallback="").strip()
    assert raw_url == ""


def test_settings_sqlalchemy_postgres_dsn_escapes_and_masks():
    settings = Settings(
        postgres_host="db.internal",
        postgres_port=5432,
        postgres_db="streamforge",
        postgres_user="sf_migrator",
        postgres_password="p@ss#word%123",
        postgres_sslmode="require",
    )
    dsn = settings.sqlalchemy_postgres_dsn
    assert dsn.startswith("postgresql+psycopg://sf_migrator:p%40ss%23word%25123@db.internal:5432/streamforge")
    assert "sslmode=require" in dsn
    summary = settings.safe_summary()
    assert summary["postgres_password"] == "***"
    assert "p@ss#word%123" not in str(settings)


def test_redact_database_url_hides_password():
    raw = "postgresql+psycopg://postgres:super_secret_pw@localhost:5432/streamforge"
    redacted = mig.redact_database_url(raw)
    assert "super_secret_pw" not in redacted
    assert "postgres:***@localhost:5432/streamforge" in redacted


def test_normalize_sqlalchemy_url_converts_postgresql_schemes():
    assert (
        mig.normalize_sqlalchemy_url("postgresql://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )
    assert (
        mig.normalize_sqlalchemy_url("postgres://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )
    assert (
        mig.normalize_sqlalchemy_url("postgresql+psycopg://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )


def test_downgrade_to_base_is_unconditionally_blocked():
    url = "postgresql+psycopg://u:p@localhost:5432/streamforge_test"
    with pytest.raises(mig.MigrationSafetyError, match="irreversible"):
        mig.downgrade_database("base", sqlalchemy_url=url)
    with pytest.raises(mig.MigrationSafetyError, match="irreversible"):
        mig.downgrade_database("0001_baseline:base", sqlalchemy_url=url)


def test_downgrade_to_base_blocked_in_production_too(monkeypatch):
    monkeypatch.setenv("STREAMFORGE_ENV", "production")
    url = "postgresql+psycopg://u:p@localhost:5432/streamforge"
    with pytest.raises(mig.MigrationSafetyError, match="irreversible"):
        mig.downgrade_database("base", sqlalchemy_url=url)


def test_relative_downgrade_reverting_baseline_is_blocked(monkeypatch):
    url = "postgresql+psycopg://u:p@localhost:5432/streamforge_test"
    monkeypatch.setattr(
        mig,
        "get_current_revisions",
        lambda sqlalchemy_url=None: [mig.FORWARD_INGESTED_AT_REVISION],
    )
    with pytest.raises(mig.MigrationSafetyError, match="irreversible baseline"):
        mig.downgrade_database("-2", sqlalchemy_url=url)

    monkeypatch.setenv("STREAMFORGE_ENV", "production")
    with pytest.raises(mig.MigrationSafetyError, match="irreversible baseline"):
        mig.downgrade_database("-2", sqlalchemy_url=url)


def test_downgrade_rejects_empty_target():
    with pytest.raises(mig.MigrationSafetyError, match="must not be empty"):
        mig.downgrade_database("   ", sqlalchemy_url="postgresql+psycopg://u:p@localhost:5432/db")


def test_upgrade_blocks_unstamped_existing_domain_tables(monkeypatch):
    fake_result = mig.SchemaVerificationResult(
        matches_baseline=True,
        already_versioned=False,
        current_revisions=[],
        existing_domain_tables=["dead_letter_events", "pipeline_counters", "processed_events", "rides"],
        summary="unstamped",
    )
    monkeypatch.setattr(mig, "verify_baseline_schema", lambda sqlalchemy_url=None: fake_result)

    def _fail_if_called(*args, **kwargs):
        raise AssertionError("alembic.command.upgrade must not run on unstamped existing tables")

    monkeypatch.setattr(mig.command, "upgrade", _fail_if_called)

    with pytest.raises(mig.MigrationSafetyError, match="adopt-baseline"):
        mig.upgrade_database("head", sqlalchemy_url="postgresql+psycopg://u:p@localhost:5432/db")


@pytest.mark.parametrize(
    "verification",
    [
        mig.SchemaVerificationResult(
            matches_baseline=True,
            already_versioned=True,
            current_revisions=["0001_baseline"],
            summary="already versioned",
        ),
        mig.SchemaVerificationResult(
            matches_baseline=False,
            already_versioned=False,
            missing_tables=["processed_events", "rides"],
            summary="Schema mismatch detected",
        ),
        mig.SchemaVerificationResult(
            matches_baseline=False,
            already_versioned=False,
            extra_indexes={"processed_events": ["idx_unexpected_extra"]},
            summary="Schema mismatch detected: extra_indexes=['processed_events']",
        ),
    ],
)
def test_adopt_baseline_blocks_already_versioned_or_mismatched_schema(monkeypatch, verification):
    monkeypatch.setattr(mig, "verify_baseline_schema", lambda sqlalchemy_url=None: verification)

    def _fail_if_called(*args, **kwargs):
        raise AssertionError("alembic.command.stamp must not run when verification fails")

    monkeypatch.setattr(mig.command, "stamp", _fail_if_called)

    with pytest.raises(mig.MigrationSafetyError):
        mig.adopt_baseline(sqlalchemy_url="postgresql+psycopg://u:p@localhost:5432/db")


def test_cli_history_and_safety_guard_exit_codes(capsys):
    exit_code = mig.main(["history"])
    assert exit_code == 0
    captured = capsys.readouterr()
    assert "0001_baseline" in captured.out
    assert "0002_ingested_at_idx" in captured.out

    guard_exit = mig.main(
        [
            "--url",
            "postgresql+psycopg://postgres:topsecret@localhost:5432/fake_db",
            "downgrade",
            "--target",
            "base",
        ]
    )
    assert guard_exit == 2
    guard_err = capsys.readouterr().err
    assert "topsecret" not in guard_err
    assert "irreversible" in guard_err


def test_verify_roles_and_grants_rejects_unexpected_role_membership():
    class _FakeScalarResult:
        def __init__(self, rows=None, scalar_val=False):
            self._rows = rows or []
            self._scalar = scalar_val

        def fetchall(self):
            return self._rows

        def scalar(self):
            return self._scalar

    class _FakeConn:
        def execute(self, stmt, params=None):
            sql_text = str(stmt)
            if "FROM pg_roles" in sql_text:
                return _FakeScalarResult(
                    rows=[
                        ("streamforge_reader", False, False, False, False, True, False, False),
                        ("streamforge_writer", False, False, False, False, True, False, False),
                    ]
                )
            if "FROM pg_auth_members" in sql_text:
                return _FakeScalarResult(rows=[("streamforge_reader", "pg_read_all_data")])
            return _FakeScalarResult(scalar_val=False)

    issues = mig._verify_roles_and_grants(_FakeConn())
    assert any("unexpected PostgreSQL role membership" in issue for issue in issues)


def test_0002_migration_has_no_create_index_if_not_exists():
    rev_path = (
        Path(__file__).resolve().parents[3]
        / "alembic"
        / "versions"
        / "0002_add_processed_events_ingested_at_index.py"
    )
    src = rev_path.read_text(encoding="utf-8")
    assert "CREATE INDEX CONCURRENTLY IF NOT EXISTS" not in src
    assert "CREATE INDEX CONCURRENTLY idx_processed_events_ingested_at" in src


def test_0001_baseline_has_no_create_index_if_not_exists():
    rev_path = (
        Path(__file__).resolve().parents[3]
        / "alembic"
        / "versions"
        / "0001_baseline_canonical_schema.py"
    )
    src = rev_path.read_text(encoding="utf-8")
    assert "CREATE INDEX IF NOT EXISTS" not in src
    assert "CREATE TABLE IF NOT EXISTS" not in src
    assert src.count("CREATE INDEX idx_") == 11


def test_verify_roles_and_grants_rejects_grant_options_and_column_acls():
    class _FakeResult:
        def __init__(self, rows=None, scalar_val=False):
            self._rows = rows or []
            self._scalar = scalar_val

        def fetchall(self):
            return self._rows

        def scalar(self):
            return self._scalar

    class _FakeGrantOptionConn:
        def execute(self, stmt, params=None):
            sql_text = str(stmt)
            params = params or {}
            if "FROM pg_roles" in sql_text:
                return _FakeResult(
                    rows=[
                        ("streamforge_reader", False, False, False, False, True, False, False),
                        ("streamforge_writer", False, False, False, False, True, False, False),
                    ]
                )
            if "FROM pg_auth_members" in sql_text:
                return _FakeResult(rows=[])
            if "has_schema_privilege" in sql_text:
                role = params.get("role")
                priv = params.get("priv")
                if role == "streamforge_reader" and priv == "USAGE WITH GRANT OPTION":
                    return _FakeResult(scalar_val=True)
                if role == "streamforge_reader" and "has_schema_privilege(:role, 'public', 'USAGE')" in sql_text:
                    return _FakeResult(scalar_val=True)
                if role == "streamforge_writer" and "has_schema_privilege(:role, 'public', 'USAGE')" in sql_text:
                    return _FakeResult(scalar_val=True)
                return _FakeResult(scalar_val=False)
            if "has_table_privilege" in sql_text:
                role = params.get("role")
                tbl = params.get("tbl")
                priv = params.get("priv")
                if role == "streamforge_reader" and tbl == "public.rides" and priv == "SELECT WITH GRANT OPTION":
                    return _FakeResult(scalar_val=True)
                return _FakeResult(scalar_val=False)
            if "a.attacl IS NOT NULL" in sql_text:
                return _FakeResult(rows=[("processed_events", "payload", "{streamforge_reader=w/postgres}")])
            if "has_column_privilege" in sql_text:
                if params.get("role") == "streamforge_reader" and params.get("relname") == "processed_events":
                    return _FakeResult(rows=[("payload", "UPDATE", True, True)])
                return _FakeResult(rows=[])
            if "has_sequence_privilege" in sql_text:
                if (
                    params.get("role") == "streamforge_writer"
                    and params.get("seq") == "public.processed_events_id_seq"
                    and params.get("priv") == "USAGE WITH GRANT OPTION"
                ):
                    return _FakeResult(scalar_val=True)
                return _FakeResult(scalar_val=False)
            return _FakeResult(scalar_val=False)

    issues = mig._verify_roles_and_grants(_FakeGrantOptionConn())
    assert any("USAGE WITH GRANT OPTION on schema public" in m for m in issues)
    assert any("SELECT WITH GRANT OPTION on public.rides" in m for m in issues)
    assert any("unexpected column-level ACL on public.processed_events.payload" in m for m in issues)
    assert any("column UPDATE on public.processed_events.payload is True" in m for m in issues)
    assert any("column UPDATE WITH GRANT OPTION on public.processed_events.payload" in m for m in issues)
    assert any("USAGE WITH GRANT OPTION on sequence public.processed_events_id_seq" in m for m in issues)
