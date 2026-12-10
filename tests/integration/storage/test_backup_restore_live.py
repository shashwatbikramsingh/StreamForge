"""Live Docker PostgreSQL 16 integration tests for M6.4 encrypted backup restoration.

Explicit safety boundary:
- Never mounts, queries, stops, or modifies ``streamforge_postgres_data``.
- Runs exclusively against disposable ``postgres:16-alpine`` containers attached
  to dedicated ``--internal`` Docker networks with ``--rm``, ``--restart=no``, and
  ephemeral ``--tmpfs /var/lib/postgresql/data:rw`` storage.
- Automatically skips when Docker Desktop / engine is unavailable.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import time

import psycopg
import pytest

from streamforge.storage import backup_crypto as bc
from streamforge.storage import backup_restore as rst
from streamforge.storage import backups as bkp


def _require_docker_engine() -> str:
    docker_bin = shutil.which("docker")
    if not docker_bin:
        pytest.skip("Docker CLI unavailable in environment; live M6.4 PG16 restore integration skipped.")
    probe = subprocess.run(
        [docker_bin, "info"],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    if probe.returncode != 0:
        pytest.skip(
            "Docker Engine is stopped or unreachable "
            f"(exit={probe.returncode}); live M6.4 PG16 restore integration skipped."
        )
    return docker_bin


def _wait_pg_ready(conn_kwargs: dict[str, object], *, timeout_seconds: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(**conn_kwargs, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
                    cur.fetchone()
            return
        except psycopg.Error as exc:
            last_err = exc
            time.sleep(0.5)
    raise RuntimeError(f"Disposable PostgreSQL container failed readiness check: {last_err}")


@pytest.fixture(scope="session", autouse=True)
def isolated_integration_database():
    """Never touch localhost:5432; M6.4 live restore tests use isolated disposable containers."""
    yield None


def test_m64_live_encrypted_backup_and_disposable_pg16_restore_roundtrip(tmp_path: Path) -> None:
    """Seed disposable source PG16 -> encrypted M6.3 backup -> M6.4 isolated restore + equivalence."""
    docker_bin = _require_docker_engine()
    if shutil.which("pg_dump") is None or shutil.which("pg_restore") is None or shutil.which("psql") is None:
        pytest.skip("PostgreSQL 16 client tools (pg_dump/pg_restore/psql) unavailable on PATH.")

    suffix = secrets.token_hex(4)
    net_name = f"sf_m64_live_net_{suffix}"
    src_container = f"sf_m64_src_{suffix}"
    dst_container = f"sf_m64_dst_{suffix}"
    pg_pass = f"SfM64LiveSecret!{suffix}"
    src_port = 55441
    dst_port = 55442

    backup_root = tmp_path / "backups"
    temp_root = tmp_path / "restore_tmp"
    backup_root.mkdir()
    temp_root.mkdir()

    keyring_path = tmp_path / "keyring.json"
    keyring_payload = {
        "schema_version": 1,
        "current_key_id": "m64_live_k1",
        "keys": {"m64_live_k1": bc.base64.b64encode(os.urandom(32)).decode("ascii")},
    }
    keyring_path.write_text(json.dumps(keyring_payload, indent=2), encoding="utf-8")
    keyring = bc.BackupKeyring.from_file(keyring_path)

    net_created = False
    try:
        subprocess.run(
            [docker_bin, "network", "create", "--driver", "bridge", "--internal", net_name],
            check=True,
            capture_output=True,
            text=True,
        )
        net_created = True

        for cname, port in ((src_container, src_port), (dst_container, dst_port)):
            subprocess.run(
                [
                    docker_bin,
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    cname,
                    "--restart=no",
                    "--network",
                    net_name,
                    "-p",
                    f"127.0.0.1:{port}:5432",
                    "--tmpfs",
                    "/var/lib/postgresql/data:rw",
                    "-e",
                    f"POSTGRES_PASSWORD={pg_pass}",
                    "-e",
                    "POSTGRES_DB=postgres",
                    "postgres:16-alpine",
                ],
                check=True,
                capture_output=True,
                text=True,
            )

        src_admin_kw = {"host": "127.0.0.1", "port": src_port, "dbname": "postgres", "user": "postgres", "password": pg_pass}
        dst_admin_kw = {"host": "127.0.0.1", "port": dst_port, "dbname": "postgres", "user": "postgres", "password": pg_pass}
        _wait_pg_ready(src_admin_kw)
        _wait_pg_ready(dst_admin_kw)

        with psycopg.connect(**src_admin_kw, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE DATABASE streamforge WITH ENCODING 'UTF8';")
                cur.execute("CREATE ROLE streamforge_reader NOLOGIN;")
                cur.execute("CREATE ROLE streamforge_writer NOLOGIN;")

        src_db_kw = {**src_admin_kw, "dbname": "streamforge"}
        with psycopg.connect(**src_db_kw, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE public.processed_events (
                        id BIGSERIAL PRIMARY KEY,
                        event_id TEXT NOT NULL UNIQUE,
                        payload_hash TEXT NOT NULL
                    );
                    INSERT INTO public.processed_events (event_id, payload_hash)
                    VALUES ('ev-live-1', 'hash-1'), ('ev-live-2', 'hash-2');
                    CREATE INDEX idx_processed_events_event_id ON public.processed_events (event_id);
                    GRANT SELECT ON public.processed_events TO streamforge_reader;
                    GRANT SELECT, INSERT, UPDATE ON public.processed_events TO streamforge_writer;
                    """
                )

        source_cfg = bkp.BackupSourceConfig(
            host="127.0.0.1",
            port=src_port,
            database="streamforge",
            maintenance_db="postgres",
            user="postgres",
            password=pg_pass,
        )
        gen = bkp.run_encrypted_backup(
            source_cfg,
            backup_root=backup_root,
            keyring=keyring,
            allow_superuser=True,
            tag=f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_live",
        )
        source_snapshot = rst.capture_database_equivalence_snapshot(src_db_kw, database="streamforge")

        target_cfg = rst.RestoreTargetConfig(
            host="127.0.0.1",
            port=dst_port,
            target_database="streamforge_restored",
            admin_user="postgres",
            password=pg_pass,
            temp_root=temp_root,
            disposable_container_name=dst_container,
            apply_globals=True,
        )
        result = rst.run_database_restore(
            target_cfg,
            backup_root=backup_root,
            backup_id=gen.backup_id,
            keyring=keyring,
            source_snapshot=source_snapshot,
            expected_tables=("processed_events",),
            environment_note="live_disposable_docker_pg16",
        )
        assert result.status == "succeeded"
        assert result.workspace_cleaned is True
        assert result.validation_result is not None
        assert result.validation_result.matched is True
        assert result.benchmark.rto_status == "measured"
        assert list(temp_root.iterdir()) == []
    finally:
        for cname in (dst_container, src_container):
            subprocess.run([docker_bin, "rm", "-f", cname], capture_output=True, text=True, check=False)
        if net_created:
            subprocess.run([docker_bin, "network", "rm", net_name], capture_output=True, text=True, check=False)
