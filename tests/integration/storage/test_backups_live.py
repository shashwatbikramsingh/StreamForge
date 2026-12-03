"""Live isolated disposable PostgreSQL 16 integration tests for M6.3.1 logical backups.

CRITICAL SAFETY:
1. Never connects to, modifies, or mounts ``streamforge_postgres_data``.
2. Spins up a completely separate disposable ``postgres:16-alpine`` server container
   on an isolated bridge network for role/cluster/PGPASS/pg_dump/pg_dumpall tests.
3. Captures a dynamic read-only baseline of the persistent ``streamforge`` database
   before and after testing (without hard-coding historical counter values).
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import uuid

import psycopg
import pytest

from streamforge.storage import backups as bkp

_REPO_ROOT = Path(__file__).resolve().parents[3]
_INIT_DB_SQL = _REPO_ROOT / "docker" / "init-db.sql"
_PROVISION_BACKUP_ROLE_SQL = _REPO_ROOT / "docker" / "provision-backup-role.sql"
_BACKUP_IMAGE = "streamforge-backup:latest"


def _ensure_backup_image() -> None:
    inspect = subprocess.run(
        ["docker", "image", "inspect", _BACKUP_IMAGE],
        capture_output=True,
        check=False,
    )
    if inspect.returncode != 0:
        subprocess.run(
            [
                "docker",
                "build",
                "-f",
                "docker/Dockerfile",
                "--target",
                "backup",
                "-t",
                _BACKUP_IMAGE,
                ".",
            ],
            cwd=str(_REPO_ROOT),
            check=True,
        )


def _capture_live_streamforge_baseline() -> dict[str, object]:
    """Capture a fresh read-only baseline of the persistent stack via docker compose exec."""
    sql_cmd = (
        "SELECT json_build_object("
        "'databases', (SELECT json_agg(datname ORDER BY datname) FROM pg_database), "
        "'alembic_version', to_regclass('public.alembic_version')::text, "
        "'roles', (SELECT json_agg(rolname ORDER BY rolname) FROM pg_roles WHERE rolname NOT LIKE 'pg_%'), "
        "'counters', (SELECT json_agg(json_build_object('metric_key', metric_key, 'metric_value', metric_value, 'updated_at', updated_at) ORDER BY metric_key) FROM public.pipeline_counters)"
        ");"
    )
    res = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "sh",
            "-c",
            f'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "{sql_cmd}"',
        ],
        cwd=str(_REPO_ROOT),
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(res.stdout.strip())
    vol_res = subprocess.run(
        [
            "docker",
            "volume",
            "inspect",
            "streamforge_postgres_data",
            "--format",
            "{{.Name}}|{{.CreatedAt}}|{{.Mountpoint}}",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    payload["volume"] = vol_res.stdout.strip()
    return payload


def _wait_for_pg(host_port: int, admin_pw: str) -> None:
    dsn = f"host=127.0.0.1 port={host_port} dbname=streamforge user=postgres password={admin_pw}"
    for _ in range(40):
        try:
            with psycopg.connect(dsn, connect_timeout=2) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
                    return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("Disposable PostgreSQL 16 test container did not become ready.")


@pytest.fixture(scope="module")
def disposable_pg16_cluster():
    """Isolated ephemeral postgres:16-alpine container + isolated network (never mounts postgres_data)."""
    suffix = uuid.uuid4().hex[:8]
    net_name = f"sf_m631_net_{suffix}"
    pg_name = f"sf_m631_pg_{suffix}"
    admin_pw = "Admin_M631_Test_Pw!"
    backup_pw = r"Bkp_16:Spec\ial_Pw!"

    subprocess.run(["docker", "network", "create", net_name], check=True, capture_output=True)
    try:
        subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                pg_name,
                "--network",
                net_name,
                "-p",
                "127.0.0.1:0:5432",
                "-e",
                f"POSTGRES_PASSWORD={admin_pw}",
                "-e",
                "POSTGRES_DB=streamforge",
                "postgres:16-alpine",
            ],
            check=True,
            capture_output=True,
        )
        port_res = subprocess.run(
            ["docker", "port", pg_name, "5432/tcp"],
            capture_output=True,
            text=True,
            check=True,
        )
        host_port = int(port_res.stdout.strip().splitlines()[0].rsplit(":", 1)[-1])
        _wait_for_pg(host_port, admin_pw)

        admin_dsn = (
            f"host=127.0.0.1 port={host_port} dbname=streamforge user=postgres password={admin_pw}"
        )
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute(_INIT_DB_SQL.read_text(encoding="utf-8"))
            conn.execute(
                """
                INSERT INTO public.rides (ride_id, status, status_rank, estimated_fare)
                VALUES ('RIDE-BKP-001', 'ride.requested', 1, 210.50);
                INSERT INTO public.processed_events (
                    event_id, ride_id, event_type, occurred_at, produced_at, producer, payload
                )
                VALUES (
                    'EVT-BKP-001', 'RIDE-BKP-001', 'ride.requested', NOW(), NOW(),
                    'backup-test', '{"step":"m6.3.1"}'::jsonb
                );
                INSERT INTO public.dead_letter_events (
                    event_id, ride_id, source_topic, source_partition, source_offset,
                    failure_category, failure_reason, payload
                )
                VALUES (
                    'EVT-DLQ-BKP-1', 'RIDE-BKP-001', 'streamforge.rides.v1', 0, 1,
                    'validation_error', 'synthetic test row', '{}'
                );
                """
            )
            conn.execute("CREATE DATABASE unrelated_private_db;")

        # Explicitly run opt-in provisioning script logic via helper + create tablespace + unrelated table
        bkp.provision_backup_role(
            admin_dsn,
            target_db="streamforge",
            backup_password=backup_pw,
            owner_roles=("postgres",),
        )
        subprocess.run(
            ["docker", "exec", pg_name, "sh", "-c", "mkdir -p /tmp/sf_ts && chown postgres:postgres /tmp/sf_ts"],
            check=True,
            capture_output=True,
        )
        maint_dsn = (
            f"host=127.0.0.1 port={host_port} dbname=postgres user=postgres password={admin_pw}"
        )
        with psycopg.connect(maint_dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLESPACE sf_ts_backup_test LOCATION '/tmp/sf_ts';")

        unrelated_dsn = (
            f"host=127.0.0.1 port={host_port} dbname=unrelated_private_db user=postgres password={admin_pw}"
        )
        with psycopg.connect(unrelated_dsn, autocommit=True) as conn:
            conn.execute(
                "CREATE TABLE public.secret_notes (id int PRIMARY KEY, note text); "
                "INSERT INTO public.secret_notes VALUES (1, 'confidential'); "
                "REVOKE ALL ON TABLE public.secret_notes FROM PUBLIC;"
            )

        yield {
            "network": net_name,
            "pg_container": pg_name,
            "host_port": host_port,
            "admin_dsn": admin_dsn,
            "unrelated_dsn": unrelated_dsn,
            "backup_user": bkp.DEFAULT_BACKUP_USER,
            "backup_pw": backup_pw,
        }
    finally:
        subprocess.run(["docker", "rm", "-f", pg_name], capture_output=True)
        subprocess.run(["docker", "network", "rm", net_name], capture_output=True)


def _run_in_backup_container(
    cluster: dict[str, object],
    host_backup_dir: Path,
    args: list[str],
    *,
    keyring_json: str | None = None,
    password_override: str | None = None,
) -> subprocess.CompletedProcess[str]:
    pw = cluster["backup_pw"] if password_override is None else password_override
    cmd = [
        "docker",
        "run",
        "--rm",
        "-i" if keyring_json is not None else "--detach-keys=ctrl-c",
        "--network",
        str(cluster["network"]),
        "-v",
        f"{host_backup_dir.resolve()}:/backups:rw",
        "-e",
        f"STREAMFORGE_BACKUP_DB_HOST={cluster['pg_container']}",
        "-e",
        "STREAMFORGE_BACKUP_DB_PORT=5432",
        "-e",
        "STREAMFORGE_BACKUP_DB_NAME=streamforge",
        "-e",
        "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
        "-e",
        f"STREAMFORGE_BACKUP_DB_USER={cluster['backup_user']}",
        "-e",
        f"STREAMFORGE_BACKUP_DB_PASSWORD={pw}",
        "-e",
        "STREAMFORGE_BACKUP_DIR=/backups",
    ]
    if keyring_json is not None:
        # Write ephemeral 0600 keyring outside /backups & repo inside container /tmp before execution
        joined_args = " ".join(f'"{a}"' for a in args)
        shell_cmd = (
            "set -e; umask 077; cat > /tmp/sf_test_keyring.json; "
            "chmod 0600 /tmp/sf_test_keyring.json; "
            "export STREAMFORGE_BACKUP_KEYRING_FILE=/tmp/sf_test_keyring.json; "
            f"python -m streamforge.storage.backups --backup-dir /backups {joined_args}"
        )
        cmd += [_BACKUP_IMAGE, "sh", "-c", shell_cmd]
        return subprocess.run(cmd, input=keyring_json, capture_output=True, text=True, check=False)

    cmd = [c for c in cmd if c != "--detach-keys=ctrl-c"]
    cmd += [_BACKUP_IMAGE, "python", "-m", "streamforge.storage.backups", "--backup-dir", "/backups", *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


def test_m632_encrypted_pg16_backup_checksums_manifest_rotation_and_preservation(
    disposable_pg16_cluster, tmp_path: Path
):
    """Prove non-superuser PG 16 streaming encryption, SHA-256, HMAC manifest, key rotation, and preservation."""
    _ensure_backup_image()
    pre_baseline = _capture_live_streamforge_baseline()

    # 1. Verify opt-in provision-backup-role.sql exists & check non-superuser SQL privileges
    assert _PROVISION_BACKUP_ROLE_SQL.is_file()
    source = bkp.BackupSourceConfig(
        host="127.0.0.1",
        port=int(disposable_pg16_cluster["host_port"]),
        database="streamforge",
        maintenance_db="streamforge",
        user=str(disposable_pg16_cluster["backup_user"]),
        password=str(disposable_pg16_cluster["backup_pw"]),
    )
    report = bkp.preflight_backup_source(source, expected_major=16)
    assert report.server_major == 16
    assert report.is_superuser is False
    assert report.role_inherit is False
    assert report.bypass_rls is False
    assert report.has_inherited_reader_role is True
    assert report.can_set_reader_role is False
    assert report.missing_table_selects == []
    assert report.missing_sequence_selects == []

    # 2. Cross-DB isolation: streamforge_backup must NOT read unrelated_private_db.secret_notes
    with pytest.raises(psycopg.errors.InsufficientPrivilege, match="permission denied"):
        with psycopg.connect(
            host="127.0.0.1",
            port=int(disposable_pg16_cluster["host_port"]),
            dbname="unrelated_private_db",
            user=str(disposable_pg16_cluster["backup_user"]),
            password=str(disposable_pg16_cluster["backup_pw"]),
        ) as conn:
            conn.execute("SELECT * FROM public.secret_notes;")

    # 3. Execute real streaming encrypted backup under k1 inside streamforge-backup Docker image
    k1_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_v1_payload = json.dumps({"schema_version": 1, "current_key_id": "k1", "keys": {"k1": k1_b64}})
    kr_v1_obj = bkp.BackupKeyring.from_dict(json.loads(kr_v1_payload))

    bkp_dir = tmp_path / "backups"
    bkp_dir.mkdir(parents=True, exist_ok=True)
    res_preflight = _run_in_backup_container(disposable_pg16_cluster, bkp_dir, ["preflight"])
    assert res_preflight.returncode == 0, res_preflight.stderr
    preflight_json = json.loads(res_preflight.stdout)
    assert preflight_json["tools"]["pg_dump_major"] == 16
    assert preflight_json["tools"]["pg_dumpall_major"] == 16

    res_backup = _run_in_backup_container(
        disposable_pg16_cluster,
        bkp_dir,
        ["backup"],
        keyring_json=kr_v1_payload,
    )
    assert res_backup.returncode == 0, res_backup.stderr
    assert str(disposable_pg16_cluster["backup_pw"]) not in res_backup.stdout
    assert str(disposable_pg16_cluster["backup_pw"]) not in res_backup.stderr
    assert k1_b64 not in res_backup.stdout
    assert k1_b64 not in res_backup.stderr

    payload = json.loads(res_backup.stdout)
    backup_id = payload["backup_id"]
    assert payload["status"] == "completed"
    assert payload["generation_status"] == "completed"
    assert payload["verification_status"] == "cryptographically_verified"
    assert payload["verification_scope"] == "cryptographic_artifacts_only"
    assert payload["restore_tested"] is False
    assert payload["encryption_algorithm"] == "AES-256-GCM"
    assert payload["kdf_algorithm"] == "HKDF-SHA256"
    assert payload["manifest_mac_algorithm"] == "HMAC-SHA256"
    assert payload["key_id"] == "k1"
    assert payload["include_role_passwords"] is False
    assert payload["owner_and_acl_preserved"] is True

    gen_dir = bkp_dir / backup_id
    assert gen_dir.is_dir()
    # Zero plaintext dump files may remain anywhere in generation or staging
    assert not (gen_dir / f"{backup_id}.dump").exists()
    assert not (gen_dir / f"{backup_id}.globals.sql").exists()
    assert (gen_dir / f"{backup_id}.dump.enc").is_file()
    assert (gen_dir / f"{backup_id}.dump.enc.sha256").is_file()
    assert (gen_dir / f"{backup_id}.globals.sql.enc").is_file()
    assert (gen_dir / f"{backup_id}.globals.sql.enc.sha256").is_file()
    assert (gen_dir / "manifest.json").is_file()
    assert list((bkp_dir / ".staging").iterdir()) == []

    # 4. Validate GNU coreutils sha256sum -c inside backup image against both encrypted sidecars
    sha_check = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-v",
            f"{bkp_dir.resolve()}:/backups:ro",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            (
                f"cd /backups/{backup_id} && "
                f"sha256sum -c {backup_id}.dump.enc.sha256 && "
                f"sha256sum -c {backup_id}.globals.sql.enc.sha256"
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert f"{backup_id}.dump.enc: OK" in sha_check.stdout
    assert f"{backup_id}.globals.sql.enc: OK" in sha_check.stdout

    # Host-side full cryptographic & HMAC manifest verification
    verified_manifest_k1 = bkp.verify_generation_crypto(gen_dir, keyring=kr_v1_obj, expected_backup_id=backup_id)
    assert verified_manifest_k1["schema_version"] == 1
    assert verified_manifest_k1["verification"]["status"] == "cryptographically_verified"
    assert verified_manifest_k1["verification"]["scope"] == "cryptographic_artifacts_only"
    assert verified_manifest_k1["verification"]["restore_tested"] is False
    assert k1_b64 not in (gen_dir / "manifest.json").read_text(encoding="utf-8")

    # 5. Bounded-memory decryption into pg_restore stdin & globals check to confirm schema/data/ACLs
    globals_plain_buf = bytearray()
    bkp.decrypt_file(
        gen_dir / f"{backup_id}.globals.sql.enc",
        keyring=kr_v1_obj,
        expected_backup_id=backup_id,
        expected_artifact_id="globals.sql",
        plaintext_sink=globals_plain_buf.extend,
    )
    globals_text = globals_plain_buf.decode("utf-8")
    assert "CREATE ROLE streamforge_reader;" in globals_text
    assert "CREATE ROLE streamforge_writer;" in globals_text
    assert "CREATE ROLE streamforge_backup_reader;" in globals_text
    assert "CREATE ROLE streamforge_backup;" in globals_text
    assert "GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE" in globals_text
    assert "CREATE TABLESPACE sf_ts_backup_test" in globals_text
    assert "PASSWORD" not in globals_text

    dump_plain_buf = bytearray()
    bkp.decrypt_file(
        gen_dir / f"{backup_id}.dump.enc",
        keyring=kr_v1_obj,
        expected_backup_id=backup_id,
        expected_artifact_id="database.dump",
        plaintext_sink=dump_plain_buf.extend,
    )
    toc_proc = subprocess.run(
        ["docker", "run", "--rm", "-i", _BACKUP_IMAGE, "pg_restore", "--list"],
        input=bytes(dump_plain_buf),
        capture_output=True,
        check=True,
    )
    toc_out = toc_proc.stdout.decode("utf-8")
    assert "TABLE DATA public processed_events" in toc_out
    assert "TABLE DATA public rides" in toc_out

    sql_proc = subprocess.run(
        ["docker", "run", "--rm", "-i", _BACKUP_IMAGE, "pg_restore", "-f", "-"],
        input=bytes(dump_plain_buf),
        capture_output=True,
        check=True,
    )
    sql_out = sql_proc.stdout.decode("utf-8")
    assert "ALTER TABLE public.processed_events OWNER TO postgres;" in sql_out
    assert "GRANT SELECT ON TABLE public.rides TO streamforge_reader;" in sql_out
    assert "GRANT SELECT,INSERT,DELETE ON TABLE public.processed_events TO streamforge_writer;" in sql_out

    # 6. Key rotation live test: rotate to k2, execute second live backup, verify both k1 and k2
    kr_rotated_payload = json.dumps(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k1": k1_b64, "k2": k2_b64}}
    )
    kr_rotated_obj = bkp.BackupKeyring.from_dict(json.loads(kr_rotated_payload))
    res_backup_k2 = _run_in_backup_container(
        disposable_pg16_cluster,
        bkp_dir,
        ["backup"],
        keyring_json=kr_rotated_payload,
    )
    assert res_backup_k2.returncode == 0, res_backup_k2.stderr
    payload_k2 = json.loads(res_backup_k2.stdout)
    backup_id_k2 = payload_k2["backup_id"]
    assert payload_k2["key_id"] == "k2"
    assert bkp.verify_generation_crypto(gen_dir, keyring=kr_rotated_obj)["encryption"]["key_id"] == "k1"
    assert bkp.verify_generation_crypto(bkp_dir / backup_id_k2, keyring=kr_rotated_obj)["encryption"]["key_id"] == "k2"

    # Removing k1 fails verification of backup_1 explicitly (zero silent fallback)
    kr_k2_only = bkp.BackupKeyring.from_dict(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k2": k2_b64}}
    )
    with pytest.raises(bkp.BackupKeyError, match="refusing silent fallback"):
        bkp.verify_generation_crypto(gen_dir, keyring=kr_k2_only)

    # 7. Verify strict POSIX 0700/0600 permissions inside real Linux container filesystem (/tmp/posix_bkp)
    posix_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            (
                "set -e; umask 077; cat > /tmp/posix_keyring.json; chmod 0600 /tmp/posix_keyring.json; "
                "export STREAMFORGE_BACKUP_KEYRING_FILE=/tmp/posix_keyring.json; "
                "OUT=$(python -m streamforge.storage.backups --backup-dir /tmp/posix_bkp backup); "
                "ID=$(python -c \"import json,sys; print(json.loads(sys.argv[1])['backup_id'])\" \"$OUT\"); "
                "stat -c '%a' /tmp/posix_bkp \"/tmp/posix_bkp/$ID\" "
                "\"/tmp/posix_bkp/$ID/$ID.dump.enc\" \"/tmp/posix_bkp/$ID/$ID.dump.enc.sha256\" "
                "\"/tmp/posix_bkp/$ID/$ID.globals.sql.enc\" \"/tmp/posix_bkp/$ID/$ID.globals.sql.enc.sha256\" "
                "\"/tmp/posix_bkp/$ID/manifest.json\"; "
                "id -u"
            ),
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=True,
    )
    assert posix_proc.stdout.strip().splitlines() == [
        "700", "700", "600", "600", "600", "600", "600", "10001"
    ]

    # 7b. Real Linux PG 16 retention, dry-run, POSIX flock contention, symlink preservation & backup --retain-count
    ret_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            """
            set -e
            umask 077
            cat > /tmp/ret_keyring.json
            chmod 0600 /tmp/ret_keyring.json
            export STREAMFORGE_BACKUP_KEYRING_FILE=/tmp/ret_keyring.json
            mkdir -p /tmp/ret_bkp
            G1=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp backup | python -c "import json,sys; print(json.load(sys.stdin)['backup_id'])")
            sleep 0.05
            G2=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp backup | python -c "import json,sys; print(json.load(sys.stdin)['backup_id'])")
            sleep 0.05
            G3=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp backup | python -c "import json,sys; print(json.load(sys.stdin)['backup_id'])")

            # Add real POSIX symlink dir, incomplete staging dir, and corrupted/incomplete gen dir
            ln -s /etc /tmp/ret_bkp/20261203T000000Z_symdir
            mkdir -p /tmp/ret_bkp/20261203T000001Z_corrupt
            echo '{"schema_version":1,"backup_id":"tampered"}' > /tmp/ret_bkp/20261203T000001Z_corrupt/manifest.json
            mkdir -p /tmp/ret_bkp/.staging/pending_01
            echo '{"status":"in_progress"}' > /tmp/ret_bkp/.staging/pending_01/.in_progress.json

            DRY_JSON=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 2 --dry-run)
            echo "$DRY_JSON" | python -c "import json,sys; d=json.load(sys.stdin); assert d['dry_run'] is True; assert d['expired_backup_ids']==['$G1']; assert d['retained_backup_ids']==['$G3','$G2']"
            test -d "/tmp/ret_bkp/$G1"

            # Real POSIX flock contention across processes -> competing prune & backup exit 2
            rm -f /tmp/unlock_ret
            python -c "import time; from pathlib import Path; from streamforge.storage.backups import exclusive_backup_lock;
with exclusive_backup_lock(Path('/tmp/ret_bkp'), operation='holder', create_if_missing=True):
    print('LOCKED', flush=True);
    dl = time.monotonic() + 30.0
    while not Path('/tmp/unlock_ret').exists() and time.monotonic() < dl:
        time.sleep(0.1)" > /tmp/lock_flag &
            HPID=$!
            for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do grep -q LOCKED /tmp/lock_flag && break; sleep 0.2; done
            set +e
            python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 2 2>/tmp/lock_err.json
            LOCK_RC=$?
            python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp backup 2>/tmp/lock_bkp_err.json
            LOCK_BKP_RC=$?
            set -e
            touch /tmp/unlock_ret
            wait $HPID
            test "$LOCK_RC" -eq 2
            test "$LOCK_BKP_RC" -eq 2
            grep -q "lock_contention" /tmp/lock_err.json
            grep -q "lock_contention" /tmp/lock_bkp_err.json

            LIVE_JSON=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 2)
            echo "$LIVE_JSON" | python -c "import json,sys; d=json.load(sys.stdin); assert d['expired_backup_ids']==['$G1']; assert d['retained_backup_ids']==['$G3','$G2']; sus={s['name'] for s in d['suspicious_generations']}; assert {'20261203T000000Z_symdir','20261203T000001Z_corrupt'}.issubset(sus)"
            test ! -e "/tmp/ret_bkp/$G1"
            test -L "/tmp/ret_bkp/20261203T000000Z_symdir"
            test -d "/tmp/ret_bkp/20261203T000001Z_corrupt"
            test -d "/tmp/ret_bkp/.staging/pending_01"

            # Backup + post-backup retention under single lock (--retain-count 1)
            G4_OUT=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp backup --retain-count 1)
            G4_ID=$(echo "$G4_OUT" | python -c "import json,sys; d=json.load(sys.stdin); r=d['retention']; assert r['retained_backup_ids']==[d['backup_id']]; assert set(r['expired_backup_ids'])=={'$G2','$G3'}; print(d['backup_id'])")

            # Simulate crashed cleanup inside .deleting/ -> dry-run inspects without deleting, live recovers idempotently & keeps only verified G4
            mkdir -p /tmp/ret_bkp/.deleting/20261201T000000Z_abandoned
            echo "partial" > /tmp/ret_bkp/.deleting/20261201T000000Z_abandoned/part.tmp
            REC_DRY=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 1 --dry-run)
            echo "$REC_DRY" | python -c "import json,sys; d=json.load(sys.stdin); assert d['quarantine_recoveries'][0]['action']=='dry_run_would_recover_quarantine'; assert d['expired_backup_ids']==[]; assert d['retained_backup_ids']==['$G4_ID']"
            test -d "/tmp/ret_bkp/.deleting/20261201T000000Z_abandoned"

            REC_LIVE=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 1)
            echo "$REC_LIVE" | python -c "import json,sys; d=json.load(sys.stdin); assert d['quarantine_recoveries'][0]['action']=='recovered_deleted'; assert d['expired_backup_ids']==[]; assert d['retained_backup_ids']==['$G4_ID']"
            test ! -e "/tmp/ret_bkp/.deleting/20261201T000000Z_abandoned"
            # Repeated prune is idempotent and always keeps the sole verified generation G4 + suspicious dirs untouched
            IDEM=$(python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 1)
            echo "$IDEM" | python -c "import json,sys; d=json.load(sys.stdin); assert d['retained_backup_ids']==['$G4_ID']; assert d['expired_backup_ids']==[]; assert d['quarantine_recoveries']==[]"
            test -d "/tmp/ret_bkp/$G4_ID"
            test -L "/tmp/ret_bkp/20261203T000000Z_symdir"
            test -d "/tmp/ret_bkp/20261203T000001Z_corrupt"

            # Dry-run missing .lock edge cases in real Linux container:
            # 1) Empty dir without .lock -> succeeds without creating .lock
            mkdir -p /tmp/empty_nolock
            python -m streamforge.storage.backups --backup-dir /tmp/empty_nolock prune --retain-count 1 --dry-run > /dev/null
            test ! -e /tmp/empty_nolock/.lock
            # 2) Existing generation without .lock -> fails closed exit 2 without recreating .lock
            rm -f /tmp/ret_bkp/.lock
            set +e
            python -m streamforge.storage.backups --backup-dir /tmp/ret_bkp prune --retain-count 1 --dry-run 2>/tmp/nolock_err.json
            NOLOCK_RC=$?
            set -e
            test "$NOLOCK_RC" -eq 2
            test ! -e /tmp/ret_bkp/.lock
            grep -q "lock_contention" /tmp/nolock_err.json
            echo "LIVE_RETENTION_OK"
            """,
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "LIVE_RETENTION_OK" in ret_proc.stdout

    # 7c. Real Linux PG 16 standalone verify CLI (--backup-id, --all, historical k1+k2, pg_restore --list TOC, concurrent flock, corruption)
    ver_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-v",
            f"{bkp_dir.resolve()}:/backups:rw",
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            f"""
            set -e
            umask 077
            cat > /tmp/ver_keyring.json
            chmod 0600 /tmp/ver_keyring.json
            export STREAMFORGE_BACKUP_KEYRING_FILE=/tmp/ver_keyring.json

            # Pre-verify snapshot inside /backups/{backup_id} & /backups/{backup_id_k2}
            SNAP_BEFORE=$(sha256sum /backups/{backup_id}/manifest.json /backups/{backup_id}/*.enc /backups/{backup_id_k2}/manifest.json /backups/{backup_id_k2}/*.enc)

            # Verify historical k1 generation individually (text & json) and --all (k1 + k2)
            TEXT_OUT=$(python -m streamforge.storage.backups --backup-dir /backups verify --backup-id {backup_id} --output text) || {{ echo "TEXT_FAIL_OUT=$TEXT_OUT"; exit 1; }}
            echo "$TEXT_OUT" | grep -q "restore_not_tested"
            ALL_JSON=$(python -m streamforge.storage.backups --backup-dir /backups verify --all) || {{ echo "ALL_FAIL_JSON=$ALL_JSON"; exit 1; }}
            echo "$ALL_JSON" | python -c "import json,sys; d=json.load(sys.stdin); assert d['overall_status']=='passed_restore_not_tested', d; assert d['restore_tested'] is False; assert d['passed_count']==2; assert d['failed_count']==0; assert all(r['cryptographically_verified'] and r['archive_readable'] and r['globals_structurally_valid'] for r in d['results'])"

            SNAP_AFTER=$(sha256sum /backups/{backup_id}/manifest.json /backups/{backup_id}/*.enc /backups/{backup_id_k2}/manifest.json /backups/{backup_id_k2}/*.enc)
            test "$SNAP_BEFORE" = "$SNAP_AFTER"

            # Real POSIX shared flock allows concurrent verify while blocking exclusive prune
            rm -f /tmp/unlock_sh
            python -c "import time; from pathlib import Path; from streamforge.storage.backups import shared_backup_lock;
with shared_backup_lock(Path('/backups'), operation='verify-hold', create_if_missing=False):
    print('SH_HELD', flush=True);
    dl = time.monotonic() + 30.0
    while not Path('/tmp/unlock_sh').exists() and time.monotonic() < dl:
        time.sleep(0.1)" > /tmp/sh_flag &
            SPID=$!
            for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do grep -q SH_HELD /tmp/sh_flag && break; sleep 0.2; done
            python -m streamforge.storage.backups --backup-dir /backups verify --backup-id {backup_id} > /dev/null
            set +e
            python -m streamforge.storage.backups --backup-dir /backups prune --retain-count 1 2>/tmp/sh_prune_err.json
            PRUNE_BLOCK_RC=$?
            set -e
            touch /tmp/unlock_sh
            wait $SPID
            test "$PRUNE_BLOCK_RC" -eq 2
            grep -q "lock_contention" /tmp/sh_prune_err.json

            # Live container corruption detection: flipped ciphertext causes exit 1 without touching files
            mkdir -p /tmp/corrupt_v
            cp -r /backups/{backup_id_k2} /tmp/corrupt_v/{backup_id_k2}
            touch /tmp/corrupt_v/.lock
            python -c "from pathlib import Path; p=Path('/tmp/corrupt_v/{backup_id_k2}/{backup_id_k2}.dump.enc'); b=bytearray(p.read_bytes()); b[-3]^=0xFF; p.write_bytes(bytes(b))"
            set +e
            CORRUPT_OUT=$(python -m streamforge.storage.backups --backup-dir /tmp/corrupt_v verify --all)
            CORRUPT_RC=$?
            set -e
            test "$CORRUPT_RC" -eq 1
            echo "$CORRUPT_OUT" | python -c "import json,sys; d=json.load(sys.stdin); assert d['failed_count']==1; assert d['results'][0]['failure_category']=='checksum_mismatch'"
            echo "LIVE_VERIFY_OK"
            """,
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=False,
    )
    assert ver_proc.returncode == 0, f"ver_proc failed ({ver_proc.returncode}):\nSTDOUT:\n{ver_proc.stdout}\nSTDERR:\n{ver_proc.stderr}"
    assert "LIVE_VERIFY_OK" in ver_proc.stdout

    # 7d. Real Linux PG 16 M6.3.5 scheduled-run, render-schedule, 0700/0600 status perms, POSIX contention & auth failure
    sched_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-v",
            f"{bkp_dir.resolve()}:/backups:rw",
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            f"""
            set -e
            umask 077
            cat > /tmp/sched_keyring.json
            chmod 0600 /tmp/sched_keyring.json
            export STREAMFORGE_BACKUP_KEYRING_FILE=/tmp/sched_keyring.json

            # 1. render-schedule validates both XML & systemd templates with zero secret leaks
            python -m streamforge.storage.backups --backup-dir /backups render-schedule --target all --out-dir /tmp/rendered_sched --retain-count 2 --timeout-seconds 300 --windows-user-id 'CORP\\sf_backup' --windows-logon-type InteractiveToken --wrapper-script 'C:\\StreamForge\\scripts\\scheduled_backup.ps1' --working-dir 'C:\\StreamForge' > /tmp/render_out.json
            test -f /tmp/rendered_sched/streamforge-backup.service
            test -f /tmp/rendered_sched/streamforge-backup.timer
            test -f /tmp/rendered_sched/streamforge-backup-daily.task.xml

            # 2. Live one-shot scheduled-run against PG 16 with verification + retention + isolated 0700/0600 status & logs
            SCHED_JSON=$(python -m streamforge.storage.backups --backup-dir /backups scheduled-run --job-id live-pg16-sched --trigger-source systemd_timer --status-file /tmp/sched_status/backup_status.json --log-file /tmp/sched_logs/ops.log --retain-count 2 --timeout-seconds 120)
            echo "$SCHED_JSON" | python -c "import json,sys; d=json.load(sys.stdin); s=d['status']; assert s['execution_status']=='succeeded', s; assert s['exit_code']==0; assert s['verification_status']=='cryptographically_verified'; assert s['restore_tested'] is False; assert s['retention_status']=='completed'"
            test "$(stat -c '%a' /tmp/sched_status)" = "700"
            test "$(stat -c '%a' /tmp/sched_status/backup_status.json)" = "600"
            test "$(stat -c '%a' /tmp/sched_logs)" = "700"
            test "$(stat -c '%a' /tmp/sched_logs/ops.log)" = "600"
            GOOD_ID=$(python -c "import json; print(json.load(open('/tmp/sched_status/backup_status.json'))['last_successful_backup_id'])")
            test -n "$GOOD_ID"
            if grep -q "{disposable_pg16_cluster['backup_pw']}" /tmp/sched_status/backup_status.json /tmp/sched_logs/ops.log; then
                echo "SECRET_LEAKED_IN_SCHED_OUTPUT"
                exit 99
            fi

            # 3. Live POSIX exclusive lock blocks scheduled-run cleanly (exit 2, lock_contention, preserves last_successful_backup_id)
            rm -f /tmp/unlock_sched
            python -c "import time; from pathlib import Path; from streamforge.storage.backups import exclusive_backup_lock;
with exclusive_backup_lock(Path('/backups'), operation='live-sched-hold', create_if_missing=True):
    print('EX_LOCK_HELD', flush=True);
    dl = time.monotonic() + 30.0
    while not Path('/tmp/unlock_sched').exists() and time.monotonic() < dl:
        time.sleep(0.1)" > /tmp/sched_lock_flag &
            LPID=$!
            for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do grep -q EX_LOCK_HELD /tmp/sched_lock_flag && break; sleep 0.2; done
            set +e
            python -m streamforge.storage.backups --backup-dir /backups scheduled-run --job-id live-pg16-sched --status-file /tmp/sched_status/backup_status.json --log-file /tmp/sched_logs/ops.log 2>/tmp/sched_lock_err.json
            LOCK_RC=$?
            set -e
            touch /tmp/unlock_sched
            wait $LPID
            test "$LOCK_RC" -eq 2
            python -c "import json; d=json.load(open('/tmp/sched_status/backup_status.json')); assert d['execution_status']=='lock_contention', d; assert d['failure_category']=='lock_contention'; assert d['last_successful_backup_id']=='$GOOD_ID'"

            # 4. Wrong DB credentials -> authentication_failed, exit 1, preserves last_successful_backup_id, redacts bad password
            set +e
            STREAMFORGE_BACKUP_DB_PASSWORD='WrongLiveSchedPassword!456' python -m streamforge.storage.backups --backup-dir /backups scheduled-run --job-id live-pg16-sched --status-file /tmp/sched_status/backup_status.json --log-file /tmp/sched_logs/ops.log 2>/tmp/sched_auth_err.json
            AUTH_RC=$?
            set -e
            test "$AUTH_RC" -eq 1
            python -c "import json; d=json.load(open('/tmp/sched_status/backup_status.json')); assert d['execution_status']=='failed', d; assert d['failure_category']=='authentication_failed'; assert d['last_successful_backup_id']=='$GOOD_ID'; assert d['consecutive_failures']==2; assert 'WrongLiveSchedPassword!456' not in (d['redacted_error_summary'] or '')"
            if grep -q "WrongLiveSchedPassword!456" /tmp/sched_status/backup_status.json /tmp/sched_logs/ops.log /tmp/sched_auth_err.json; then
                echo "BAD_PASSWORD_LEAKED"
                exit 98
            fi
            echo "LIVE_SCHED_OK"
            """,
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=False,
    )
    assert sched_proc.returncode == 0, f"sched_proc failed ({sched_proc.returncode}):\nSTDOUT:\n{sched_proc.stdout}\nSTDERR:\n{sched_proc.stderr}"
    assert "LIVE_SCHED_OK" in sched_proc.stdout

    # 7e. Real Windows PowerShell 5.1 Container-mode + file-based secrets + live `docker inspect` verification
    ps_exe = shutil.which("powershell.exe") or shutil.which("powershell")
    if ps_exe is not None:
        ps_root = tmp_path / "ps_live_e2e"
        ps_bkp = ps_root / "backup data"
        ps_status = ps_root / "status dir"
        ps_logs = ps_root / "log dir"
        ps_secrets = ps_root / "ext secrets"
        ps_bkp.mkdir(parents=True)
        ps_status.mkdir(parents=True)
        ps_logs.mkdir(parents=True)
        ps_secrets.mkdir(parents=True)

        ps_kr = ps_secrets / "backup_keyring.json"
        ps_kr.write_text(kr_rotated_payload, encoding="utf-8")
        ps_pw_file = ps_secrets / "backup_db_password"
        ps_pw_file.write_text(str(disposable_pg16_cluster["backup_pw"]) + "\n", encoding="utf-8", newline="\n")
        # Strictly NON-SECRET env file: zero passwords, zero keys
        ps_env = ps_secrets / "backup.env"
        ps_env.write_text(
            "\n".join(
                [
                    f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
                    "STREAMFORGE_BACKUP_DB_PORT=5432",
                    "STREAMFORGE_BACKUP_DB_NAME=streamforge",
                    "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
                    f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
                ]
            )
            + "\n",
            encoding="utf-8",
            newline="\n",
        )

        inspect_name = f"sf_m631_ps_inspect_{uuid.uuid4().hex[:8]}"
        wrapper_path = _REPO_ROOT / "scripts" / "scheduled_backup.ps1"
        ps_live_proc = subprocess.Popen(
            [
                ps_exe,
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(wrapper_path),
                "-Mode",
                "Container",
                "-JobId",
                "ps-live-container",
                "-TriggerSource",
                "task_scheduler",
                "-TimeoutSeconds",
                "120",
                "-RetainCount",
                "2",
                "-Image",
                _BACKUP_IMAGE,
                "-Network",
                str(disposable_pg16_cluster["network"]),
                "-ContainerName",
                inspect_name,
                "-BackupHostDir",
                str(ps_bkp),
                "-StatusHostDir",
                str(ps_status),
                "-LogHostDir",
                str(ps_logs),
                "-DbPasswordHostFile",
                str(ps_pw_file),
                "-KeyringHostFile",
                str(ps_kr),
                "-EnvFile",
                str(ps_env),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        live_inspect_data = None
        deadline = time.monotonic() + 30.0
        while ps_live_proc.poll() is None and time.monotonic() < deadline:
            insp = subprocess.run(
                ["docker", "inspect", inspect_name],
                capture_output=True,
                text=True,
                check=False,
            )
            if insp.returncode == 0 and insp.stdout.strip():
                parsed = json.loads(insp.stdout)
                if parsed:
                    live_inspect_data = parsed[0]
                    if live_inspect_data.get("State", {}).get("Running"):
                        break
            time.sleep(0.03)

        ps_stdout, ps_stderr = ps_live_proc.communicate(timeout=120)
        assert ps_live_proc.returncode == 0, (
            f"PowerShell Container mode failed ({ps_live_proc.returncode}):\n"
            f"STDOUT:\n{ps_stdout}\nSTDERR:\n{ps_stderr}"
        )

        # Verify live docker inspect captured real running Config.Env, Args, User & RO mounts with ZERO secrets
        assert live_inspect_data is not None, "Expected live docker inspect snapshot during container run."
        cfg_obj = live_inspect_data["Config"]
        host_cfg = live_inspect_data.get("HostConfig", {})
        env_list = cfg_obj.get("Env", [])
        args_list = live_inspect_data.get("Args", [])
        assert cfg_obj.get("User") == "10001:10001"
        assert host_cfg.get("CapDrop") == ["ALL"]
        assert "no-new-privileges:true" in (host_cfg.get("SecurityOpt") or [])
        assert "STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password" in env_list
        assert not any(e.startswith("STREAMFORGE_BACKUP_DB_PASSWORD=") for e in env_list)
        assert not any(e.startswith("POSTGRES_PASSWORD=") for e in env_list)
        assert not any(e.startswith("STREAMFORGE_BACKUP_KEYS=") for e in env_list)
        env_joined = "\n".join(env_list)
        args_joined = " ".join(str(a) for a in args_list)
        for secret_val in (str(disposable_pg16_cluster["backup_pw"]), k1_b64, k2_b64):
            assert secret_val not in env_joined
            assert secret_val not in args_joined
        secret_mounts = [
            m for m in live_inspect_data.get("Mounts", []) if m.get("Destination") == "/run/secrets/backup_db_password"
        ]
        assert len(secret_mounts) == 1 and secret_mounts[0].get("RW") is False

        # Verify --rm cleanup removed the container completely
        ps_leftover = subprocess.run(
            ["docker", "ps", "-a", "--filter", f"name={inspect_name}", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            check=True,
        )
        assert ps_leftover.stdout.strip() == ""

        ps_payload = json.loads(ps_stdout)
        ps_st = ps_payload["status"]
        ps_bkp_meta = ps_payload["backup"]
        ps_ver_meta = ps_payload["verification"]
        assert ps_st["execution_status"] == "succeeded"
        assert ps_st["exit_code"] == 0
        assert ps_st["trigger_source"] == "task_scheduler"
        assert ps_st["verification_status"] == "cryptographically_verified"
        assert ps_st["restore_tested"] is False
        assert ps_st["retention_status"] == "completed"
        assert ps_bkp_meta["key_id"] == "k2"
        assert ps_ver_meta["cryptographically_verified"] is True
        assert ps_ver_meta["archive_readable"] is True
        assert ps_ver_meta["globals_structurally_valid"] is True

        created_id = ps_st["last_successful_backup_id"]
        gen_host_dir = ps_bkp / created_id
        assert gen_host_dir.is_dir()
        assert (gen_host_dir / "manifest.json").is_file()
        assert (gen_host_dir / f"{created_id}.dump.enc").is_file()
        assert (gen_host_dir / f"{created_id}.globals.sql.enc").is_file()
        assert not (gen_host_dir / f"{created_id}.dump").exists()
        assert not (gen_host_dir / f"{created_id}.globals.sql").exists()

        status_json_text = (ps_status / "backup_status.json").read_text(encoding="utf-8")
        log_text = (ps_logs / "backup_ops.log").read_text(encoding="utf-8")
        assert json.loads(status_json_text)["last_successful_backup_id"] == created_id
        assert "scheduled_backup_succeeded" in log_text
        for secret_val in (str(disposable_pg16_cluster["backup_pw"]), k1_b64, k2_b64):
            assert secret_val not in status_json_text
            assert secret_val not in log_text
            assert secret_val not in ps_stdout
            assert secret_val not in ps_stderr
        assert list(ps_status.glob("*.tmp.*")) == []

    # 8. Negative security tests:
    # Missing keyring rejected
    no_key_proc = _run_in_backup_container(disposable_pg16_cluster, bkp_dir, ["backup"])
    assert no_key_proc.returncode == 1

    # Permissive 0644 keyring and keyring inside /backups rejected inside Linux container (exit 2)
    bad_kr_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-v",
            f"{bkp_dir.resolve()}:/backups:rw",
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            (
                "cat > /tmp/bad_perm_key.json; chmod 0644 /tmp/bad_perm_key.json; "
                "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/bad_perm_key.json backup"
            ),
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_kr_proc.returncode == 2
    assert "permissive mode" in bad_kr_proc.stderr

    inside_bkp_kr_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "-v",
            f"{bkp_dir.resolve()}:/backups:rw",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            (
                "cat > /backups/.bad_inside_key.json; chmod 0600 /backups/.bad_inside_key.json; "
                "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /backups/.bad_inside_key.json backup"
            ),
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=False,
    )
    try:
        assert inside_bkp_kr_proc.returncode == 2
        assert "backup destination" in inside_bkp_kr_proc.stderr
    finally:
        (bkp_dir / ".bad_inside_key.json").unlink(missing_ok=True)

    # POSIX real ln -s symlink isolation positive & negative tests inside Linux container
    sym_proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-i",
            "--network",
            str(disposable_pg16_cluster["network"]),
            "-v",
            f"{bkp_dir.resolve()}:/backups:rw",
            "-e",
            f"STREAMFORGE_BACKUP_DB_HOST={disposable_pg16_cluster['pg_container']}",
            "-e",
            "STREAMFORGE_BACKUP_DB_PORT=5432",
            "-e",
            "STREAMFORGE_BACKUP_DB_NAME=streamforge",
            "-e",
            "STREAMFORGE_BACKUP_MAINTENANCE_DB=streamforge",
            "-e",
            f"STREAMFORGE_BACKUP_DB_USER={disposable_pg16_cluster['backup_user']}",
            "-e",
            f"STREAMFORGE_BACKUP_DB_PASSWORD={disposable_pg16_cluster['backup_pw']}",
            _BACKUP_IMAGE,
            "sh",
            "-c",
            (
                "set -e; "
                "cat > /tmp/sym_real_key.json; chmod 0600 /tmp/sym_real_key.json; "
                "cp /tmp/sym_real_key.json /backups/.sym_target_bkp.json; chmod 0600 /backups/.sym_target_bkp.json; "
                "ln -s /tmp/sym_real_key.json /tmp/sym_ok.json; "
                "ln -s /backups/.sym_target_bkp.json /tmp/sym_bkp.json; "
                "ln -s /var/lib/postgresql/data/key.json /tmp/sym_pgdata.json; "
                "ln -s /tmp/streamforge_postgres_data/key.json /tmp/sym_pgvol.json; "
                "python -c 'from streamforge.storage.backups import validate_keyring_path; "
                "p = validate_keyring_path(\"/tmp/sym_ok.json\", backup_root=\"/tmp/posix_bkp\"); "
                "assert p.name == \"sym_real_key.json\"'; "
                "set +e; "
                "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/sym_bkp.json backup; RC1=$?; "
                "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/sym_pgdata.json backup; RC2=$?; "
                "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/sym_pgvol.json backup; RC3=$?; "
                "rm -f /backups/.sym_target_bkp.json; "
                "echo \"SYM_RCS=$RC1,$RC2,$RC3\""
            ),
        ],
        input=kr_rotated_payload,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "SYM_RCS=2,2,2" in sym_proc.stdout
    assert "backup destination" in sym_proc.stderr
    assert "PostgreSQL data directory" in sym_proc.stderr
    assert "persistent volume" in sym_proc.stderr

    # Wrong DB password redacted & rejected
    bad_pw_proc = _run_in_backup_container(
        disposable_pg16_cluster,
        bkp_dir,
        ["backup"],
        keyring_json=kr_rotated_payload,
        password_override="WrongSecret:999!",
    )
    assert bad_pw_proc.returncode == 2
    assert "WrongSecret:999!" not in bad_pw_proc.stderr
    assert k2_b64 not in bad_pw_proc.stderr

    # RLS and ungranted Large Objects fail closed
    admin_dsn = str(disposable_pg16_cluster["admin_dsn"])
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE TABLE public.rls_guard_test (id int PRIMARY KEY); "
            "ALTER TABLE public.rls_guard_test ENABLE ROW LEVEL SECURITY;"
        )
    try:
        with pytest.raises(bkp.BackupPrivilegeError, match="Row-Level Security"):
            bkp.preflight_backup_source(source, expected_major=16)
        rls_proc = _run_in_backup_container(
            disposable_pg16_cluster, bkp_dir, ["backup"], keyring_json=kr_rotated_payload
        )
        assert rls_proc.returncode == 2
        assert "Row-Level Security" in rls_proc.stderr
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS public.rls_guard_test;")

    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute("SELECT lo_from_bytea(424242, 'secret_blob'::bytea);")
    try:
        with pytest.raises(bkp.BackupPrivilegeError, match="large object"):
            bkp.preflight_backup_source(source, expected_major=16)
        lo_proc = _run_in_backup_container(
            disposable_pg16_cluster, bkp_dir, ["backup"], keyring_json=kr_rotated_payload
        )
        assert lo_proc.returncode == 2
        assert "large object" in lo_proc.stderr

        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute("GRANT SELECT ON LARGE OBJECT 424242 TO streamforge_backup_reader;")
        lo_report = bkp.preflight_backup_source(source, expected_major=16)
        assert lo_report.ungranted_large_objects == 0
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute("SELECT lo_unlink(424242);")

    # Verify ALTER DEFAULT PRIVILEGES automatically covers newly created table owned by postgres
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE public.dynamic_bkp_check (id int PRIMARY KEY, note text);")
    try:
        dyn_report = bkp.preflight_backup_source(source, expected_major=16)
        assert dyn_report.missing_table_selects == []
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS public.dynamic_bkp_check;")

    # 9. Post-test dynamic preservation comparison on persistent live streamforge DB
    post_baseline = _capture_live_streamforge_baseline()
    assert post_baseline["volume"] == pre_baseline["volume"]
    assert post_baseline["databases"] == pre_baseline["databases"]
    assert post_baseline["roles"] == pre_baseline["roles"]
    assert post_baseline["alembic_version"] == pre_baseline["alembic_version"]

    pre_counters = {c["metric_key"]: c for c in pre_baseline["counters"]}
    post_counters = {c["metric_key"]: c for c in post_baseline["counters"]}
    assert post_counters["ro_test_counter"] == pre_counters["ro_test_counter"]
    assert post_counters["transient_retries"] == pre_counters["transient_retries"]
