"""Comprehensive unit tests for M6.3.3 encrypted backup retention, locking, and quarantine."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Optional

import pytest

from streamforge.storage import backup_retention as br
from streamforge.storage import backups as bkp


def _make_keyring(
    tmp_path: Optional[Path] = None,
    *,
    current_key_id: str = "k1",
    key_ids: tuple[str, ...] = ("k1",),
    write_file: bool = False,
) -> tuple[bkp.BackupKeyring, Optional[Path], dict[str, str]]:
    keys_b64 = {kid: base64.b64encode(os.urandom(32)).decode("ascii") for kid in key_ids}
    payload = {"schema_version": 1, "current_key_id": current_key_id, "keys": keys_b64}
    if write_file:
        assert tmp_path is not None
        kdir = tmp_path / "ext_keys"
        kdir.mkdir(parents=True, exist_ok=True)
        kp = kdir / "keyring.json"
        kp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        if os.name != "nt":
            os.chmod(kp, 0o600)
        return bkp.BackupKeyring.from_file(kp), kp, keys_b64
    return bkp.BackupKeyring.from_dict(payload), None, keys_b64


def _mock_preflight_ok(src: bkp.BackupSourceConfig, **kwargs) -> bkp.BackupPreflightReport:
    return bkp.BackupPreflightReport(
        database=src.database,
        maintenance_db=src.maintenance_db,
        server_version="PostgreSQL 16.16",
        server_major=16,
        backup_user=src.user,
        is_superuser=False,
        role_inherit=False,
        bypass_rls=False,
        has_inherited_reader_role=True,
        can_set_reader_role=False,
        has_target_connect=True,
        has_maintenance_connect=True,
    )


def _create_synthetic_verified_generation(
    bkp_root: Path,
    *,
    keyring: bkp.BackupKeyring,
    created_dt: datetime,
    tag: str,
    monkeypatch,
) -> bkp.BackupGenerationResult:
    """Create a real SFBKPENC v1 encrypted generation with deterministic timestamp ordering."""
    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password="SyntheticPassword123!",
    )
    dump_bytes = f"PGDMP_SYNTH_{tag}_".encode("utf-8") + os.urandom(512)
    globals_bytes = (
        f"--\n-- PostgreSQL database cluster dump\n-- {tag}\nCREATE ROLE streamforge_reader;\n"
    ).encode("utf-8")

    class _MockPopen:
        def __init__(self, argv, **kwargs):
            self.returncode = 0
            is_glob = "--globals-only" in argv
            self.stdout = io.BytesIO(globals_bytes if is_glob else dump_bytes)
            self.stderr = io.BytesIO(b"")

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

        def terminate(self):
            return None

        def kill(self):
            return None

    monkeypatch.setattr(
        bkp,
        "inspect_pg_client_tools",
        lambda *a, **k: bkp.BackupToolVersions(
            pg_dump_path="/usr/bin/pg_dump",
            pg_dump_version="pg_dump (PostgreSQL) 16.16",
            pg_dump_major=16,
            pg_dumpall_path="/usr/bin/pg_dumpall",
            pg_dumpall_version="pg_dumpall (PostgreSQL) 16.16",
            pg_dumpall_major=16,
        ),
    )
    monkeypatch.setattr(bkp, "preflight_backup_source", _mock_preflight_ok)
    monkeypatch.setattr(subprocess, "Popen", _MockPopen)
    monkeypatch.setattr(
        bkp,
        "generate_backup_id",
        lambda _dt=None: f"{created_dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{tag}",
    )

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return created_dt if tz is None else created_dt.astimezone(tz)

    monkeypatch.setattr(bkp, "datetime", _FixedDatetime)
    return bkp.run_logical_backup(src, bkp_root, keyring=keyring, chunk_size_bytes=1024)


def _snapshot_tree(root: Path) -> dict[str, tuple[str, bytes]]:
    """Capture complete directory/file bytes snapshot for zero-mutation dry-run proofs."""
    snap: dict[str, tuple[str, bytes]] = {}
    for p in sorted(root.rglob("*")):
        rel = p.relative_to(root).as_posix()
        if p.is_dir():
            snap[rel] = ("dir", b"")
        else:
            snap[rel] = ("file", p.read_bytes())
    return snap


def test_retention_policy_counts_newest_protection_and_dry_run_invariance(monkeypatch, tmp_path: Path):
    kr, _kp, raw_keys = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    base_dt = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)

    gens = []
    for i in range(5):
        gens.append(
            _create_synthetic_verified_generation(
                bkp_root,
                keyring=kr,
                created_dt=base_dt + timedelta(hours=i),
                tag=f"gen0{i+1}aa",
                monkeypatch=monkeypatch,
            )
        )
    # Chronological IDs oldest -> newest: gens[0]..gens[4]
    ids = [g.backup_id for g in gens]

    # Reject invalid retain_count (< 1 or bool)
    for bad_rc in (0, -2, True):
        with pytest.raises(bkp.BackupRetentionError):
            bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=bad_rc)  # type: ignore[arg-type]

    # Retain larger than existing -> zero deletions
    res_keep_all = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=10, dry_run=True)
    assert res_keep_all.verified_count == 5
    assert res_keep_all.expired_backup_ids == []
    assert res_keep_all.protected_newest_backup_id == ids[4]

    # Dry-run retain_count=3: zero FS modifications and matches live execution identically
    before_snap = _snapshot_tree(bkp_root)
    dry3 = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=3, dry_run=True)
    after_dry_snap = _snapshot_tree(bkp_root)
    assert before_snap == after_dry_snap
    assert dry3.dry_run is True
    assert dry3.protected_newest_backup_id == ids[4]
    assert dry3.retained_backup_ids == [ids[4], ids[3], ids[2]]
    assert dry3.expired_backup_ids == [ids[1], ids[0]]
    assert [a.action for a in dry3.deletion_audit] == ["dry_run_would_delete", "dry_run_would_delete"]

    live3 = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=3, dry_run=False)
    assert live3.retained_backup_ids == dry3.retained_backup_ids
    assert live3.expired_backup_ids == dry3.expired_backup_ids
    assert [a.action for a in live3.deletion_audit] == ["deleted", "deleted"]
    assert not (bkp_root / ids[0]).exists()
    assert not (bkp_root / ids[1]).exists()
    assert (bkp_root / ids[2]).is_dir()
    assert (bkp_root / ids[3]).is_dir()
    assert (bkp_root / ids[4]).is_dir()
    # Key material must remain untouched
    assert kr.get_key("k1") == base64.b64decode(raw_keys["k1"])

    # Retain 1 generation -> protects newest unconditionally
    live1 = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1, dry_run=False)
    assert live1.retained_backup_ids == [ids[4]]
    assert live1.expired_backup_ids == [ids[3], ids[2]]
    assert (bkp_root / ids[4]).is_dir()

    # Only 1 valid generation left: retain_count=1 MUST keep it forever
    again1 = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1, dry_run=False)
    assert again1.retained_backup_ids == [ids[4]]
    assert again1.expired_backup_ids == []
    assert (bkp_root / ids[4]).is_dir()


def test_retention_preserves_invalid_corrupted_missing_key_and_staging_entries(monkeypatch, tmp_path: Path):
    kr_v1, _kp1, raw_v1 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_rot = bkp.BackupKeyring.from_dict(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k1": raw_v1["k1"], "k2": k2_b64}}
    )
    wrong_kr = bkp.BackupKeyring.from_dict(
        {
            "schema_version": 1,
            "current_key_id": "k2",
            "keys": {"k1": raw_v1["k1"], "k2": base64.b64encode(os.urandom(32)).decode("ascii")},
        }
    )

    bkp_root = tmp_path / "backups"
    base_dt = datetime(2026, 12, 2, 8, 0, 0, tzinfo=timezone.utc)

    # Create g_k1 (k1), plus g_k2_old..g_k2_new (k2) -> 3 verified under kr_rot
    g_k1 = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_v1, created_dt=base_dt, tag="k1oldest", monkeypatch=monkeypatch
    )
    g_valid_1 = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=1), tag="valid001", monkeypatch=monkeypatch
    )
    g_valid_2 = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=2), tag="valid002", monkeypatch=monkeypatch
    )

    # Create 7 additional failure scenarios that MUST NOT be deleted or counted toward retain_count:
    # 1. Incomplete staging dir inside .staging/
    staging_orphan = bkp_root / ".staging" / "pending_job_999"
    staging_orphan.mkdir(parents=True)
    (staging_orphan / ".in_progress.json").write_text('{"status":"in_progress"}', encoding="utf-8")

    # 2. Missing manifest directory
    g_no_manifest = bkp_root / "20261202T120000Z_nomanif"
    g_no_manifest.mkdir()

    # 3. Corrupted HMAC manifest
    g_bad_hmac = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=3), tag="badhmac1", monkeypatch=monkeypatch
    )
    m_path = Path(g_bad_hmac.generation_dir) / "manifest.json"
    m_obj = json.loads(m_path.read_text(encoding="utf-8"))
    m_obj["database_name"] = "tampered"
    m_path.write_text(json.dumps(m_obj), encoding="utf-8")

    # 4. Invalid ciphertext checksum sidecar
    g_bad_sha = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=4), tag="badsha01", monkeypatch=monkeypatch
    )
    sha_p = Path(g_bad_sha.generation_dir) / g_bad_sha.dump_checksum_file
    sha_p.write_text(("0" * 64) + f"  {g_bad_sha.dump_file}\n", encoding="utf-8")

    # 5. Corrupted encrypted artifact bit-flip
    g_bad_ct = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=5), tag="badct001", monkeypatch=monkeypatch
    )
    ct_p = Path(g_bad_ct.generation_dir) / g_bad_ct.dump_file
    raw_ct = bytearray(ct_p.read_bytes())
    raw_ct[-5] ^= 0xFF
    ct_p.write_bytes(bytes(raw_ct))

    # 6. Missing encrypted artifact
    g_miss_enc = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=6), tag="missenc1", monkeypatch=monkeypatch
    )
    (Path(g_miss_enc.generation_dir) / g_miss_enc.globals_file).unlink()

    # 7. Missing checksum sidecar
    g_miss_sha = _create_synthetic_verified_generation(
        bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=7), tag="misssha1", monkeypatch=monkeypatch
    )
    (Path(g_miss_sha.generation_dir) / g_miss_sha.globals_checksum_file).unlink()

    # Wrong key test: with wrong k2 secret, k2 generations become suspicious & preserved, while g_k1 still verifies -> only 1 valid -> 0 deletions!
    res_wrong_key = bkp.prune_backup_generations(bkp_root, keyring=wrong_kr, retain_count=1, dry_run=False)
    assert res_wrong_key.verified_count == 1
    assert res_wrong_key.retained_backup_ids == [g_k1.backup_id]
    assert res_wrong_key.expired_backup_ids == []
    assert (Path(g_valid_1.generation_dir)).is_dir()
    assert (Path(g_valid_2.generation_dir)).is_dir()

    # Missing k1 key test with kr_k2_only: g_k1 missing-key is preserved as suspicious; g_valid_1 & g_valid_2 verified!
    # With retain_count=1: g_valid_2 kept, g_valid_1 deleted, and g_k1 + all 6 broken dirs preserved untouched!
    kr_k2_only = bkp.BackupKeyring.from_dict(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k2": k2_b64}}
    )
    res = bkp.prune_backup_generations(bkp_root, keyring=kr_k2_only, retain_count=1, dry_run=False)
    assert res.protected_newest_backup_id == g_valid_2.backup_id
    assert res.retained_backup_ids == [g_valid_2.backup_id]
    assert res.expired_backup_ids == [g_valid_1.backup_id]
    assert res.ignored_staging_entries == ["pending_job_999"]
    suspicious_by_name = {s.name: s for s in res.suspicious_generations}
    expected_preserved = {
        g_k1.backup_id,
        "20261202T120000Z_nomanif",
        g_bad_hmac.backup_id,
        g_bad_sha.backup_id,
        g_bad_ct.backup_id,
        g_miss_enc.backup_id,
        g_miss_sha.backup_id,
    }
    assert set(suspicious_by_name.keys()) == expected_preserved
    for name in expected_preserved:
        assert (bkp_root / name).is_dir()
        assert suspicious_by_name[name].deleted is False
        assert suspicious_by_name[name].counted_toward_retention is False
    assert suspicious_by_name[g_k1.backup_id].reason == "BackupKeyError"
    assert staging_orphan.is_dir()
    assert (Path(g_valid_2.generation_dir)).is_dir()
    assert not (Path(g_valid_1.generation_dir)).exists()


def test_quarantine_interrupted_cleanup_recovery_and_post_backup_reentrant_lock(monkeypatch, tmp_path: Path):
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    base_dt = datetime(2026, 12, 3, 1, 0, 0, tzinfo=timezone.utc)

    g1 = _create_synthetic_verified_generation(
        bkp_root, keyring=kr, created_dt=base_dt, tag="q001aaaa", monkeypatch=monkeypatch
    )
    g2 = _create_synthetic_verified_generation(
        bkp_root, keyring=kr, created_dt=base_dt + timedelta(hours=1), tag="q002bbbb", monkeypatch=monkeypatch
    )

    # Simulate crash right after quarantine move into .deleting/ before unlinking
    with pytest.raises(KeyboardInterrupt):
        bkp.prune_backup_generations(
            bkp_root,
            keyring=kr,
            retain_count=1,
            dry_run=False,
            _post_quarantine_hook=lambda _q: (_ for _ in ()).throw(KeyboardInterrupt("crash in quarantine")),
        )
    assert not (bkp_root / g1.backup_id).exists()
    assert (bkp_root / ".deleting" / g1.backup_id).is_dir()
    assert (bkp_root / g2.backup_id).is_dir()

    # Dry-run sees abandoned quarantine without removing it
    dry_rec = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1, dry_run=True)
    assert [r.action for r in dry_rec.quarantine_recoveries] == ["dry_run_would_recover_quarantine"]
    assert (bkp_root / ".deleting" / g1.backup_id).is_dir()

    # Live prune recovers abandoned .deleting/ entry cleanly and idempotently
    live_rec = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1, dry_run=False)
    assert [r.action for r in live_rec.quarantine_recoveries] == ["recovered_deleted"]
    assert not (bkp_root / ".deleting" / g1.backup_id).exists()
    assert live_rec.retained_backup_ids == [g2.backup_id]

    # Reentrant single-lock backup + optional post-backup prune
    g3_dt = base_dt + timedelta(hours=2)
    src = bkp.BackupSourceConfig(host="localhost", port=5432, database="streamforge", user="streamforge_backup", password="pw")

    class _MockPopen:
        def __init__(self, argv, **kwargs):
            self.returncode = 0
            b = b"--\n-- PostgreSQL database cluster dump\n--\nCREATE ROLE streamforge_reader;\n" if "--globals-only" in argv else b"PGDMP_G3"
            self.stdout, self.stderr = io.BytesIO(b), io.BytesIO(b"")
        def poll(self): return 0
        def wait(self, timeout=None): return 0
        def terminate(self): pass
        def kill(self): pass

    monkeypatch.setattr(subprocess, "Popen", _MockPopen)
    monkeypatch.setattr(bkp, "generate_backup_id", lambda _d=None: f"{g3_dt.strftime('%Y%m%dT%H%M%SZ')}_g3ccdd")
    g3 = bkp.run_logical_backup(src, bkp_root, keyring=kr, chunk_size_bytes=1024, retain_count=1)
    assert g3.retention is not None
    assert g3.retention["retained_backup_ids"] == [g3.backup_id]
    assert g3.retention["expired_backup_ids"] == [g2.backup_id]
    assert not (bkp_root / g2.backup_id).exists()
    assert (bkp_root / g3.backup_id).is_dir()


def test_real_multiprocess_lock_contention_backup_and_prune(monkeypatch, tmp_path: Path):
    kr, kr_path, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)
    bkp_root = tmp_path / "bkp_lock_test"
    bkp_root.mkdir()
    canon_root = bkp.validate_backup_destination(bkp_root)

    monkeypatch.setattr(
        bkp,
        "inspect_pg_client_tools",
        lambda *a, **k: bkp.BackupToolVersions(
            pg_dump_path="/usr/bin/pg_dump",
            pg_dump_version="pg_dump (PostgreSQL) 16.16",
            pg_dump_major=16,
            pg_dumpall_path="/usr/bin/pg_dumpall",
            pg_dumpall_version="pg_dumpall (PostgreSQL) 16.16",
            pg_dumpall_major=16,
        ),
    )
    monkeypatch.setattr(bkp, "preflight_backup_source", _mock_preflight_ok)

    # Spawn a separate real Python process holding <bkp_root>/.lock
    repo_src = str(Path(__file__).resolve().parents[3] / "src")
    holder_script = "\n".join(
        [
            "import sys, time",
            "from pathlib import Path",
            "from streamforge.storage.backups import exclusive_backup_lock",
            "root = Path(sys.argv[1])",
            "with exclusive_backup_lock(root, operation='test-holder', create_if_missing=True):",
            "    print('LOCK_HELD', flush=True)",
            "    time.sleep(15)",
        ]
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_src
    holder = subprocess.Popen(
        [sys.executable, "-c", holder_script, str(canon_root)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        ready = holder.stdout.readline().strip() if holder.stdout else ""
        if ready != "LOCK_HELD":
            err_msg = holder.stderr.read() if holder.stderr else ""
            raise AssertionError(f"Lock holder exited/failed: stdout={ready!r}, stderr={err_msg!r}")

        # 1. Concurrent prune fails cleanly with BackupLockError and non-zero CLI exit 2
        with pytest.raises(bkp.BackupLockError, match="already running"):
            bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1)

        # 1b. Concurrent backup while prune/holder holds lock also fails cleanly with BackupLockError
        src = bkp.BackupSourceConfig(host="localhost", port=5432, database="streamforge", user="streamforge_backup", password="pw")
        with pytest.raises(bkp.BackupLockError, match="already running"):
            bkp.run_logical_backup(src, bkp_root, keyring=kr)

        # 2. Concurrent dry-run also fails cleanly under active lock contention
        cli_dry = subprocess.run(
            [
                sys.executable,
                "-m",
                "streamforge.storage.backups",
                "--backup-dir",
                str(bkp_root),
                "--keyring-file",
                str(kr_path),
                "prune",
                "--retain-count",
                "1",
                "--dry-run",
            ],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        assert cli_dry.returncode == 2
        assert "lock_contention" in cli_dry.stderr
    finally:
        holder.terminate()
        holder.wait(timeout=5)

    # After lock holder exits, lock is released cleanly and prune succeeds
    after_res = bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1)
    assert after_res.status == "completed"


def test_filesystem_security_symlinks_traversal_and_cli_output(monkeypatch, capsys, tmp_path: Path):
    kr, kr_path, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)
    bkp_root = tmp_path / "bkp_fs_sec"
    bkp_root.mkdir()
    canon_root = bkp._resolve_canonical_path(bkp_root, label="test root")

    # 1. Backup root replaced by symlink -> rejected safely
    monkeypatch.setattr(bkp.os.path, "islink", lambda p: Path(p) == bkp_root)
    with pytest.raises(bkp.BackupSafetyError, match="symlink"):
        bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1)
    monkeypatch.undo()

    # 2. Symlink generation directory -> preserved in suspicious_generations, never deleted
    sym_gen = bkp_root / "20261203T000000Z_symdir"
    sym_gen.mkdir()
    orig_scandir = br.os.scandir

    class _FakeEntry:
        def __init__(self, real_entry, force_sym: bool = False):
            self._real = real_entry
            self.name = real_entry.name
            self.path = real_entry.path
            self._force_sym = force_sym

        def is_symlink(self):
            return True if self._force_sym else self._real.is_symlink()

        def is_dir(self, follow_symlinks=True):
            return False if self._force_sym else self._real.is_dir(follow_symlinks=follow_symlinks)

    class _FakeScandir:
        def __init__(self, target):
            self._cm = orig_scandir(target)

        def __enter__(self):
            entries = self._cm.__enter__()
            return [_FakeEntry(e, force_sym=(e.name == sym_gen.name)) for e in entries]

        def __exit__(self, *args):
            return self._cm.__exit__(*args)

    monkeypatch.setattr(br.os, "scandir", lambda target: _FakeScandir(target))
    sym_res = bkp.prune_backup_generations(canon_root, keyring=kr, retain_count=1)
    assert sym_res.suspicious_generations[0].reason == "symlink_generation_directory"
    assert sym_gen.is_dir()
    monkeypatch.undo()

    # 3. Symlink inside generation directory -> detected and preserved safely
    inner_sym_gen = bkp_root / "20261203T000001Z_innersym"
    inner_sym_gen.mkdir()
    secret_link = inner_sym_gen / "manifest.json"
    secret_link.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        br,
        "_contains_symlink_descendant",
        lambda d, **k: secret_link if Path(d).name == inner_sym_gen.name else None,
    )
    inner_res = bkp.prune_backup_generations(canon_root, keyring=kr, retain_count=1)
    sus_reasons = {s.name: s.reason for s in inner_res.suspicious_generations}
    assert sus_reasons[inner_sym_gen.name] == "symlink_inside_generation"
    assert inner_sym_gen.is_dir()
    monkeypatch.undo()

    # 4. Path traversal in _safe_remove_tree_no_symlinks outside allowed_parent -> blocked
    outside_dir = tmp_path / "outside_important"
    outside_dir.mkdir()
    (outside_dir / "keep.txt").write_text("precious", encoding="utf-8")
    with pytest.raises(bkp.BackupSafetyError, match="unauthorized deletion outside"):
        br._safe_remove_tree_no_symlinks(outside_dir, allowed_parent=bkp_root / ".deleting")
    assert (outside_dir / "keep.txt").is_file()

    # 5. CLI prune --output json & --output text & invalid --prune-dry-run without --retain-count
    rc_json = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_path), "prune", "--retain-count", "2", "--dry-run"])
    assert rc_json == 0
    out_json = json.loads(capsys.readouterr().out)
    assert out_json["dry_run"] is True

    rc_text = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_path), "prune", "--retain-count", "2", "--dry-run", "--output", "text"])
    assert rc_text == 0
    out_text = capsys.readouterr().out
    assert "StreamForge Backup Retention [DRY-RUN]" in out_text

    rc_bad_flag = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_path), "backup", "--prune-dry-run"])
    assert rc_bad_flag == 1
    assert "retention_error" in capsys.readouterr().err


def test_dry_run_missing_lock_edge_cases_and_invariance(monkeypatch, tmp_path: Path):
    """Enforce fail-closed dry-run when .lock is absent alongside mutable generations or .deleting/."""
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))

    # 1. Empty destination without .lock -> succeeds without creating .lock
    empty_root = tmp_path / "empty_no_lock"
    empty_root.mkdir()
    empty_dry = bkp.prune_backup_generations(empty_root, keyring=kr, retain_count=1, dry_run=True)
    assert empty_dry.verified_count == 0
    assert empty_dry.expired_backup_ids == []
    assert not (empty_root / ".lock").exists()
    assert list(empty_root.iterdir()) == []

    # 2. Existing generation without .lock -> fails closed with BackupLockError, zero FS writes
    gen_root = tmp_path / "gens_no_lock"
    _create_synthetic_verified_generation(
        gen_root,
        keyring=kr,
        created_dt=datetime(2026, 12, 3, 20, 0, 0, tzinfo=timezone.utc),
        tag="nolock01",
        monkeypatch=monkeypatch,
    )
    (gen_root / ".lock").unlink()
    before_gen_snap = _snapshot_tree(gen_root)
    with pytest.raises(bkp.BackupLockError, match="without advisory lock"):
        bkp.prune_backup_generations(gen_root, keyring=kr, retain_count=1, dry_run=True)
    assert not (gen_root / ".lock").exists()
    assert _snapshot_tree(gen_root) == before_gen_snap

    # 3. Existing .deleting/ quarantine entries without .lock -> fails closed with BackupLockError
    quar_root = tmp_path / "quar_no_lock"
    quar_entry = quar_root / ".deleting" / "20261203T190000Z_crashed"
    quar_entry.mkdir(parents=True)
    (quar_entry / "part.enc").write_bytes(b"partial")
    before_quar_snap = _snapshot_tree(quar_root)
    with pytest.raises(bkp.BackupLockError, match="existing .deleting/ quarantine entries"):
        bkp.prune_backup_generations(quar_root, keyring=kr, retain_count=1, dry_run=True)
    assert not (quar_root / ".lock").exists()
    assert _snapshot_tree(quar_root) == before_quar_snap

    # 4. Existing 0-byte .lock present & unheld -> dry-run locks cleanly and leaves .lock byte-identical
    empty_lock_root = tmp_path / "zero_lock"
    empty_lock_root.mkdir()
    (empty_lock_root / ".lock").touch()
    before_zero_snap = _snapshot_tree(empty_lock_root)
    dry_zero = bkp.prune_backup_generations(empty_lock_root, keyring=kr, retain_count=1, dry_run=True)
    assert dry_zero.status == "dry_run"
    assert _snapshot_tree(empty_lock_root) == before_zero_snap
