"""Unit tests for M6.3.4 independent backup integrity verification."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
from typing import Optional

import pytest

from streamforge.storage import backup_crypto as bc
from streamforge.storage import backup_retention as br
from streamforge.storage import backup_verify as bv
from streamforge.storage import backups as bkp

_VALID_TOC_TEXT = """\
;
; Archive created at 2026-12-03 19:00:00 UTC
;     dbname: streamforge
;
214; 1259 16388 SEQUENCE public processed_events_id_seq postgres
215; 1259 16389 TABLE public processed_events postgres
216; 1259 16405 TABLE public rides postgres
217; 1259 16420 SEQUENCE public dead_letter_events_id_seq postgres
218; 1259 16421 TABLE public dead_letter_events postgres
219; 1259 16435 TABLE public pipeline_counters postgres
3374; 0 16389 TABLE DATA public processed_events postgres
3375; 0 16405 TABLE DATA public rides postgres
3376; 0 16421 TABLE DATA public dead_letter_events postgres
3377; 0 16435 TABLE DATA public pipeline_counters postgres
3382; 0 0 SEQUENCE SET public processed_events_id_seq postgres
3383; 0 0 SEQUENCE SET public dead_letter_events_id_seq postgres
"""

_VALID_GLOBALS_BYTES = (
    b"--\n-- PostgreSQL database cluster dump\n--\n"
    b"\\restrict test_pg16_token\n"
    b"CREATE ROLE streamforge_reader;\n"
    b"ALTER ROLE streamforge_reader WITH NOSUPERUSER;\n"
    b"CREATE ROLE streamforge_writer;\n"
    b"GRANT streamforge_backup_reader TO streamforge_backup WITH INHERIT TRUE, SET FALSE;\n"
    b"CREATE TABLESPACE sf_ts_verify LOCATION '/tmp/sf_ts';\n"
    b"\\unrestrict test_pg16_token\n"
)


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
        kp = kdir / "verify_keyring.json"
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


def _patch_pg_tools(
    monkeypatch,
    *,
    pg_restore_stdout: bytes = _VALID_TOC_TEXT.encode("utf-8"),
    pg_restore_stderr: bytes = b"",
    pg_restore_rc: int = 0,
):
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
    monkeypatch.setattr(
        bkp,
        "inspect_pg_restore_tool",
        lambda *a, **k: ("/usr/bin/pg_restore", "pg_restore (PostgreSQL) 16.16", 16),
    )
    monkeypatch.setattr(bkp, "preflight_backup_source", _mock_preflight_ok)

    def _mock_popen(argv, **kwargs):
        exe = Path(argv[0]).name
        if exe == "pg_restore" or "--list" in argv:
            class _RestorePopen:
                def __init__(self):
                    self.returncode = pg_restore_rc
                    self.stdin = io.BytesIO()
                    self.stdout = io.BytesIO(pg_restore_stdout)
                    self.stderr = io.BytesIO(pg_restore_stderr)

                def poll(self):
                    return self.returncode

                def wait(self, timeout=None):
                    return self.returncode

                def terminate(self):
                    pass

                def kill(self):
                    pass

            return _RestorePopen()

        class _DumpPopen:
            def __init__(self):
                self.returncode = 0
                is_glob = "--globals-only" in argv
                data = _VALID_GLOBALS_BYTES if is_glob else (b"PGDMP_SYNTH_" + os.urandom(2048))
                self.stdout = io.BytesIO(data)
                self.stderr = io.BytesIO(b"")

            def poll(self):
                return 0

            def wait(self, timeout=None):
                return 0

            def terminate(self):
                pass

            def kill(self):
                pass

        return _DumpPopen()

    monkeypatch.setattr(subprocess, "Popen", _mock_popen)


def _create_generation(
    bkp_root: Path,
    *,
    keyring: bkp.BackupKeyring,
    created_dt: datetime,
    tag: str,
    monkeypatch,
    globals_bytes: bytes = _VALID_GLOBALS_BYTES,
    dump_bytes: Optional[bytes] = None,
    chunk_size_bytes: int = 1024,
) -> bkp.BackupGenerationResult:
    _patch_pg_tools(monkeypatch)
    raw_dump = dump_bytes if dump_bytes is not None else (b"PGDMP_SYNTH_" + tag.encode() + os.urandom(2048))
    raw_glob = globals_bytes

    def _custom_popen(argv, **kwargs):
        class _P:
            def __init__(self):
                self.returncode = 0
                is_glob = "--globals-only" in argv
                self.stdout = io.BytesIO(raw_glob if is_glob else raw_dump)
                self.stderr = io.BytesIO(b"")

            def poll(self): return 0
            def wait(self, timeout=None): return 0
            def terminate(self): pass
            def kill(self): pass

        return _P()

    monkeypatch.setattr(subprocess, "Popen", _custom_popen)
    monkeypatch.setattr(
        bkp,
        "generate_backup_id",
        lambda _d=None: f"{created_dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{tag}",
    )
    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password="VerifySecretPassword123!",
    )
    return bkp.run_logical_backup(src, bkp_root, keyring=keyring, chunk_size_bytes=chunk_size_bytes)


def _snapshot_tree(root: Path) -> dict[str, tuple[str, bytes]]:
    snap: dict[str, tuple[str, bytes]] = {}
    for p in sorted(root.rglob("*")):
        rel = p.relative_to(root).as_posix()
        snap[rel] = ("dir", b"") if p.is_dir() else ("file", p.read_bytes())
    return snap


def _re_sign_artifact_and_manifest(gen_dir: Path, *, art_key: str, new_enc_bytes: bytes, new_pt_bytes: bytes, keyring: bkp.BackupKeyring) -> None:
    """Re-seal sidecar + manifest cleanly with valid HMAC so we can test post-crypto archive/globals checks."""
    m_path = gen_dir / "manifest.json"
    m = json.loads(m_path.read_text(encoding="utf-8"))
    art = m["artifacts"][art_key]
    (gen_dir / art["filename"]).write_bytes(new_enc_bytes)
    new_ct_sha = hashlib.sha256(new_enc_bytes).hexdigest()
    art["size_bytes"] = len(new_enc_bytes)
    art["ciphertext_sha256"] = new_ct_sha
    art["plaintext_size_bytes"] = len(new_pt_bytes)
    art["plaintext_sha256"] = hashlib.sha256(new_pt_bytes).hexdigest()
    (gen_dir / art["checksum_file"]).write_text(f"{new_ct_sha}  {art['filename']}\n", encoding="utf-8")
    signed = bc.sign_manifest(m, keyring=keyring, key_id=m["encryption"]["key_id"])
    m_path.write_text(json.dumps(signed, indent=2), encoding="utf-8")


def test_verify_valid_generations_historical_key_cli_and_fs_invariance(monkeypatch, capsys, tmp_path: Path):
    kr_k1, _kp1, raw_k1 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    bkp_root = tmp_path / "backups"
    base_dt = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
    g1 = _create_generation(bkp_root, keyring=kr_k1, created_dt=base_dt, tag="histk1aa", monkeypatch=monkeypatch)

    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_rot_path = tmp_path / "ext_keys" / "rot_keyring.json"
    kr_rot_path.parent.mkdir(parents=True, exist_ok=True)
    kr_rot_path.write_text(
        json.dumps({"schema_version": 1, "current_key_id": "k2", "keys": {"k1": raw_k1["k1"], "k2": k2_b64}}),
        encoding="utf-8",
    )
    if os.name != "nt":
        os.chmod(kr_rot_path, 0o600)
    kr_rot = bkp.BackupKeyring.from_file(kr_rot_path)
    g2 = _create_generation(bkp_root, keyring=kr_rot, created_dt=base_dt + timedelta(hours=1), tag="currk2bb", monkeypatch=monkeypatch)

    # Add staging & quarantine entries -> must be excluded/reported without altering them
    (bkp_root / ".staging" / "pending_job").mkdir(parents=True)
    (bkp_root / ".deleting" / "old_quarantine").mkdir(parents=True)

    _patch_pg_tools(monkeypatch)
    before = _snapshot_tree(bkp_root)

    res_single = bkp.verify_backup_generations(bkp_root, keyring=kr_rot, backup_id=g1.backup_id)
    assert res_single.overall_status == "passed_restore_not_tested"
    assert res_single.restore_status == "restore_not_tested"
    assert res_single.restore_tested is False
    assert res_single.total_generations == 1
    assert res_single.passed_count == 1
    assert res_single.failed_count == 0
    r1 = res_single.results[0]
    assert r1.key_id == "k1"
    assert r1.cryptographically_verified is True
    assert r1.archive_readable is True
    assert r1.globals_structurally_valid is True
    assert r1.restore_tested is False
    assert r1.states == [
        "cryptographically_verified",
        "archive_readable",
        "globals_structurally_valid",
        "restore_not_tested",
    ]
    assert r1.checks["archive"]["toc_entry_count"] == 12
    assert "streamforge_reader" in r1.checks["globals"]["roles_detected"]
    assert "streamforge_writer" in r1.checks["globals"]["roles_detected"]
    assert "sf_ts_verify" in r1.checks["globals"]["tablespaces_detected"]

    # CLI verify --all JSON & human output
    rc_all = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_rot_path), "verify", "--all"])
    assert rc_all == 0
    out_all = json.loads(capsys.readouterr().out)
    assert out_all["passed_count"] == 2
    assert out_all["failed_count"] == 0
    assert out_all["restore_status"] == "restore_not_tested"
    assert out_all["ignored_staging_entries"] == ["pending_job"]
    assert out_all["quarantine_entries_present"] == ["old_quarantine"]

    rc_text = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_rot_path), "verify", "--backup-id", g2.backup_id, "--output", "text"])
    assert rc_text == 0
    text_out = capsys.readouterr().out
    assert "StreamForge Backup Verification [SINGLE] status=passed_restore_not_tested" in text_out
    assert "restore_not_tested" in text_out

    assert _snapshot_tree(bkp_root) == before


def test_verify_corruption_tampering_archive_and_globals_failures(monkeypatch, tmp_path: Path):
    kr_v1, _kp1, raw_k1 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_rot = bkp.BackupKeyring.from_dict({"schema_version": 1, "current_key_id": "k2", "keys": {"k1": raw_k1["k1"], "k2": k2_b64}})
    wrong_kr = bkp.BackupKeyring.from_dict({"schema_version": 1, "current_key_id": "k1", "keys": {"k1": base64.b64encode(os.urandom(32)).decode("ascii")}})
    kr_k2_only = bkp.BackupKeyring.from_dict({"schema_version": 1, "current_key_id": "k2", "keys": {"k2": k2_b64}})

    bkp_root = tmp_path / "bkp_corrupt"
    base_dt = datetime(2026, 12, 3, 14, 0, 0, tzinfo=timezone.utc)
    # Use small chunk size to test multi-chunk reorder/duplicate/truncation/trailing attacks
    multi_dump = b"PGDMP_MULTI_" + os.urandom(2500)
    g = _create_generation(
        bkp_root,
        keyring=kr_v1,
        created_dt=base_dt,
        tag="attack01",
        monkeypatch=monkeypatch,
        dump_bytes=multi_dump,
        chunk_size_bytes=1024,
    )
    gen_dir = Path(g.generation_dir)
    orig_snapshot = _snapshot_tree(gen_dir)

    def _restore_orig():
        for p in list(gen_dir.iterdir()):
            if p.is_dir():
                p.rmdir()
            else:
                p.unlink()
        for rel, (kind, data) in orig_snapshot.items():
            if kind == "file":
                (gen_dir / rel).write_bytes(data)

    _patch_pg_tools(monkeypatch)

    # 1. Wrong encryption key (HMAC fails with wrong key) & Missing historical key (BackupKeyError)
    r_wrong = bkp.verify_backup_generations(bkp_root, keyring=wrong_kr, backup_id=g.backup_id).results[0]
    assert r_wrong.overall_status == "verification_failed" and r_wrong.failure_category == "manifest_error"
    assert "wrong key" in (r_wrong.failure_reason or "").lower()

    r_miss_k1 = bkp.verify_backup_generations(bkp_root, keyring=kr_k2_only, backup_id=g.backup_id).results[0]
    assert r_miss_k1.overall_status == "verification_failed" and r_miss_k1.failure_category == "missing_or_invalid_key"

    # 2. Invalid manifest HMAC & unsupported schema version & missing manifest
    m_obj = json.loads((gen_dir / "manifest.json").read_text(encoding="utf-8"))
    m_obj["database_name"] = "evil_db"
    (gen_dir / "manifest.json").write_text(json.dumps(m_obj), encoding="utf-8")
    r_hmac = bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0]
    assert r_hmac.failure_category == "manifest_error" and r_hmac.manifest_valid is False
    _restore_orig()

    m_ver = json.loads((gen_dir / "manifest.json").read_text(encoding="utf-8"))
    m_ver["schema_version"] = 99
    (gen_dir / "manifest.json").write_text(json.dumps(m_ver), encoding="utf-8")
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "manifest_error"
    _restore_orig()

    (gen_dir / "manifest.json").unlink()
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "missing_manifest"
    _restore_orig()

    # 3. Missing artifact & missing checksum & incorrect checksum sidecar
    (gen_dir / g.dump_file).unlink()
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "missing_artifact"
    _restore_orig()

    (gen_dir / g.globals_checksum_file).unlink()
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "missing_checksum"
    _restore_orig()

    (gen_dir / g.dump_checksum_file).write_text(("f" * 64) + f"  {g.dump_file}\n", encoding="utf-8")
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "checksum_mismatch"
    _restore_orig()

    # 4. Unexpected stray file & plaintext leak rejection
    (gen_dir / "unexpected.txt").write_text("stray", encoding="utf-8")
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "unexpected_files"
    _restore_orig()

    # 5. Modified ciphertext / truncated / trailing bytes / reordered / duplicated chunks (with re-signed sidecar+manifest to test deep AEAD)
    enc_orig = (gen_dir / g.dump_file).read_bytes()
    bio = io.BytesIO(enc_orig)
    hdr_obj, hdr_bytes = bc.EncryptedArtifactHeader.read_from(bio)
    frames = []
    while True:
        pre = bio.read(bc._FRAME_PREFIX_STRUCT.size)
        if not pre:
            break
        fl, ln = bc._FRAME_PREFIX_STRUCT.unpack(pre)
        frames.append((fl, ln, bio.read(ln)))
    assert len(frames) >= 3

    def _rebuild(flist):
        return hdr_bytes + b"".join(bc._FRAME_PREFIX_STRUCT.pack(a, b) + c for a, b, c in flist)

    # Bit-flip without sidecar update -> checksum_mismatch; with re-signed sidecar/manifest -> crypto_error
    flipped = bytearray(enc_orig)
    flipped[-2] ^= 0x01
    (gen_dir / g.dump_file).write_bytes(bytes(flipped))
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "checksum_mismatch"

    for bad_stream in (
        bytes(flipped),
        enc_orig[:-15],
        enc_orig + b"\x00",
        _rebuild([frames[1], frames[0], frames[2]]),
        _rebuild([frames[0], frames[0], frames[1], frames[2]]),
    ):
        _re_sign_artifact_and_manifest(gen_dir, art_key="database_dump", new_enc_bytes=bad_stream, new_pt_bytes=multi_dump, keyring=kr_v1)
        res_bad = bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0]
        assert res_bad.failure_category == "crypto_error" and res_bad.cryptographically_verified is False
        _restore_orig()

    # 6. Wrong backup_id & wrong artifact identity swap
    other_g = _create_generation(bkp_root, keyring=kr_v1, created_dt=base_dt + timedelta(hours=2), tag="other002", monkeypatch=monkeypatch)
    _patch_pg_tools(monkeypatch)
    _re_sign_artifact_and_manifest(
        gen_dir,
        art_key="database_dump",
        new_enc_bytes=(Path(other_g.generation_dir) / other_g.dump_file).read_bytes(),
        new_pt_bytes=multi_dump,
        keyring=kr_v1,
    )
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "crypto_error"
    _restore_orig()

    _re_sign_artifact_and_manifest(
        gen_dir,
        art_key="database_dump",
        new_enc_bytes=(gen_dir / g.globals_file).read_bytes(),
        new_pt_bytes=_VALID_GLOBALS_BYTES,
        keyring=kr_v1,
    )
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0].failure_category == "crypto_error"
    _restore_orig()

    # 7. Cryptographically valid archive rejected by pg_restore --list OR invalid TOC missing required tables
    _patch_pg_tools(monkeypatch, pg_restore_rc=1, pg_restore_stderr=b"pg_restore: error: input file does not appear to be a valid archive\n")
    res_bad_arc = bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0]
    assert res_bad_arc.cryptographically_verified is True
    assert res_bad_arc.archive_readable is False
    assert res_bad_arc.overall_status == "verification_failed"
    assert "cryptographically_verified" in res_bad_arc.states and "verification_failed" in res_bad_arc.states

    _patch_pg_tools(monkeypatch, pg_restore_stdout=b"215; 1259 16389 TABLE public processed_events postgres\n", pg_restore_rc=0)
    res_bad_toc = bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0]
    assert res_bad_toc.cryptographically_verified is True
    assert res_bad_toc.archive_readable is False
    assert "rides" in res_bad_toc.checks["archive"]["missing_tables"]

    # 8. Cryptographically valid malformed globals SQL OR password material -> cryptographically_verified=True, globals_structurally_valid=False
    bad_globs_enc_path = gen_dir / "tmp_glob.enc"
    for bad_glob in (
        b"-- missing header\nCREATE ROLE streamforge_reader;\n",
        b"--\n-- PostgreSQL database cluster dump\n--\nCREATE ROLE incomplete_stmt",
        b"--\n-- PostgreSQL database cluster dump\n--\nCREATE ROLE bad_pw WITH PASSWORD 'leaked';\n",
    ):
        stats_g = bc.encrypt_stream_to_file(
            io.BytesIO(bad_glob),
            bad_globs_enc_path,
            keyring=kr_v1,
            backup_id=g.backup_id,
            artifact_id="globals.sql",
            chunk_size_bytes=1024,
        )
        _re_sign_artifact_and_manifest(
            gen_dir,
            art_key="globals_dump",
            new_enc_bytes=bad_globs_enc_path.read_bytes(),
            new_pt_bytes=bad_glob,
            keyring=kr_v1,
        )
        bad_globs_enc_path.unlink(missing_ok=True)
        _patch_pg_tools(monkeypatch)
        res_bad_glob = bkp.verify_backup_generations(bkp_root, keyring=kr_v1, backup_id=g.backup_id).results[0]
        assert res_bad_glob.cryptographically_verified is True
        assert res_bad_glob.globals_structurally_valid is False
        assert res_bad_glob.overall_status == "verification_failed"
        assert res_bad_glob.failure_category == "globals_invalid"
        _restore_orig()

    # verify --all reports invalid generation inside backup_root explicitly (never silently skipped!)
    assert bkp.verify_backup_generations(bkp_root, keyring=kr_rot, verify_all=True).passed_count == 2
    bad_dir = bkp_root / "20261203T000000Z_broken"
    bad_dir.mkdir()
    res_all_with_bad = bkp.verify_backup_generations(bkp_root, keyring=kr_rot, verify_all=True)
    assert res_all_with_bad.passed_count == 2 and res_all_with_bad.failed_count == 1


def test_verify_filesystem_security_symlinks_traversal_and_interrupt(monkeypatch, capsys, tmp_path: Path):
    kr, kr_path, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)
    bkp_root = tmp_path / "bkp_sec"
    g = _create_generation(
        bkp_root,
        keyring=kr,
        created_dt=datetime(2026, 12, 3, 18, 0, 0, tzinfo=timezone.utc),
        tag="sec00001",
        monkeypatch=monkeypatch,
    )

    # 1. Path traversal --backup-id -> exit 2 safety_or_privilege
    rc_trav = bkp.main(["--backup-dir", str(bkp_root), "--keyring-file", str(kr_path), "verify", "--backup-id", "../outside"])
    assert rc_trav == 2
    assert "safety_or_privilege" in capsys.readouterr().err

    # 2. Backup-root symlink replacement -> BackupSafetyError
    monkeypatch.setattr(bkp.os.path, "islink", lambda p: Path(p) == bkp_root)
    with pytest.raises(bkp.BackupSafetyError, match="symlink"):
        bkp.verify_backup_generations(bkp_root, keyring=kr, verify_all=True)
    monkeypatch.undo()

    # 3. Symlinked generation directory / artifact -> reported as filesystem_security failure (not followed!)
    sym_gen = Path(g.generation_dir)
    monkeypatch.setattr(bv.os.path, "islink", lambda p: Path(p) == sym_gen)
    _patch_pg_tools(monkeypatch)
    r_sym_dir = bkp.verify_backup_generations(bkp_root, keyring=kr, backup_id=g.backup_id).results[0]
    assert r_sym_dir.failure_category == "filesystem_security"
    monkeypatch.undo()

    monkeypatch.setattr(bv, "_contains_symlink_descendant", lambda d, **k: Path(g.generation_dir) / "manifest.json")
    _patch_pg_tools(monkeypatch)
    r_sym_art = bkp.verify_backup_generations(bkp_root, keyring=kr, backup_id=g.backup_id).results[0]
    assert r_sym_art.failure_category == "filesystem_security"
    monkeypatch.undo()

    # 4. Interrupted verification cleans up cleanly and preserves filesystem snapshot identically
    _patch_pg_tools(monkeypatch)
    before = _snapshot_tree(bkp_root)

    def _interrupt_decrypt(*args, **kwargs):
        raise KeyboardInterrupt("simulated SIGINT during verify")

    monkeypatch.setattr(bv, "decrypt_file", _interrupt_decrypt)
    with pytest.raises(KeyboardInterrupt):
        bkp.verify_backup_generations(bkp_root, keyring=kr, backup_id=g.backup_id)
    assert _snapshot_tree(bkp_root) == before


def test_verify_concurrency_shared_parallel_vs_exclusive_contention(monkeypatch, tmp_path: Path):
    real_popen = subprocess.Popen
    kr, kr_path, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)
    bkp_root = tmp_path / "bkp_lock"
    g = _create_generation(
        bkp_root,
        keyring=kr,
        created_dt=datetime(2026, 12, 3, 19, 0, 0, tzinfo=timezone.utc),
        tag="lock0001",
        monkeypatch=monkeypatch,
    )
    canon_root = bkp._resolve_canonical_path(bkp_root, label="backup root")
    repo_src = str(Path(__file__).resolve().parents[3] / "src")
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_src

    # A. Exclusive holder (simulating backup or prune) -> verify FAILS closed with BackupLockError
    ex_script = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from streamforge.storage.backups import exclusive_backup_lock",
            "with exclusive_backup_lock(Path(sys.argv[1]), operation='holder', create_if_missing=True):",
            "    print('EX_LOCKED', flush=True)",
            "    sys.stdin.read(1)",
        ]
    )
    ex_proc = real_popen(
        [sys.executable, "-c", ex_script, str(canon_root)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert ex_proc.stdout and ex_proc.stdout.readline().strip() == "EX_LOCKED"
        _patch_pg_tools(monkeypatch)
        with pytest.raises(bkp.BackupLockError, match="shared backup lock"):
            bkp.verify_backup_generations(bkp_root, keyring=kr, backup_id=g.backup_id)
    finally:
        if ex_proc.stdin:
            ex_proc.stdin.close()
        ex_proc.wait(timeout=5)

    # B. Shared verify holder -> second concurrent verify SUCCEEDS, while prune & backup BLOCK cleanly!
    sh_script = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from streamforge.storage.backups import shared_backup_lock",
            "with shared_backup_lock(Path(sys.argv[1]), operation='verify-1', create_if_missing=False):",
            "    print('SH_LOCKED', flush=True)",
            "    sys.stdin.read(1)",
        ]
    )
    sh_proc = real_popen(
        [sys.executable, "-c", sh_script, str(canon_root)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert sh_proc.stdout and sh_proc.stdout.readline().strip() == "SH_LOCKED"
        _patch_pg_tools(monkeypatch)
        # Concurrent verify passes!
        res_concurrent = bkp.verify_backup_generations(bkp_root, keyring=kr, backup_id=g.backup_id)
        assert res_concurrent.passed_count == 1
        # Competing prune & backup blocked!
        with pytest.raises(bkp.BackupLockError, match="exclusive backup lock"):
            bkp.prune_backup_generations(bkp_root, keyring=kr, retain_count=1)
        src = bkp.BackupSourceConfig(host="localhost", port=5432, database="streamforge", user="streamforge_backup", password="pw")
        with pytest.raises(bkp.BackupLockError, match="exclusive backup lock"):
            bkp.run_logical_backup(src, bkp_root, keyring=kr)
    finally:
        if sh_proc.stdin:
            sh_proc.stdin.close()
        sh_proc.wait(timeout=5)

    # C. Missing .lock alongside existing generation -> verify fails closed without creating .lock
    (bkp_root / ".lock").unlink()
    with pytest.raises(bkp.BackupLockError, match="without advisory lock"):
        bkp.verify_backup_generations(bkp_root, keyring=kr, verify_all=True)
    assert not (bkp_root / ".lock").exists()
