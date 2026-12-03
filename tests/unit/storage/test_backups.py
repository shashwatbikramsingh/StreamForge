"""Unit tests for M6.3.1–M6.3.2 encrypted PostgreSQL 16 logical backup engine."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import tracemalloc
from typing import Optional

import pytest

from streamforge.storage import backup_crypto as bc
from streamforge.storage import backups as bkp


def _make_keyring(
    tmp_path: Optional[Path] = None,
    *,
    current_key_id: str = "k1",
    key_ids: tuple[str, ...] = ("k1",),
    write_file: bool = False,
) -> tuple[bkp.BackupKeyring, Optional[Path], dict[str, str]]:
    keys_b64 = {
        kid: base64.b64encode(os.urandom(32)).decode("ascii")
        for kid in key_ids
    }
    payload = {"schema_version": 1, "current_key_id": current_key_id, "keys": keys_b64}
    key_path: Optional[Path] = None
    if write_file:
        assert tmp_path is not None
        key_dir = tmp_path / "keys_external"
        key_dir.mkdir(parents=True, exist_ok=True)
        key_path = key_dir / "backup_keyring.json"
        key_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        if os.name != "nt":
            os.chmod(key_path, 0o600)
        return bkp.BackupKeyring.from_file(key_path), key_path, keys_b64
    return bkp.BackupKeyring.from_dict(payload), None, keys_b64


class _SlowShortReader(io.RawIOBase):
    """Stream returning small awkward slices to verify _read_exact_len handles short pipe reads."""

    def __init__(self, payload: bytes, step: int = 333) -> None:
        self._mv = memoryview(payload)
        self._pos = 0
        self._step = step

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        if self._pos >= len(self._mv):
            return b""
        n = self._step if size < 0 else min(self._step, size)
        chunk = bytes(self._mv[self._pos : self._pos + n])
        self._pos += len(chunk)
        return chunk


def test_validate_backup_destination_rejects_unsafe_paths(tmp_path: Path):
    repo_root = Path(__file__).resolve().parents[3]
    with pytest.raises(bkp.BackupSafetyError, match="empty"):
        bkp.validate_backup_destination("   ")

    with pytest.raises(bkp.BackupSafetyError, match="root"):
        bkp.validate_backup_destination(Path(tmp_path.anchor))

    with pytest.raises(bkp.BackupSafetyError, match="volume"):
        bkp.validate_backup_destination(tmp_path / "streamforge_postgres_data")

    with pytest.raises(bkp.BackupSafetyError, match="data directory"):
        bkp.validate_backup_destination("/var/lib/postgresql/data")

    with pytest.raises(bkp.BackupSafetyError, match="Git repository"):
        bkp.validate_backup_destination(repo_root / "backups")

    bad_file = tmp_path / "not_a_dir"
    bad_file.write_text("x", encoding="utf-8")
    with pytest.raises(bkp.BackupSafetyError, match="not a directory"):
        bkp.validate_backup_destination(bad_file)

    ok_dir = tmp_path / "external_backups"
    assert bkp.validate_backup_destination(ok_dir) == ok_dir.resolve()


def test_keyring_separation_validation_rotation_and_redaction(tmp_path: Path):
    repo_root = Path(__file__).resolve().parents[3]
    bkp_root = tmp_path / "backups"
    bkp_root.mkdir()

    # Inside Git repo -> rejected
    with pytest.raises(bkp.BackupSafetyError, match="Git repository"):
        bkp.validate_keyring_path(repo_root / "secret_keyring.json")

    # Inside backup destination -> rejected
    inside_bkp_key = bkp_root / "keyring.json"
    inside_bkp_key.write_text("{}", encoding="utf-8")
    with pytest.raises(bkp.BackupSafetyError, match="backup destination"):
        bkp.validate_keyring_path(inside_bkp_key, backup_root=bkp_root)

    # Inside persistent PostgreSQL volume / PGDATA -> rejected
    with pytest.raises(bkp.BackupSafetyError, match="persistent volume"):
        bkp.validate_keyring_path(tmp_path / "streamforge_postgres_data" / "keyring.json")
    with pytest.raises(bkp.BackupSafetyError, match="PostgreSQL data directory"):
        bkp.validate_keyring_path("/var/lib/postgresql/data/keyring.json")

    # Wrong key length -> rejected
    bad_len_file = tmp_path / "bad_len_keyring.json"
    bad_len_file.write_text(
        json.dumps({"current_key_id": "k1", "keys": {"k1": base64.b64encode(b"short").decode()}}),
        encoding="utf-8",
    )
    if os.name != "nt":
        os.chmod(bad_len_file, 0o600)
    with pytest.raises(bkp.BackupKeyError, match="32 bytes"):
        bkp.BackupKeyring.from_file(bad_len_file)

    # Permissive mode on POSIX -> rejected
    if os.name != "nt":
        os.chmod(bad_len_file, 0o644)
        with pytest.raises(bkp.BackupSafetyError, match="permissive mode"):
            bkp.validate_keyring_path(bad_len_file)

    # Valid keyring & repr redaction & strict lookup (zero fallback)
    kr, _kp, raw_keys = _make_keyring(tmp_path, current_key_id="k2", key_ids=("k1", "k2"), write_file=True)
    rendered = f"{kr!r} {kr!s}"
    for secret in raw_keys.values():
        assert secret not in rendered
    assert "REDACTED" in rendered
    assert kr.get_current()[0] == "k2"
    assert len(kr.get_key("k1")) == 32
    with pytest.raises(bkp.BackupKeyError, match="refusing silent fallback"):
        kr.get_key("k_missing")


def test_format_pgpass_escaping_and_cleanup():
    src = bkp.BackupSourceConfig(
        host="db.internal",
        port=5432,
        database="streamforge",
        maintenance_db="postgres",
        user="streamforge_backup",
        password=r"p@ss:with\colon",
    )
    content = bkp.format_pgpass_content(src)
    lines = content.strip().splitlines()
    assert len(lines) == 2
    assert lines[0] == r"db.internal:5432:streamforge:streamforge_backup:p@ss\:with\\colon"
    assert lines[1] == r"db.internal:5432:postgres:streamforge_backup:p@ss\:with\\colon"

    with pytest.raises(bkp.BackupSafetyError, match="newline"):
        bkp.format_pgpass_field("bad\npass", field_name="password")

    with bkp.temporary_pgpass_file(src) as pgpass_path:
        assert pgpass_path.is_file()
        assert pgpass_path.read_text(encoding="utf-8") == content
        if os.name != "nt":
            assert (pgpass_path.stat().st_mode & 0o777) == 0o600
            assert (pgpass_path.parent.stat().st_mode & 0o777) == 0o700
        captured_path = pgpass_path

    assert not captured_path.exists()
    assert not captured_path.parent.exists()


def test_redact_secrets_masks_urls_pgpassword_and_literals():
    raw = (
        "Failed connecting with postgresql://streamforge_backup:Sup3rSecret!@localhost:5432/streamforge "
        "and PGPASSWORD=AnotherSecret! plus Sup3rSecret!"
    )
    redacted = bkp.redact_secrets(raw, extra_secrets=("Sup3rSecret!", "AnotherSecret!"))
    assert "Sup3rSecret!" not in redacted
    assert "AnotherSecret!" not in redacted
    assert "***" in redacted


def test_parse_pg_tool_version_and_inspect_tools(monkeypatch, tmp_path: Path):
    major, minor, clean = bkp.parse_pg_tool_version("pg_dump (PostgreSQL) 16.16 (Ubuntu 16.16-1)")
    assert (major, minor) == (16, 16)
    assert "16.16" in clean

    with pytest.raises(bkp.BackupToolError):
        bkp.parse_pg_tool_version("unknown binary")

    fake_dump = tmp_path / "pg_dump"
    fake_glob = tmp_path / "pg_dumpall"
    fake_dump.write_text("#!/bin/sh\n", encoding="utf-8")
    fake_glob.write_text("#!/bin/sh\n", encoding="utf-8")

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(
            argv, 0, stdout="pg_dump (PostgreSQL) 15.8\n", stderr=""
        ),
    )
    with pytest.raises(bkp.BackupToolError, match="older than required major version 16"):
        bkp.inspect_pg_client_tools(str(fake_dump), str(fake_glob), required_major=16)

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(
            argv, 0, stdout=f"{Path(argv[0]).name} (PostgreSQL) 16.16\n", stderr=""
        ),
    )
    versions = bkp.inspect_pg_client_tools(str(fake_dump), str(fake_glob), required_major=16)
    assert versions.pg_dump_major == 16
    assert versions.pg_dumpall_major == 16


def test_build_argv_streams_stdout_preserves_acls_and_never_includes_password():
    src = bkp.BackupSourceConfig(
        host="postgres",
        port=5432,
        database="streamforge",
        maintenance_db="postgres",
        user="streamforge_backup",
        password="SecretPassword123!",
    )
    dump_argv = bkp._build_pg_dump_argv("/usr/bin/pg_dump", src, 6)
    glob_argv = bkp._build_pg_dumpall_argv("/usr/bin/pg_dumpall", src)

    assert "--format=custom" in dump_argv
    assert "--no-password" in dump_argv
    assert "--file" not in dump_argv
    assert "--no-owner" not in dump_argv
    assert "--no-privileges" not in dump_argv
    assert "--database=postgres" in glob_argv
    assert "--globals-only" in glob_argv
    assert "--no-role-passwords" in glob_argv
    assert "--file" not in glob_argv
    assert "SecretPassword123!" not in " ".join(dump_argv + glob_argv)


def _split_sfbkpenc_frames(blob: bytes) -> tuple[bytes, list[tuple[int, int, bytes]]]:
    """Helper parsing an SFBKPENC v1 artifact into (header_bytes, [(is_final, frame_len, ct), ...])."""
    bio = io.BytesIO(blob)
    _hdr, header_bytes = bc.EncryptedArtifactHeader.read_from(bio)
    frames: list[tuple[int, int, bytes]] = []
    while True:
        prefix = bio.read(bc._FRAME_PREFIX_STRUCT.size)
        if not prefix:
            break
        is_final, frame_len = bc._FRAME_PREFIX_STRUCT.unpack(prefix)
        ct = bio.read(frame_len)
        frames.append((is_final, frame_len, ct))
    return header_bytes, frames


def _rebuild_sfbkpenc(header_bytes: bytes, frames: list[tuple[int, int, bytes]]) -> bytes:
    parts = [header_bytes]
    for is_final, frame_len, ct in frames:
        parts.append(bc._FRAME_PREFIX_STRUCT.pack(is_final, frame_len))
        parts.append(ct)
    return b"".join(parts)


def test_sfbkpenc_roundtrip_short_reads_and_exact_hashes(tmp_path: Path):
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    chunk_sz = 2048
    # Exact multiple + partial extra bytes, read through awkward 333-byte pipe slices
    payload = os.urandom(chunk_sz * 3 + 517)
    enc_path = tmp_path / "artifact.dump.enc"

    stats = bkp.encrypt_stream_to_file(
        _SlowShortReader(payload, step=333),
        enc_path,
        keyring=kr,
        backup_id="20261203T120000Z_abc12345",
        artifact_id="database.dump",
        chunk_size_bytes=chunk_sz,
    )
    assert stats.chunk_count == 4
    assert stats.plaintext_size_bytes == len(payload)
    assert stats.plaintext_sha256 == hashlib.sha256(payload).hexdigest()
    raw_enc = enc_path.read_bytes()
    assert stats.ciphertext_size_bytes == len(raw_enc)
    assert stats.ciphertext_sha256 == hashlib.sha256(raw_enc).hexdigest()

    recovered = bytearray()
    dec = bkp.decrypt_file(
        enc_path,
        keyring=kr,
        expected_backup_id="20261203T120000Z_abc12345",
        expected_artifact_id="database.dump",
        plaintext_sink=recovered.extend,
    )
    assert bytes(recovered) == payload
    assert dec.plaintext_sha256 == stats.plaintext_sha256
    assert dec.ciphertext_sha256 == stats.ciphertext_sha256
    assert dec.chunk_count == 4


def test_sfbkpenc_chunk_attack_matrix(tmp_path: Path):
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    wrong_kr, _wkp, _wraw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    missing_kr, _mkp, _mraw = _make_keyring(tmp_path, current_key_id="k2", key_ids=("k2",))

    chunk_sz = 1024
    payload = os.urandom(chunk_sz * 3 + 111)  # 4 chunks (indices 0,1,2,3)
    enc_path = tmp_path / "orig.enc"
    bkp.encrypt_stream_to_file(
        io.BytesIO(payload),
        enc_path,
        keyring=kr,
        backup_id="bkp_a",
        artifact_id="database.dump",
        chunk_size_bytes=chunk_sz,
    )
    orig_bytes = enc_path.read_bytes()
    header_bytes, frames = _split_sfbkpenc_frames(orig_bytes)
    assert len(frames) == 4

    # 1. Wrong key (same key_id, different 256-bit secret)
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_file(enc_path, keyring=wrong_kr, expected_backup_id="bkp_a", expected_artifact_id="database.dump")

    # 2. Missing key_id (explicit BackupKeyError, zero silent fallback)
    with pytest.raises(bkp.BackupKeyError, match="refusing silent fallback"):
        bkp.decrypt_file(enc_path, keyring=missing_kr, expected_backup_id="bkp_a", expected_artifact_id="database.dump")

    # 3. Cross-artifact & cross-backup swap rejection
    with pytest.raises(bkp.BackupCryptoError, match="Artifact identity mismatch"):
        bkp.decrypt_file(enc_path, keyring=kr, expected_backup_id="bkp_a", expected_artifact_id="globals.sql")
    with pytest.raises(bkp.BackupCryptoError, match="Backup identity mismatch"):
        bkp.decrypt_file(enc_path, keyring=kr, expected_backup_id="bkp_b", expected_artifact_id="database.dump")

    # 4. Chunk bit-flip detection
    flipped = bytearray(orig_bytes)
    flipped[len(header_bytes) + 12] ^= 0x01
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_stream(io.BytesIO(bytes(flipped)), keyring=kr)

    # 5. Header tampering detection (chunk_size or artifact binding)
    hdr_tampered = bytearray(orig_bytes)
    hdr_tampered[-len(orig_bytes) + 15] ^= 0x01
    with pytest.raises(bkp.BackupCryptoError):
        bkp.decrypt_stream(io.BytesIO(bytes(hdr_tampered)), keyring=kr)

    # 6. Frame flag flip (spoof intermediate is_final=1)
    bad_flag_frames = list(frames)
    f0_final, f0_len, f0_ct = bad_flag_frames[0]
    assert f0_final == 0
    bad_flag_frames[0] = (1, f0_len, f0_ct)
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_stream(io.BytesIO(_rebuild_sfbkpenc(header_bytes, bad_flag_frames)), keyring=kr)

    # 7. Reordered chunks (swap chunk 0 and chunk 1)
    reordered = [frames[1], frames[0], frames[2], frames[3]]
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_stream(io.BytesIO(_rebuild_sfbkpenc(header_bytes, reordered)), keyring=kr)

    # 8. Duplicated chunk (repeat chunk 0 at index 1)
    duplicated = [frames[0], frames[0], frames[1], frames[2], frames[3]]
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_stream(io.BytesIO(_rebuild_sfbkpenc(header_bytes, duplicated)), keyring=kr)

    # 9. Missing / skipped middle chunk (drop chunk 1)
    skipped = [frames[0], frames[2], frames[3]]
    with pytest.raises(bkp.BackupCryptoError, match="AEAD authentication failed"):
        bkp.decrypt_stream(io.BytesIO(_rebuild_sfbkpenc(header_bytes, skipped)), keyring=kr)

    # 10. Truncated mid-stream & truncated cleanly right after non-final chunk 0
    with pytest.raises(bkp.BackupCryptoError, match="Truncated encrypted"):
        bkp.decrypt_stream(io.BytesIO(orig_bytes[:-10]), keyring=kr)
    only_chunk0 = _rebuild_sfbkpenc(header_bytes, [frames[0]])
    with pytest.raises(bkp.BackupCryptoError, match="EOF reached before authenticated final chunk"):
        bkp.decrypt_stream(io.BytesIO(only_chunk0), keyring=kr)

    # 11. Trailing bytes appended after authenticated final chunk
    with pytest.raises(bkp.BackupCryptoError, match="Trailing unauthenticated bytes"):
        bkp.decrypt_stream(io.BytesIO(orig_bytes + b"\x00"), keyring=kr)


def test_sfbkpenc_large_stream_bounded_memory(tmp_path: Path):
    """Encrypt & decrypt a 24 MiB synthetic stream with 1 MiB chunks while keeping peak heap bounded."""
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    total_size = 24 * 1024 * 1024
    chunk_sz = 1024 * 1024

    class _RepeatingZeroStream(io.RawIOBase):
        def __init__(self, nbytes: int) -> None:
            self._remaining = nbytes

        def readable(self) -> bool:
            return True

        def read(self, size: int = -1) -> bytes:
            if self._remaining <= 0:
                return b""
            n = self._remaining if size < 0 else min(size, self._remaining)
            self._remaining -= n
            return b"\x5a" * n

    enc_path = tmp_path / "large_24m.enc"
    tracemalloc.start()
    try:
        stats = bkp.encrypt_stream_to_file(
            _RepeatingZeroStream(total_size),
            enc_path,
            keyring=kr,
            backup_id="mem_test_bkp",
            artifact_id="database.dump",
            chunk_size_bytes=chunk_sz,
        )
        _cur_enc, peak_enc = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert stats.plaintext_size_bytes == total_size
    assert stats.chunk_count == 24
    # Must remain O(chunk_size), strictly well below the 24 MiB stream size
    assert peak_enc < 10 * 1024 * 1024

    tracemalloc.start()
    try:
        dec = bkp.decrypt_file(
            enc_path,
            keyring=kr,
            expected_backup_id="mem_test_bkp",
            expected_artifact_id="database.dump",
        )
        _cur_dec, peak_dec = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert dec.plaintext_size_bytes == total_size
    assert dec.plaintext_sha256 == stats.plaintext_sha256
    assert peak_dec < 8 * 1024 * 1024


def test_interrupted_stream_encryption_leaves_zero_partial_or_plaintext_files(tmp_path: Path):
    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))

    class _InterruptStream(io.RawIOBase):
        def __init__(self) -> None:
            self.calls = 0

        def readable(self) -> bool:
            return True

        def read(self, size: int = -1) -> bytes:
            self.calls += 1
            if self.calls == 1:
                return b"A" * 2048
            raise KeyboardInterrupt("simulated stream interruption")

    out_enc = tmp_path / "aborted.dump.enc"
    with pytest.raises(KeyboardInterrupt):
        bkp.encrypt_stream_to_file(
            _InterruptStream(),
            out_enc,
            keyring=kr,
            backup_id="abort_bkp",
            artifact_id="database.dump",
            chunk_size_bytes=1024,
        )
    assert list(tmp_path.glob("aborted*")) == []
    assert list(tmp_path.glob(".aborted*")) == []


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


def _mock_popen_factory(
    *,
    dump_bytes: bytes = b"PGDMP_STREAM_BYTES",
    globals_bytes: bytes = (
        b"--\n-- PostgreSQL database cluster dump\n--\n"
        b"CREATE ROLE streamforge_reader;\nCREATE ROLE streamforge_writer;\n"
    ),
    stderr_bytes: bytes = b"",
    returncode: int = 0,
):
    class _MockPopen:
        def __init__(self, argv, **kwargs):
            self.argv = argv
            self.returncode = returncode
            is_globals = "--globals-only" in argv
            self.stdout = io.BytesIO(globals_bytes if is_globals else dump_bytes)
            self.stderr = io.BytesIO(stderr_bytes)

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            return self.returncode

        def terminate(self):
            return None

        def kill(self):
            return None

    return _MockPopen


def test_run_logical_backup_encryption_manifest_tampering_and_rotation(monkeypatch, tmp_path: Path):
    src = bkp.BackupSourceConfig(
        host="localhost",
        port=5432,
        database="streamforge",
        user="streamforge_backup",
        password="MySecret:Pass\\Word!",
    )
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

    backup_root = tmp_path / "bkp_root"
    kr_v1, kr_v1_path, raw_v1 = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)

    # 1. Warning on stderr must fail closed, clean staging, redact DB password + keys
    monkeypatch.setattr(
        subprocess,
        "Popen",
        _mock_popen_factory(
            stderr_bytes=f"pg_dump: warning: simulated warning MySecret:Pass\\Word! {raw_v1['k1']}\n".encode()
        ),
    )
    with pytest.raises(bkp.BackupExecutionError, match="warning") as exc_info:
        bkp.run_logical_backup(src, backup_root, keyring=kr_v1)
    assert "MySecret:Pass\\Word!" not in str(exc_info.value)
    assert raw_v1["k1"] not in str(exc_info.value)
    assert list(backup_root.glob("*_*")) == []
    assert list((backup_root / ".staging").iterdir()) == []

    # 2. Password material in globals stream fails safely and cleans staging
    monkeypatch.setattr(
        subprocess,
        "Popen",
        _mock_popen_factory(
            globals_bytes=(
                b"--\n-- PostgreSQL database cluster dump\n--\n"
                b"CREATE ROLE bad_role WITH PASSWORD 'leaked';\n"
            )
        ),
    )
    with pytest.raises(bkp.BackupSafetyError, match="role password"):
        bkp.run_logical_backup(src, backup_root, keyring=kr_v1)
    assert list((backup_root / ".staging").iterdir()) == []

    # 3. Interrupted execution cleans staging and leaves zero plaintext or final dirs
    monkeypatch.setattr(subprocess, "Popen", _mock_popen_factory())
    with pytest.raises(KeyboardInterrupt):
        bkp.run_logical_backup(
            src,
            backup_root,
            keyring=kr_v1,
            _pre_promote_hook=lambda _s: (_ for _ in ()).throw(KeyboardInterrupt("SIGINT")),
        )
    assert list(backup_root.glob("*_*")) == []
    assert list((backup_root / ".staging").iterdir()) == []

    # 4. Successful encrypted backup generation under k1
    dump_payload = os.urandom(3 * 2048 + 77)
    globals_payload = (
        b"--\n-- PostgreSQL database cluster dump\n--\nCREATE ROLE streamforge_reader;\n"
    )
    monkeypatch.setattr(
        subprocess,
        "Popen",
        _mock_popen_factory(dump_bytes=dump_payload, globals_bytes=globals_payload),
    )
    res_k1 = bkp.run_logical_backup(
        src,
        backup_root,
        keyring_file=kr_v1_path,
        chunk_size_bytes=2048,
    )
    gen_k1 = Path(res_k1.generation_dir)
    assert gen_k1.is_dir()
    assert not (gen_k1 / f"{res_k1.backup_id}.dump").exists()
    assert not (gen_k1 / f"{res_k1.backup_id}.globals.sql").exists()
    assert (gen_k1 / res_k1.dump_file).is_file()
    assert (gen_k1 / res_k1.dump_checksum_file).is_file()
    assert (gen_k1 / res_k1.globals_file).is_file()
    assert (gen_k1 / res_k1.globals_checksum_file).is_file()
    assert (gen_k1 / "manifest.json").is_file()

    manifest_text = (gen_k1 / "manifest.json").read_text(encoding="utf-8")
    assert "MySecret:Pass\\Word!" not in manifest_text
    assert raw_v1["k1"] not in manifest_text
    manifest_k1 = bkp.verify_generation_crypto(gen_k1, keyring=kr_v1, expected_backup_id=res_k1.backup_id)
    assert manifest_k1["verification"]["status"] == "cryptographically_verified"
    assert manifest_k1["verification"]["scope"] == "cryptographic_artifacts_only"
    assert manifest_k1["verification"]["restore_tested"] is False
    assert manifest_k1["generation_status"] == "completed"
    assert manifest_k1["artifacts"]["database_dump"]["plaintext_sha256"] == hashlib.sha256(dump_payload).hexdigest()
    assert manifest_k1["artifacts"]["globals_dump"]["plaintext_sha256"] == hashlib.sha256(globals_payload).hexdigest()

    # 5. Rotate keyring k1 -> k2: create backup under k2 and verify BOTH k1 and k2 generations
    k2_b64 = base64.b64encode(os.urandom(32)).decode("ascii")
    kr_rotated = bkp.BackupKeyring.from_dict(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k1": raw_v1["k1"], "k2": k2_b64}}
    )
    res_k2 = bkp.run_logical_backup(src, backup_root, keyring=kr_rotated, chunk_size_bytes=2048)
    gen_k2 = Path(res_k2.generation_dir)
    assert res_k2.key_id == "k2"
    assert bkp.verify_generation_crypto(gen_k1, keyring=kr_rotated)["encryption"]["key_id"] == "k1"
    assert bkp.verify_generation_crypto(gen_k2, keyring=kr_rotated)["encryption"]["key_id"] == "k2"

    # Dropping historical k1 fails k1 verification explicitly while k2 stays valid
    kr_k2_only = bkp.BackupKeyring.from_dict(
        {"schema_version": 1, "current_key_id": "k2", "keys": {"k2": k2_b64}}
    )
    with pytest.raises(bkp.BackupKeyError, match="refusing silent fallback"):
        bkp.verify_generation_crypto(gen_k1, keyring=kr_k2_only)
    assert bkp.verify_generation_crypto(gen_k2, keyring=kr_k2_only)["encryption"]["key_id"] == "k2"

    # 6. Cross-backup swap test: overwrite gen_k2's database dump with gen_k1's dump -> rejected
    orig_k2_dump = (gen_k2 / res_k2.dump_file).read_bytes()
    (gen_k2 / res_k2.dump_file).write_bytes((gen_k1 / res_k1.dump_file).read_bytes())
    with pytest.raises(bkp.BackupCryptoError):
        bkp.verify_generation_crypto(gen_k2, keyring=kr_rotated)
    (gen_k2 / res_k2.dump_file).write_bytes(orig_k2_dump)

    # 7. Cross-artifact swap test: overwrite globals.enc with database.dump.enc -> rejected
    orig_k2_glob = (gen_k2 / res_k2.globals_file).read_bytes()
    (gen_k2 / res_k2.globals_file).write_bytes(orig_k2_dump)
    with pytest.raises(bkp.BackupCryptoError):
        bkp.verify_generation_crypto(gen_k2, keyring=kr_rotated)
    (gen_k2 / res_k2.globals_file).write_bytes(orig_k2_glob)

    # 8. Manifest tampering, unsupported schema_version, missing integrity block -> rejected
    tampered = json.loads((gen_k2 / "manifest.json").read_text(encoding="utf-8"))
    tampered["database_name"] = "tampered_db"
    with pytest.raises(bkp.BackupManifestError, match="HMAC-SHA256 verification failed"):
        bkp.verify_manifest_dict(tampered, keyring=kr_rotated)

    # Verification status/scope/restore_tested tampering or invalid values fail closed
    tampered_scope = json.loads((gen_k2 / "manifest.json").read_text(encoding="utf-8"))
    tampered_scope["verification"]["restore_tested"] = True
    with pytest.raises(bkp.BackupManifestError, match="restore_tested"):
        bkp.verify_manifest_dict(tampered_scope, keyring=kr_rotated)

    signed_false_status = bkp.sign_manifest(
        {**json.loads((gen_k2 / "manifest.json").read_text(encoding="utf-8")), "verification": {"status": "verified", "scope": "full_restore", "restore_tested": True}},
        keyring=kr_rotated,
        key_id="k2",
    )
    with pytest.raises(bkp.BackupManifestError, match="cryptographically_verified"):
        bkp.verify_manifest_dict(signed_false_status, keyring=kr_rotated)

    bad_ver = json.loads((gen_k2 / "manifest.json").read_text(encoding="utf-8"))
    bad_ver["schema_version"] = 99
    with pytest.raises(bkp.BackupManifestError, match="schema_version"):
        bkp.verify_manifest_dict(bad_ver, keyring=kr_rotated)

    no_hmac = json.loads((gen_k2 / "manifest.json").read_text(encoding="utf-8"))
    del no_hmac["integrity"]
    with pytest.raises(bkp.BackupManifestError, match="integrity"):
        bkp.verify_manifest_dict(no_hmac, keyring=kr_rotated)


def test_cli_exit_codes_keyring_isolation_and_secret_redaction(monkeypatch, capsys, tmp_path: Path):
    monkeypatch.setenv("STREAMFORGE_BACKUP_DB_PASSWORD", "CliSecretValue!")
    rc_bad_dest = bkp.main(["--backup-dir", "", "backup"])
    assert rc_bad_dest == 2
    err_payload = json.loads(capsys.readouterr().err)
    assert err_payload["category"] == "safety_or_privilege"
    assert "CliSecretValue!" not in json.dumps(err_payload)

    bkp_dir = tmp_path / "ext_bkp"
    bkp_dir.mkdir()
    monkeypatch.delenv("STREAMFORGE_BACKUP_KEYRING_FILE", raising=False)
    monkeypatch.delenv("STREAMFORGE_BACKUP_ENCRYPTION_KEY_FILE", raising=False)
    rc_missing_key = bkp.main(["--backup-dir", str(bkp_dir), "backup"])
    assert rc_missing_key == 1
    err_key = json.loads(capsys.readouterr().err)
    assert err_key["category"] == "cryptographic_or_manifest"

    _kr, kr_path, raw_keys = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",), write_file=True)

    def _fail_exec(*args, **kwargs):
        raise bkp.BackupExecutionError(f"boom with CliSecretValue! and {raw_keys['k1']}")

    monkeypatch.setattr(bkp, "run_logical_backup", _fail_exec)
    rc_exec = bkp.main(["--backup-dir", str(bkp_dir), "--keyring-file", str(kr_path), "backup"])
    assert rc_exec == 1
    err_exec = json.loads(capsys.readouterr().err)
    assert err_exec["category"] == "backup_execution"
    assert "CliSecretValue!" not in err_exec["error"]
    assert raw_keys["k1"] not in err_exec["error"]


def test_gcm_counter_exhaustion_and_nonce_uniqueness_boundary(tmp_path: Path):
    """Verify strict 32-bit chunk counter ceiling (MAX_CHUNK_INDEX=2^32-1) and zero wraparound."""
    prefix = b"\x01\x02\x03\x04\x05\x06\x07\x08"
    assert bc.build_chunk_nonce(prefix, 0) == prefix + b"\x00\x00\x00\x00"
    assert bc.build_chunk_nonce(prefix, bc.MAX_CHUNK_INDEX) == prefix + b"\xff\xff\xff\xff"

    for invalid_idx in (-1, bc.MAX_CHUNK_INDEX + 1, 1 << 40, True):
        with pytest.raises(bkp.BackupCryptoError):
            bc.build_chunk_nonce(prefix, invalid_idx)  # type: ignore[arg-type]

    kr, _kp, _raw = _make_keyring(tmp_path, current_key_id="k1", key_ids=("k1",))
    chunk_sz = 1024

    # 1. Final valid uint32 chunk index (MAX_CHUNK_INDEX) as single final chunk MUST succeed
    valid_last_enc = tmp_path / "max_valid.enc"
    payload = b"FINAL_VALID_NONCE_BLOCK" * 20
    st = bkp.encrypt_stream_to_file(
        io.BytesIO(payload),
        valid_last_enc,
        keyring=kr,
        backup_id="max_bkp",
        artifact_id="database.dump",
        chunk_size_bytes=chunk_sz,
        _initial_chunk_index=bc.MAX_CHUNK_INDEX,
    )
    assert st.chunk_count == 1
    assert st.plaintext_size_bytes == len(payload)
    recovered = bytearray()
    dec = bkp.decrypt_file(
        valid_last_enc,
        keyring=kr,
        expected_backup_id="max_bkp",
        expected_artifact_id="database.dump",
        plaintext_sink=recovered.extend,
        _initial_chunk_index=bc.MAX_CHUNK_INDEX,
    )
    assert bytes(recovered) == payload
    assert dec.plaintext_sha256 == st.plaintext_sha256

    # 2. Exceeding 2^32-1 (two chunks starting at MAX_CHUNK_INDEX) MUST fail BEFORE wraparound
    exhausted_enc = tmp_path / "exhausted.enc"
    with pytest.raises(bkp.BackupCryptoError, match="counter range"):
        bkp.encrypt_stream_to_file(
            io.BytesIO(b"A" * (chunk_sz + 1)),
            exhausted_enc,
            keyring=kr,
            backup_id="exhaust_bkp",
            artifact_id="database.dump",
            chunk_size_bytes=chunk_sz,
            _initial_chunk_index=bc.MAX_CHUNK_INDEX,
        )
    assert not exhausted_enc.exists()
    assert list(tmp_path.glob(".exhausted*")) == []

    # 3. Decrypting a forged stream claiming is_final=0 at MAX_CHUNK_INDEX also fails closed
    hdr_b, frames = _split_sfbkpenc_frames(valid_last_enc.read_bytes())
    _orig_flag, orig_len, orig_ct = frames[0]
    forged = _rebuild_sfbkpenc(hdr_b, [(0, orig_len, orig_ct)])
    with pytest.raises(bkp.BackupCryptoError, match="counter range"):
        bkp.decrypt_stream(io.BytesIO(forged), keyring=kr, _initial_chunk_index=bc.MAX_CHUNK_INDEX)


def test_keyring_symlink_isolation_unit(monkeypatch, tmp_path: Path):
    """Ensure canonical symlink resolution blocks symlinks targeting repo, backup_root, or PGDATA."""
    repo_root = Path(__file__).resolve().parents[3]
    bkp_root = tmp_path / "bkp_dest"
    bkp_root.mkdir()
    safe_dir = tmp_path / "ext_keys"
    safe_dir.mkdir()
    real_safe_key = safe_dir / "real_key.json"
    real_safe_key.write_text('{"current_key_id":"k1","keys":{"k1":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}', encoding="utf-8")
    if os.name != "nt":
        os.chmod(real_safe_key, 0o600)

    sym_path = safe_dir / "sym_keyring.json"

    # Helper simulating symlink targets across platforms regardless of Windows symlink privilege
    def _simulate_symlink(target_resolved: Path, raw_target: Optional[Path] = None):
        link_str = str(raw_target if raw_target is not None else target_resolved)
        monkeypatch.setattr(bc.os.path, "islink", lambda p: Path(p) == sym_path)
        monkeypatch.setattr(bc.os, "readlink", lambda p: link_str)
        orig_realpath = bc.os.path.realpath

        def _fake_realpath(p, *, strict=False):
            if Path(p) == sym_path:
                return str(target_resolved)
            return orig_realpath(p, strict=strict)

        monkeypatch.setattr(bc.os.path, "realpath", _fake_realpath)

    # Negative 1: Symlink resolves inside Git repository
    _simulate_symlink(repo_root / "leaked_key.json")
    with pytest.raises(bkp.BackupSafetyError, match="Git repository"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    # Negative 2: Symlink resolves inside backup destination
    _simulate_symlink(bkp_root / "hidden_key.json")
    with pytest.raises(bkp.BackupSafetyError, match="backup destination"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    # Negative 3: Symlink resolves inside PGDATA env dir or POSIX /var/lib/postgresql/data
    fake_pgdata = tmp_path / "pgdata_mount"
    monkeypatch.setenv("PGDATA", str(fake_pgdata))
    _simulate_symlink(fake_pgdata / "key.json")
    with pytest.raises(bkp.BackupSafetyError, match="PostgreSQL data directory"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    _simulate_symlink(Path("/var/lib/postgresql/data/key.json"), raw_target=Path("/var/lib/postgresql/data/key.json"))
    with pytest.raises(bkp.BackupSafetyError, match="PostgreSQL data directory"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    # Negative 4: Symlink resolves inside persistent streamforge_postgres_data volume
    _simulate_symlink(tmp_path / "streamforge_postgres_data" / "key.json")
    with pytest.raises(bkp.BackupSafetyError, match="persistent volume"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    # Negative 5: Symlink loop (ELOOP / RuntimeError) fails closed as BackupSafetyError
    def _loop_realpath(p, *, strict=False):
        if Path(p) == sym_path:
            raise OSError("Too many levels of symbolic links")
        return str(p)

    monkeypatch.setattr(bc.os.path, "realpath", _loop_realpath)
    with pytest.raises(bkp.BackupSafetyError, match="Unable to safely resolve"):
        bkp.validate_keyring_path(sym_path, backup_root=bkp_root)

    # Positive: Symlink outside all forbidden directories resolving to legitimate 0600 file succeeds
    _simulate_symlink(real_safe_key)
    assert bkp.validate_keyring_path(sym_path, backup_root=bkp_root) == Path(os.path.realpath(str(real_safe_key)))
