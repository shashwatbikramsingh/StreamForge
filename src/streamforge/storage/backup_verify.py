"""Standalone independent backup integrity verification engine (M6.3.4).

Performs strictly read-only, bounded-memory verification of existing published
``SFBKPENC`` v1 PostgreSQL 16 backup generations without altering artifacts or
executing SQL/restores:
- Manifest JSON structure, schema version, path containment, and ``HMAC-SHA256``.
- Encrypted artifact existence, ``.sha256`` sidecar validation, full ciphertext
  SHA-256 verification, and byte-size checks.
- Streaming ``AES-256-GCM`` tag validation, chunk ordering, truncation,
  trailing-byte rejection, historical key lookup, and plaintext SHA-256.
- Streaming decrypted custom archive directly into ``pg_restore --list`` stdin
  and verifying canonical StreamForge schema objects in the TOC.
- Bounded-memory structural inspection of decrypted global objects SQL.
- Accurate distinction between ``cryptographically_verified``,
  ``archive_readable``, ``globals_structurally_valid``,
  ``verification_failed``, and ``restore_not_tested``.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import hmac
import json
import os
from pathlib import Path
import re
import subprocess
import threading
from typing import Any, Callable, Optional, Sequence

from streamforge.storage.backup_crypto import (
    BackupCryptoError,
    BackupError,
    BackupKeyring,
    BackupManifestError,
    BackupSafetyError,
    _resolve_canonical_path,
    compute_file_sha256,
    decrypt_file,
    parse_sha256_sidecar,
    verify_manifest_dict,
)
from streamforge.storage.backup_retention import (
    LOCK_FILENAME,
    QUARANTINE_DIRNAME,
    STAGING_DIRNAME,
    _RESERVED_CONTROL_NAMES,
    _contains_symlink_descendant,
)

REQUIRED_CANONICAL_TABLES = frozenset(
    {"processed_events", "rides", "dead_letter_events", "pipeline_counters"}
)
REQUIRED_CANONICAL_SEQUENCES = frozenset(
    {"processed_events_id_seq", "dead_letter_events_id_seq"}
)

_PASSWORD_LITERAL_RE = re.compile(
    r"(?:\bPASSWORD\b\s*(?:'[^']*'|NULL)|\bSCRAM-SHA-256\$|\bmd5[0-9a-f]{32}\b)",
    re.IGNORECASE,
)
_CREATE_ROLE_RE = re.compile(r"^\s*CREATE\s+ROLE\s+([^\s;]+)", re.IGNORECASE)
_ALTER_ROLE_RE = re.compile(r"^\s*ALTER\s+ROLE\s+([^\s;]+)", re.IGNORECASE)
_GRANT_ROLE_RE = re.compile(r"^\s*GRANT\s+([^\s;]+)\s+TO\s+([^\s;]+)", re.IGNORECASE)
_CREATE_TS_RE = re.compile(r"^\s*CREATE\s+TABLESPACE\s+([^\s;]+)", re.IGNORECASE)
_HEADER_MARKER = "PostgreSQL database cluster dump"


class BackupVerificationError(BackupError):
    """Raised when independent verification encounters missing target or invalid state."""


@dataclass(frozen=True)
class PgRestoreTocSummary:
    """Parsed summary of pg_restore --list table of contents."""

    toc_entry_count: int
    archive_dbname: Optional[str]
    tables_in_public: tuple[str, ...]
    table_data_in_public: tuple[str, ...]
    sequences_in_public: tuple[str, ...]
    missing_tables: tuple[str, ...]
    missing_table_data: tuple[str, ...]
    missing_sequences: tuple[str, ...]


@dataclass(frozen=True)
class GenerationVerificationResult:
    """Independent verification outcome for one published or discovered generation."""

    backup_id: str
    generation_path: str
    verified_at_utc: str
    overall_status: str
    states: list[str]
    restore_status: str
    restore_tested: bool
    manifest_valid: bool
    sha256_valid: bool
    cryptographically_verified: bool
    archive_readable: bool
    globals_structurally_valid: bool
    key_id: Optional[str] = None
    manifest_created_at_utc: Optional[str] = None
    failure_category: Optional[str] = None
    failure_reason: Optional[str] = None
    checks: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class VerificationSuiteResult:
    """Aggregate report returned by standalone verify (--backup-id or --all)."""

    command: str
    mode: str
    overall_status: str
    restore_status: str
    restore_tested: bool
    backup_root: str
    executed_at_utc: str
    pg_restore_version: Optional[str]
    total_generations: int
    passed_count: int
    failed_count: int
    results: list[GenerationVerificationResult] = field(default_factory=list)
    ignored_staging_entries: list[str] = field(default_factory=list)
    quarantine_entries_present: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def format_human(self) -> str:
        """Render clear operational summary without exposing key material or passwords."""
        lines = [
            f"StreamForge Backup Verification [{self.mode.upper()}] status={self.overall_status}",
            f"  Backup Root      : {self.backup_root}",
            f"  Executed At UTC  : {self.executed_at_utc}",
            f"  pg_restore       : {self.pg_restore_version or 'unavailable'}",
            f"  Restore Status   : {self.restore_status} (restore_tested={self.restore_tested})",
            f"  Generations      : total={self.total_generations}, passed={self.passed_count}, failed={self.failed_count}",
        ]
        for res in self.results:
            lines.append(
                f"  - {res.backup_id}: status={res.overall_status} "
                f"key_id={res.key_id or 'unknown'} "
                f"crypto={res.cryptographically_verified} "
                f"archive={res.archive_readable} "
                f"globals={res.globals_structurally_valid} "
                f"states=[{', '.join(res.states)}]"
            )
            if res.failure_reason:
                lines.append(
                    f"      failure[{res.failure_category or 'error'}]: {res.failure_reason}"
                )
        if self.ignored_staging_entries:
            lines.append(
                f"  Staging Excluded : {', '.join(self.ignored_staging_entries)}"
            )
        if self.quarantine_entries_present:
            lines.append(
                f"  Quarantine Present (.deleting/): {', '.join(self.quarantine_entries_present)}"
            )
        return "\n".join(lines)


def _unquote_ident(raw_ident: str) -> str:
    return raw_ident.strip().strip('"')


def validate_requested_backup_id(backup_id: str) -> str:
    """Validate CLI --backup-id against path traversal and reserved control names."""
    clean = backup_id.strip() if isinstance(backup_id, str) else ""
    if not clean or "/" in clean or "\\" in clean or Path(clean).name != clean:
        raise BackupSafetyError(
            f"Invalid backup_id path/identifier: {backup_id!r}."
        )
    if clean in (".", "..") or clean in _RESERVED_CONTROL_NAMES:
        raise BackupSafetyError(
            f"Refusing reserved/traversal backup_id: {backup_id!r}."
        )
    return clean


def parse_pg_restore_toc(
    toc_text: str,
    *,
    required_tables: frozenset[str] = REQUIRED_CANONICAL_TABLES,
    required_sequences: frozenset[str] = REQUIRED_CANONICAL_SEQUENCES,
) -> PgRestoreTocSummary:
    """Parse `pg_restore --list` output and verify canonical StreamForge schema objects."""
    archive_dbname: Optional[str] = None
    toc_entry_count = 0
    tables_in_public: set[str] = set()
    table_data_in_public: set[str] = set()
    sequences_in_public: set[str] = set()

    for raw_line in toc_text.splitlines():
        stripped = raw_line.strip()
        if not stripped:
            continue
        if stripped.startswith(";"):
            lower = stripped[1:].strip().lower()
            if lower.startswith("dbname:"):
                archive_dbname = stripped.split(":", 1)[1].strip()
            continue

        if ";" not in stripped:
            continue
        _dump_id, rest = stripped.split(";", 1)
        tokens = rest.split()
        # Expected pg_restore --list tokens: <classoid> <oid> <TYPE...> <schema> <name> ...
        if len(tokens) < 5:
            continue
        toc_entry_count += 1
        t2 = tokens[2].upper()
        t3 = tokens[3].upper()
        if t2 == "TABLE" and t3 == "DATA" and len(tokens) >= 6:
            schema, name = _unquote_ident(tokens[4]), _unquote_ident(tokens[5])
            if schema == "public":
                table_data_in_public.add(name)
        elif t2 == "TABLE":
            schema, name = _unquote_ident(tokens[3]), _unquote_ident(tokens[4])
            if schema == "public":
                tables_in_public.add(name)
        elif t2 == "SEQUENCE" and t3 == "SET" and len(tokens) >= 6:
            schema, name = _unquote_ident(tokens[4]), _unquote_ident(tokens[5])
            if schema == "public":
                sequences_in_public.add(name)
        elif t2 == "SEQUENCE":
            schema, name = _unquote_ident(tokens[3]), _unquote_ident(tokens[4])
            if schema == "public":
                sequences_in_public.add(name)

    missing_tables = tuple(sorted(required_tables - tables_in_public))
    missing_table_data = tuple(sorted(required_tables - table_data_in_public))
    missing_sequences = tuple(sorted(required_sequences - sequences_in_public))
    return PgRestoreTocSummary(
        toc_entry_count=toc_entry_count,
        archive_dbname=archive_dbname,
        tables_in_public=tuple(sorted(tables_in_public)),
        table_data_in_public=tuple(sorted(table_data_in_public)),
        sequences_in_public=tuple(sorted(sequences_in_public)),
        missing_tables=missing_tables,
        missing_table_data=missing_table_data,
        missing_sequences=missing_sequences,
    )


class StreamingGlobalsStructuralValidator:
    """Bounded-memory structural checker for pg_dumpall --globals-only SQL streams."""

    def __init__(self, *, max_statement_buffer: int = 256 * 1024) -> None:
        self._max_buffer = max_statement_buffer
        self._line_tail = ""
        self._stmt_tail = ""
        self._saw_header = False
        self._saw_non_whitespace = False
        self._statement_count = 0
        self.roles_detected: list[str] = []
        self.memberships_detected: list[str] = []
        self.tablespaces_detected: list[str] = []

    def feed(self, chunk: bytes) -> None:
        text = chunk.decode("utf-8", errors="replace")
        if text.strip():
            self._saw_non_whitespace = True
        combined = self._line_tail + text
        lines = combined.splitlines(keepends=False)
        if combined.endswith(("\n", "\r")):
            complete_lines = lines
            self._line_tail = ""
        elif lines:
            complete_lines = lines[:-1]
            self._line_tail = lines[-1]
            if len(self._line_tail) > self._max_buffer:
                raise BackupVerificationError(
                    "Globals SQL stream contains unexpectedly long unterminated line (>256 KiB)."
                )
        else:
            complete_lines = []
        for line in complete_lines:
            self._process_line(line)

    def _process_line(self, line: str) -> None:
        if _HEADER_MARKER in line:
            self._saw_header = True
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            return
        if stripped.startswith("\\"):
            # PostgreSQL 16.10+ pg_dumpall emits \restrict/\unrestrict without semicolons
            cmd_token = stripped.split(None, 1)[0].lower()
            if cmd_token in ("\\restrict", "\\unrestrict", "\\connect", "\\encoding"):
                return
            raise BackupSafetyError(
                f"Globals SQL contains unexpected psql meta-command '{cmd_token}'."
            )
        if _PASSWORD_LITERAL_RE.search(line):
            raise BackupSafetyError(
                "Globals SQL unexpectedly contains role password hashes or PASSWORD clauses."
            )

        self._stmt_tail = f"{self._stmt_tail} {stripped}".strip() if self._stmt_tail else stripped
        if len(self._stmt_tail) > self._max_buffer:
            raise BackupVerificationError(
                "Globals SQL stream contains unterminated DDL statement (>256 KiB)."
            )

        if ";" in self._stmt_tail:
            parts = self._stmt_tail.split(";")
            for stmt in parts[:-1]:
                clean_stmt = stmt.strip()
                if clean_stmt:
                    self._inspect_statement(clean_stmt)
            self._stmt_tail = parts[-1].strip()

    def _inspect_statement(self, stmt: str) -> None:
        self._statement_count += 1
        if _PASSWORD_LITERAL_RE.search(stmt):
            raise BackupSafetyError(
                "Globals SQL statement contains forbidden PASSWORD or hash material."
            )
        m_cr = _CREATE_ROLE_RE.match(stmt)
        if m_cr:
            role_name = _unquote_ident(m_cr.group(1))
            if role_name not in self.roles_detected:
                self.roles_detected.append(role_name)
            return
        m_ar = _ALTER_ROLE_RE.match(stmt)
        if m_ar:
            role_name = _unquote_ident(m_ar.group(1))
            if role_name not in self.roles_detected:
                self.roles_detected.append(role_name)
            return
        m_gr = _GRANT_ROLE_RE.match(stmt)
        if m_gr:
            membership = f"{_unquote_ident(m_gr.group(1))}->{_unquote_ident(m_gr.group(2))}"
            if membership not in self.memberships_detected:
                self.memberships_detected.append(membership)
            return
        m_ts = _CREATE_TS_RE.match(stmt)
        if m_ts:
            ts_name = _unquote_ident(m_ts.group(1))
            if ts_name not in self.tablespaces_detected:
                self.tablespaces_detected.append(ts_name)

    def finalize(self) -> dict[str, Any]:
        if self._line_tail:
            self._process_line(self._line_tail)
            self._line_tail = ""
        if self._stmt_tail.strip():
            raise BackupVerificationError(
                "Globals SQL stream ended mid-statement without terminating semicolon."
            )
        if not self._saw_non_whitespace:
            raise BackupVerificationError("Globals SQL stream is empty.")
        if not self._saw_header:
            raise BackupVerificationError("Globals SQL stream missing PostgreSQL cluster dump header.")
        if self._statement_count == 0 or not (self.roles_detected or self.tablespaces_detected):
            raise BackupVerificationError(
                "Globals SQL stream lacks expected global role or tablespace statements."
            )
        return {
            "validation_scope": "bounded_structural_line_check_not_full_sql_parser",
            "statement_count": self._statement_count,
            "roles_detected": list(self.roles_detected),
            "memberships_detected": list(self.memberships_detected),
            "tablespaces_detected": list(self.tablespaces_detected),
            "has_password_statements": False,
        }


def _stream_encrypted_dump_to_pg_restore_list(
    enc_path: Path,
    *,
    keyring: BackupKeyring,
    backup_id: str,
    expected_key_id: str,
    expected_plaintext_size: int,
    expected_plaintext_sha256: str,
    expected_chunk_count: int,
    pg_restore_path: str,
    pg_restore_version: str,
    extra_secrets: Sequence[str],
    redact_fn: Callable[[str, Sequence[str]], str],
) -> tuple[bool, dict[str, Any], Optional[str]]:
    """Decrypt database.dump.enc once while streaming directly into pg_restore --list stdin."""
    sub_env = {
        "PATH": os.environ.get("PATH", ""),
        "SYSTEMROOT": os.environ.get("SYSTEMROOT", ""),
    }
    proc = subprocess.Popen(
        [pg_restore_path, "--list"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=False,
        bufsize=0,
        env=sub_env,
        shell=False,
    )

    stdout_chunks: list[bytes] = []
    stdout_total = 0
    max_stdout = 8 * 1024 * 1024  # 8 MiB TOC text cap
    stderr_chunks: list[bytes] = []
    stderr_total = 0
    max_stderr = 1024 * 1024
    pipe_lock = threading.Lock()
    stdin_broken = False

    def _drain(stream, bucket: list[bytes], limit: int, is_out: bool) -> None:
        nonlocal stdout_total, stderr_total
        try:
            while True:
                data = stream.read(4096)
                if not data:
                    break
                with pipe_lock:
                    cur = stdout_total if is_out else stderr_total
                    if cur < limit:
                        keep = data[: limit - cur]
                        bucket.append(keep)
                        if is_out:
                            stdout_total += len(keep)
                        else:
                            stderr_total += len(keep)
        finally:
            try:
                stream.close()
            except OSError:
                pass

    out_t = threading.Thread(
        target=_drain, args=(proc.stdout, stdout_chunks, max_stdout, True), daemon=True
    )
    err_t = threading.Thread(
        target=_drain, args=(proc.stderr, stderr_chunks, max_stderr, False), daemon=True
    )
    out_t.start()
    err_t.start()

    def _feed_stdin(plaintext_chunk: bytes) -> None:
        nonlocal stdin_broken
        if stdin_broken or proc.stdin is None or not plaintext_chunk:
            return
        try:
            proc.stdin.write(plaintext_chunk)
        except (BrokenPipeError, OSError):
            # Archive rejected early by pg_restore; finish verifying remaining GCM chunks
            stdin_broken = True

    try:
        dec_stats = decrypt_file(
            enc_path,
            keyring=keyring,
            expected_backup_id=backup_id,
            expected_artifact_id="database.dump",
            expected_key_id=expected_key_id,
            plaintext_sink=_feed_stdin,
        )
    except BaseException:
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except OSError:
            pass
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        out_t.join(timeout=5)
        err_t.join(timeout=5)
        raise

    if proc.stdin is not None:
        try:
            proc.stdin.flush()
        except (BrokenPipeError, OSError):
            pass
        try:
            proc.stdin.close()
        except OSError:
            pass

    returncode = proc.wait()
    out_t.join(timeout=5)
    err_t.join(timeout=5)

    # Validate decrypted size/hash/chunk count strictly BEFORE trusting pg_restore output
    if (
        dec_stats.plaintext_size_bytes != expected_plaintext_size
        or not hmac.compare_digest(dec_stats.plaintext_sha256, expected_plaintext_sha256)
        or dec_stats.chunk_count != expected_chunk_count
    ):
        raise BackupCryptoError(
            f"Decrypted database archive metrics mismatch for '{enc_path.name}'."
        )

    toc_text = b"".join(stdout_chunks).decode("utf-8", errors="replace")
    clean_err = redact_fn(
        b"".join(stderr_chunks).decode("utf-8", errors="replace"),
        extra_secrets,
    ).strip()

    if returncode != 0:
        detail = clean_err or f"pg_restore --list exited with status {returncode}"
        return (
            False,
            {
                "pg_restore_version": pg_restore_version,
                "exit_code": returncode,
                "error": detail,
            },
            f"pg_restore --list failed (exit={returncode}): {detail}",
        )

    toc_summary = parse_pg_restore_toc(toc_text)
    if toc_summary.toc_entry_count == 0:
        return (
            False,
            {"pg_restore_version": pg_restore_version, "toc_entry_count": 0},
            "pg_restore --list returned an empty table of contents.",
        )

    missing_parts: list[str] = []
    if toc_summary.missing_tables:
        missing_parts.append(f"tables={list(toc_summary.missing_tables)}")
    if toc_summary.missing_table_data:
        missing_parts.append(f"table_data={list(toc_summary.missing_table_data)}")
    if toc_summary.missing_sequences:
        missing_parts.append(f"sequences={list(toc_summary.missing_sequences)}")

    details = {
        "pg_restore_version": pg_restore_version,
        "exit_code": returncode,
        "toc_entry_count": toc_summary.toc_entry_count,
        "archive_dbname": toc_summary.archive_dbname,
        "required_tables_present": not toc_summary.missing_tables,
        "required_table_data_present": not toc_summary.missing_table_data,
        "required_sequences_present": not toc_summary.missing_sequences,
        "missing_tables": list(toc_summary.missing_tables),
        "missing_table_data": list(toc_summary.missing_table_data),
        "missing_sequences": list(toc_summary.missing_sequences),
        "verification_note": "pg_restore --list verifies archive readability and TOC only (not restoreability).",
    }
    if missing_parts:
        return (
            False,
            details,
            f"Archive TOC missing canonical StreamForge schema objects ({', '.join(missing_parts)}).",
        )
    return True, details, None


def verify_generation_directory(
    canonical_root: Path,
    candidate_dir: Path,
    *,
    keyring: BackupKeyring,
    pg_restore_path: str,
    pg_restore_version: str,
    redact_fn: Callable[[str, Sequence[str]], str],
    extra_secrets: Sequence[str] = (),
) -> GenerationVerificationResult:
    """Verify manifest HMAC, SHA-256, AES-GCM streaming decryption, archive TOC, and globals SQL."""
    now_utc = datetime.now(timezone.utc).isoformat()
    backup_id = candidate_dir.name
    all_secrets = tuple(s for s in (*extra_secrets, *keyring.secret_values_for_redaction()) if s)

    def _fail(
        *,
        category: str,
        reason: str,
        manifest_valid: bool = False,
        sha256_valid: bool = False,
        crypto_ok: bool = False,
        archive_ok: bool = False,
        globals_ok: bool = False,
        key_id: Optional[str] = None,
        created_at: Optional[str] = None,
        checks: Optional[dict[str, Any]] = None,
    ) -> GenerationVerificationResult:
        states: list[str] = []
        if crypto_ok:
            states.append("cryptographically_verified")
        if archive_ok:
            states.append("archive_readable")
        if globals_ok:
            states.append("globals_structurally_valid")
        states.append("verification_failed")
        states.append("restore_not_tested")
        return GenerationVerificationResult(
            backup_id=backup_id,
            generation_path=str(candidate_dir),
            verified_at_utc=now_utc,
            overall_status="verification_failed",
            states=states,
            restore_status="restore_not_tested",
            restore_tested=False,
            manifest_valid=manifest_valid,
            sha256_valid=sha256_valid,
            cryptographically_verified=crypto_ok,
            archive_readable=archive_ok,
            globals_structurally_valid=globals_ok,
            key_id=key_id,
            manifest_created_at_utc=created_at,
            failure_category=category,
            failure_reason=redact_fn(reason, all_secrets),
            checks=checks or {},
        )

    # 1. Generation path containment & symlink safety checks
    try:
        if os.path.islink(candidate_dir):
            return _fail(
                category="filesystem_security",
                reason=f"Refusing symlinked generation directory '{candidate_dir.name}'.",
            )
        if not candidate_dir.exists() or not candidate_dir.is_dir():
            return _fail(
                category="missing_generation",
                reason=f"Backup generation '{candidate_dir.name}' is missing or not a directory.",
            )
        resolved_gen = _resolve_canonical_path(candidate_dir, label="generation directory")
        if resolved_gen.parent != canonical_root:
            return _fail(
                category="filesystem_security",
                reason=f"Generation directory escapes canonical backup root: '{resolved_gen}'.",
            )
        nested_sym = _contains_symlink_descendant(resolved_gen)
        if nested_sym is not None:
            return _fail(
                category="filesystem_security",
                reason=f"Refusing symlink inside generation directory: '{nested_sym.name}'.",
            )
    except BackupSafetyError as exc:
        return _fail(category="filesystem_security", reason=str(exc))

    if (resolved_gen / ".in_progress.json").exists():
        return _fail(
            category="incomplete_generation",
            reason="Generation still contains '.in_progress.json' staging marker.",
        )

    manifest_path = resolved_gen / "manifest.json"
    if os.path.islink(manifest_path) or not manifest_path.is_file():
        return _fail(
            category="missing_manifest",
            reason="manifest.json is missing or not a regular file.",
        )

    # 2. Manifest parsing & HMAC-SHA256 authentication
    try:
        raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest = verify_manifest_dict(
            raw_manifest,
            keyring=keyring,
            expected_backup_id=backup_id,
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return _fail(
            category="manifest_error",
            reason=f"Failed to read/parse manifest.json: {type(exc).__name__}",
        )
    except BackupManifestError as exc:
        return _fail(category="manifest_error", reason=str(exc))
    except BackupCryptoError as exc:
        # e.g. missing historical key (BackupKeyError) or key mismatch
        return _fail(category="missing_or_invalid_key", reason=str(exc))

    key_id = str(manifest["encryption"]["key_id"])
    created_at = str(manifest["created_at_utc"])
    if manifest.get("generation_status") != "completed":
        return _fail(
            category="incomplete_generation",
            reason=f"Manifest generation_status is {manifest.get('generation_status')!r}, expected 'completed'.",
            key_id=key_id,
            created_at=created_at,
        )

    # 3. Validate expected vs actual files inside generation dir (reject plaintext or stray files)
    artifacts = manifest["artifacts"]
    dump_meta = artifacts["database_dump"]
    glob_meta = artifacts["globals_dump"]
    expected_files = {
        "manifest.json",
        dump_meta["filename"],
        dump_meta["checksum_file"],
        glob_meta["filename"],
        glob_meta["checksum_file"],
    }
    actual_entries = {p.name for p in resolved_gen.iterdir()}
    for forbidden_plain in (f"{backup_id}.dump", f"{backup_id}.globals.sql", "database.dump", "globals.sql"):
        if forbidden_plain in actual_entries:
            return _fail(
                category="filesystem_security",
                reason=f"Forbidden unencrypted plaintext artifact present: '{forbidden_plain}'.",
                manifest_valid=True,
                key_id=key_id,
                created_at=created_at,
            )
    unexpected = sorted(actual_entries - expected_files)
    if unexpected:
        return _fail(
            category="unexpected_files",
            reason=f"Unexpected file(s) inside generation directory: {', '.join(unexpected)}.",
            manifest_valid=True,
            key_id=key_id,
            created_at=created_at,
        )

    # 4. Path containment + SHA-256 verification for both artifacts & sidecars
    sha_details: dict[str, Any] = {}
    resolved_artifacts: dict[str, tuple[Path, dict[str, Any]]] = {}
    for art_key, meta in (("database_dump", dump_meta), ("globals_dump", glob_meta)):
        enc_path = _resolve_canonical_path(resolved_gen / meta["filename"], label=art_key)
        sidecar_path = _resolve_canonical_path(resolved_gen / meta["checksum_file"], label=f"{art_key} sidecar")
        if enc_path.parent != resolved_gen or sidecar_path.parent != resolved_gen:
            return _fail(
                category="filesystem_security",
                reason=f"Artifact path escaped generation directory for '{art_key}'.",
                manifest_valid=True,
                key_id=key_id,
                created_at=created_at,
            )
        if not enc_path.is_file():
            return _fail(
                category="missing_artifact",
                reason=f"Missing encrypted artifact '{meta['filename']}'.",
                manifest_valid=True,
                key_id=key_id,
                created_at=created_at,
            )
        if not sidecar_path.is_file():
            return _fail(
                category="missing_checksum",
                reason=f"Missing checksum sidecar '{meta['checksum_file']}'.",
                manifest_valid=True,
                key_id=key_id,
                created_at=created_at,
            )
        try:
            sidecar_hex = parse_sha256_sidecar(sidecar_path, expected_filename=meta["filename"])
            if not hmac.compare_digest(sidecar_hex, meta["ciphertext_sha256"]):
                raise BackupCryptoError(
                    f"Sidecar SHA-256 mismatch against manifest for '{meta['filename']}'."
                )
            actual_sha, actual_size = compute_file_sha256(enc_path)
            if actual_size != meta["size_bytes"] or not hmac.compare_digest(
                actual_sha, meta["ciphertext_sha256"]
            ):
                raise BackupCryptoError(
                    f"Ciphertext SHA-256 or file size mismatch for '{meta['filename']}'."
                )
        except (BackupCryptoError, OSError, UnicodeDecodeError) as exc:
            return _fail(
                category="checksum_mismatch",
                reason=str(exc),
                manifest_valid=True,
                key_id=key_id,
                created_at=created_at,
            )
        sha_details[art_key] = {
            "filename": meta["filename"],
            "size_bytes": actual_size,
            "ciphertext_sha256": actual_sha,
            "sidecar_verified": True,
        }
        resolved_artifacts[art_key] = (enc_path, meta)

    # 5. Stream-decrypt database.dump.enc into pg_restore --list (validates AES-GCM + TOC)
    dump_enc_path, _ = resolved_artifacts["database_dump"]
    archive_ok = False
    archive_details: dict[str, Any] = {}
    archive_err: Optional[str] = None
    try:
        archive_ok, archive_details, archive_err = _stream_encrypted_dump_to_pg_restore_list(
            dump_enc_path,
            keyring=keyring,
            backup_id=backup_id,
            expected_key_id=key_id,
            expected_plaintext_size=dump_meta["plaintext_size_bytes"],
            expected_plaintext_sha256=dump_meta["plaintext_sha256"],
            expected_chunk_count=dump_meta["chunk_count"],
            pg_restore_path=pg_restore_path,
            pg_restore_version=pg_restore_version,
            extra_secrets=all_secrets,
            redact_fn=redact_fn,
        )
    except BackupCryptoError as exc:
        return _fail(
            category="crypto_error",
            reason=str(exc),
            manifest_valid=True,
            sha256_valid=True,
            key_id=key_id,
            created_at=created_at,
            checks={"sha256": sha_details},
        )

    # 6. Stream-decrypt globals.sql.enc through bounded-memory structural validator
    glob_enc_path, _ = resolved_artifacts["globals_dump"]
    globals_validator = StreamingGlobalsStructuralValidator()
    try:
        glob_stats = decrypt_file(
            glob_enc_path,
            keyring=keyring,
            expected_backup_id=backup_id,
            expected_artifact_id="globals.sql",
            expected_key_id=key_id,
            plaintext_sink=globals_validator.feed,
        )
        if (
            glob_stats.plaintext_size_bytes != glob_meta["plaintext_size_bytes"]
            or not hmac.compare_digest(glob_stats.plaintext_sha256, glob_meta["plaintext_sha256"])
            or glob_stats.chunk_count != glob_meta["chunk_count"]
        ):
            raise BackupCryptoError(
                f"Decrypted globals stream metrics mismatch for '{glob_meta['filename']}'."
            )
    except BackupCryptoError as exc:
        return _fail(
            category="crypto_error",
            reason=str(exc),
            manifest_valid=True,
            sha256_valid=True,
            key_id=key_id,
            created_at=created_at,
            checks={"sha256": sha_details, "archive": archive_details},
        )
    except BackupSafetyError as exc:
        # Password material found in decrypted globals -> fail explicitly while marking crypto verified
        return _fail(
            category="globals_invalid",
            reason=str(exc),
            manifest_valid=True,
            sha256_valid=True,
            crypto_ok=True,
            archive_ok=archive_ok,
            globals_ok=False,
            key_id=key_id,
            created_at=created_at,
            checks={"sha256": sha_details, "archive": archive_details},
        )

    # Both artifacts passed manifest HMAC, ciphertext SHA-256, AEAD tags, plaintext SHA-256, and chunk counts
    globals_ok = False
    globals_details: dict[str, Any] = {}
    globals_err: Optional[str] = None
    try:
        globals_details = globals_validator.finalize()
        globals_ok = True
    except (BackupVerificationError, BackupSafetyError) as exc:
        globals_err = str(exc)

    checks_summary = {
        "manifest": {"status": "valid", "schema_version": manifest["schema_version"], "hmac": "verified"},
        "sha256": sha_details,
        "aead": {
            "status": "cryptographically_verified",
            "database_plaintext_sha256": dump_meta["plaintext_sha256"],
            "globals_plaintext_sha256": glob_meta["plaintext_sha256"],
        },
        "archive": archive_details,
        "globals": globals_details if globals_ok else {"error": globals_err},
    }

    if not archive_ok or not globals_ok:
        cat = "archive_unreadable" if not archive_ok else "globals_invalid"
        reason = archive_err or globals_err or "Archive or globals structural validation failed."
        return _fail(
            category=cat,
            reason=reason,
            manifest_valid=True,
            sha256_valid=True,
            crypto_ok=True,
            archive_ok=archive_ok,
            globals_ok=globals_ok,
            key_id=key_id,
            created_at=created_at,
            checks=checks_summary,
        )

    return GenerationVerificationResult(
        backup_id=backup_id,
        generation_path=str(resolved_gen),
        verified_at_utc=now_utc,
        overall_status="cryptographically_verified",
        states=[
            "cryptographically_verified",
            "archive_readable",
            "globals_structurally_valid",
            "restore_not_tested",
        ],
        restore_status="restore_not_tested",
        restore_tested=False,
        manifest_valid=True,
        sha256_valid=True,
        cryptographically_verified=True,
        archive_readable=True,
        globals_structurally_valid=True,
        key_id=key_id,
        manifest_created_at_utc=created_at,
        failure_category=None,
        failure_reason=None,
        checks=checks_summary,
    )


def verify_backup_generations_locked(
    canonical_root: Path,
    *,
    keyring: BackupKeyring,
    pg_restore_path: str,
    pg_restore_version: str,
    backup_id: Optional[str] = None,
    verify_all: bool = False,
    redact_fn: Callable[[str, Sequence[str]], str],
    extra_secrets: Sequence[str] = (),
) -> VerificationSuiteResult:
    """Discover and verify target generation(s) while holding shared advisory lock."""
    now_utc = datetime.now(timezone.utc).isoformat()
    if bool(backup_id) == bool(verify_all):
        raise BackupVerificationError(
            "Specify either backup_id or verify_all=True (mutually exclusive)."
        )

    ignored_staging: list[str] = []
    quarantine_entries: list[str] = []
    if canonical_root.exists():
        staging_dir = canonical_root / STAGING_DIRNAME
        if staging_dir.exists() and not os.path.islink(staging_dir) and staging_dir.is_dir():
            ignored_staging = sorted(e.name for e in os.scandir(staging_dir))
        quar_dir = canonical_root / QUARANTINE_DIRNAME
        if quar_dir.exists() and not os.path.islink(quar_dir) and quar_dir.is_dir():
            quarantine_entries = sorted(e.name for e in os.scandir(quar_dir))

    targets: list[Path] = []
    if backup_id is not None:
        clean_id = validate_requested_backup_id(backup_id)
        if not canonical_root.exists():
            raise BackupVerificationError(
                f"Backup root directory does not exist: '{canonical_root}'."
            )
        target_path = canonical_root / clean_id
        if not target_path.exists() and not os.path.islink(target_path):
            raise BackupVerificationError(
                f"Backup generation '{clean_id}' does not exist in '{canonical_root}'."
            )
        targets = [target_path]
        mode = "single"
    else:
        mode = "all"
        if canonical_root.exists():
            with os.scandir(canonical_root) as it:
                for entry in sorted(it, key=lambda e: e.name):
                    if entry.name == LOCK_FILENAME:
                        continue
                    if entry.name in (STAGING_DIRNAME, QUARANTINE_DIRNAME):
                        if entry.is_symlink():
                            targets.append(canonical_root / entry.name)
                        continue
                    targets.append(canonical_root / entry.name)

    results: list[GenerationVerificationResult] = []
    for t_path in targets:
        results.append(
            verify_generation_directory(
                canonical_root,
                t_path,
                keyring=keyring,
                pg_restore_path=pg_restore_path,
                pg_restore_version=pg_restore_version,
                redact_fn=redact_fn,
                extra_secrets=extra_secrets,
            )
        )

    passed_count = sum(1 for r in results if r.overall_status != "verification_failed")
    failed_count = len(results) - passed_count
    overall = "passed_restore_not_tested" if failed_count == 0 else "verification_failed"
    warnings: list[str] = []
    if results == [] and mode == "all":
        warnings.append("No published backup generations found in backup destination.")
    if quarantine_entries:
        warnings.append(
            f"Found unrecovered entries in {QUARANTINE_DIRNAME}/: {', '.join(quarantine_entries)}."
        )

    return VerificationSuiteResult(
        command="verify",
        mode=mode,
        overall_status=overall,
        restore_status="restore_not_tested",
        restore_tested=False,
        backup_root=str(canonical_root),
        executed_at_utc=now_utc,
        pg_restore_version=pg_restore_version,
        total_generations=len(results),
        passed_count=passed_count,
        failed_count=failed_count,
        results=results,
        ignored_staging_entries=ignored_staging,
        quarantine_entries_present=quarantine_entries,
        warnings=warnings,
    )
