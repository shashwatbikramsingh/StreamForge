"""StreamForge PostgreSQL 16 encrypted logical backup engine (Day 15 M6.3.1–M6.3.2).

Provides PostgreSQL 16 logical database dumps (``pg_dump --format=custom``
preserving schema, data, ownership, and ACLs) and cluster global metadata dumps
(``pg_dumpall --globals-only --no-role-passwords``) streamed directly from
subprocess stdout into authenticated ``SFBKPENC`` v1 ``AES-256-GCM`` encryption
using ephemeral ``0600`` ``PGPASSFILE`` credentials, database-scoped
least-privilege role pre-flight validation, SHA-256 checksums, HMAC-SHA256
authenticated ``manifest.json``, pre-promotion cryptographic self-verification,
and atomic staging promotion outside PostgreSQL's volume filesystem.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from typing import Any, Callable, Iterator, Optional, Sequence
import uuid

import psycopg

from streamforge.config.settings import _read_env_or_file
from streamforge.storage.backup_crypto import (
    CONTAINER_FORMAT_NAME,
    CONTAINER_FORMAT_VERSION,
    DEFAULT_CHUNK_SIZE_BYTES,
    ENCRYPTION_ALGORITHM,
    HASH_ALGORITHM,
    KDF_ALGORITHM,
    MANIFEST_MAC_ALGORITHM,
    MANIFEST_SCHEMA_VERSION,
    MAX_CHUNK_INDEX,
    VERIFICATION_SCOPE_CRYPTO,
    VERIFICATION_STATUS_CRYPTO,
    BackupCryptoError,
    BackupError,
    BackupKeyError,
    BackupKeyring,
    BackupManifestError,
    BackupSafetyError,
    DecryptedArtifactStats,
    EncryptedArtifactHeader,
    EncryptedArtifactStats,
    _resolve_canonical_path,
    atomic_write_text,
    compute_file_sha256,
    decrypt_file,
    decrypt_stream,
    derive_file_key,
    derive_manifest_mac_key,
    encrypt_stream_to_file,
    format_sha256_sidecar,
    fsync_dir as _fsync_dir,
    fsync_file as _fsync_file,
    load_backup_keyring,
    parse_sha256_sidecar,
    sign_manifest,
    validate_keyring_path,
    verify_generation_crypto,
    verify_manifest_dict,
)
from streamforge.storage.backup_retention import (
    LOCK_FILENAME,
    QUARANTINE_DIRNAME,
    STAGING_DIRNAME,
    BackupLockError,
    BackupRetentionError,
    DeletionAuditRecord,
    QuarantineRecoveryRecord,
    RetentionResult,
    SuspiciousGenerationRecord,
    VerifiedGeneration,
    backup_advisory_lock,
    ensure_safe_backup_root_for_retention,
    exclusive_backup_lock,
    prune_generations_locked,
    shared_backup_lock,
)
from streamforge.storage.backup_verify import (
    REQUIRED_CANONICAL_SEQUENCES,
    REQUIRED_CANONICAL_TABLES,
    BackupVerificationError,
    GenerationVerificationResult,
    PgRestoreTocSummary,
    StreamingGlobalsStructuralValidator,
    VerificationSuiteResult,
    parse_pg_restore_toc,
    validate_requested_backup_id,
    verify_backup_generations_locked,
    verify_generation_directory,
)

DEFAULT_PG_MAJOR = 16
DEFAULT_BACKUP_USER = "streamforge_backup"
DEFAULT_BACKUP_READER_ROLE = "streamforge_backup_reader"
DEFAULT_MAINTENANCE_DB = "postgres"
DEFAULT_COMPRESSION_LEVEL = 6

_REPO_ROOT = Path(__file__).resolve().parents[3]
_FORBIDDEN_DESTINATION_PARTS = frozenset(
    {
        "streamforge_postgres_data",
    }
)
_PGPASS_ESCAPE_MAP = str.maketrans({"\\": "\\\\", ":": "\\:"})
_PG_URL_RE = re.compile(r"(postgres(?:ql)?(?:\+\w+)?://[^:/@\s]+:)([^@\s]+)(@)")
_PGPASSWORD_KV_RE = re.compile(r"(PGPASSWORD\s*=\s*)(\S+)", re.IGNORECASE)
_VERSION_RE = re.compile(r"\(PostgreSQL\)\s+(\d+)(?:\.(\d+))?")
_STDERR_ALERT_RE = re.compile(r"(?:^|\n)\s*(?:pg_dump|pg_dumpall|psql|ERROR|FATAL|WARNING)\s*:", re.IGNORECASE)


class BackupPrivilegeError(BackupError):
    """Raised when backup role privileges, RLS, or large object checks fail."""


class BackupToolError(BackupError):
    """Raised when required PostgreSQL 16 client utilities are missing or incompatible."""


class BackupExecutionError(BackupError):
    """Raised when pg_dump / pg_dumpall exits non-zero or emits warnings/errors."""


@dataclass(frozen=True)
class BackupSourceConfig:
    """Connection and binary configuration for logical PostgreSQL backups."""

    host: str = "localhost"
    port: int = 5432
    database: str = "streamforge"
    maintenance_db: str = DEFAULT_MAINTENANCE_DB
    user: str = DEFAULT_BACKUP_USER
    password: str = ""
    sslmode: str = "prefer"
    connect_timeout_seconds: int = 10
    pg_dump_bin: str = "pg_dump"
    pg_dumpall_bin: str = "pg_dumpall"
    pg_restore_bin: str = "pg_restore"

    @classmethod
    def from_env(cls) -> "BackupSourceConfig":
        """Build backup source configuration from environment variables or *_FILE secrets."""
        host = os.getenv("STREAMFORGE_BACKUP_DB_HOST") or os.getenv("POSTGRES_HOST", "localhost")
        port_raw = os.getenv("STREAMFORGE_BACKUP_DB_PORT") or os.getenv("POSTGRES_PORT", "5432")
        database = os.getenv("STREAMFORGE_BACKUP_DB_NAME") or os.getenv("POSTGRES_DB", "streamforge")
        maintenance_db = (
            os.getenv("STREAMFORGE_BACKUP_MAINTENANCE_DB") or DEFAULT_MAINTENANCE_DB
        ).strip() or DEFAULT_MAINTENANCE_DB
        user = (
            os.getenv("STREAMFORGE_BACKUP_DB_USER") or DEFAULT_BACKUP_USER
        ).strip() or DEFAULT_BACKUP_USER
        try:
            password = _read_env_or_file("STREAMFORGE_BACKUP_DB_PASSWORD")
            if password is None:
                password = _read_env_or_file("POSTGRES_PASSWORD", "") or ""
        except ValueError as exc:
            raise BackupSafetyError(str(exc)) from exc
        sslmode = (
            os.getenv("STREAMFORGE_BACKUP_DB_SSLMODE") or os.getenv("POSTGRES_SSLMODE", "prefer")
        ).strip() or "prefer"
        timeout_raw = os.getenv("STREAMFORGE_BACKUP_CONNECT_TIMEOUT", "10")
        pg_dump_bin = os.getenv("PG_DUMP_BIN", "pg_dump").strip() or "pg_dump"
        pg_dumpall_bin = os.getenv("PG_DUMPALL_BIN", "pg_dumpall").strip() or "pg_dumpall"
        pg_restore_bin = os.getenv("PG_RESTORE_BIN", "pg_restore").strip() or "pg_restore"
        return cls(
            host=host.strip() or "localhost",
            port=int(port_raw),
            database=database.strip() or "streamforge",
            maintenance_db=maintenance_db,
            user=user,
            password=password,
            sslmode=sslmode,
            connect_timeout_seconds=int(timeout_raw),
            pg_dump_bin=pg_dump_bin,
            pg_dumpall_bin=pg_dumpall_bin,
            pg_restore_bin=pg_restore_bin,
        )

    def connect_kwargs(self, *, dbname: Optional[str] = None) -> dict[str, Any]:
        """Build keyword arguments for psycopg.connect() without string-escaping pitfalls."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": dbname or self.database,
            "user": self.user,
            "password": self.password,
            "sslmode": self.sslmode,
            "connect_timeout": self.connect_timeout_seconds,
        }


@dataclass(frozen=True)
class BackupToolVersions:
    """Resolved PostgreSQL client utility paths and parsed versions."""

    pg_dump_path: str
    pg_dump_version: str
    pg_dump_major: int
    pg_dumpall_path: str
    pg_dumpall_version: str
    pg_dumpall_major: int


@dataclass(frozen=True)
class BackupPreflightReport:
    """Result of read-only privilege, RLS, and large-object pre-flight checks."""

    database: str
    maintenance_db: str
    server_version: str
    server_major: int
    backup_user: str
    is_superuser: bool
    role_inherit: bool
    bypass_rls: bool
    has_inherited_reader_role: bool
    can_set_reader_role: bool
    has_target_connect: bool
    has_maintenance_connect: bool
    rls_blocked_tables: list[str] = field(default_factory=list)
    ungranted_large_objects: int = 0
    missing_table_selects: list[str] = field(default_factory=list)
    missing_sequence_selects: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class BackupGenerationResult:
    """Structured metadata returned after encrypted atomic backup publication."""

    backup_id: str
    status: str
    generation_status: str
    verification_status: str
    verification_scope: str
    restore_tested: bool
    created_at_utc: str
    completed_at_utc: str
    generation_dir: str
    manifest_file: str
    dump_file: str
    dump_checksum_file: str
    dump_size_bytes: int
    dump_plaintext_size_bytes: int
    dump_ciphertext_sha256: str
    dump_plaintext_sha256: str
    globals_file: str
    globals_checksum_file: str
    globals_size_bytes: int
    globals_plaintext_size_bytes: int
    globals_ciphertext_sha256: str
    globals_plaintext_sha256: str
    encryption_algorithm: str
    kdf_algorithm: str
    manifest_mac_algorithm: str
    key_id: str
    source_database: str
    maintenance_database: str
    backup_user: str
    postgres_version: str
    pg_dump_version: str
    pg_dumpall_version: str
    backup_format: str
    compression_level: int
    include_role_passwords: bool
    owner_and_acl_preserved: bool
    command_audit: dict[str, list[str]]
    warnings: list[str] = field(default_factory=list)
    retention: Optional[dict[str, Any]] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def redact_secrets(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """Mask database URL passwords, PGPASSWORD assignments, and literal secrets."""
    redacted = _PG_URL_RE.sub(r"\1***\3", text)
    redacted = _PGPASSWORD_KV_RE.sub(r"\1***", redacted)
    for secret in extra_secrets:
        if secret and len(secret) >= 1:
            redacted = redacted.replace(secret, "***")
    return redacted


def _best_effort_chmod(path: Path, mode: int) -> None:
    """Apply restrictive POSIX permissions (no-op for unsupported permission bits on Windows)."""
    try:
        os.chmod(path, mode)
    except OSError:
        if os.name != "nt":
            raise


def _is_within(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False


def validate_backup_destination(
    destination: str | Path,
    *,
    allow_repo_root: bool = False,
) -> Path:
    """Validate backup root is safe and outside PGDATA, volumes, and repository trees."""
    raw = str(destination).strip()
    if not raw:
        raise BackupSafetyError("Backup destination directory must not be empty.")

    candidate = Path(raw).expanduser()
    try:
        if os.path.islink(candidate):
            raise BackupSafetyError(
                f"Refusing symlink as backup destination directory: '{candidate}'."
            )
    except OSError as exc:
        raise BackupSafetyError(
            f"Unable to inspect backup destination path '{candidate}': {type(exc).__name__}"
        ) from exc

    resolved = _resolve_canonical_path(candidate, label="backup destination")

    if resolved == resolved.parent:
        raise BackupSafetyError(f"Refusing filesystem root as backup destination: '{resolved}'.")

    normalized_parts = {part.lower() for part in resolved.parts}
    if any(forbidden in normalized_parts for forbidden in _FORBIDDEN_DESTINATION_PARTS):
        raise BackupSafetyError(
            f"Refusing persistent PostgreSQL volume path as backup destination: '{resolved}'."
        )

    pgdata_env = os.getenv("PGDATA")
    protected_posix_prefixes = ["/var/lib/postgresql/data", "/var/lib/postgresql"]
    if pgdata_env:
        protected_posix_prefixes.append(
            Path(pgdata_env).expanduser().resolve(strict=False).as_posix().rstrip("/").lower()
        )

    raw_posix = candidate.as_posix().rstrip("/").lower()
    res_posix = resolved.as_posix().rstrip("/").lower()
    for p_prefix in protected_posix_prefixes:
        for check_path in (raw_posix, res_posix):
            if check_path == p_prefix or check_path.startswith(f"{p_prefix}/"):
                raise BackupSafetyError(
                    f"Refusing PostgreSQL data directory path as backup destination: '{resolved}'."
                )

    if not allow_repo_root and _is_within(resolved, _REPO_ROOT.resolve()):
        raise BackupSafetyError(
            f"Refusing backup destination inside Git repository worktree: '{resolved}'. "
            "Configure an external host directory or dedicated mount outside the repository."
        )

    if resolved.exists() and not resolved.is_dir():
        raise BackupSafetyError(f"Backup destination exists and is not a directory: '{resolved}'.")

    return resolved


def resolve_backup_destination(
    cli_backup_dir: Optional[str | Path] = None,
    *,
    allow_repo_root: bool = False,
) -> Path:
    """Resolve and validate backup directory from CLI argument or STREAMFORGE_BACKUP_DIR."""
    raw = str(cli_backup_dir).strip() if cli_backup_dir is not None else ""
    if not raw:
        raw = os.getenv("STREAMFORGE_BACKUP_DIR", "").strip()
    if not raw:
        raise BackupSafetyError(
            "Backup destination is required (--backup-dir or STREAMFORGE_BACKUP_DIR) "
            "and must point outside PostgreSQL storage and the Git repository."
        )
    return validate_backup_destination(raw, allow_repo_root=allow_repo_root)


def format_pgpass_field(value: str, *, field_name: str) -> str:
    """Escape a field per PostgreSQL .pgpass rules (rejecting line breaks)."""
    if "\n" in value or "\r" in value:
        raise BackupSafetyError(
            f"PGPASSFILE field '{field_name}' must not contain newline or carriage return characters."
        )
    return value.translate(_PGPASS_ESCAPE_MAP)


def format_pgpass_content(source: BackupSourceConfig) -> str:
    """Build database-scoped .pgpass entries for target_db and maintenance_db."""
    if not source.password:
        raise BackupSafetyError("Backup database password must not be empty.")
    host = format_pgpass_field(source.host, field_name="host")
    port = format_pgpass_field(str(source.port), field_name="port")
    user = format_pgpass_field(source.user, field_name="user")
    password = format_pgpass_field(source.password, field_name="password")

    dbs: list[str] = []
    for db_name in (source.database, source.maintenance_db):
        if db_name not in dbs:
            dbs.append(db_name)

    lines = [
        f"{host}:{port}:{format_pgpass_field(db_name, field_name='database')}:{user}:{password}"
        for db_name in dbs
    ]
    return "\n".join(lines) + "\n"


@contextmanager
def temporary_pgpass_file(source: BackupSourceConfig) -> Iterator[Path]:
    """Create an ephemeral 0600 PGPASSFILE inside a 0700 private directory and unlink on exit."""
    content = format_pgpass_content(source)
    private_dir = Path(tempfile.mkdtemp(prefix="sf_pgpass_"))
    _best_effort_chmod(private_dir, 0o700)
    pgpass_path = private_dir / "pgpass"
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        fd = os.open(str(pgpass_path), flags, 0o600)
        try:
            os.write(fd, content.encode("utf-8"))
            os.fsync(fd)
        finally:
            os.close(fd)
        _best_effort_chmod(pgpass_path, 0o600)
        yield pgpass_path
    finally:
        try:
            if pgpass_path.exists():
                pgpass_path.unlink()
        finally:
            shutil.rmtree(private_dir, ignore_errors=True)


def parse_pg_tool_version(version_output: str) -> tuple[int, int, str]:
    """Extract (major, minor, clean_line) from `pg_dump --version` / `pg_dumpall --version`."""
    clean = version_output.strip().splitlines()[0].strip() if version_output.strip() else ""
    match = _VERSION_RE.search(clean)
    if not match:
        raise BackupToolError(f"Unable to parse PostgreSQL client version from: '{clean}'.")
    major = int(match.group(1))
    minor = int(match.group(2) or 0)
    return major, minor, clean


def _resolve_executable(bin_spec: str) -> str:
    candidate = Path(bin_spec)
    if candidate.is_file():
        return str(candidate.resolve())
    resolved = shutil.which(bin_spec)
    if not resolved:
        raise BackupToolError(
            f"Required PostgreSQL 16 client executable '{bin_spec}' was not found on PATH."
        )
    return resolved


def inspect_pg_client_tools(
    pg_dump_bin: str = "pg_dump",
    pg_dumpall_bin: str = "pg_dumpall",
    *,
    required_major: int = DEFAULT_PG_MAJOR,
) -> BackupToolVersions:
    """Verify pg_dump and pg_dumpall executables exist and meet PostgreSQL major version."""
    dump_path = _resolve_executable(pg_dump_bin)
    dumpall_path = _resolve_executable(pg_dumpall_bin)

    def _run_ver(exe: str) -> tuple[int, str]:
        proc = subprocess.run(
            [exe, "--version"],
            capture_output=True,
            text=True,
            check=False,
            shell=False,
        )
        if proc.returncode != 0:
            raise BackupToolError(
                f"Failed to query version for '{exe}' (exit={proc.returncode}): {proc.stderr.strip()}"
            )
        major, _minor, clean = parse_pg_tool_version(proc.stdout)
        if major < required_major:
            raise BackupToolError(
                f"PostgreSQL client '{exe}' version '{clean}' (major={major}) is older than "
                f"required major version {required_major}."
            )
        return major, clean

    dump_major, dump_ver = _run_ver(dump_path)
    dumpall_major, dumpall_ver = _run_ver(dumpall_path)
    return BackupToolVersions(
        pg_dump_path=dump_path,
        pg_dump_version=dump_ver,
        pg_dump_major=dump_major,
        pg_dumpall_path=dumpall_path,
        pg_dumpall_version=dumpall_ver,
        pg_dumpall_major=dumpall_major,
    )


def inspect_pg_restore_tool(
    pg_restore_bin: str = "pg_restore",
    *,
    required_major: int = DEFAULT_PG_MAJOR,
) -> tuple[str, str, int]:
    """Verify pg_restore executable exists and meets PostgreSQL major version."""
    restore_path = _resolve_executable(pg_restore_bin)
    proc = subprocess.run(
        [restore_path, "--version"],
        capture_output=True,
        text=True,
        check=False,
        shell=False,
    )
    if proc.returncode != 0:
        raise BackupToolError(
            f"Failed to query version for '{restore_path}' (exit={proc.returncode}): {proc.stderr.strip()}"
        )
    major, _minor, clean = parse_pg_tool_version(proc.stdout)
    if major < required_major:
        raise BackupToolError(
            f"PostgreSQL client '{restore_path}' version '{clean}' (major={major}) is older than "
            f"required major version {required_major}."
        )
    return restore_path, clean, major


def provision_backup_role(
    admin_dsn: str,
    *,
    target_db: str = "streamforge",
    backup_password: str,
    backup_user: str = DEFAULT_BACKUP_USER,
    reader_role: str = DEFAULT_BACKUP_READER_ROLE,
    owner_roles: Sequence[str] = ("postgres",),
    maintenance_db: str = DEFAULT_MAINTENANCE_DB,
) -> None:
    """Explicitly provision database-scoped least-privilege backup role (disposable/manual setup)."""
    if len(backup_password.strip()) < 8:
        raise BackupSafetyError("backup_password must be at least 8 characters.")
    if "\n" in backup_password or "\r" in backup_password:
        raise BackupSafetyError("backup_password must not contain newline characters.")

    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (reader_role,))
            if cur.fetchone() is None:
                cur.execute(
                    psycopg.sql.SQL("CREATE ROLE {} NOLOGIN;").format(
                        psycopg.sql.Identifier(reader_role)
                    )
                )

            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (backup_user,))
            if cur.fetchone() is None:
                cur.execute(
                    psycopg.sql.SQL(
                        "CREATE ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                        "NOINHERIT NOBYPASSRLS PASSWORD {};"
                    ).format(
                        psycopg.sql.Identifier(backup_user),
                        psycopg.sql.Literal(backup_password),
                    )
                )
            else:
                cur.execute(
                    psycopg.sql.SQL(
                        "ALTER ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                        "NOINHERIT NOBYPASSRLS PASSWORD {};"
                    ).format(
                        psycopg.sql.Identifier(backup_user),
                        psycopg.sql.Literal(backup_password),
                    )
                )

            cur.execute(
                psycopg.sql.SQL("GRANT USAGE ON SCHEMA public TO {};").format(
                    psycopg.sql.Identifier(reader_role)
                )
            )
            cur.execute(
                psycopg.sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {};").format(
                    psycopg.sql.Identifier(reader_role)
                )
            )
            cur.execute(
                psycopg.sql.SQL("GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO {};").format(
                    psycopg.sql.Identifier(reader_role)
                )
            )
            for owner_role in owner_roles:
                cur.execute(
                    psycopg.sql.SQL(
                        "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                        "GRANT SELECT ON TABLES TO {};"
                    ).format(
                        psycopg.sql.Identifier(owner_role),
                        psycopg.sql.Identifier(reader_role),
                    )
                )
                cur.execute(
                    psycopg.sql.SQL(
                        "ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                        "GRANT SELECT ON SEQUENCES TO {};"
                    ).format(
                        psycopg.sql.Identifier(owner_role),
                        psycopg.sql.Identifier(reader_role),
                    )
                )

            cur.execute(
                psycopg.sql.SQL("GRANT {} TO {} WITH INHERIT TRUE, SET FALSE;").format(
                    psycopg.sql.Identifier(reader_role),
                    psycopg.sql.Identifier(backup_user),
                )
            )
            cur.execute(
                psycopg.sql.SQL("GRANT CONNECT ON DATABASE {} TO {};").format(
                    psycopg.sql.Identifier(target_db),
                    psycopg.sql.Identifier(backup_user),
                )
            )
            if maintenance_db and maintenance_db != target_db:
                cur.execute(
                    psycopg.sql.SQL("GRANT CONNECT ON DATABASE {} TO {};").format(
                        psycopg.sql.Identifier(maintenance_db),
                        psycopg.sql.Identifier(backup_user),
                    )
                )


def preflight_backup_source(
    source: BackupSourceConfig,
    *,
    expected_major: int = DEFAULT_PG_MAJOR,
    require_non_superuser: bool = True,
    expected_reader_role: Optional[str] = DEFAULT_BACKUP_READER_ROLE,
) -> BackupPreflightReport:
    """Verify server compatibility, scoped backup privileges, RLS safety, and large objects."""
    try:
        with psycopg.connect(**source.connect_kwargs(), autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT version(), current_database(), current_setting('server_version_num')::int;"
                )
                ver_full, db_name, ver_num = cur.fetchone()
                server_major = ver_num // 10000
                if server_major != expected_major:
                    raise BackupPrivilegeError(
                        f"Expected PostgreSQL major version {expected_major}, got {server_major} ({ver_full})."
                    )

                cur.execute(
                    """
                    SELECT rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls
                    FROM pg_roles
                    WHERE rolname = current_user;
                    """
                )
                rol_row = cur.fetchone()
                if rol_row is None:
                    raise BackupPrivilegeError(f"Current backup user '{source.user}' not found in pg_roles.")
                rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolbypassrls = rol_row

                if require_non_superuser:
                    if rolsuper or rolcreaterole or rolcreatedb or rolbypassrls or not rolcanlogin or rolinherit:
                        raise BackupPrivilegeError(
                            f"Backup role '{source.user}' must be LOGIN NOINHERIT NOSUPERUSER "
                            "NOCREATEROLE NOCREATEDB NOBYPASSRLS; "
                            f"got super={rolsuper}, inherit={rolinherit}, createrole={rolcreaterole}, "
                            f"createdb={rolcreatedb}, login={rolcanlogin}, bypassrls={rolbypassrls}."
                        )

                has_inherited_reader = False
                can_set_reader = False
                if expected_reader_role:
                    cur.execute(
                        """
                        SELECT am.inherit_option, am.set_option
                        FROM pg_auth_members am
                        JOIN pg_roles m ON m.oid = am.member
                        JOIN pg_roles r ON r.oid = am.roleid
                        WHERE m.rolname = current_user
                          AND r.rolname = %s;
                        """,
                        (expected_reader_role,),
                    )
                    mem_row = cur.fetchone()
                    if mem_row is None:
                        raise BackupPrivilegeError(
                            f"Backup user '{source.user}' is not a member of '{expected_reader_role}'."
                        )
                    inherit_opt, set_opt = mem_row
                    if not inherit_opt or set_opt:
                        raise BackupPrivilegeError(
                            f"Membership of '{source.user}' in '{expected_reader_role}' must be "
                            f"WITH INHERIT TRUE, SET FALSE (got inherit={inherit_opt}, set={set_opt})."
                        )
                    cur.execute(
                        "SELECT pg_has_role(current_user, %s, 'USAGE'), pg_has_role(current_user, %s, 'SET');",
                        (expected_reader_role, expected_reader_role),
                    )
                    has_inherited_reader, can_set_reader = cur.fetchone()
                    if not has_inherited_reader or can_set_reader:
                        raise BackupPrivilegeError(
                            f"Effective membership state invalid for '{source.user}' -> '{expected_reader_role}': "
                            f"usage={has_inherited_reader}, set={can_set_reader}."
                        )

                cur.execute(
                    "SELECT has_database_privilege(current_user, current_database(), 'CONNECT');"
                )
                has_target_connect = bool(cur.fetchone()[0])

                cur.execute(
                    """
                    SELECT c.relname
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public'
                      AND c.relkind IN ('r', 'p')
                      AND c.relrowsecurity
                    ORDER BY c.relname;
                    """
                )
                rls_tables = [row[0] for row in cur.fetchall()]
                if rls_tables and not (rolsuper or rolbypassrls):
                    raise BackupPrivilegeError(
                        "Row-Level Security (RLS) is enabled on tables in schema public "
                        f"({', '.join(rls_tables)}); refusing non-bypass backup execution rather than "
                        "risking incomplete backup coverage."
                    )

                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM pg_largeobject_metadata m
                    WHERE m.lomowner <> (SELECT oid FROM pg_roles WHERE rolname = current_user)
                      AND COALESCE(current_setting('lo_compat_privileges', true), 'off') <> 'on'
                      AND (
                          m.lomacl IS NULL
                          OR NOT EXISTS (
                              SELECT 1
                              FROM aclexplode(m.lomacl) AS a
                              WHERE (a.grantee = 0 OR pg_has_role(current_user, a.grantee, 'USAGE'))
                                AND a.privilege_type = 'SELECT'
                          )
                      );
                    """
                )
                ungranted_los = int(cur.fetchone()[0])
                if ungranted_los > 0 and not rolsuper:
                    raise BackupPrivilegeError(
                        f"Found {ungranted_los} PostgreSQL large object(s) without SELECT/owner "
                        f"privileges for backup user '{source.user}'."
                    )

                cur.execute(
                    """
                    SELECT c.relname
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public'
                      AND c.relkind IN ('r', 'p')
                      AND NOT has_table_privilege(current_user, c.oid, 'SELECT')
                    ORDER BY c.relname;
                    """
                )
                missing_tables = [row[0] for row in cur.fetchall()]
                if missing_tables:
                    raise BackupPrivilegeError(
                        f"Backup user '{source.user}' lacks SELECT privilege on public table(s): "
                        f"{', '.join(missing_tables)}."
                    )

                cur.execute(
                    """
                    SELECT c.relname
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public'
                      AND c.relkind = 'S'
                      AND NOT has_sequence_privilege(current_user, c.oid, 'SELECT')
                    ORDER BY c.relname;
                    """
                )
                missing_sequences = [row[0] for row in cur.fetchall()]
                if missing_sequences:
                    raise BackupPrivilegeError(
                        f"Backup user '{source.user}' lacks SELECT privilege on public sequence(s): "
                        f"{', '.join(missing_sequences)}."
                    )
    except psycopg.Error as exc:
        raise BackupPrivilegeError(
            redact_secrets(
                f"PostgreSQL backup pre-flight connection failed: {exc}",
                extra_secrets=(source.password,),
            )
        ) from exc

    # Verify maintenance DB connectivity cleanly for pg_dumpall --globals-only
    has_maint_connect = False
    try:
        with psycopg.connect(
            **source.connect_kwargs(dbname=source.maintenance_db), autocommit=True
        ) as mconn:
            with mconn.cursor() as mcur:
                mcur.execute("SELECT has_database_privilege(current_user, current_database(), 'CONNECT');")
                has_maint_connect = bool(mcur.fetchone()[0])
    except psycopg.Error as exc:
        raise BackupPrivilegeError(
            redact_secrets(
                f"Backup pre-flight could not connect to maintenance database "
                f"'{source.maintenance_db}': {exc}",
                extra_secrets=(source.password,),
            )
        ) from exc

    return BackupPreflightReport(
        database=db_name,
        maintenance_db=source.maintenance_db,
        server_version=ver_full,
        server_major=server_major,
        backup_user=source.user,
        is_superuser=bool(rolsuper),
        role_inherit=bool(rolinherit),
        bypass_rls=bool(rolbypassrls),
        has_inherited_reader_role=bool(has_inherited_reader),
        can_set_reader_role=bool(can_set_reader),
        has_target_connect=has_target_connect,
        has_maintenance_connect=has_maint_connect,
        rls_blocked_tables=rls_tables,
        ungranted_large_objects=ungranted_los,
        missing_table_selects=missing_tables,
        missing_sequence_selects=missing_sequences,
    )


def generate_backup_id(now: Optional[datetime] = None) -> str:
    """Create a collision-resistant UTC backup generation identifier."""
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid.uuid4().hex[:8]}"


def _build_pg_dump_argv(
    pg_dump_path: str,
    source: BackupSourceConfig,
    compression_level: int,
) -> list[str]:
    """Build argument vector streaming pg_dump -Fc directly to stdout (no plaintext file)."""
    return [
        pg_dump_path,
        "--format=custom",
        f"--compress={compression_level}",
        "--no-password",
        f"--host={source.host}",
        f"--port={source.port}",
        f"--username={source.user}",
        f"--dbname={source.database}",
    ]


def _build_pg_dumpall_argv(
    pg_dumpall_path: str,
    source: BackupSourceConfig,
) -> list[str]:
    """Build argument vector streaming pg_dumpall --globals-only directly to stdout."""
    return [
        pg_dumpall_path,
        "--globals-only",
        "--no-role-passwords",
        "--no-password",
        f"--host={source.host}",
        f"--port={source.port}",
        f"--username={source.user}",
        f"--database={source.maintenance_db}",
    ]


class _StreamingGlobalsValidator:
    """Bounded-memory SQL stream inspector ensuring cluster header and zero role passwords."""

    def __init__(self, *, max_line_buffer: int = 256 * 1024) -> None:
        self._max_line_buffer = max_line_buffer
        self._tail = ""
        self._saw_header = False
        self._saw_non_whitespace = False

    def feed(self, chunk: bytes) -> None:
        text = chunk.decode("utf-8", errors="replace")
        if text.strip():
            self._saw_non_whitespace = True
        combined = self._tail + text
        lines = combined.splitlines(keepends=False)
        if combined.endswith(("\n", "\r")):
            complete_lines = lines
            self._tail = ""
        elif lines:
            complete_lines = lines[:-1]
            self._tail = lines[-1]
            if len(self._tail) > self._max_line_buffer:
                # Flush overly long comment/statement prefix safely without unbounded growth
                self._check_line(self._tail)
                self._tail = self._tail[-1024:]
        else:
            complete_lines = []
        for line in complete_lines:
            self._check_line(line)

    def _check_line(self, line: str) -> None:
        if "PostgreSQL database cluster dump" in line:
            self._saw_header = True
        upper = line.upper()
        if ("CREATE ROLE" in upper or "ALTER ROLE" in upper) and " PASSWORD " in upper:
            raise BackupSafetyError(
                "Globals SQL unexpectedly contains role password material despite --no-role-passwords."
            )

    def finalize(self) -> None:
        if self._tail:
            self._check_line(self._tail)
            self._tail = ""
        if not self._saw_non_whitespace:
            raise BackupExecutionError("Generated globals SQL stream is empty.")
        if not self._saw_header:
            raise BackupExecutionError("Globals stream missing PostgreSQL cluster dump header.")


def _terminate_subprocess(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def _stream_pg_subprocess_and_encrypt(
    argv: list[str],
    *,
    output_path: Path,
    keyring: BackupKeyring,
    backup_id: str,
    artifact_id: str,
    chunk_size_bytes: int,
    env: dict[str, str],
    extra_secrets: Sequence[str],
    active_proc_holder: dict[str, Optional[subprocess.Popen[bytes]]],
    tool_label: str,
    plaintext_chunk_observer: Optional[Callable[[bytes], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> tuple[EncryptedArtifactStats, list[str]]:
    """Stream subprocess stdout -> AES-256-GCM encrypted file while draining stderr concurrently."""
    proc = subprocess.Popen(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=False,
        bufsize=0,
        env=env,
        shell=False,
    )
    active_proc_holder["proc"] = proc

    stderr_chunks: list[bytes] = []
    stderr_total = 0
    max_stderr_capture = 1024 * 1024  # 1 MiB bounded diagnostics buffer
    stderr_lock = threading.Lock()

    def _drain_stderr() -> None:
        nonlocal stderr_total
        assert proc.stderr is not None
        try:
            while True:
                data = proc.stderr.read(4096)
                if not data:
                    break
                with stderr_lock:
                    if stderr_total < max_stderr_capture:
                        keep = data[: max_stderr_capture - stderr_total]
                        stderr_chunks.append(keep)
                        stderr_total += len(keep)
        finally:
            try:
                proc.stderr.close()
            except OSError:
                pass

    stderr_thread = threading.Thread(
        target=_drain_stderr,
        name=f"{tool_label}-stderr-drainer",
        daemon=True,
    )
    stderr_thread.start()

    encrypt_exc: Optional[BaseException] = None
    stats: Optional[EncryptedArtifactStats] = None
    try:
        assert proc.stdout is not None
        try:
            stats = encrypt_stream_to_file(
                proc.stdout,
                output_path,
                keyring=keyring,
                backup_id=backup_id,
                artifact_id=artifact_id,
                chunk_size_bytes=chunk_size_bytes,
                allow_empty_stream=False,
                plaintext_chunk_observer=plaintext_chunk_observer,
            )
        except BaseException as exc:
            encrypt_exc = exc
        finally:
            try:
                if proc.stdout is not None:
                    proc.stdout.close()
            except OSError:
                pass

        if encrypt_exc is not None and not isinstance(encrypt_exc, BackupCryptoError):
            _terminate_subprocess(proc)
            stderr_thread.join(timeout=5)
            raise encrypt_exc

        returncode = proc.wait()
        stderr_thread.join(timeout=5)
    except BaseException:
        _terminate_subprocess(proc)
        stderr_thread.join(timeout=5)
        raise
    finally:
        active_proc_holder["proc"] = None

    with stderr_lock:
        raw_stderr = b"".join(stderr_chunks).decode("utf-8", errors="replace")
    clean_stderr = redact_secrets(raw_stderr, extra_secrets=extra_secrets).strip()

    if cancel_event is not None and cancel_event.is_set():
        from streamforge.storage.backup_scheduler import BackupTimeoutError

        raise BackupTimeoutError(f"Scheduled backup timed out while running {tool_label}.")

    if returncode != 0:
        detail = clean_stderr or f"exit code {returncode}"
        raise BackupExecutionError(f"{tool_label} failed (exit={returncode}): {detail}")

    if encrypt_exc is not None:
        raise encrypt_exc

    if clean_stderr and _STDERR_ALERT_RE.search(clean_stderr):
        raise BackupExecutionError(
            f"{tool_label} emitted unexpected warning/error diagnostics: {clean_stderr}"
        )

    assert stats is not None
    warnings = [line.strip() for line in clean_stderr.splitlines() if line.strip()] if clean_stderr else []
    return stats, warnings


def _execute_locked_backup_pipeline(
    source: BackupSourceConfig,
    root_dir: Path,
    *,
    resolved_keyring: BackupKeyring,
    tools: BackupToolVersions,
    preflight: BackupPreflightReport,
    extra_secrets: Sequence[str],
    compression_level: int = DEFAULT_COMPRESSION_LEVEL,
    chunk_size_bytes: int = DEFAULT_CHUNK_SIZE_BYTES,
    retain_count: Optional[int] = None,
    prune_dry_run: bool = False,
    verify_after_backup: bool = False,
    pg_restore_path: Optional[str] = None,
    pg_restore_version: Optional[str] = None,
    cleanup_failed_staging: bool = True,
    _pre_promote_hook: Optional[Callable[[Path], None]] = None,
    cancel_event: Optional[threading.Event] = None,
    active_proc_holder: Optional[dict[str, Optional[subprocess.Popen[bytes]]]] = None,
    status_context_out: Optional[dict[str, Any]] = None,
) -> BackupGenerationResult:
    """Execute staged backup -> crypto self-check -> promote -> optional independent verify & prune while locked."""
    def _check_timeout(stage_label: str) -> None:
        if cancel_event is not None and cancel_event.is_set():
            from streamforge.storage.backup_scheduler import BackupTimeoutError

            raise BackupTimeoutError(f"Scheduled backup exceeded timeout before {stage_label}.")

    _check_timeout("staging creation")
    staging_parent = root_dir / ".staging"
    staging_parent.mkdir(parents=True, exist_ok=True)
    _best_effort_chmod(staging_parent, 0o700)

    started_dt = datetime.now(timezone.utc)
    backup_id = generate_backup_id(started_dt)
    staging_dir = staging_parent / backup_id
    staging_dir.mkdir(parents=True, exist_ok=False)
    _best_effort_chmod(staging_dir, 0o700)

    final_dir = root_dir / backup_id
    marker_path = staging_dir / ".in_progress.json"
    atomic_write_text(
        marker_path,
        json.dumps(
            {
                "backup_id": backup_id,
                "pid": os.getpid(),
                "started_at_utc": started_dt.isoformat(),
                "database": source.database,
                "status": "in_progress",
            },
            indent=2,
        ),
        mode=0o600,
    )

    dump_filename = f"{backup_id}.dump.enc"
    dump_sha_filename = f"{dump_filename}.sha256"
    globals_filename = f"{backup_id}.globals.sql.enc"
    globals_sha_filename = f"{globals_filename}.sha256"

    staged_dump_enc = staging_dir / dump_filename
    staged_dump_sha = staging_dir / dump_sha_filename
    staged_globals_enc = staging_dir / globals_filename
    staged_globals_sha = staging_dir / globals_sha_filename
    staged_manifest = staging_dir / "manifest.json"

    dump_argv = _build_pg_dump_argv(tools.pg_dump_path, source, compression_level)
    glob_argv = _build_pg_dumpall_argv(tools.pg_dumpall_path, source)

    proc_holder = active_proc_holder if active_proc_holder is not None else {"proc": None}
    previous_handlers: dict[int, Any] = {}

    def _install_signal_handlers() -> None:
        if threading_is_main():
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    prev = signal.getsignal(sig)
                    previous_handlers[sig] = prev

                    def _handle_sig(signum: int, _frame: Any) -> None:
                        proc = proc_holder.get("proc")
                        if proc is not None and proc.poll() is None:
                            proc.terminate()
                        raise BackupExecutionError(f"Backup interrupted by signal {signum}.")

                    signal.signal(sig, _handle_sig)
                except (ValueError, OSError):
                    pass

    def _restore_signal_handlers() -> None:
        for sig, prev in previous_handlers.items():
            try:
                signal.signal(sig, prev)
            except (ValueError, OSError):
                pass

    warnings_collected: list[str] = []
    active_key_id = resolved_keyring.current_key_id

    try:
        _install_signal_handlers()
        with temporary_pgpass_file(source) as pgpass_path:
            sub_env = {
                "PATH": os.environ.get("PATH", ""),
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", ""),
                "PGPASSFILE": str(pgpass_path),
                "PGSSLMODE": source.sslmode,
                "PGCONNECT_TIMEOUT": str(source.connect_timeout_seconds),
            }
            _check_timeout("pg_dump")
            dump_stats, dump_warnings = _stream_pg_subprocess_and_encrypt(
                dump_argv,
                output_path=staged_dump_enc,
                keyring=resolved_keyring,
                backup_id=backup_id,
                artifact_id="database.dump",
                chunk_size_bytes=chunk_size_bytes,
                env=sub_env,
                extra_secrets=extra_secrets,
                active_proc_holder=proc_holder,
                tool_label="pg_dump",
                cancel_event=cancel_event,
            )
            warnings_collected.extend(dump_warnings)

            _check_timeout("pg_dumpall")
            globals_validator = _StreamingGlobalsValidator()
            globals_stats, glob_warnings = _stream_pg_subprocess_and_encrypt(
                glob_argv,
                output_path=staged_globals_enc,
                keyring=resolved_keyring,
                backup_id=backup_id,
                artifact_id="globals.sql",
                chunk_size_bytes=chunk_size_bytes,
                env=sub_env,
                extra_secrets=extra_secrets,
                active_proc_holder=proc_holder,
                tool_label="pg_dumpall",
                plaintext_chunk_observer=globals_validator.feed,
                cancel_event=cancel_event,
            )
            globals_validator.finalize()
            warnings_collected.extend(glob_warnings)

        _check_timeout("checksum sidecar write")
        atomic_write_text(
            staged_dump_sha,
            format_sha256_sidecar(dump_stats.ciphertext_sha256, dump_filename),
            mode=0o600,
        )
        atomic_write_text(
            staged_globals_sha,
            format_sha256_sidecar(globals_stats.ciphertext_sha256, globals_filename),
            mode=0o600,
        )

        completed_dt = datetime.now(timezone.utc)
        manifest_body: dict[str, Any] = {
            "schema_version": MANIFEST_SCHEMA_VERSION,
            "backup_id": backup_id,
            "created_at_utc": started_dt.isoformat(),
            "completed_at_utc": completed_dt.isoformat(),
            "database_name": preflight.database,
            "maintenance_database": source.maintenance_db,
            "backup_user": preflight.backup_user,
            "postgres_version": preflight.server_version,
            "pg_dump_version": tools.pg_dump_version,
            "pg_dumpall_version": tools.pg_dumpall_version,
            "backup_format": "pg_dump_custom+sfbkpenc_v1",
            "pg_dump_format": "custom",
            "compression_level": compression_level,
            "container_format": CONTAINER_FORMAT_NAME,
            "container_format_version": CONTAINER_FORMAT_VERSION,
            "include_role_passwords": False,
            "owner_and_acl_preserved": True,
            "encryption": {
                "algorithm": ENCRYPTION_ALGORITHM,
                "kdf": KDF_ALGORITHM,
                "key_id": active_key_id,
                "chunk_size_bytes": chunk_size_bytes,
                "nonce_scheme": "64bit-random-prefix||32bit-chunk-index",
            },
            "artifacts": {
                "database_dump": {
                    "artifact_id": "database.dump",
                    "filename": dump_filename,
                    "checksum_file": dump_sha_filename,
                    "size_bytes": dump_stats.ciphertext_size_bytes,
                    "plaintext_size_bytes": dump_stats.plaintext_size_bytes,
                    "ciphertext_sha256": dump_stats.ciphertext_sha256,
                    "plaintext_sha256": dump_stats.plaintext_sha256,
                    "hash_algorithm": HASH_ALGORITHM,
                    "ciphertext_hash_scope": "complete_encrypted_artifact_including_header_and_frames",
                    "plaintext_hash_scope": "raw_unencrypted_pg_dump_custom_stdout_stream",
                    "encryption_algorithm": ENCRYPTION_ALGORITHM,
                    "kdf_algorithm": KDF_ALGORITHM,
                    "key_id": dump_stats.key_id,
                    "chunk_count": dump_stats.chunk_count,
                },
                "globals_dump": {
                    "artifact_id": "globals.sql",
                    "filename": globals_filename,
                    "checksum_file": globals_sha_filename,
                    "size_bytes": globals_stats.ciphertext_size_bytes,
                    "plaintext_size_bytes": globals_stats.plaintext_size_bytes,
                    "ciphertext_sha256": globals_stats.ciphertext_sha256,
                    "plaintext_sha256": globals_stats.plaintext_sha256,
                    "hash_algorithm": HASH_ALGORITHM,
                    "ciphertext_hash_scope": "complete_encrypted_artifact_including_header_and_frames",
                    "plaintext_hash_scope": "raw_unencrypted_pg_dumpall_globals_stdout_stream",
                    "encryption_algorithm": ENCRYPTION_ALGORITHM,
                    "kdf_algorithm": KDF_ALGORITHM,
                    "key_id": globals_stats.key_id,
                    "chunk_count": globals_stats.chunk_count,
                },
            },
            "verification": {
                "status": VERIFICATION_STATUS_CRYPTO,
                "scope": VERIFICATION_SCOPE_CRYPTO,
                "restore_tested": False,
                "verified_at_utc": completed_dt.isoformat(),
                "checks": [
                    "manifest_hmac_sha256",
                    "ciphertext_sha256",
                    "plaintext_sha256",
                    "aead_gcm_streaming_decrypt",
                    "no_plaintext_artifacts",
                ],
            },
            "generation_status": "completed",
            "command_audit": {"pg_dump": dump_argv, "pg_dumpall": glob_argv},
            "warnings": warnings_collected,
        }
        signed_manifest = sign_manifest(
            manifest_body,
            keyring=resolved_keyring,
            key_id=active_key_id,
        )
        atomic_write_text(
            staged_manifest,
            json.dumps(signed_manifest, indent=2),
            mode=0o600,
        )

        _check_timeout("pre-promotion cryptographic validation")
        verify_generation_crypto(
            staging_dir,
            keyring=resolved_keyring,
            expected_backup_id=backup_id,
        )

        if marker_path.exists():
            marker_path.unlink()

        if _pre_promote_hook is not None:
            _pre_promote_hook(staging_dir)

        _fsync_dir(staging_dir)
        os.replace(staging_dir, final_dir)
        _best_effort_chmod(final_dir, 0o700)
        _fsync_dir(root_dir)
        if status_context_out is not None:
            status_context_out["promoted_backup_id"] = backup_id
            status_context_out["key_id"] = active_key_id

        verification_payload: Optional[dict[str, Any]] = None
        if verify_after_backup:
            _check_timeout("independent backup verification")
            if not pg_restore_path or not pg_restore_version:
                raise BackupToolError("pg_restore metadata must be initialized for independent verification.")
            gen_verify = verify_generation_directory(
                root_dir,
                final_dir,
                keyring=resolved_keyring,
                pg_restore_path=pg_restore_path,
                pg_restore_version=pg_restore_version,
                redact_fn=redact_secrets,
                extra_secrets=extra_secrets,
            )
            verification_payload = gen_verify.to_dict()
            if status_context_out is not None:
                status_context_out["verification_result"] = verification_payload
            if gen_verify.overall_status == "verification_failed":
                if status_context_out is not None:
                    status_context_out["retention_status"] = (
                        "skipped_on_failure" if retain_count is not None else "not_configured"
                    )
                raise BackupVerificationError(
                    gen_verify.failure_reason
                    or f"Independent verification failed for newly created generation '{backup_id}'."
                )

        retention_payload: Optional[dict[str, Any]] = None
        if retain_count is not None:
            _check_timeout("backup retention")
            retention_res = prune_generations_locked(
                root_dir,
                keyring=resolved_keyring,
                retain_count=retain_count,
                dry_run=prune_dry_run,
            )
            retention_payload = retention_res.to_dict()
            if status_context_out is not None:
                status_context_out["retention_result"] = retention_payload

        return BackupGenerationResult(
            backup_id=backup_id,
            status="completed",
            generation_status="completed",
            verification_status=VERIFICATION_STATUS_CRYPTO,
            verification_scope=VERIFICATION_SCOPE_CRYPTO,
            restore_tested=False,
            created_at_utc=started_dt.isoformat(),
            completed_at_utc=completed_dt.isoformat(),
            generation_dir=str(final_dir),
            manifest_file="manifest.json",
            dump_file=dump_filename,
            dump_checksum_file=dump_sha_filename,
            dump_size_bytes=dump_stats.ciphertext_size_bytes,
            dump_plaintext_size_bytes=dump_stats.plaintext_size_bytes,
            dump_ciphertext_sha256=dump_stats.ciphertext_sha256,
            dump_plaintext_sha256=dump_stats.plaintext_sha256,
            globals_file=globals_filename,
            globals_checksum_file=globals_sha_filename,
            globals_size_bytes=globals_stats.ciphertext_size_bytes,
            globals_plaintext_size_bytes=globals_stats.plaintext_size_bytes,
            globals_ciphertext_sha256=globals_stats.ciphertext_sha256,
            globals_plaintext_sha256=globals_stats.plaintext_sha256,
            encryption_algorithm=ENCRYPTION_ALGORITHM,
            kdf_algorithm=KDF_ALGORITHM,
            manifest_mac_algorithm=MANIFEST_MAC_ALGORITHM,
            key_id=active_key_id,
            source_database=preflight.database,
            maintenance_database=source.maintenance_db,
            backup_user=preflight.backup_user,
            postgres_version=preflight.server_version,
            pg_dump_version=tools.pg_dump_version,
            pg_dumpall_version=tools.pg_dumpall_version,
            backup_format="pg_dump_custom+sfbkpenc_v1",
            compression_level=compression_level,
            include_role_passwords=False,
            owner_and_acl_preserved=True,
            command_audit={"pg_dump": dump_argv, "pg_dumpall": glob_argv},
            warnings=warnings_collected,
            retention=retention_payload,
        )
    except BaseException:
        if cleanup_failed_staging and staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    finally:
        _restore_signal_handlers()


def run_logical_backup(
    source: BackupSourceConfig,
    backup_root: str | Path,
    *,
    keyring: Optional[BackupKeyring] = None,
    keyring_file: Optional[str | Path] = None,
    compression_level: int = DEFAULT_COMPRESSION_LEVEL,
    chunk_size_bytes: int = DEFAULT_CHUNK_SIZE_BYTES,
    retain_count: Optional[int] = None,
    prune_dry_run: bool = False,
    require_non_superuser: bool = True,
    expected_reader_role: Optional[str] = DEFAULT_BACKUP_READER_ROLE,
    allow_repo_root: bool = False,
    cleanup_failed_staging: bool = True,
    _pre_promote_hook: Optional[Callable[[Path], None]] = None,
) -> BackupGenerationResult:
    """Execute staged streaming encrypted pg_dump (-Fc) + pg_dumpall (--globals-only) run."""
    if not 0 <= compression_level <= 9:
        raise BackupSafetyError(f"compression_level must be between 0 and 9, got {compression_level}.")
    if retain_count is not None:
        if isinstance(retain_count, bool) or not isinstance(retain_count, int) or retain_count < 1:
            raise BackupRetentionError(
                f"retain_count must be an integer >= 1 when enabled, got {retain_count!r}."
            )
    elif prune_dry_run:
        raise BackupRetentionError("prune_dry_run=True requires explicit retain_count >= 1.")

    root_dir = validate_backup_destination(backup_root, allow_repo_root=allow_repo_root)
    ensure_safe_backup_root_for_retention(backup_root, root_dir)
    resolved_keyring = keyring or load_backup_keyring(keyring_file, backup_root=root_dir)
    if resolved_keyring.source_path is not None:
        validate_keyring_path(resolved_keyring.source_path, backup_root=root_dir)

    extra_secrets = tuple(
        s for s in (source.password, *resolved_keyring.secret_values_for_redaction()) if s
    )

    tools = inspect_pg_client_tools(
        source.pg_dump_bin,
        source.pg_dumpall_bin,
        required_major=DEFAULT_PG_MAJOR,
    )
    preflight = preflight_backup_source(
        source,
        expected_major=DEFAULT_PG_MAJOR,
        require_non_superuser=require_non_superuser,
        expected_reader_role=expected_reader_role,
    )
    if tools.pg_dump_major < preflight.server_major or tools.pg_dumpall_major < preflight.server_major:
        raise BackupToolError(
            f"Client tool major versions (pg_dump={tools.pg_dump_major}, "
            f"pg_dumpall={tools.pg_dumpall_major}) must be >= server major {preflight.server_major}."
        )

    root_existed = root_dir.exists()
    root_dir.mkdir(parents=True, exist_ok=True)
    if not root_existed or (hasattr(os, "geteuid") and root_dir.stat().st_uid == os.geteuid()):
        _best_effort_chmod(root_dir, 0o700)
    elif not os.access(root_dir, os.W_OK | os.X_OK):
        raise BackupSafetyError(
            f"Backup destination '{root_dir}' is not writable by "
            f"uid={os.geteuid() if hasattr(os, 'geteuid') else 'current'}."
        )

    with exclusive_backup_lock(root_dir, operation="backup", create_if_missing=True):
        return _execute_locked_backup_pipeline(
            source,
            root_dir,
            resolved_keyring=resolved_keyring,
            tools=tools,
            preflight=preflight,
            extra_secrets=extra_secrets,
            compression_level=compression_level,
            chunk_size_bytes=chunk_size_bytes,
            retain_count=retain_count,
            prune_dry_run=prune_dry_run,
            verify_after_backup=False,
            cleanup_failed_staging=cleanup_failed_staging,
            _pre_promote_hook=_pre_promote_hook,
        )


def prune_backup_generations(
    backup_root: str | Path,
    *,
    keyring: Optional[BackupKeyring] = None,
    keyring_file: Optional[str | Path] = None,
    retain_count: int,
    dry_run: bool = False,
    allow_repo_root: bool = False,
    _post_quarantine_hook: Optional[Callable[[Path], None]] = None,
) -> RetentionResult:
    """Safely prune expired verified backup generations under exclusive advisory locking."""
    if isinstance(retain_count, bool) or not isinstance(retain_count, int) or retain_count < 1:
        raise BackupRetentionError(
            f"retain_count must be an integer >= 1, got {retain_count!r}."
        )

    root_dir = validate_backup_destination(backup_root, allow_repo_root=allow_repo_root)
    ensure_safe_backup_root_for_retention(backup_root, root_dir)

    resolved_keyring = keyring or load_backup_keyring(keyring_file, backup_root=root_dir)
    if resolved_keyring.source_path is not None:
        validate_keyring_path(resolved_keyring.source_path, backup_root=root_dir)

    if not root_dir.exists():
        if dry_run:
            return RetentionResult(
                status="dry_run",
                dry_run=True,
                retain_count=retain_count,
                backup_root=str(root_dir),
                executed_at_utc=datetime.now(timezone.utc).isoformat(),
                protected_newest_backup_id=None,
                verified_count=0,
                retained_backup_ids=[],
                expired_backup_ids=[],
                warnings=["Backup root directory does not exist yet; zero deletions performed."],
            )
        raise BackupRetentionError(f"Backup root directory does not exist: '{root_dir}'.")

    with exclusive_backup_lock(
        root_dir,
        operation="prune-dry-run" if dry_run else "prune",
        create_if_missing=not dry_run,
    ):
        return prune_generations_locked(
            root_dir,
            keyring=resolved_keyring,
            retain_count=retain_count,
            dry_run=dry_run,
            _post_quarantine_hook=_post_quarantine_hook,
        )


def verify_backup_generations(
    backup_root: str | Path,
    *,
    keyring: Optional[BackupKeyring] = None,
    keyring_file: Optional[str | Path] = None,
    backup_id: Optional[str] = None,
    verify_all: bool = False,
    pg_restore_bin: str = "pg_restore",
    extra_secrets: Sequence[str] = (),
    allow_repo_root: bool = False,
) -> VerificationSuiteResult:
    """Independently verify one or all published encrypted backup generations (read-only)."""
    if bool(backup_id) == bool(verify_all):
        raise BackupVerificationError(
            "Specify either backup_id or verify_all=True (mutually exclusive)."
        )
    if backup_id is not None:
        validate_requested_backup_id(backup_id)

    root_dir = validate_backup_destination(backup_root, allow_repo_root=allow_repo_root)
    ensure_safe_backup_root_for_retention(backup_root, root_dir)

    resolved_keyring = keyring or load_backup_keyring(keyring_file, backup_root=root_dir)
    if resolved_keyring.source_path is not None:
        validate_keyring_path(resolved_keyring.source_path, backup_root=root_dir)

    restore_path, restore_ver, _major = inspect_pg_restore_tool(
        pg_restore_bin, required_major=DEFAULT_PG_MAJOR
    )

    with shared_backup_lock(root_dir, operation="verify", create_if_missing=False):
        return verify_backup_generations_locked(
            root_dir,
            keyring=resolved_keyring,
            pg_restore_path=restore_path,
            pg_restore_version=restore_ver,
            backup_id=backup_id,
            verify_all=verify_all,
            redact_fn=redact_secrets,
            extra_secrets=extra_secrets,
        )


def threading_is_main() -> bool:
    return threading.current_thread() is threading.main_thread()


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="streamforge.storage.backups",
        description="StreamForge PostgreSQL 16 encrypted logical backup, retention & verify CLI (M6.3.1–M6.3.4).",
    )
    parser.add_argument(
        "--backup-dir",
        default=None,
        help="Backup root directory (outside PostgreSQL storage & Git repo).",
    )
    parser.add_argument(
        "--keyring-file",
        default=None,
        help="Isolated JSON keyring file path (outside repo & backup storage).",
    )
    parser.add_argument(
        "--allow-superuser",
        action="store_true",
        help="Allow non-restricted backup role validation override (diagnostics only).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("preflight", help="Inspect PG 16 client tools, privileges, RLS, and large objects.")
    bkp = sub.add_parser("backup", help="Run staged streaming encrypted pg_dump + pg_dumpall backup.")
    bkp.add_argument(
        "--compression",
        type=int,
        default=DEFAULT_COMPRESSION_LEVEL,
        help="pg_dump custom archive compression level (0-9, default 6).",
    )
    bkp.add_argument(
        "--retain-count",
        type=int,
        default=None,
        help="Optional explicit retention count (>= 1) to prune older verified generations after backup.",
    )
    bkp.add_argument(
        "--prune-dry-run",
        action="store_true",
        help="When --retain-count is set, simulate retention after backup without deleting files.",
    )
    prn = sub.add_parser("prune", help="Safely prune expired verified backup generations.")
    prn.add_argument(
        "--retain-count",
        type=int,
        required=True,
        help="Minimum number of newest verified generations to keep (must be >= 1).",
    )
    prn.add_argument(
        "--dry-run",
        action="store_true",
        help="Report verified retention decisions & proposed deletions without touching disk.",
    )
    prn.add_argument(
        "--output",
        choices=("json", "text"),
        default="json",
        help="Output format: structured JSON (default) or human-readable operational report.",
    )
    ver = sub.add_parser("verify", help="Independently verify encrypted backup generation(s) read-only.")
    ver_scope = ver.add_mutually_exclusive_group(required=True)
    ver_scope.add_argument(
        "--backup-id",
        default=None,
        help="Specific backup generation ID to verify.",
    )
    ver_scope.add_argument(
        "--all",
        action="store_true",
        help="Verify every published backup generation inside backup root.",
    )
    ver.add_argument(
        "--output",
        choices=("json", "text"),
        default="json",
        help="Output format: structured JSON (default) or human-readable operational report.",
    )
    sched = sub.add_parser(
        "scheduled-run",
        help="Execute one-shot scheduled backup with verification, optional retention, and isolated status.",
    )
    sched.add_argument(
        "--job-id",
        default="streamforge-backup-daily",
        help="Stable scheduled backup job identifier (default: streamforge-backup-daily).",
    )
    sched.add_argument(
        "--trigger-source",
        choices=("scheduled_cli", "task_scheduler", "systemd_timer", "manual"),
        default="scheduled_cli",
        help="Origin of the one-shot backup execution.",
    )
    sched.add_argument(
        "--status-file",
        default=None,
        help="Isolated backup_status.json path outside repo, PGDATA, and backup destination.",
    )
    sched.add_argument(
        "--log-file",
        default=None,
        help="Optional isolated structured JSON log file path.",
    )
    sched.add_argument(
        "--compression",
        type=int,
        default=DEFAULT_COMPRESSION_LEVEL,
        help="pg_dump custom archive compression level (0-9, default 6).",
    )
    sched.add_argument(
        "--retain-count",
        type=int,
        default=None,
        help="Optional explicit retention count (>= 1); pruning runs only after verification passes.",
    )
    sched.add_argument(
        "--prune-dry-run",
        action="store_true",
        help="When --retain-count is set, simulate retention after backup without deleting files.",
    )
    sched.add_argument(
        "--timeout-seconds",
        type=int,
        default=1800,
        help="Bounded execution timeout in seconds (default 1800).",
    )
    sched.add_argument(
        "--min-free-bytes",
        type=int,
        default=0,
        help="Minimum free bytes required on destination before staging (default 0).",
    )
    sched.add_argument(
        "--output",
        choices=("json", "text"),
        default="json",
        help="Output format: structured JSON (default) or human-readable operational summary.",
    )
    rnd = sub.add_parser(
        "render-schedule",
        help="Render & validate Task Scheduler XML and systemd service/timer templates without enabling.",
    )
    rnd.add_argument(
        "--target",
        choices=("windows", "systemd", "all"),
        default="all",
        help="Template target to generate and validate.",
    )
    rnd.add_argument(
        "--out-dir",
        default=None,
        help="Optional output directory to write validated templates (never registers OS tasks).",
    )
    rnd.add_argument(
        "--job-id",
        default="streamforge-backup-daily",
        help="Job identifier for generated schedule templates.",
    )
    rnd.add_argument(
        "--cadence",
        choices=("daily", "hourly", "weekly", "interval"),
        default="daily",
        help="UTC schedule cadence.",
    )
    rnd.add_argument("--utc-hour", type=int, default=2, help="UTC hour (0-23, default 2).")
    rnd.add_argument("--utc-minute", type=int, default=0, help="UTC minute (0-59, default 0).")
    rnd.add_argument(
        "--interval-hours",
        type=int,
        default=None,
        help="Interval in hours (1-23) when --cadence=interval.",
    )
    rnd.add_argument(
        "--day-of-week",
        choices=("Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"),
        default="Sun",
        help="UTC day of week when --cadence=weekly.",
    )
    rnd.add_argument("--retain-count", type=int, default=None, help="Optional retention count (>= 1).")
    rnd.add_argument("--compression", type=int, default=DEFAULT_COMPRESSION_LEVEL, help="Compression 0-9.")
    rnd.add_argument("--timeout-seconds", type=int, default=1800, help="Bounded timeout in seconds.")
    rnd.add_argument(
        "--execution-mode",
        choices=("container", "python_cli"),
        default="container",
        help="One-shot command target inside generated templates.",
    )
    rnd.add_argument("--status-file", default=None, help="Isolated backup_status.json path for templates.")
    rnd.add_argument("--log-file", default=None, help="Optional isolated operational log path for templates.")
    rnd.add_argument("--container-image", default="streamforge-backup:latest", help="Backup container image.")
    rnd.add_argument("--docker-network", default="streamforge_default", help="Docker network name.")
    rnd.add_argument(
        "--wrapper-script",
        default=str((Path(__file__).resolve().parents[3] / "scripts" / "scheduled_backup.ps1").resolve()),
        help="Absolute PowerShell wrapper script path for Windows Task Scheduler XML.",
    )
    rnd.add_argument(
        "--working-dir",
        default=str(Path(__file__).resolve().parents[3].resolve()),
        help="Explicit absolute WorkingDirectory for Windows Task Scheduler Exec action.",
    )
    rnd.add_argument(
        "--windows-user-id",
        default=None,
        help="Explicit Windows principal UserId for Task Scheduler XML (e.g. DOMAIN\\user).",
    )
    rnd.add_argument(
        "--windows-logon-type",
        choices=("InteractiveToken", "Password", "S4U"),
        default="InteractiveToken",
        help="Windows Task Scheduler Principal LogonType (default: InteractiveToken).",
    )
    rnd.add_argument(
        "--start-boundary-utc",
        default=None,
        help="Optional explicit future UTC StartBoundary ISO timestamp (...Z); defaults to next scheduled slot.",
    )
    rnd.add_argument("--env-file", default=None, help="External non-secret EnvironmentFile path (zero secrets).")
    rnd.add_argument(
        "--db-password-file",
        default=None,
        help="Separate read-only DB password file path (sets STREAMFORGE_BACKUP_DB_PASSWORD_FILE).",
    )
    rnd.add_argument(
        "--enabled",
        action="store_true",
        help="Mark XML <Enabled>true</Enabled> (default false; never registers task automatically).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning explicit non-zero exit codes on safety/crypto/retention/verify failures."""
    parser = _build_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    redaction_secrets: list[str] = []
    source: Optional[BackupSourceConfig] = None
    try:
        if args.command in ("preflight", "backup", "scheduled-run"):
            source = BackupSourceConfig.from_env()
            if source.password:
                redaction_secrets.append(source.password)
        else:
            source = BackupSourceConfig(
                pg_dump_bin=os.getenv("PG_DUMP_BIN", "pg_dump").strip() or "pg_dump",
                pg_dumpall_bin=os.getenv("PG_DUMPALL_BIN", "pg_dumpall").strip() or "pg_dumpall",
                pg_restore_bin=os.getenv("PG_RESTORE_BIN", "pg_restore").strip() or "pg_restore",
            )
        if args.command == "preflight":
            tools = inspect_pg_client_tools(source.pg_dump_bin, source.pg_dumpall_bin)
            report = preflight_backup_source(
                source,
                require_non_superuser=not args.allow_superuser,
                expected_reader_role=None if args.allow_superuser else DEFAULT_BACKUP_READER_ROLE,
            )
            payload = {"tools": asdict(tools), "preflight": asdict(report)}
            print(json.dumps(payload, indent=2))
            return 0
        if args.command == "backup":
            dest = resolve_backup_destination(args.backup_dir)
            keyring = load_backup_keyring(args.keyring_file, backup_root=dest)
            redaction_secrets.extend(keyring.secret_values_for_redaction())
            result = run_logical_backup(
                source,
                dest,
                keyring=keyring,
                compression_level=args.compression,
                retain_count=args.retain_count,
                prune_dry_run=args.prune_dry_run,
                require_non_superuser=not args.allow_superuser,
                expected_reader_role=None if args.allow_superuser else DEFAULT_BACKUP_READER_ROLE,
            )
            print(json.dumps(result.to_dict(), indent=2))
            return 0
        if args.command == "prune":
            dest = resolve_backup_destination(args.backup_dir)
            keyring = load_backup_keyring(args.keyring_file, backup_root=dest)
            redaction_secrets.extend(keyring.secret_values_for_redaction())
            retention_res = prune_backup_generations(
                dest,
                keyring=keyring,
                retain_count=args.retain_count,
                dry_run=args.dry_run,
            )
            if args.output == "text":
                print(retention_res.format_human())
            else:
                print(json.dumps(retention_res.to_dict(), indent=2))
            return 0
        if args.command == "verify":
            dest = resolve_backup_destination(args.backup_dir)
            keyring = load_backup_keyring(args.keyring_file, backup_root=dest)
            redaction_secrets.extend(keyring.secret_values_for_redaction())
            verify_res = verify_backup_generations(
                dest,
                keyring=keyring,
                backup_id=args.backup_id,
                verify_all=args.all,
                pg_restore_bin=source.pg_restore_bin,
                extra_secrets=redaction_secrets,
            )
            if args.output == "text":
                print(verify_res.format_human())
            else:
                print(json.dumps(verify_res.to_dict(), indent=2))
            return 0 if verify_res.failed_count == 0 else 1
        if args.command == "scheduled-run":
            if args.allow_superuser:
                raise BackupPrivilegeError(
                    "Scheduled backup jobs cannot bypass non-superuser role enforcement "
                    "(--allow-superuser is forbidden on scheduled-run)."
                )
            from streamforge.storage.backup_scheduler import (
                BackupScheduleConfig,
                BackupScheduleConfigError,
                classify_backup_failure,
                run_scheduled_backup,
            )

            raw_dest = args.backup_dir or os.getenv("STREAMFORGE_BACKUP_DIR", "").strip()
            if not raw_dest:
                raise BackupScheduleConfigError(
                    "Backup destination is required via --backup-dir or STREAMFORGE_BACKUP_DIR."
                )
            status_raw = args.status_file or os.getenv("STREAMFORGE_BACKUP_STATUS_FILE", "").strip()
            if not status_raw:
                raise BackupScheduleConfigError(
                    "Isolated status file is required via --status-file or STREAMFORGE_BACKUP_STATUS_FILE."
                )
            log_raw = args.log_file or os.getenv("STREAMFORGE_BACKUP_LOG_FILE", "").strip()
            keyring_raw = args.keyring_file or os.getenv("STREAMFORGE_BACKUP_KEYRING_FILE", "").strip()
            sched_cfg = BackupScheduleConfig(
                job_id=args.job_id,
                backup_dir=Path(raw_dest),
                status_file=Path(status_raw),
                keyring_file=Path(keyring_raw) if keyring_raw else None,
                log_file=Path(log_raw) if log_raw else None,
                retain_count=args.retain_count,
                prune_dry_run=args.prune_dry_run,
                compression_level=args.compression,
                timeout_seconds=args.timeout_seconds,
                min_free_bytes=args.min_free_bytes,
            )
            sched_res = run_scheduled_backup(
                source,
                sched_cfg,
                trigger_source=args.trigger_source,
                require_non_superuser=not args.allow_superuser,
                expected_reader_role=None if args.allow_superuser else DEFAULT_BACKUP_READER_ROLE,
            )
            if args.output == "text":
                print(sched_res.format_human())
            else:
                print(json.dumps(sched_res.to_dict(), indent=2))
            return int(sched_res.status.exit_code or 0)
        if args.command == "render-schedule":
            from streamforge.storage.backup_scheduler import (
                BackupScheduleConfig,
                export_schedule_artifacts,
                render_systemd_service,
                render_systemd_timer,
                render_windows_task_xml,
                validate_systemd_units,
                validate_windows_task_xml,
            )

            raw_dest = args.backup_dir or os.getenv("STREAMFORGE_BACKUP_DIR", "/backups").strip() or "/backups"
            status_raw = (
                args.status_file
                or os.getenv(
                    "STREAMFORGE_BACKUP_STATUS_FILE",
                    "/var/lib/streamforge/backup-status/backup_status.json",
                ).strip()
            )
            env_path = Path(args.env_file) if args.env_file else None
            cfg = BackupScheduleConfig(
                job_id=args.job_id,
                cadence=args.cadence,
                utc_hour=args.utc_hour,
                utc_minute=args.utc_minute,
                interval_hours=args.interval_hours,
                day_of_week=args.day_of_week,
                backup_dir=Path(raw_dest),
                status_file=Path(status_raw),
                keyring_file=Path(args.keyring_file) if args.keyring_file else None,
                log_file=Path(args.log_file) if args.log_file else None,
                retain_count=args.retain_count,
                compression_level=args.compression,
                timeout_seconds=args.timeout_seconds,
                execution_mode=args.execution_mode,
                container_image=args.container_image,
                docker_network=args.docker_network,
                docker_env_file=env_path,
                docker_db_password_host_path=Path(args.db_password_file) if args.db_password_file else None,
                systemd_env_file=env_path or Path("/etc/streamforge/backup.env"),
                systemd_db_password_file=Path(args.db_password_file)
                if args.db_password_file
                else Path("/etc/streamforge/backup_db_password"),
                systemd_keyring_file=Path(args.keyring_file)
                if args.keyring_file
                else Path("/etc/streamforge/backup-keyring.json"),
                wrapper_script_path=Path(args.wrapper_script),
                windows_working_dir=Path(args.working_dir),
                windows_user_id=args.windows_user_id or os.getenv("STREAMFORGE_BACKUP_WINDOWS_USER_ID"),
                windows_logon_type=args.windows_logon_type,
                start_boundary_utc=args.start_boundary_utc,
                enabled=bool(args.enabled),
            )
            cfg.validate()
            rendered_payload: dict[str, Any] = {"target": args.target, "enabled": cfg.enabled}
            if args.out_dir:
                rendered_payload["written_files"] = export_schedule_artifacts(
                    cfg, args.out_dir, target=args.target, forbidden_secrets=redaction_secrets
                )
            if args.target in ("windows", "all"):
                xml_text = render_windows_task_xml(cfg)
                rendered_payload["windows_validation"] = validate_windows_task_xml(
                    xml_text, forbidden_secrets=redaction_secrets
                )
                if not args.out_dir:
                    rendered_payload["windows_task_xml"] = xml_text
            if args.target in ("systemd", "all"):
                svc_text = render_systemd_service(cfg)
                tmr_text = render_systemd_timer(cfg)
                rendered_payload["systemd_validation"] = validate_systemd_units(
                    svc_text, tmr_text, forbidden_secrets=redaction_secrets
                )
                if not args.out_dir:
                    rendered_payload["systemd_service"] = svc_text
                    rendered_payload["systemd_timer"] = tmr_text
            print(json.dumps(rendered_payload, indent=2))
            return 0
        return 2
    except BaseException as exc:
        if args.command == "scheduled-run" and isinstance(exc, (BackupError, OSError, KeyboardInterrupt)):
            from streamforge.storage.backup_scheduler import (
                _redact_operational_text,
                classify_backup_failure,
            )

            exit_code, _exec_status, category = classify_backup_failure(exc)
            msg = _redact_operational_text(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": category, "error": msg}), file=sys.stderr)
            return exit_code
        if isinstance(exc, BackupLockError):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "lock_contention", "error": msg}), file=sys.stderr)
            return 2
        if isinstance(exc, (BackupSafetyError, BackupPrivilegeError)):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "safety_or_privilege", "error": msg}), file=sys.stderr)
            return 2
        if isinstance(exc, BackupCryptoError):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "cryptographic_or_manifest", "error": msg}), file=sys.stderr)
            return 1
        if isinstance(exc, BackupRetentionError):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "retention_error", "error": msg}), file=sys.stderr)
            return 1
        if isinstance(exc, BackupVerificationError):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "verification_error", "error": msg}), file=sys.stderr)
            return 1
        if isinstance(exc, BackupError):
            msg = redact_secrets(str(exc), extra_secrets=redaction_secrets)
            print(json.dumps({"status": "error", "category": "backup_execution", "error": msg}), file=sys.stderr)
            return 1
        raise


if __name__ == "__main__":
    raise SystemExit(main())
