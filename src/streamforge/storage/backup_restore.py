"""PostgreSQL 16 restore target safety, preflight, compatibility, and taxonomy (Day 16 M6.4.1).

Implements the fail-closed safety and preflight boundary prior to any backup
decryption or database restoration (M6.4.2+):
- ``RestoreTargetConfig`` and ``RestorePreflightReport`` structured models.
- PostgreSQL 16 client executable inspection for both ``pg_restore`` and ``psql``.
- Source-manifest vs. client-tool vs. target-server PostgreSQL version checks.
- Host, port, container-mount, and filesystem isolation enforcement preventing any
  access to ``streamforge_postgres_data``, ``PGDATA``, the Git repository, or
  the backup artifact root.
- Read-only destination database inspection refusing non-empty targets and
  reserved cluster databases (``postgres``, ``template0``, ``template1``).
- Structured restore failure taxonomy mapping safety, compatibility, tool,
  artifact, execution, timeout, and validation errors to deterministic exit codes.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import ctypes
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import errno
import hashlib
import hmac
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from types import MappingProxyType
from typing import Any, Iterator, Mapping, Optional, Sequence

if os.name == "nt":
    from ctypes import wintypes
    import msvcrt
else:
    wintypes = None  # type: ignore[assignment]
    msvcrt = None  # type: ignore[assignment]

import psycopg
from psycopg import sql as pg_sql

from streamforge.config.settings import _read_env_or_file
from streamforge.storage.backup_crypto import (
    BackupCryptoError,
    BackupError,
    BackupKeyError,
    BackupKeyring,
    BackupManifestError,
    BackupSafetyError,
    _best_effort_chmod,
    _fsync_file_fd,
    _is_within,
    _resolve_canonical_path,
    compute_file_sha256,
    decrypt_file,
    fsync_dir,
    load_backup_keyring,
    parse_sha256_sidecar,
    verify_manifest_dict,
)
from streamforge.storage.backup_retention import (
    LOCK_FILENAME,
    QUARANTINE_DIRNAME,
    STAGING_DIRNAME,
    BackupLockError,
    BackupRetentionError,
    _contains_symlink_descendant,
    shared_backup_lock,
)
from streamforge.storage.backup_verify import (
    BackupVerificationError,
    StreamingGlobalsStructuralValidator,
    validate_requested_backup_id,
)
from streamforge.storage.backups import (
    DEFAULT_MAINTENANCE_DB,
    DEFAULT_PG_MAJOR,
    BackupToolError,
    _resolve_executable,
    format_pgpass_field,
    parse_pg_tool_version,
    redact_secrets,
    validate_backup_destination,
)

DEFAULT_RESTORE_ADMIN_USER = "postgres"
DEFAULT_RESTORE_DATABASE = "streamforge_restore_test"
DEFAULT_MAX_DB_PLAINTEXT_BYTES = 10 * 1024 * 1024 * 1024
DEFAULT_MAX_GLOBALS_PLAINTEXT_BYTES = 64 * 1024 * 1024
DEFAULT_MAX_TOTAL_PLAINTEXT_BYTES = DEFAULT_MAX_DB_PLAINTEXT_BYTES + DEFAULT_MAX_GLOBALS_PLAINTEXT_BYTES
RESERVED_SYSTEM_DATABASES = frozenset({"postgres", "template0", "template1"})
DEFAULT_PROTECTED_HOST_NAMES = ("streamforge-postgres", "postgres")
DISPOSABLE_CLUSTER_PREFIX = "sf_disposable_"
STREAMFORGE_PRODUCTION_ROLES = frozenset(
    {
        "streamforge_writer",
        "streamforge_reader",
        "streamforge_backup",
        "streamforge_backup_reader",
    }
)
EMPTY_TARGET_DATABASE_POLICY = (
    "Acceptable empty target DB: only standard system schemas (pg_catalog, information_schema, "
    "public, pg_toast*, pg_temp*) with baseline PG16 public schema owner/ACL and baseline DB owner/NULL datacl; "
    "zero user relations/indexes/composite types across all non-system schemas; zero non-extension routines "
    "(functions/procedures/aggregates/window); zero custom types/domains; zero non-default extensions (only "
    "pg_catalog.plpgsql permitted); zero custom opclasses/opfamilies/casts/transforms/access-methods/languages; "
    "and zero subscriptions, replication origins, replication slots, prepared transactions, custom tablespaces, "
    "per-DB/role settings, parameter ACLs, security labels, non-baseline shared comments, large objects, "
    "event triggers, publications, foreign servers/FDWs/user mappings, user collations/TS objects/operators/"
    "conversions/extended stats, or default ACLs."
)
DATABASE_EMPTINESS_POLICY_DECISIONS: Mapping[str, Mapping[str, str]] = MappingProxyType(
    {
        "custom_schemas": {
            "decision": "rejected",
            "reason": "Any user schema beyond public (even empty) can conflict with schema creation or ACL assumptions.",
        },
        "relations_and_indexes": {
            "decision": "rejected",
            "reason": "Tables, partitioned tables, views, matviews, sequences, foreign tables, indexes, and standalone composites in any non-system schema directly collide with restore.",
        },
        "routines": {
            "decision": "rejected",
            "reason": "Non-extension functions, procedures, aggregates, and window functions across any non-system schema can alter restore behavior or conflict.",
        },
        "types_and_domains": {
            "decision": "rejected",
            "reason": "Base, composite, domain, enum, range, and multirange types outside extensions conflict with DDL replay.",
        },
        "non_default_extensions": {
            "decision": "rejected",
            "reason": "Only baseline pg_catalog.plpgsql is permitted; any other extension or relocated plpgsql introduces non-empty schema state.",
        },
        "pg_opclass_and_pg_opfamily": {
            "decision": "rejected",
            "reason": "Custom non-system, non-extension operator classes and families can affect index DDL or collide during restore.",
        },
        "pg_cast": {
            "decision": "rejected",
            "reason": (
                "Rejects all non-extension casts with oid >= FirstNormalObjectId (16384) PLUS any non-extension cast "
                "at any OID whose source type, target type, or cast function resides outside pg_catalog. "
                "Built-in/initdb casts in OID 1..16383 (genbki 1..9999 and initdb post-bootstrap 12000..16383) whose "
                "types and functions are solely in pg_catalog are allowed baseline under the standard postgres:16-alpine "
                "(PostgreSQL 16) initdb assumption."
            ),
        },
        "pg_transform": {
            "decision": "rejected",
            "reason": "Custom SQL/PL transforms outside extensions do not exist in fresh PG16 databases and are rejected.",
        },
        "pg_am": {
            "decision": "rejected",
            "reason": "Built-in heap/btree/hash/gist/gin/spgist/brin access methods are allowed baseline; any custom access method is rejected.",
        },
        "pg_language": {
            "decision": "rejected",
            "reason": "Built-in internal/c/sql/plpgsql languages are allowed baseline; any custom procedural language is rejected.",
        },
        "pg_subscription": {
            "decision": "rejected",
            "reason": "Logical replication subscriptions referencing target DB (or any subscription on a disposable cluster) represent active replication state and are rejected.",
        },
        "pg_replication_origin": {
            "decision": "rejected",
            "reason": "Cluster-wide replication origins on a disposable target indicate non-fresh replication state and are rejected.",
        },
        "pg_replication_slots": {
            "decision": "rejected",
            "reason": "Physical and logical replication slots retain WAL / indicate active replication state on a target cluster and are rejected during disposable cluster verification.",
        },
        "pg_prepared_xacts": {
            "decision": "rejected",
            "reason": "Prepared two-phase commit transactions in pg_prepared_xacts indicate dirty transactional cluster state and are rejected.",
        },
        "pg_tablespace": {
            "decision": "rejected",
            "reason": "Custom tablespaces beyond pg_default/pg_global (or target database dattablespace <> 'pg_default') place storage outside disposable volume assumptions and are rejected.",
        },
        "pg_db_role_setting": {
            "decision": "rejected",
            "reason": "ALTER DATABASE / ALTER ROLE SET GUC overrides in pg_db_role_setting mutate session behavior beyond fresh PG16 defaults and are rejected.",
        },
        "pg_parameter_acl": {
            "decision": "rejected",
            "reason": "Custom GUC parameter ACL grants in pg_parameter_acl indicate non-fresh cluster/database configuration and are rejected.",
        },
        "pg_seclabel": {
            "decision": "rejected",
            "reason": "Per-database SECURITY LABEL entries in pg_seclabel indicate non-empty security labeling state and are rejected.",
        },
        "pg_shseclabel": {
            "decision": "rejected",
            "reason": "Cluster-wide shared SECURITY LABEL entries in pg_shseclabel indicate non-fresh cluster state and are rejected.",
        },
        "pg_shdescription": {
            "decision": "rejected_when_non_baseline",
            "reason": (
                "Evaluates classoid, objoid (<16384), object identity, and exact description text. Only the three "
                "standard PostgreSQL 16 (postgres:16-alpine) initdb comments in pg_database are allowed baseline: "
                "postgres='default administrative connection database', template0='unmodifiable empty database', and "
                "template1='default template for new databases' (or an empty pg_shdescription table). Any custom "
                "comment on postgres/template0/template1, custom databases, roles (pg_authid), tablespaces "
                "(pg_tablespace), or any other shared catalog is rejected."
            ),
        },
        "database_owner_and_acl": {
            "decision": "rejected_when_non_baseline",
            "reason": "Allows postgres/current_user owner and NULL datacl baseline only; custom DB owners or explicit datacl grants/revokes are rejected.",
        },
        "public_schema_owner_and_acl": {
            "decision": "rejected_when_non_baseline",
            "reason": "Allows PG16 baseline owner (pg_database_owner/postgres/current_user) and USAGE-only PUBLIC ACL; PUBLIC CREATE, extra role grants, or custom owners are rejected.",
        },
        "database_globals_and_extras": {
            "decision": "rejected",
            "reason": "Event triggers, publications, foreign servers, FDWs, user mappings, large objects, non-system collations/TS configs/dicts/parsers/templates/operators/conversions/extended stats, and pg_default_acl are rejected.",
        },
        "system_catalogs_and_extension_members": {
            "decision": "excluded_with_reason",
            "reason": "pg_catalog, information_schema, pg_toast*, pg_temp* are PostgreSQL internals; pg_depend deptype='e' avoids duplicate reporting of extension members while pg_extension rejects all non-default extensions; auto table rowtypes/array types are covered by their parent pg_class/pg_type checks.",
        },
    }
)
PERMITTED_DISPOSABLE_STORAGE_MODES: tuple[str, ...] = (
    "tmpfs",
    "container_writable_layer",
)
DOCKER_ENGINE_ANONYMOUS_VOLUME_POLICY: Mapping[str, str] = MappingProxyType(
    {
        "preferred_mode": "tmpfs",
        "secondary_mode": "container_writable_layer (only with explicit PGDATA override outside all image/container VOLUME paths and zero Mounts/Binds)",
        "anonymous_label_and_rm_semantics": (
            "Docker `--rm` (AutoRemove=True) removes container-created anonymous volumes only and NEVER removes named "
            "volumes (`docker volume create`). Meanwhile `docker volume create --label com.docker.volume.anonymous=''` "
            "can forge anonymous labels on named persistent volumes, and Docker Engine 27.2 `--mount type=volume` "
            "omitted `com.docker.volume.anonymous` (fixed in Moby 28.0.0)."
        ),
        "supported_engine_policy": (
            "Requires Engine >= 24.x for tmpfs/image/container inspect. Because caller-supplied volume names, labels, "
            "64-hex names, and timestamps cannot establish creation provenance and M6.4.1 includes no in-process "
            "volume provisioner, `allow_disposable_volume_storage` remains False and ALL Docker volume-backed targets "
            "are rejected until a future live operation provisions and mints an unforgeable in-process receipt."
        ),
    }
)
_VALID_SSLMODES = frozenset({"disable", "allow", "prefer", "require", "verify-ca", "verify-full"})
_PROTECTED_VOLUME_NAMES = frozenset({"streamforge_postgres_data", "postgres_data"})
_PROTECTED_CONTAINER_NAMES = frozenset({"streamforge-postgres", "streamforge_postgres"})
_PROTECTED_NETWORK_NAMES = frozenset(
    {"streamforge_internal", "streamforge_default", "streamforge_edge", "bridge", "host", "none", "default"}
)
_PROTECTED_PEER_CONTAINER_PREFIXES = ("streamforge-",)
_HEX_64_LOWER_RE = re.compile(r"^[0-9a-f]{64}$")
_DISPOSABLE_CLUSTER_NAME_RE = re.compile(r"^sf_disposable_[A-Za-z0-9._-]{3,48}$")
_CONTAINER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_DB_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$-]{0,62}$")
_PG_VERSION_NUM_RE = re.compile(r"(?:PostgreSQL\s+)?(\d+)(?:\.(\d+))?", re.IGNORECASE)
_RESTORE_PW_KV_RE = re.compile(
    r"(STREAMFORGE_RESTORE_DB_PASSWORD\s*=\s*)(\S+)",
    re.IGNORECASE,
)


class RestoreError(BackupError):
    """Base exception for StreamForge PostgreSQL restoration failures."""

    def __init__(self, message: str, *, category: str = "unexpected_error") -> None:
        super().__init__(message)
        self.category = category


class RestoreConfigError(RestoreError):
    """Raised when restore target configuration or CLI arguments are invalid."""

    def __init__(self, message: str, *, category: str = "configuration_error") -> None:
        super().__init__(message, category=category)


class RestoreSafetyError(BackupSafetyError):
    """Raised when restore isolation, protected paths/volumes, or target emptiness fail."""

    def __init__(self, message: str, *, category: str = "protected_target_violation") -> None:
        super().__init__(message)
        self.category = category


class RestoreToolError(BackupToolError):
    """Raised when required PostgreSQL restore tools (pg_restore / psql) are unavailable."""

    def __init__(self, message: str, *, category: str = "tool_unavailable") -> None:
        super().__init__(message)
        self.category = category


class RestoreCompatibilityError(RestoreError):
    """Raised when PostgreSQL versions or required target privileges are incompatible."""

    def __init__(self, message: str, *, category: str = "version_incompatible") -> None:
        super().__init__(message, category=category)


class RestoreArtifactError(RestoreError):
    """Raised when backup generation artifacts, manifests, or keys fail restore checks."""

    def __init__(self, message: str, *, category: str = "corrupted_artifact") -> None:
        super().__init__(message, category=category)


class RestoreDiskSpaceError(RestoreError):
    """Raised when temporary restore workspace or destination lacks required free bytes."""

    def __init__(self, message: str) -> None:
        super().__init__(message, category="insufficient_disk_space")


class RestoreTimeoutError(RestoreError):
    """Raised when a bounded restore phase exceeds configured execution timeout."""

    def __init__(self, message: str) -> None:
        super().__init__(message, category="execution_timeout")


class RestoreExecutionError(RestoreError):
    """Raised on target DB connectivity/auth failure or pg_restore / psql execution failure."""

    def __init__(self, message: str, *, category: str = "pg_restore_failed") -> None:
        super().__init__(message, category=category)


class RestoreValidationError(RestoreError):
    """Raised when source-vs-restored semantic or structural validation detects mismatch."""

    def __init__(self, message: str) -> None:
        super().__init__(message, category="validation_mismatch")


@dataclass(frozen=True)
class RestoreFailureTaxonomyEntry:
    """Metadata describing one canonical failure category in the M6.4 restore taxonomy."""

    category: str
    exit_code: int
    execution_status: str
    description: str


RESTORE_FAILURE_TAXONOMY: Mapping[str, RestoreFailureTaxonomyEntry] = MappingProxyType(
    {
        "configuration_error": RestoreFailureTaxonomyEntry(
            category="configuration_error",
            exit_code=2,
            execution_status="failed",
            description="Invalid restore target configuration, database identifier, or CLI options.",
        ),
        "protected_target_violation": RestoreFailureTaxonomyEntry(
            category="protected_target_violation",
            exit_code=2,
            execution_status="failed",
            description="Target host, Docker mount, or filesystem path resolves to a protected volume, PGDATA, repo, or backup root.",
        ),
        "destination_not_empty": RestoreFailureTaxonomyEntry(
            category="destination_not_empty",
            exit_code=2,
            execution_status="failed",
            description="Target database already contains tables/objects and overwrite is refused.",
        ),
        "lock_contention": RestoreFailureTaxonomyEntry(
            category="lock_contention",
            exit_code=2,
            execution_status="lock_contention",
            description="Cannot acquire shared backup lock while an exclusive backup or prune operation holds .lock.",
        ),
        "version_incompatible": RestoreFailureTaxonomyEntry(
            category="version_incompatible",
            exit_code=2,
            execution_status="failed",
            description="PostgreSQL client or target server version is incompatible with backup manifest.",
        ),
        "insufficient_privileges": RestoreFailureTaxonomyEntry(
            category="insufficient_privileges",
            exit_code=2,
            execution_status="failed",
            description="Target PostgreSQL role lacks required privileges to create DB, restore ownership/ACLs, or replay globals.",
        ),
        "tool_unavailable": RestoreFailureTaxonomyEntry(
            category="tool_unavailable",
            exit_code=1,
            execution_status="failed",
            description="Required PostgreSQL client utility (pg_restore or psql) is missing or failed --version.",
        ),
        "missing_or_invalid_key": RestoreFailureTaxonomyEntry(
            category="missing_or_invalid_key",
            exit_code=1,
            execution_status="failed",
            description="Keyring file is missing, insecurely permissioned, or lacks the backup key_id.",
        ),
        "manifest_error": RestoreFailureTaxonomyEntry(
            category="manifest_error",
            exit_code=1,
            execution_status="failed",
            description="Backup manifest.json is missing, malformed, or failed HMAC-SHA256 verification.",
        ),
        "missing_artifact": RestoreFailureTaxonomyEntry(
            category="missing_artifact",
            exit_code=1,
            execution_status="failed",
            description="Required encrypted dump, globals, or checksum sidecar artifact is missing.",
        ),
        "corrupted_artifact": RestoreFailureTaxonomyEntry(
            category="corrupted_artifact",
            exit_code=1,
            execution_status="failed",
            description="Ciphertext checksum, AEAD tag, chunk ordering, or plaintext hash verification failed.",
        ),
        "plaintext_limit_exceeded": RestoreFailureTaxonomyEntry(
            category="plaintext_limit_exceeded",
            exit_code=2,
            execution_status="failed",
            description="Manifest-declared or runtime-streamed plaintext dump size exceeded configured M6.4.2 maximum limit.",
        ),
        "verification_failed": RestoreFailureTaxonomyEntry(
            category="verification_failed",
            exit_code=1,
            execution_status="failed",
            description="Pre-restore archive TOC or globals structural validation failed.",
        ),
        "insufficient_disk_space": RestoreFailureTaxonomyEntry(
            category="insufficient_disk_space",
            exit_code=1,
            execution_status="failed",
            description="Temporary decryption workspace or destination lacks required free disk space.",
        ),
        "database_unavailable": RestoreFailureTaxonomyEntry(
            category="database_unavailable",
            exit_code=1,
            execution_status="failed",
            description="Target PostgreSQL server is unreachable or connection timed out.",
        ),
        "authentication_failed": RestoreFailureTaxonomyEntry(
            category="authentication_failed",
            exit_code=1,
            execution_status="failed",
            description="Authentication to target PostgreSQL server failed.",
        ),
        "globals_restore_failed": RestoreFailureTaxonomyEntry(
            category="globals_restore_failed",
            exit_code=1,
            execution_status="failed",
            description="Cluster global roles, memberships, or tablespace restoration failed.",
        ),
        "pg_restore_failed": RestoreFailureTaxonomyEntry(
            category="pg_restore_failed",
            exit_code=1,
            execution_status="failed",
            description="pg_restore exited non-zero or emitted PostgreSQL errors/warnings.",
        ),
        "partial_restore_aborted": RestoreFailureTaxonomyEntry(
            category="partial_restore_aborted",
            exit_code=1,
            execution_status="failed",
            description="Restoration aborted mid-execution leaving target database incomplete.",
        ),
        "validation_mismatch": RestoreFailureTaxonomyEntry(
            category="validation_mismatch",
            exit_code=1,
            execution_status="failed",
            description="Source-versus-restored schema, sequence, permission, or record comparison failed.",
        ),
        "execution_timeout": RestoreFailureTaxonomyEntry(
            category="execution_timeout",
            exit_code=124,
            execution_status="timed_out",
            description="Restore workflow exceeded configured execution timeout.",
        ),
        "process_interrupted": RestoreFailureTaxonomyEntry(
            category="process_interrupted",
            exit_code=130,
            execution_status="interrupted",
            description="Restore workflow was interrupted by SIGINT or SIGTERM.",
        ),
        "unexpected_error": RestoreFailureTaxonomyEntry(
            category="unexpected_error",
            exit_code=1,
            execution_status="failed",
            description="Unhandled unexpected error during restore workflow.",
        ),
    }
)


@dataclass(frozen=True)
class RestoreFailureClassification:
    """Normalized classification result for a restore exception."""

    exit_code: int
    execution_status: str
    failure_category: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def classify_restore_failure(exc: BaseException) -> RestoreFailureClassification:
    """Map an exception deterministically into the canonical M6.4 restore taxonomy."""
    if isinstance(exc, BackupLockError):
        entry = RESTORE_FAILURE_TAXONOMY["lock_contention"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, RestoreTimeoutError):
        entry = RESTORE_FAILURE_TAXONOMY["execution_timeout"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, KeyboardInterrupt):
        entry = RESTORE_FAILURE_TAXONOMY["process_interrupted"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, RestoreDiskSpaceError):
        entry = RESTORE_FAILURE_TAXONOMY["insufficient_disk_space"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, OSError):
        if exc.errno == errno.ENOSPC or "no space left on device" in str(exc).lower():
            entry = RESTORE_FAILURE_TAXONOMY["insufficient_disk_space"]
            return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
        entry = RESTORE_FAILURE_TAXONOMY["unexpected_error"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)

    msg_lower = str(exc).lower()
    if "interrupted by signal" in msg_lower:
        entry = RESTORE_FAILURE_TAXONOMY["process_interrupted"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if "no space left on device" in msg_lower or "insufficient free disk space" in msg_lower:
        entry = RESTORE_FAILURE_TAXONOMY["insufficient_disk_space"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)

    if isinstance(exc, RestoreError):
        entry = RESTORE_FAILURE_TAXONOMY.get(exc.category, RESTORE_FAILURE_TAXONOMY["unexpected_error"])
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, RestoreSafetyError):
        entry = RESTORE_FAILURE_TAXONOMY.get(exc.category, RESTORE_FAILURE_TAXONOMY["protected_target_violation"])
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, RestoreToolError):
        entry = RESTORE_FAILURE_TAXONOMY.get(exc.category, RESTORE_FAILURE_TAXONOMY["tool_unavailable"])
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)

    if isinstance(exc, BackupKeyError):
        entry = RESTORE_FAILURE_TAXONOMY["missing_or_invalid_key"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, BackupManifestError):
        entry = RESTORE_FAILURE_TAXONOMY["manifest_error"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, BackupSafetyError):
        if "keyring" in msg_lower:
            return RestoreFailureClassification(2, "failed", "missing_or_invalid_key")
        entry = RESTORE_FAILURE_TAXONOMY["protected_target_violation"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, BackupCryptoError):
        entry = RESTORE_FAILURE_TAXONOMY["corrupted_artifact"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, BackupVerificationError):
        entry = RESTORE_FAILURE_TAXONOMY["verification_failed"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)
    if isinstance(exc, BackupRetentionError):
        return RestoreFailureClassification(1, "failed", "configuration_error")
    if isinstance(exc, BackupToolError):
        entry = RESTORE_FAILURE_TAXONOMY["tool_unavailable"]
        return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)

    entry = RESTORE_FAILURE_TAXONOMY["unexpected_error"]
    return RestoreFailureClassification(entry.exit_code, entry.execution_status, entry.category)


def redact_restore_secrets(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """Scrub DB URLs, PGPASSWORD, STREAMFORGE_RESTORE_DB_PASSWORD, and explicit secrets."""
    redacted = redact_secrets(text, extra_secrets=extra_secrets)
    return _RESTORE_PW_KV_RE.sub(r"\1***", redacted)


def _validate_pg_identifier(value: str, *, field_name: str) -> str:
    clean = value.strip() if isinstance(value, str) else ""
    if not clean or "\x00" in clean or "\n" in clean or "\r" in clean:
        raise RestoreConfigError(f"Restore {field_name} must be a non-empty single-line identifier.")
    if not _DB_NAME_RE.match(clean):
        raise RestoreConfigError(
            f"Restore {field_name} {clean!r} contains unsupported characters; "
            "expected [A-Za-z_][A-Za-z0-9_$-]{0,62}."
        )
    return clean


def _is_loopback_host(host: str) -> bool:
    """Return True strictly for literal IPv4 127.0.0.1 or IPv6 ::1 (never hostname/DNS aliases)."""
    cleaned = host.strip()
    try:
        ip_obj = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    return ip_obj in (ipaddress.IPv4Address("127.0.0.1"), ipaddress.IPv6Address("::1"))


def _is_protected_hostname(host: str, protected_hosts: Sequence[str]) -> bool:
    cleaned = host.strip().lower()
    for protected in protected_hosts:
        p_low = protected.strip().lower()
        if not p_low:
            continue
        if cleaned == p_low or cleaned.startswith(f"{p_low}."):
            return True
    return False


@dataclass(frozen=True)
class RestoreTargetConfig:
    """Validated destination PostgreSQL 16 configuration with fail-closed disposable isolation."""

    host: str = "127.0.0.1"
    port: int = 5432
    target_database: str = DEFAULT_RESTORE_DATABASE
    maintenance_db: str = DEFAULT_MAINTENANCE_DB
    admin_user: str = DEFAULT_RESTORE_ADMIN_USER
    password: str = ""
    sslmode: str = "prefer"
    connect_timeout_seconds: int = 10
    pg_restore_bin: str = "pg_restore"
    psql_bin: str = "psql"
    temp_root: Optional[Path] = None
    expected_pg_major: int = DEFAULT_PG_MAJOR
    create_target_db: bool = True
    allow_existing_empty_db: bool = True
    apply_globals: bool = False
    disposable_isolation_required: bool = True
    disposable_container_name: Optional[str] = None
    approved_disposable_cluster_name: Optional[str] = None
    allow_disposable_volume_storage: bool = False
    docker_bin: str = "docker"
    forbid_loopback_default_port: bool = True
    protected_host_names: tuple[str, ...] = DEFAULT_PROTECTED_HOST_NAMES
    min_free_bytes: int = 0
    max_database_plaintext_bytes: int = DEFAULT_MAX_DB_PLAINTEXT_BYTES
    max_globals_plaintext_bytes: int = DEFAULT_MAX_GLOBALS_PLAINTEXT_BYTES
    max_total_plaintext_bytes: int = DEFAULT_MAX_TOTAL_PLAINTEXT_BYTES

    def __repr__(self) -> str:
        return (
            f"RestoreTargetConfig(host={self.host!r}, port={self.port!r}, "
            f"target_database={self.target_database!r}, maintenance_db={self.maintenance_db!r}, "
            f"admin_user={self.admin_user!r}, password='***REDACTED***', "
            f"sslmode={self.sslmode!r}, expected_pg_major={self.expected_pg_major!r}, "
            f"apply_globals={self.apply_globals!r}, "
            f"disposable_isolation_required={self.disposable_isolation_required!r}, "
            f"disposable_container_name={self.disposable_container_name!r}, "
            f"approved_disposable_cluster_name={self.approved_disposable_cluster_name!r})"
        )

    __str__ = __repr__

    def validate(self) -> None:
        """Validate target parameters, host locality, and fail-closed disposable provenance."""
        host_clean = self.host.strip() if isinstance(self.host, str) else ""
        if not host_clean or any(ch.isspace() for ch in host_clean) or "\x00" in host_clean:
            raise RestoreConfigError("Restore target host must be a valid non-empty hostname or IP.")

        if isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535:
            raise RestoreConfigError(f"Restore target port must be 1..65535, got {self.port!r}.")

        target_db = _validate_pg_identifier(self.target_database, field_name="target_database")
        if target_db.lower() in RESERVED_SYSTEM_DATABASES:
            raise RestoreSafetyError(
                f"Refusing reserved PostgreSQL system database '{target_db}' as restore target_database.",
                category="protected_target_violation",
            )
        _validate_pg_identifier(self.maintenance_db, field_name="maintenance_db")

        user_clean = self.admin_user.strip() if isinstance(self.admin_user, str) else ""
        if not user_clean or "\n" in user_clean or "\r" in user_clean or "\x00" in user_clean:
            raise RestoreConfigError("Restore admin_user must be non-empty without control characters.")

        if "\n" in self.password or "\r" in self.password or "\x00" in self.password:
            raise RestoreConfigError("Restore password must not contain newline or NUL characters.")

        if self.sslmode not in _VALID_SSLMODES:
            raise RestoreConfigError(
                f"Unsupported sslmode {self.sslmode!r}; expected one of {sorted(_VALID_SSLMODES)}."
            )

        if (
            isinstance(self.connect_timeout_seconds, bool)
            or not isinstance(self.connect_timeout_seconds, int)
            or self.connect_timeout_seconds < 1
        ):
            raise RestoreConfigError(
                f"connect_timeout_seconds must be >= 1, got {self.connect_timeout_seconds!r}."
            )

        if (
            isinstance(self.expected_pg_major, bool)
            or not isinstance(self.expected_pg_major, int)
            or self.expected_pg_major < DEFAULT_PG_MAJOR
        ):
            raise RestoreCompatibilityError(
                f"expected_pg_major must be >= {DEFAULT_PG_MAJOR}, got {self.expected_pg_major!r}.",
                category="version_incompatible",
            )

        if isinstance(self.min_free_bytes, bool) or not isinstance(self.min_free_bytes, int) or self.min_free_bytes < 0:
            raise RestoreConfigError(
                f"min_free_bytes must be >= 0, got {self.min_free_bytes!r}."
            )
        for limit_name, limit_val in (
            ("max_database_plaintext_bytes", self.max_database_plaintext_bytes),
            ("max_globals_plaintext_bytes", self.max_globals_plaintext_bytes),
            ("max_total_plaintext_bytes", self.max_total_plaintext_bytes),
        ):
            if isinstance(limit_val, bool) or not isinstance(limit_val, int) or limit_val <= 0:
                raise RestoreConfigError(f"{limit_name} must be a positive integer (> 0), got {limit_val!r}.")

        if not self.create_target_db and not self.allow_existing_empty_db:
            raise RestoreConfigError(
                "Invalid configuration: create_target_db=False and allow_existing_empty_db=False leave no valid target state."
            )

        container_clean: Optional[str] = None
        if self.disposable_container_name is not None:
            container_clean = self.disposable_container_name.strip()
            if not container_clean or not _CONTAINER_NAME_RE.match(container_clean):
                raise RestoreConfigError(
                    f"Invalid disposable_container_name {self.disposable_container_name!r}."
                )
            if container_clean.lower() in _PROTECTED_CONTAINER_NAMES or container_clean.lower().startswith(
                "streamforge-postgres"
            ):
                raise RestoreSafetyError(
                    f"Refusing protected persistent container name '{container_clean}' as disposable restore target.",
                    category="protected_target_violation",
                )

        cluster_clean: Optional[str] = None
        if self.approved_disposable_cluster_name is not None:
            cluster_clean = self.approved_disposable_cluster_name.strip()
            if not _DISPOSABLE_CLUSTER_NAME_RE.match(cluster_clean):
                raise RestoreSafetyError(
                    f"approved_disposable_cluster_name must match '{DISPOSABLE_CLUSTER_PREFIX}<suffix>' "
                    f"(16-64 chars), got {self.approved_disposable_cluster_name!r}.",
                    category="protected_target_violation",
                )

        if not isinstance(self.allow_disposable_volume_storage, bool):
            raise RestoreConfigError("allow_disposable_volume_storage must be a boolean.")
        if self.allow_disposable_volume_storage:
            raise RestoreSafetyError(
                "allow_disposable_volume_storage=True is disabled in M6.4.1: no in-process current-operation "
                "volume provisioning receipt exists, caller-supplied volume names cannot establish ownership, and "
                "Docker --rm does not remove named volumes. Use tmpfs (preferred) or verified container writable layer.",
                category="protected_target_violation",
            )

        if self.disposable_isolation_required:
            if _is_protected_hostname(host_clean, self.protected_host_names):
                raise RestoreSafetyError(
                    f"Refusing protected persistent PostgreSQL service host '{host_clean}' as restore target. "
                    "Use an isolated disposable PostgreSQL 16 host/container.",
                    category="protected_target_violation",
                )
            if self.forbid_loopback_default_port and _is_loopback_host(host_clean) and self.port == 5432:
                raise RestoreSafetyError(
                    f"Refusing loopback default PostgreSQL port '{host_clean}:5432' under disposable isolation mode "
                    "to prevent accidental connection to the persistent compose postgres service.",
                    category="protected_target_violation",
                )
            if container_clean is None:
                raise RestoreSafetyError(
                    "Fail-closed disposable isolation requires mandatory Docker-verified disposable_container_name "
                    "for every target (including loopback and non-default ports); "
                    "approved_disposable_cluster_name is an additional consistency check only and cannot substitute "
                    "for Docker container and network verification.",
                    category="protected_target_violation",
                )
            if not _is_loopback_host(host_clean) and host_clean.lower() != container_clean.lower():
                raise RestoreSafetyError(
                    f"Target host '{host_clean}' does not match declared disposable_container_name "
                    f"'{container_clean}' or loopback; refusing arbitrary IP, remote host, or alias bypass.",
                    category="protected_target_violation",
                )

    @classmethod
    def from_env(cls) -> "RestoreTargetConfig":
        """Build restore target config strictly from STREAMFORGE_RESTORE_* environment variables."""
        host = os.getenv("STREAMFORGE_RESTORE_DB_HOST", "127.0.0.1").strip() or "127.0.0.1"
        port_raw = os.getenv("STREAMFORGE_RESTORE_DB_PORT", "5432").strip() or "5432"
        target_db = os.getenv("STREAMFORGE_RESTORE_DB_NAME", DEFAULT_RESTORE_DATABASE).strip() or DEFAULT_RESTORE_DATABASE
        maint_db = os.getenv("STREAMFORGE_RESTORE_MAINTENANCE_DB", DEFAULT_MAINTENANCE_DB).strip() or DEFAULT_MAINTENANCE_DB
        user = os.getenv("STREAMFORGE_RESTORE_DB_USER", DEFAULT_RESTORE_ADMIN_USER).strip() or DEFAULT_RESTORE_ADMIN_USER
        try:
            password = _read_env_or_file("STREAMFORGE_RESTORE_DB_PASSWORD", "") or ""
        except ValueError as exc:
            raise RestoreSafetyError(str(exc), category="configuration_error") from exc
        sslmode = os.getenv("STREAMFORGE_RESTORE_DB_SSLMODE", "prefer").strip() or "prefer"
        timeout_raw = os.getenv("STREAMFORGE_RESTORE_CONNECT_TIMEOUT", "10").strip() or "10"
        pg_restore_bin = os.getenv("PG_RESTORE_BIN", "pg_restore").strip() or "pg_restore"
        psql_bin = os.getenv("PSQL_BIN", "psql").strip() or "psql"
        temp_raw = os.getenv("STREAMFORGE_RESTORE_TEMP_DIR", "").strip()
        container_raw = os.getenv("STREAMFORGE_RESTORE_DISPOSABLE_CONTAINER", "").strip() or None
        cluster_raw = os.getenv("STREAMFORGE_RESTORE_CLUSTER_NAME", "").strip() or None
        try:
            port_val = int(port_raw)
            timeout_val = int(timeout_raw)
        except ValueError as exc:
            raise RestoreConfigError(f"Invalid numeric restore target setting: {exc}") from exc
        return cls(
            host=host,
            port=port_val,
            target_database=target_db,
            maintenance_db=maint_db,
            admin_user=user,
            password=password,
            sslmode=sslmode,
            connect_timeout_seconds=timeout_val,
            pg_restore_bin=pg_restore_bin,
            psql_bin=psql_bin,
            temp_root=Path(temp_raw) if temp_raw else None,
            disposable_container_name=container_raw,
            approved_disposable_cluster_name=cluster_raw,
        )

    def connect_kwargs(self, *, dbname: Optional[str] = None) -> dict[str, Any]:
        """Build keyword arguments for psycopg.connect() without exposing DSN password strings."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": dbname or self.target_database,
            "user": self.admin_user,
            "password": self.password,
            "sslmode": self.sslmode,
            "connect_timeout": self.connect_timeout_seconds,
        }

    def secrets_for_redaction(self) -> tuple[str, ...]:
        return (self.password,) if self.password else ()


@dataclass(frozen=True)
class RestoreToolVersions:
    """Resolved PostgreSQL restore client binary paths and parsed versions."""

    pg_restore_path: str
    pg_restore_version: str
    pg_restore_major: int
    pg_restore_minor: int
    psql_path: str
    psql_version: str
    psql_major: int
    psql_minor: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _inspect_single_pg_tool(
    bin_spec: str,
    *,
    tool_label: str,
    required_major: int,
) -> tuple[str, str, int, int]:
    try:
        exe_path = _resolve_executable(bin_spec)
    except BackupToolError as exc:
        raise RestoreToolError(str(exc), category="tool_unavailable") from exc

    proc = subprocess.run(
        [exe_path, "--version"],
        capture_output=True,
        text=True,
        check=False,
        shell=False,
    )
    if proc.returncode != 0:
        raise RestoreToolError(
            f"Failed to inspect '{tool_label}' ({exe_path}) --version "
            f"(exit={proc.returncode}): {proc.stderr.strip()}",
            category="tool_unavailable",
        )
    try:
        major, minor, clean = parse_pg_tool_version(proc.stdout)
    except BackupToolError as exc:
        raise RestoreToolError(str(exc), category="tool_unavailable") from exc

    if major < required_major:
        raise RestoreCompatibilityError(
            f"PostgreSQL client '{tool_label}' version '{clean}' (major={major}) is incompatible "
            f"with required major version {required_major}.",
            category="version_incompatible",
        )
    return exe_path, clean, major, minor


def inspect_restore_tools(
    pg_restore_bin: str = "pg_restore",
    psql_bin: str = "psql",
    *,
    required_major: int = DEFAULT_PG_MAJOR,
) -> RestoreToolVersions:
    """Verify pg_restore and psql executables exist and satisfy minimum PostgreSQL version."""
    restore_path, restore_ver, restore_maj, restore_min = _inspect_single_pg_tool(
        pg_restore_bin, tool_label="pg_restore", required_major=required_major
    )
    psql_path, psql_ver, psql_maj, psql_min = _inspect_single_pg_tool(
        psql_bin, tool_label="psql", required_major=required_major
    )
    return RestoreToolVersions(
        pg_restore_path=restore_path,
        pg_restore_version=restore_ver,
        pg_restore_major=restore_maj,
        pg_restore_minor=restore_min,
        psql_path=psql_path,
        psql_version=psql_ver,
        psql_major=psql_maj,
        psql_minor=psql_min,
    )


def parse_postgres_version_string(version_text: str) -> tuple[int, int]:
    """Parse (major, minor) from PostgreSQL server/manifest version strings."""
    clean = version_text.strip() if isinstance(version_text, str) else ""
    if not clean:
        raise RestoreCompatibilityError(
            "Empty PostgreSQL version string cannot be compatibility-checked.",
            category="version_incompatible",
        )
    match = _PG_VERSION_NUM_RE.search(clean)
    if not match:
        raise RestoreCompatibilityError(
            f"Unable to parse PostgreSQL major/minor version from {clean!r}.",
            category="version_incompatible",
        )
    return int(match.group(1)), int(match.group(2) or 0)


def validate_pg_version_compatibility(
    *,
    target_server_major: int,
    target_server_version: str,
    pg_restore_major: int,
    psql_major: int,
    expected_major: int = DEFAULT_PG_MAJOR,
    manifest_postgres_version: Optional[str] = None,
) -> list[str]:
    """Validate target server, pg_restore, psql, and backup manifest PG versions."""
    warnings: list[str] = []
    if target_server_major != expected_major:
        raise RestoreCompatibilityError(
            f"Incompatible target PostgreSQL server major version {target_server_major} "
            f"({target_server_version}); expected PostgreSQL {expected_major}.",
            category="version_incompatible",
        )
    if pg_restore_major < target_server_major:
        raise RestoreCompatibilityError(
            f"pg_restore major version {pg_restore_major} is older than target PostgreSQL server {target_server_major}.",
            category="version_incompatible",
        )
    if psql_major < target_server_major:
        raise RestoreCompatibilityError(
            f"psql major version {psql_major} is older than target PostgreSQL server {target_server_major}.",
            category="version_incompatible",
        )
    if pg_restore_major > target_server_major or psql_major > target_server_major:
        warnings.append(
            f"Client tools (pg_restore={pg_restore_major}, psql={psql_major}) are newer major versions "
            f"than target server ({target_server_major}); verify dump/SQL compatibility."
        )

    if manifest_postgres_version is not None:
        src_major, _src_minor = parse_postgres_version_string(manifest_postgres_version)
        if src_major != expected_major:
            raise RestoreCompatibilityError(
                f"Manifest backup source PostgreSQL major version {src_major} ({manifest_postgres_version}) "
                f"is incompatible with expected major version {expected_major}.",
                category="version_incompatible",
            )
        if target_server_major < src_major:
            raise RestoreCompatibilityError(
                f"Cannot restore PostgreSQL {src_major} backup onto older PostgreSQL {target_server_major} target.",
                category="version_incompatible",
            )

    return warnings


def _collect_repo_and_pgdata_prefixes() -> tuple[Path, list[str]]:
    repo_root = _resolve_canonical_path(Path(__file__).resolve().parents[3], label="repository root")
    prefixes = ["/var/lib/postgresql/data", "/var/lib/postgresql"]
    pgdata_env = os.getenv("PGDATA")
    if pgdata_env:
        pgdata_resolved = _resolve_canonical_path(Path(pgdata_env).expanduser(), label="PGDATA")
        prefixes.append(pgdata_resolved.as_posix().rstrip("/").lower())
    return repo_root, prefixes


def detect_protected_path_reason(
    path_input: str | Path,
    *,
    label: str = "restore path",
    backup_root: Optional[str | Path] = None,
) -> Optional[str]:
    """Return a non-empty violation reason if path_input intersects any protected volume/PGDATA/repo/backup dir."""
    raw = str(path_input).strip() if path_input is not None else ""
    if not raw:
        return f"{label} must not be empty."

    candidate = Path(raw).expanduser()
    try:
        is_sym = os.path.islink(candidate)
    except OSError as exc:
        return f"Unable to inspect {label} '{candidate}': {type(exc).__name__}"

    resolved = _resolve_canonical_path(candidate, label=label)
    if resolved == resolved.parent:
        return f"Refusing filesystem root as {label}: '{resolved}'."

    repo_root, pgdata_prefixes = _collect_repo_and_pgdata_prefixes()
    backup_root_resolved = (
        _resolve_canonical_path(Path(backup_root).expanduser(), label="backup root")
        if backup_root is not None
        else None
    )

    check_paths: list[Path] = [candidate, resolved]
    if is_sym:
        try:
            raw_target = Path(os.readlink(candidate))
            check_paths.append(raw_target)
            if not raw_target.is_absolute():
                check_paths.append(_resolve_canonical_path(candidate.parent / raw_target, label="symlink target"))
            else:
                check_paths.append(_resolve_canonical_path(raw_target, label="symlink target"))
        except OSError as exc:
            return f"Unable to inspect symlink target for {label} '{candidate}': {type(exc).__name__}"

    for chk in check_paths:
        norm_parts = {part.lower() for part in chk.parts}
        if any(vol in norm_parts for vol in _PROTECTED_VOLUME_NAMES):
            return f"Refusing protected PostgreSQL persistent volume path for {label}: '{resolved}'."

        chk_posix = chk.as_posix().rstrip("/").lower()
        for prefix in pgdata_prefixes:
            if chk_posix == prefix or chk_posix.startswith(f"{prefix}/"):
                return f"Refusing PostgreSQL data directory path for {label}: '{resolved}'."

        if chk == repo_root or _is_within(chk, repo_root):
            return f"Refusing Git repository worktree for {label}: '{resolved}'."

        if backup_root_resolved is not None and (
            chk == backup_root_resolved or _is_within(chk, backup_root_resolved)
        ):
            return f"Refusing backup storage root for {label}: '{resolved}'."

    if is_sym:
        return f"Refusing symlink path for {label}: '{candidate}'."

    return None


def validate_protected_path_isolated(
    path_input: str | Path,
    *,
    label: str = "restore path",
    backup_root: Optional[str | Path] = None,
) -> Path:
    """Validate path_input is not a symlink and lies strictly outside protected volumes, PGDATA, repo, and backup_root."""
    reason = detect_protected_path_reason(path_input, label=label, backup_root=backup_root)
    if reason is not None:
        raise RestoreSafetyError(reason, category="protected_target_violation")
    return _resolve_canonical_path(Path(str(path_input).strip()).expanduser(), label=label)


def validate_restore_temp_root(
    temp_root: Optional[str | Path] = None,
    *,
    backup_root: Optional[str | Path] = None,
    min_free_bytes: int = 0,
) -> tuple[Path, int]:
    """Validate isolated temporary workspace parent and check available free disk space."""
    candidate = temp_root if temp_root is not None else Path(tempfile.gettempdir())
    resolved = validate_protected_path_isolated(
        candidate,
        label="restore temporary workspace",
        backup_root=backup_root,
    )
    if resolved.exists() and not resolved.is_dir():
        raise RestoreSafetyError(
            f"Restore temporary workspace path exists and is not a directory: '{resolved}'.",
            category="protected_target_violation",
        )

    probe = resolved
    while probe != probe.parent and not probe.exists():
        probe = probe.parent
    usage = shutil.disk_usage(probe)
    if min_free_bytes > 0 and usage.free < min_free_bytes:
        raise RestoreDiskSpaceError(
            f"Insufficient free disk space in restore workspace '{resolved}': "
            f"available={usage.free} bytes, required={min_free_bytes} bytes."
        )
    return resolved, int(usage.free)


def inspect_docker_mounts_for_protection(
    mounts: Sequence[Mapping[str, Any]],
    *,
    binds: Sequence[str] = (),
    container_name: Optional[str] = None,
) -> list[str]:
    """Check Docker inspect Mounts and HostConfig.Binds metadata for persistent PG volume exposure."""
    violations: list[str] = []
    prefix = f"container '{container_name}': " if container_name else ""
    repo_root, pgdata_prefixes = _collect_repo_and_pgdata_prefixes()

    for mount in mounts:
        m_name = str(mount.get("Name") or "").strip().lower()
        m_source = str(mount.get("Source") or "").strip()
        m_type = str(mount.get("Type") or "").strip().lower()

        if m_name in _PROTECTED_VOLUME_NAMES or m_name.endswith("_postgres_data"):
            violations.append(
                f"{prefix}mount references protected PostgreSQL volume Name={m_name!r}."
            )
            continue

        if m_source:
            src_low = m_source.replace("\\", "/").rstrip("/").lower()
            parts = {p.lower() for p in Path(m_source).parts}
            if any(vol in parts for vol in _PROTECTED_VOLUME_NAMES):
                violations.append(
                    f"{prefix}mount Source={m_source!r} intersects protected volume directory."
                )
            elif m_type == "bind":
                for p_pref in pgdata_prefixes:
                    if src_low == p_pref or src_low.startswith(f"{p_pref}/"):
                        violations.append(
                            f"{prefix}bind mount Source={m_source!r} exposes host PGDATA path."
                        )
                        break
                try:
                    resolved_src = _resolve_canonical_path(Path(m_source), label="docker mount source")
                    if resolved_src == repo_root or _is_within(resolved_src, repo_root):
                        violations.append(
                            f"{prefix}bind mount Source={m_source!r} exposes Git repository worktree."
                        )
                except BackupSafetyError:
                    pass

    for bind_spec in binds:
        b_low = bind_spec.replace("\\", "/").lower()
        if any(vol in b_low for vol in _PROTECTED_VOLUME_NAMES):
            violations.append(
                f"{prefix}HostConfig.Binds entry {bind_spec!r} references protected PostgreSQL volume."
            )

    return violations


def assert_docker_mounts_isolated(
    mounts: Sequence[Mapping[str, Any]],
    *,
    binds: Sequence[str] = (),
    container_name: Optional[str] = None,
) -> None:
    """Fail closed if any Docker mount or bind touches protected PostgreSQL volumes or PGDATA."""
    violations = inspect_docker_mounts_for_protection(
        mounts,
        binds=binds,
        container_name=container_name,
    )
    if violations:
        raise RestoreSafetyError(
            "Docker container mount isolation check failed: " + "; ".join(violations),
            category="protected_target_violation",
        )


def _run_docker_ro_command(
    subargs: Sequence[str],
    *,
    label: str,
    docker_bin: str = "docker",
) -> str:
    """Execute read-only Docker CLI query and return stdout fail-closed."""
    try:
        exe = _resolve_executable(docker_bin)
    except BackupToolError as exc:
        raise RestoreSafetyError(
            f"Cannot verify {label}: Docker CLI is unavailable ({exc}).",
            category="protected_target_violation",
        ) from exc

    try:
        proc = subprocess.run(
            [exe, *subargs],
            capture_output=True,
            text=True,
            check=False,
            shell=False,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RestoreSafetyError(
            f"Cannot verify {label} via Docker CLI ({exc}).",
            category="protected_target_violation",
        ) from exc
    if proc.returncode != 0:
        raise RestoreSafetyError(
            f"Cannot verify {label} via Docker inspect "
            f"(exit={proc.returncode}): {proc.stderr.strip()}",
            category="protected_target_violation",
        )
    return proc.stdout


def _run_docker_inspect_json(
    subargs: Sequence[str],
    *,
    label: str,
    docker_bin: str = "docker",
) -> dict[str, Any]:
    """Execute read-only `docker ... inspect` and return the parsed object fail-closed."""
    stdout = _run_docker_ro_command(subargs, label=label, docker_bin=docker_bin)
    try:
        parsed = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RestoreSafetyError(
            f"Malformed Docker inspect JSON for {label}.",
            category="protected_target_violation",
        ) from exc
    if not isinstance(parsed, list) or not parsed or not isinstance(parsed[0], dict):
        raise RestoreSafetyError(
            f"Unexpected Docker inspect response shape for {label}.",
            category="protected_target_violation",
        )
    return parsed[0]


def inspect_docker_container_metadata(
    container_name: str,
    *,
    docker_bin: str = "docker",
) -> dict[str, Any]:
    """Run read-only `docker inspect` for container isolation verification; fails closed if unavailable."""
    clean_name = container_name.strip()
    if not clean_name or not _CONTAINER_NAME_RE.match(clean_name):
        raise RestoreConfigError(f"Invalid disposable_container_name {container_name!r}.")
    return _run_docker_inspect_json(
        ["inspect", clean_name],
        label=f"disposable container '{clean_name}'",
        docker_bin=docker_bin,
    )


def inspect_docker_image_metadata(
    image_ref: str,
    *,
    docker_bin: str = "docker",
) -> dict[str, Any]:
    """Run read-only `docker image inspect` to read declared image VOLUME paths; fails closed if unavailable."""
    clean_ref = image_ref.strip()
    if not clean_ref:
        raise RestoreSafetyError(
            "Empty Docker image reference cannot be verified.",
            category="protected_target_violation",
        )
    return _run_docker_inspect_json(
        ["image", "inspect", clean_ref],
        label=f"Docker image '{clean_ref}'",
        docker_bin=docker_bin,
    )


def inspect_docker_network_metadata(
    network_name_or_id: str,
    *,
    docker_bin: str = "docker",
) -> dict[str, Any]:
    """Run read-only `docker network inspect` for full network isolation verification; fails closed if unavailable."""
    clean_net = network_name_or_id.strip()
    if not clean_net:
        raise RestoreSafetyError(
            "Empty Docker network name cannot be verified.",
            category="protected_target_violation",
        )
    return _run_docker_inspect_json(
        ["network", "inspect", clean_net],
        label=f"Docker network '{clean_net}'",
        docker_bin=docker_bin,
    )


def inspect_docker_volume_metadata(
    volume_name: str,
    *,
    docker_bin: str = "docker",
) -> dict[str, Any]:
    """Run read-only `docker volume inspect` to verify volume driver/options/labels; fails closed if unavailable."""
    clean_vol = volume_name.strip()
    if not clean_vol:
        raise RestoreSafetyError(
            "Empty Docker volume name cannot be verified.",
            category="protected_target_violation",
        )
    return _run_docker_inspect_json(
        ["volume", "inspect", clean_vol],
        label=f"Docker volume '{clean_vol}'",
        docker_bin=docker_bin,
    )


def inspect_docker_volume_holders(
    volume_name: str,
    *,
    docker_bin: str = "docker",
) -> list[tuple[str, str]]:
    """Run read-only `docker ps -a --no-trunc --filter volume=...` to prove exclusive single-container ownership."""
    clean_vol = volume_name.strip()
    if not clean_vol:
        raise RestoreSafetyError(
            "Empty Docker volume name cannot be checked for container holders.",
            category="protected_target_violation",
        )
    stdout = _run_docker_ro_command(
        ["ps", "-a", "--no-trunc", "--filter", f"volume={clean_vol}", "--format", "{{.ID}}\t{{.Names}}"],
        label=f"Docker volume '{clean_vol}' holders",
        docker_bin=docker_bin,
    )
    holders: list[tuple[str, str]] = []
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "\t" not in line:
            raise RestoreSafetyError(
                f"Malformed Docker volume holder output for '{clean_vol}': {line!r}.",
                category="protected_target_violation",
            )
        cid_raw, cname_raw = line.split("\t", 1)
        cid = cid_raw.strip()
        cname = cname_raw.lstrip("/").strip()
        if not cid or not cname:
            raise RestoreSafetyError(
                f"Incomplete Docker volume holder metadata for '{clean_vol}': {line!r}.",
                category="protected_target_violation",
            )
        holders.append((cid, cname))
    return sorted(set(holders))


def _parse_docker_iso_timestamp(raw_ts: Any) -> Optional[datetime]:
    """Best-effort strict parser for Docker RFC3339 timestamps (handling nanosecond fractions)."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    txt = raw_ts.strip()
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    # Python fromisoformat accepts up to 6 fractional digits; trim nanoseconds if >6
    m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.(\d+))?(.*)$", txt)
    if m:
        base, _dot, frac, rest = m.groups()
        if frac:
            txt = f"{base}.{frac[:6].ljust(6, '0')}{rest}"
    try:
        parsed = datetime.fromisoformat(txt)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


_PROVISIONING_RECEIPT_SECRET = object()


@dataclass(frozen=True)
class DisposableVolumeReceipt:
    """In-process ownership record intended to be minted exclusively at disposable-volume creation time."""

    volume_name: str
    operation_id: str
    container_name: str
    _mint_secret: Any = field(default=None, repr=False, compare=False)


def verify_disposable_volume_cleanup_eligibility(
    volume_name: str,
    *,
    receipt: Any,
    container_id: str,
    container_name: str,
    auto_remove: bool,
    docker_bin: str = "docker",
    volume_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_holders_by_name: Optional[Mapping[str, Sequence[tuple[str, str]]]] = None,
) -> dict[str, Any]:
    """Read-only guard refusing cleanup unless backed by an unforgeable in-process receipt (executes NO deletion)."""
    clean_vol = volume_name.strip()
    clean_cid = container_id.strip()
    clean_cname = container_name.lstrip("/").strip()
    if not clean_vol or clean_vol.lower() in _PROTECTED_VOLUME_NAMES or "postgres_data" in clean_vol.lower():
        raise RestoreSafetyError(
            f"Cleanup guard refused protected/invalid volume '{volume_name}'.",
            category="protected_target_violation",
        )
    if (
        not isinstance(receipt, DisposableVolumeReceipt)
        or receipt._mint_secret is not _PROVISIONING_RECEIPT_SECRET
        or receipt.volume_name != clean_vol
        or receipt.container_name != clean_cname
        or not receipt.operation_id.strip()
    ):
        raise RestoreSafetyError(
            f"Cleanup guard refused volume '{clean_vol}': caller-supplied names or externally constructed "
            "receipts cannot establish current-operation creation ownership.",
            category="protected_target_violation",
        )
    if auto_remove is not True:
        raise RestoreSafetyError(
            f"Cleanup guard refused volume '{clean_vol}': container AutoRemove is not True.",
            category="protected_target_violation",
        )
    vol_meta = (
        volume_inspect_by_name[clean_vol]
        if (volume_inspect_by_name is not None and clean_vol in volume_inspect_by_name)
        else (
            inspect_docker_volume_metadata(clean_vol, docker_bin=docker_bin)
            if volume_inspect_by_name is None
            else None
        )
    )
    if not isinstance(vol_meta, Mapping) or str(vol_meta.get("Name") or "") != clean_vol:
        raise RestoreSafetyError(
            f"Cleanup guard failed closed: missing/mismatched inspect metadata for volume '{clean_vol}'.",
            category="protected_target_violation",
        )
    vol_labels = vol_meta.get("Labels")
    if isinstance(vol_labels, Mapping):
        if any("compose" in str(k).lower() for k in vol_labels.keys()):
            raise RestoreSafetyError(
                f"Cleanup guard refused Compose-labeled volume '{clean_vol}'.",
                category="protected_target_violation",
            )
        if str(vol_labels.get("com.docker.volume.anonymous", "")).strip().lower() == "false":
            raise RestoreSafetyError(
                f"Cleanup guard refused volume '{clean_vol}' marked com.docker.volume.anonymous='false'.",
                category="protected_target_violation",
            )
    if volume_holders_by_name is not None:
        if clean_vol not in volume_holders_by_name:
            raise RestoreSafetyError(
                f"Cleanup guard failed closed: missing holder list for volume '{clean_vol}'.",
                category="protected_target_violation",
            )
        holders = [(str(h_id).strip(), str(h_name).lstrip("/").strip()) for h_id, h_name in volume_holders_by_name[clean_vol]]
    else:
        holders = inspect_docker_volume_holders(clean_vol, docker_bin=docker_bin)
    for h_id, h_name in holders:
        id_ok = bool(clean_cid) and (h_id == clean_cid or (len(h_id) >= 12 and clean_cid.startswith(h_id)))
        if h_name != clean_cname or not id_ok:
            raise RestoreSafetyError(
                f"Cleanup guard refused volume '{clean_vol}': attached to non-target container ({h_id}, {h_name}).",
                category="protected_target_violation",
            )
    return {
        "volume_name": clean_vol,
        "owned_by_operation": True,
        "remaining_holders": holders,
        "eligible_for_cleanup": True,
    }


def _extract_pgdata_from_container_env(cfg_block: Mapping[str, Any]) -> tuple[str, bool]:
    env_items = cfg_block.get("Env") or ()
    if isinstance(env_items, Sequence) and not isinstance(env_items, (str, bytes)):
        for item in env_items:
            if isinstance(item, str) and item.startswith("PGDATA="):
                val = item.split("=", 1)[1].strip().rstrip("/").lower()
                if val:
                    return val, True
    return "/var/lib/postgresql/data", False


def _extract_declared_volume_paths(cfg_mapping: Mapping[str, Any]) -> set[str]:
    vols = cfg_mapping.get("Volumes")
    if not isinstance(vols, Mapping):
        return set()
    return {
        "/" + str(path).strip().lstrip("/").rstrip("/").lower()
        for path in vols.keys()
        if str(path).strip()
    }


def verify_disposable_container_metadata(
    container_meta: Mapping[str, Any],
    *,
    target: RestoreTargetConfig,
    network_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_holders_by_name: Optional[Mapping[str, Sequence[tuple[str, str]]]] = None,
    image_inspect_by_ref: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> dict[str, Any]:
    """Verify container mounts/storage lifecycle, AutoRemove=True, RestartPolicy=='no', Internal=True network, and exact endpoint."""
    c_name = str(container_meta.get("Name") or target.disposable_container_name or "").lstrip("/")
    c_id = str(container_meta.get("Id") or "").strip()
    if c_name.lower() in _PROTECTED_CONTAINER_NAMES or c_name.lower().startswith("streamforge-postgres"):
        raise RestoreSafetyError(
            f"Refusing protected persistent container '{c_name}' as restore target.",
            category="protected_target_violation",
        )

    state = container_meta.get("State") or {}
    if not isinstance(state, Mapping) or state.get("Running") is not True:
        raise RestoreSafetyError(
            f"Disposable container '{c_name}' is not running; cannot verify isolation.",
            category="protected_target_violation",
        )

    mounts = container_meta.get("Mounts") or ()
    host_cfg = container_meta.get("HostConfig") or {}
    if not isinstance(host_cfg, Mapping):
        raise RestoreSafetyError(
            f"Disposable container '{c_name}' missing HostConfig metadata.",
            category="protected_target_violation",
        )
    binds = host_cfg.get("Binds") or ()
    assert_docker_mounts_isolated(mounts, binds=binds, container_name=c_name)

    if binds:
        raise RestoreSafetyError(
            f"Disposable container '{c_name}' has host Binds {list(binds)!r}; refusing host-backed storage.",
            category="protected_target_violation",
        )

    cfg_block = container_meta.get("Config") or {}
    if not isinstance(cfg_block, Mapping):
        cfg_block = {}
    labels = cfg_block.get("Labels") or {}
    if isinstance(labels, Mapping):
        if "com.docker.compose.project" in labels or "com.docker.compose.service" in labels:
            raise RestoreSafetyError(
                f"Container '{c_name}' carries Docker Compose labels ({sorted(labels.keys())}); "
                "refusing Compose-managed container as disposable target.",
                category="protected_target_violation",
            )

    restart_policy = host_cfg.get("RestartPolicy") or {}
    r_name = (
        str(restart_policy.get("Name") or "").strip().lower()
        if isinstance(restart_policy, Mapping)
        else ""
    )
    if r_name != "no":
        raise RestoreSafetyError(
            f"Container '{c_name}' RestartPolicy.Name={r_name!r}; disposable targets must explicitly enforce RestartPolicy.Name=='no'.",
            category="protected_target_violation",
        )

    auto_remove = host_cfg.get("AutoRemove")
    if auto_remove is not True:
        raise RestoreSafetyError(
            f"Container '{c_name}' HostConfig.AutoRemove={auto_remove!r}; "
            "disposable containers must enable --rm (AutoRemove=True) alongside verified ephemeral storage.",
            category="protected_target_violation",
        )

    effective_pgdata, pgdata_explicitly_set = _extract_pgdata_from_container_env(cfg_block)
    image_ref = str(cfg_block.get("Image") or container_meta.get("Image") or "").strip()
    if not image_ref:
        raise RestoreSafetyError(
            f"Container '{c_name}' metadata missing Config.Image/Image; cannot verify image declared VOLUME paths.",
            category="protected_target_violation",
        )
    if image_inspect_by_ref is not None:
        if image_ref not in image_inspect_by_ref:
            raise RestoreSafetyError(
                f"Missing Docker image inspect metadata for image '{image_ref}'; failing closed.",
                category="protected_target_violation",
            )
        image_meta = image_inspect_by_ref[image_ref]
    else:
        image_meta = inspect_docker_image_metadata(image_ref, docker_bin=target.docker_bin)

    image_cfg = image_meta.get("Config") if isinstance(image_meta, Mapping) else None
    declared_image_volumes = _extract_declared_volume_paths(image_cfg if isinstance(image_cfg, Mapping) else {})
    declared_container_volumes = _extract_declared_volume_paths(cfg_block)
    all_declared_volumes = declared_image_volumes | declared_container_volumes

    tmpfs_map = host_cfg.get("Tmpfs") or {}
    tmpfs_targets = (
        {"/" + str(k).strip().lstrip("/").rstrip("/").lower() for k in tmpfs_map.keys() if str(k).strip()}
        if isinstance(tmpfs_map, Mapping)
        else set()
    )
    pgdata_via_tmpfs = any(
        effective_pgdata == t or effective_pgdata.startswith(f"{t}/") for t in tmpfs_targets
    )
    storage_modes: list[str] = ["tmpfs"] if pgdata_via_tmpfs else []

    for mount in mounts:
        if not isinstance(mount, Mapping):
            raise RestoreSafetyError(
                f"Malformed mount metadata in container '{c_name}'.",
                category="protected_target_violation",
            )
        m_type = str(mount.get("Type") or "").strip().lower()
        m_name = str(mount.get("Name") or "").strip()
        m_dest = str(mount.get("Destination") or "").strip().rstrip("/").lower()

        if m_type == "tmpfs":
            if m_dest:
                tmpfs_targets.add(m_dest)
            if effective_pgdata == m_dest or effective_pgdata.startswith(f"{m_dest}/"):
                pgdata_via_tmpfs = True
                if "tmpfs" not in storage_modes:
                    storage_modes.append("tmpfs")
            continue

        if m_type == "volume":
            # Caller-supplied names, com.docker.volume.anonymous labels, 64-hex IDs, and timestamps are all
            # forgeable or engine-dependent, and Docker `--rm` does not remove named volumes.
            raise RestoreSafetyError(
                f"Container '{c_name}' attaches Docker volume Name={m_name!r} on Destination={m_dest!r}; "
                "all volume-backed disposable targets are disabled in M6.4.1 (no current-operation provisioning "
                "receipt exists; labels/hex names/timestamps and caller config cannot prove ownership, and Docker --rm "
                "does not remove named volumes). Prefer tmpfs on PGDATA or verified container writable layer.",
                category="protected_target_violation",
            )

        raise RestoreSafetyError(
            f"Container '{c_name}' uses forbidden mount Type={m_type!r} on Destination={m_dest!r}; "
            "only tmpfs or disjoint container writable-layer storage are permitted.",
            category="protected_target_violation",
        )

    overlaps_declared_volume = any(
        effective_pgdata == dv or effective_pgdata.startswith(f"{dv}/")
        for dv in all_declared_volumes
    )
    writable_layer_candidate = (
        not pgdata_via_tmpfs
        and not mounts
    )
    if writable_layer_candidate:
        if not pgdata_explicitly_set:
            raise RestoreSafetyError(
                f"Container '{c_name}' relies on default PGDATA='{effective_pgdata}' without tmpfs or explicit PGDATA override; "
                "cannot prove container writable-layer isolation from image VOLUME declarations.",
                category="protected_target_violation",
            )
        if (
            effective_pgdata == "/var/lib/postgresql/data"
            or effective_pgdata == "/var/lib/postgresql"
            or overlaps_declared_volume
        ):
            raise RestoreSafetyError(
                f"Container '{c_name}' PGDATA='{effective_pgdata}' overlaps declared image/container VOLUME paths "
                f"{sorted(all_declared_volumes)}; Docker would allocate an implicit volume rather than the container writable layer. "
                "Mount tmpfs on PGDATA or set PGDATA outside all declared VOLUME paths.",
                category="protected_target_violation",
            )
    writable_layer_pgdata = (
        writable_layer_candidate
        and pgdata_explicitly_set
        and not overlaps_declared_volume
        and effective_pgdata != "/var/lib/postgresql/data"
        and effective_pgdata != "/var/lib/postgresql"
    )
    if writable_layer_pgdata:
        storage_modes.append("container_writable_layer")

    if not (pgdata_via_tmpfs or writable_layer_pgdata):
        raise RestoreSafetyError(
            f"Container '{c_name}' lacks verified ephemeral PostgreSQL storage for PGDATA='{effective_pgdata}': "
            "require tmpfs on PGDATA (preferred) or container writable-layer PGDATA disjoint from image VOLUMEs with zero mounts.",
            category="protected_target_violation",
        )

    net_mode = str(host_cfg.get("NetworkMode") or "").strip().lower()
    if (
        net_mode == "host"
        or net_mode.startswith("container:")
        or net_mode in _PROTECTED_NETWORK_NAMES
    ):
        raise RestoreSafetyError(
            f"Container '{c_name}' uses forbidden HostConfig.NetworkMode={net_mode!r}.",
            category="protected_target_violation",
        )

    net_settings = container_meta.get("NetworkSettings") or {}
    networks = net_settings.get("Networks") or {}
    if not isinstance(networks, Mapping) or not networks:
        raise RestoreSafetyError(
            f"Container '{c_name}' has no inspectable Docker network configuration.",
            category="protected_target_violation",
        )

    # Reject any wildcard 0.0.0.0 / :: host exposure regardless of host mode
    ports_map = net_settings.get("Ports") or {}
    if isinstance(ports_map, Mapping):
        for port_proto, bindings in ports_map.items():
            if not isinstance(bindings, list):
                continue
            for entry in bindings:
                if not isinstance(entry, Mapping):
                    continue
                h_ip = str(entry.get("HostIp") or "").strip()
                if h_ip in ("0.0.0.0", "::", ""):
                    raise RestoreSafetyError(
                        f"Container '{c_name}' exposes {port_proto} on wildcard/unspecified HostIp={h_ip!r}; "
                        "public/unrestricted port exposure is forbidden.",
                        category="protected_target_violation",
                    )

    verified_networks: list[dict[str, Any]] = []
    matched_bridge_endpoint = False
    acceptable_aliases = {c_name.lower()}
    if c_id:
        acceptable_aliases.add(c_id[:12].lower())

    for net_name, net_attachment in networks.items():
        net_key = str(net_name).strip()
        if not net_key or net_key.lower() in _PROTECTED_NETWORK_NAMES:
            raise RestoreSafetyError(
                f"Container '{c_name}' is attached to forbidden/shared Docker network '{net_key}'.",
                category="protected_target_violation",
            )
        if not isinstance(net_attachment, Mapping):
            raise RestoreSafetyError(
                f"Malformed network attachment metadata for '{net_key}' on container '{c_name}'.",
                category="protected_target_violation",
            )

        aliases = [str(a).strip().lower() for a in (net_attachment.get("Aliases") or ()) if str(a).strip()]
        for alias in aliases:
            if alias not in acceptable_aliases:
                raise RestoreSafetyError(
                    f"Container '{c_name}' exposes unverified network alias {alias!r} on '{net_key}'.",
                    category="protected_target_violation",
                )

        if network_inspect_by_name is not None:
            if net_key not in network_inspect_by_name:
                raise RestoreSafetyError(
                    f"Missing full docker network inspect metadata for attached network '{net_key}'.",
                    category="protected_target_violation",
                )
            net_meta = network_inspect_by_name[net_key]
        else:
            net_meta = inspect_docker_network_metadata(net_key, docker_bin=target.docker_bin)

        net_id = str(net_meta.get("Id") or "").strip()
        attach_net_id = str(net_attachment.get("NetworkID") or "").strip()
        if not net_id:
            raise RestoreSafetyError(
                f"Docker network '{net_key}' metadata missing Id.",
                category="protected_target_violation",
            )
        if attach_net_id and attach_net_id != net_id:
            raise RestoreSafetyError(
                f"NetworkID mismatch for '{net_key}': attachment={attach_net_id!r}, inspect={net_id!r}.",
                category="protected_target_violation",
            )

        driver = str(net_meta.get("Driver") or "").strip().lower()
        if driver != "bridge":
            raise RestoreSafetyError(
                f"Docker network '{net_key}' uses unsupported Driver={driver!r}; expected isolated 'bridge'.",
                category="protected_target_violation",
            )

        if net_meta.get("Internal") is not True:
            raise RestoreSafetyError(
                f"Docker network '{net_key}' has Internal={net_meta.get('Internal')!r}; "
                "disposable restore networks MUST enforce Internal=True (no external routing).",
                category="protected_target_violation",
            )

        net_labels = net_meta.get("Labels") or {}
        if isinstance(net_labels, Mapping):
            if "com.docker.compose.project" in net_labels or "com.docker.compose.network" in net_labels:
                raise RestoreSafetyError(
                    f"Docker network '{net_key}' carries Compose labels ({sorted(net_labels.keys())}); "
                    "refusing Compose-managed shared network.",
                    category="protected_target_violation",
                )

        connected = net_meta.get("Containers")
        if not isinstance(connected, Mapping):
            raise RestoreSafetyError(
                f"Docker network '{net_key}' missing inspectable connected Containers map.",
                category="protected_target_violation",
            )

        target_seen_in_network = False
        target_endpoint_ips: set[str] = set()
        for ep_cid, ep_info in connected.items():
            if not isinstance(ep_info, Mapping):
                continue
            ep_name = str(ep_info.get("Name") or "").strip()
            ep_low = ep_name.lower()
            is_self = (c_id and str(ep_cid) == c_id) or (ep_low == c_name.lower())
            if is_self:
                target_seen_in_network = True
                for ip_field in ("IPv4Address", "IPv6Address"):
                    raw_ep_ip = str(ep_info.get(ip_field) or "").strip()
                    if raw_ep_ip:
                        target_endpoint_ips.add(raw_ep_ip.split("/", 1)[0])
                continue

            # Reject ALL peer containers without configurable allowlist weakening
            raise RestoreSafetyError(
                f"Docker network '{net_key}' contains peer container endpoint '{ep_name}' ({ep_cid}); "
                "isolated disposable networks must contain only the target container.",
                category="protected_target_violation",
            )

        if not target_seen_in_network:
            raise RestoreSafetyError(
                f"Target container '{c_name}' was not found in connected endpoints of Docker network '{net_key}'.",
                category="protected_target_violation",
            )

        attach_ips = {
            str(net_attachment.get(f) or "").strip().split("/", 1)[0]
            for f in ("IPv4Address", "IPv6Address")
            if str(net_attachment.get(f) or "").strip()
        }
        if not attach_ips:
            raise RestoreSafetyError(
                f"Container '{c_name}' has no assigned IP address on network '{net_key}'.",
                category="protected_target_violation",
            )
        if target_endpoint_ips and not (attach_ips & target_endpoint_ips):
            raise RestoreSafetyError(
                f"Endpoint IP mismatch for '{c_name}' on network '{net_key}': "
                f"attachment={sorted(attach_ips)}, network_inspect={sorted(target_endpoint_ips)}.",
                category="protected_target_violation",
            )

        if not _is_loopback_host(target.host):
            if target.host.strip().lower() == c_name.lower() and target.port == 5432:
                matched_bridge_endpoint = True

        verified_networks.append(
            {
                "name": net_key,
                "id": net_id,
                "driver": driver,
                "internal": True,
                "endpoint_ips": sorted(attach_ips),
            }
        )

    if _is_loopback_host(target.host):
        bindings = ports_map.get("5432/tcp") if isinstance(ports_map, Mapping) else None
        matched = False
        target_literal_ip = str(ipaddress.ip_address(target.host.strip()))
        if isinstance(bindings, list):
            for entry in bindings:
                if not isinstance(entry, Mapping):
                    continue
                h_ip = str(entry.get("HostIp") or "").strip()
                h_port_raw = str(entry.get("HostPort") or "").strip()
                if h_ip == target_literal_ip and h_port_raw.isdigit() and int(h_port_raw) == target.port:
                    matched = True
                    break
        if not matched:
            raise RestoreSafetyError(
                f"Loopback target '{target.host}:{target.port}' does not match an exact literal "
                f"published 5432/tcp binding on container '{c_name}'; refusing unverified port/tunnel.",
                category="protected_target_violation",
            )
    else:
        if not matched_bridge_endpoint:
            raise RestoreSafetyError(
                f"Bridge target '{target.host}:{target.port}' does not resolve to verified isolated endpoint "
                f"'{c_name}:5432'.",
                category="protected_target_violation",
            )

    return {
        "container_name": c_name,
        "container_id": c_id or None,
        "restart_policy": r_name,
        "auto_remove": True,
        "storage_proof": {
            "preferred_mode": "tmpfs",
            "effective_pgdata": effective_pgdata,
            "pgdata_explicitly_set": pgdata_explicitly_set,
            "declared_image_volumes": sorted(all_declared_volumes),
            "tmpfs_targets": sorted(tmpfs_targets),
            "storage_modes": storage_modes,
        },
        "networks": verified_networks,
        "endpoint_verified": f"{target.host}:{target.port}",
    }


@dataclass(frozen=True)
class RestorePreflightReport:
    """Read-only destination safety, version, privilege, isolation, and emptiness audit report."""

    target_host: str
    target_port: int
    target_database: str
    maintenance_database: str
    admin_user: str
    server_version: str
    server_major: int
    pg_restore_version: str
    pg_restore_major: int
    psql_version: str
    psql_major: int
    manifest_postgres_version: Optional[str]
    version_compatible: bool
    is_superuser: bool
    can_create_db: bool
    can_create_role: bool
    target_database_exists: bool
    target_database_empty: bool
    existing_public_relations: list[str] = field(default_factory=list)
    existing_user_objects: list[str] = field(default_factory=list)
    emptiness_audit_categories: dict[str, list[str]] = field(default_factory=dict)
    emptiness_policy: str = EMPTY_TARGET_DATABASE_POLICY
    emptiness_policy_decisions: dict[str, dict[str, str]] = field(
        default_factory=lambda: {k: dict(v) for k, v in DATABASE_EMPTINESS_POLICY_DECISIONS.items()}
    )
    existing_cluster_databases: list[str] = field(default_factory=list)
    existing_custom_roles: list[str] = field(default_factory=list)
    apply_globals: bool = False
    create_target_db: bool = True
    disposable_isolation_verified: bool = False
    disposable_provenance_method: str = "unverified_non_disposable"
    disposable_cluster_name: Optional[str] = None
    disposable_container_summary: Optional[dict[str, Any]] = None
    verification_limits: list[str] = field(default_factory=list)
    temp_workspace_root: str = ""
    temp_workspace_free_bytes: int = 0
    required_min_free_bytes: int = 0
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def format_human(self) -> str:
        """Render concise read-only preflight summary without secrets."""
        return "\n".join(
            [
                f"StreamForge Restore Preflight: {self.target_host}:{self.target_port}/{self.target_database}",
                f"  Server Version     : {self.server_version} (major={self.server_major})",
                f"  Client Tools       : pg_restore={self.pg_restore_version}, psql={self.psql_version}",
                f"  Manifest Version   : {self.manifest_postgres_version or 'not_checked'}",
                f"  Admin Role         : {self.admin_user} (super={self.is_superuser}, createdb={self.can_create_db}, createrole={self.can_create_role})",
                f"  Target DB State    : exists={self.target_database_exists}, empty={self.target_database_empty}",
                f"  Apply Globals      : {self.apply_globals}",
                f"  Disposable Guard   : {self.disposable_isolation_verified} ({self.disposable_provenance_method})",
                f"  Temp Workspace     : {self.temp_workspace_root} (free={self.temp_workspace_free_bytes} bytes)",
            ]
        )


def _classify_psycopg_error(exc: psycopg.Error, *, target: RestoreTargetConfig, stage: str) -> RestoreExecutionError:
    clean_msg = redact_restore_secrets(str(exc), extra_secrets=target.secrets_for_redaction())
    msg_lower = clean_msg.lower()
    if (
        "password authentication failed" in msg_lower
        or "authentication failed" in msg_lower
        or "no password supplied" in msg_lower
    ):
        return RestoreExecutionError(
            f"Restore {stage} authentication failed for '{target.admin_user}' on "
            f"{target.host}:{target.port}: {clean_msg}",
            category="authentication_failed",
        )
    return RestoreExecutionError(
        f"Restore {stage} could not connect to PostgreSQL target "
        f"{target.host}:{target.port}: {clean_msg}",
        category="database_unavailable",
    )


def _audit_target_database_emptiness(
    db_cur: Any,
) -> tuple[list[str], list[str], dict[str, list[str]]]:
    """Audit all user-creatable database object classes that could collide with pg_restore."""
    audit: dict[str, list[str]] = {
        "custom_schemas": [],
        "relations": [],
        "routines": [],
        "types_and_domains": [],
        "non_default_extensions": [],
        "database_globals_and_extras": [],
    }
    public_relations: list[str] = []
    all_detected: list[str] = []

    # 1. Custom non-system schemas (including completely empty schemas other than public)
    db_cur.execute(
        """
        SELECT nspname
        FROM pg_namespace
        WHERE nspname NOT IN ('pg_catalog', 'information_schema', 'public')
          AND nspname NOT LIKE 'pg_toast%%'
          AND nspname NOT LIKE 'pg_temp%%'
        ORDER BY nspname;
        """
    )
    for (nspname,) in db_cur.fetchall():
        audit["custom_schemas"].append(str(nspname))
        all_detected.append(f"schema:{nspname}")

    # 2. All user relations across non-system schemas (tables, partitioned tables, views, matviews, sequences, foreign tables, indexes, composites)
    db_cur.execute(
        """
        SELECT n.nspname, c.relname, c.relkind
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND n.nspname NOT LIKE 'pg_toast%%'
          AND n.nspname NOT LIKE 'pg_temp%%'
          AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f', 'i', 'I', 'c')
          AND NOT EXISTS (
              SELECT 1
              FROM pg_depend d
              WHERE d.classid = 'pg_class'::regclass
                AND d.objid = c.oid
                AND d.deptype = 'e'
          )
        ORDER BY n.nspname, c.relname;
        """
    )
    for nsp, relname, relkind in db_cur.fetchall():
        fq_name = f"{nsp}.{relname}"
        audit["relations"].append(f"{relkind}:{fq_name}")
        all_detected.append(f"{relkind}:{fq_name}")
        if nsp == "public":
            public_relations.append(str(relname))

    # 3. Non-extension functions, procedures, aggregates, window functions across all non-system schemas
    db_cur.execute(
        """
        SELECT n.nspname, p.proname, p.prokind
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND n.nspname NOT LIKE 'pg_toast%%'
          AND n.nspname NOT LIKE 'pg_temp%%'
          AND p.prokind IN ('f', 'p', 'a', 'w')
          AND NOT EXISTS (
              SELECT 1
              FROM pg_depend d
              WHERE d.classid = 'pg_proc'::regclass
                AND d.objid = p.oid
                AND d.deptype = 'e'
          )
        ORDER BY n.nspname, p.proname;
        """
    )
    for nsp, proname, prokind in db_cur.fetchall():
        label = f"{prokind}:{nsp}.{proname}()"
        audit["routines"].append(label)
        all_detected.append(label)

    # 4. Custom types & domains across all non-system schemas (excluding extension-owned & auto table row/array types)
    db_cur.execute(
        """
        SELECT n.nspname, t.typname, t.typtype
        FROM pg_type t
        JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND n.nspname NOT LIKE 'pg_toast%%'
          AND n.nspname NOT LIKE 'pg_temp%%'
          AND t.typtype IN ('b', 'c', 'd', 'e', 'm', 'r')
          AND t.typelem = 0
          AND (
              t.typrelid = 0
              OR EXISTS (
                  SELECT 1 FROM pg_class tc WHERE tc.oid = t.typrelid AND tc.relkind = 'c'
              )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM pg_depend d
              WHERE d.classid = 'pg_type'::regclass
                AND d.objid = t.oid
                AND d.deptype = 'e'
          )
        ORDER BY n.nspname, t.typname;
        """
    )
    for nsp, typname, typtype in db_cur.fetchall():
        label = f"type({typtype}):{nsp}.{typname}"
        audit["types_and_domains"].append(label)
        all_detected.append(label)

    # 5. Non-default extensions (only pg_catalog.plpgsql is baseline in PostgreSQL 16 CREATE DATABASE)
    db_cur.execute(
        """
        SELECT e.extname, n.nspname
        FROM pg_extension e
        JOIN pg_namespace n ON n.oid = e.extnamespace
        WHERE NOT (e.extname = 'plpgsql' AND n.nspname = 'pg_catalog')
        ORDER BY e.extname;
        """
    )
    for extname, extschema in db_cur.fetchall():
        label = f"extension:{extname}@{extschema}"
        audit["non_default_extensions"].append(label)
        all_detected.append(label)

    # 6. Database-level & additional catalog checks: opclass, opfamily, cast, transform, AM, language, subscriptions, DB/public owner+ACL, event triggers, publications, foreign servers/FDWs/user mappings, large objects, collations, TS, operators, conversions, extended stats, default ACLs
    db_cur.execute(
        """
        SELECT obj_kind, obj_name FROM (
            SELECT 'event_trigger' AS obj_kind, evtname::text AS obj_name FROM pg_event_trigger
            UNION ALL
            SELECT 'publication', pubname::text FROM pg_publication
            UNION ALL
            SELECT 'foreign_server', srvname::text FROM pg_foreign_server
            UNION ALL
            SELECT 'fdw', fdwname::text FROM pg_foreign_data_wrapper
            UNION ALL
            SELECT 'user_mapping', (s.srvname || ':' || COALESCE(r.rolname, 'PUBLIC'))
            FROM pg_user_mapping um
            JOIN pg_foreign_server s ON s.oid = um.umserver
            LEFT JOIN pg_roles r ON r.oid = um.umuser
            UNION ALL
            SELECT 'large_object', ('oid=' || oid::text) FROM pg_largeobject_metadata
            UNION ALL
            SELECT 'subscription', s.subname::text
            FROM pg_subscription s
            JOIN pg_database d ON d.oid = s.subdbid
            WHERE d.datname = current_database()
            UNION ALL
            SELECT 'opclass', (n.nspname || '.' || oc.opcname)
            FROM pg_opclass oc
            JOIN pg_namespace n ON n.oid = oc.opcnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend dep
                  WHERE dep.classid = 'pg_opclass'::regclass
                    AND dep.objid = oc.oid
                    AND dep.deptype = 'e'
              )
            UNION ALL
            SELECT 'opfamily', (n.nspname || '.' || opf.opfname)
            FROM pg_opfamily opf
            JOIN pg_namespace n ON n.oid = opf.opfnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend dep
                  WHERE dep.classid = 'pg_opfamily'::regclass
                    AND dep.objid = opf.oid
                    AND dep.deptype = 'e'
              )
            UNION ALL
            SELECT 'cast', (format_type(c.castsource, NULL) || '->' || format_type(c.casttarget, NULL))
            FROM pg_cast c
            JOIN pg_type st ON st.oid = c.castsource
            JOIN pg_namespace sn ON sn.oid = st.typnamespace
            JOIN pg_type tt ON tt.oid = c.casttarget
            JOIN pg_namespace tn ON tn.oid = tt.typnamespace
            LEFT JOIN pg_proc p ON p.oid = c.castfunc
            LEFT JOIN pg_namespace pn ON pn.oid = p.pronamespace
            WHERE (
                c.oid >= 16384
                OR sn.nspname <> 'pg_catalog'
                OR tn.nspname <> 'pg_catalog'
                OR (c.castfunc <> 0 AND COALESCE(pn.nspname, '') <> 'pg_catalog')
            )
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend dep
                  WHERE dep.classid = 'pg_cast'::regclass
                    AND dep.objid = c.oid
                    AND dep.deptype = 'e'
              )
            UNION ALL
            SELECT 'transform', (format_type(tr.trftype, NULL) || ':' || l.lanname)
            FROM pg_transform tr
            JOIN pg_language l ON l.oid = tr.trflang
            WHERE NOT EXISTS (
                SELECT 1 FROM pg_depend dep
                WHERE dep.classid = 'pg_transform'::regclass
                  AND dep.objid = tr.oid
                  AND dep.deptype = 'e'
            )
            UNION ALL
            SELECT 'access_method', am.amname::text
            FROM pg_am am
            WHERE am.amname NOT IN ('heap', 'btree', 'hash', 'gist', 'gin', 'spgist', 'brin')
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend dep
                  WHERE dep.classid = 'pg_am'::regclass
                    AND dep.objid = am.oid
                    AND dep.deptype = 'e'
              )
            UNION ALL
            SELECT 'language', l.lanname::text
            FROM pg_language l
            WHERE l.lanname NOT IN ('internal', 'c', 'sql', 'plpgsql')
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend dep
                  WHERE dep.classid = 'pg_language'::regclass
                    AND dep.objid = l.oid
                    AND dep.deptype = 'e'
              )
            UNION ALL
            SELECT 'database_owner', ('owner=' || pg_get_userbyid(d.datdba)::text)
            FROM pg_database d
            WHERE d.datname = current_database()
              AND pg_get_userbyid(d.datdba) NOT IN ('postgres', current_user)
            UNION ALL
            SELECT 'database_acl', d.datacl::text
            FROM pg_database d
            WHERE d.datname = current_database()
              AND d.datacl IS NOT NULL
            UNION ALL
            SELECT 'public_schema_owner', ('owner=' || pg_get_userbyid(n.nspowner)::text)
            FROM pg_namespace n
            WHERE n.nspname = 'public'
              AND pg_get_userbyid(n.nspowner) NOT IN ('pg_database_owner', 'postgres', current_user)
            UNION ALL
            SELECT 'public_schema_acl', (COALESCE(NULLIF(pg_get_userbyid(a.grantee), ''), 'PUBLIC') || ':' || a.privilege_type)
            FROM pg_namespace n
            CROSS JOIN LATERAL aclexplode(n.nspacl) AS a
            WHERE n.nspname = 'public'
              AND (
                  (a.grantee = 0 AND a.privilege_type <> 'USAGE')
                  OR (a.grantee <> 0 AND pg_get_userbyid(a.grantee) NOT IN ('pg_database_owner', 'postgres', current_user))
              )
            UNION ALL
            SELECT 'collation', (n.nspname || '.' || c.collname)
            FROM pg_collation c
            JOIN pg_namespace n ON n.oid = c.collnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'ts_config', (n.nspname || '.' || cfg.cfgname)
            FROM pg_ts_config cfg
            JOIN pg_namespace n ON n.oid = cfg.cfgnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'ts_dict', (n.nspname || '.' || d.dictname)
            FROM pg_ts_dict d
            JOIN pg_namespace n ON n.oid = d.dictnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'ts_parser', (n.nspname || '.' || p.prsname)
            FROM pg_ts_parser p
            JOIN pg_namespace n ON n.oid = p.prsnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'ts_template', (n.nspname || '.' || t.tmplname)
            FROM pg_ts_template t
            JOIN pg_namespace n ON n.oid = t.tmplnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'operator', (n.nspname || '.' || o.oprname)
            FROM pg_operator o
            JOIN pg_namespace n ON n.oid = o.oprnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'conversion', (n.nspname || '.' || cv.conname)
            FROM pg_conversion cv
            JOIN pg_namespace n ON n.oid = cv.connamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'statistics_ext', (n.nspname || '.' || s.stxname)
            FROM pg_statistic_ext s
            JOIN pg_namespace n ON n.oid = s.stxnamespace
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%%'
              AND n.nspname NOT LIKE 'pg_temp%%'
            UNION ALL
            SELECT 'default_acl', (COALESCE(n.nspname, '<global>') || ':' || defaclobjtype::text)
            FROM pg_default_acl da
            LEFT JOIN pg_namespace n ON n.oid = da.defaclnamespace
            UNION ALL
            SELECT 'database_tablespace', ts.spcname::text
            FROM pg_database d
            JOIN pg_tablespace ts ON ts.oid = d.dattablespace
            WHERE d.datname = current_database()
              AND ts.spcname <> 'pg_default'
            UNION ALL
            SELECT 'db_role_setting', (
                CASE WHEN s.setrole = 0 THEN '<all_roles>' ELSE pg_get_userbyid(s.setrole)::text END
                || '=' || COALESCE(array_to_string(s.setconfig, ','), '')
            )
            FROM pg_db_role_setting s
            JOIN pg_database d ON d.oid = s.setdatabase
            WHERE d.datname = current_database()
            UNION ALL
            SELECT 'parameter_acl', parname::text
            FROM pg_parameter_acl
            UNION ALL
            SELECT 'seclabel', (provider || ':' || label)
            FROM pg_seclabel
            UNION ALL
            SELECT 'shdescription', ('database:' || d.datname::text || ':' || LEFT(sd.description, 80))
            FROM pg_shdescription sd
            JOIN pg_database d ON sd.classoid = 'pg_database'::regclass AND d.oid = sd.objoid
            WHERE d.datname = current_database()
              AND NOT (
                  d.datname = 'postgres'
                  AND d.oid < 16384
                  AND sd.description = 'default administrative connection database'
              )
        ) q
        ORDER BY obj_kind, obj_name;
        """
    )
    for obj_kind, obj_name in db_cur.fetchall():
        label = f"{obj_kind}:{obj_name}"
        audit["database_globals_and_extras"].append(label)
        all_detected.append(label)

    return public_relations, all_detected, audit


def preflight_restore_target(
    target: RestoreTargetConfig,
    *,
    backup_root: Optional[str | Path] = None,
    manifest_postgres_version: Optional[str] = None,
    required_plaintext_bytes: int = 0,
    require_admin_privileges: bool = True,
    tool_versions: Optional[RestoreToolVersions] = None,
    container_inspect: Optional[Mapping[str, Any]] = None,
    network_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_holders_by_name: Optional[Mapping[str, Sequence[tuple[str, str]]]] = None,
    image_inspect_by_ref: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> RestorePreflightReport:
    """Perform fail-closed read-only preflight across tools, provenance, isolation, PG versions, and DB emptiness."""
    target.validate()

    canonical_backup_root: Optional[Path] = None
    if backup_root is not None:
        canonical_backup_root = validate_backup_destination(backup_root)

    req_free = max(int(target.min_free_bytes), int(required_plaintext_bytes))
    temp_root_resolved, free_bytes = validate_restore_temp_root(
        target.temp_root,
        backup_root=canonical_backup_root,
        min_free_bytes=req_free,
    )

    tools = tool_versions or inspect_restore_tools(
        target.pg_restore_bin,
        target.psql_bin,
        required_major=target.expected_pg_major,
    )

    container_summary: Optional[dict[str, Any]] = None
    if target.disposable_container_name is not None:
        meta = (
            dict(container_inspect)
            if container_inspect is not None
            else inspect_docker_container_metadata(
                target.disposable_container_name,
                docker_bin=target.docker_bin,
            )
        )
        container_summary = verify_disposable_container_metadata(
            meta,
            target=target,
            network_inspect_by_name=network_inspect_by_name,
            volume_inspect_by_name=volume_inspect_by_name,
            volume_holders_by_name=volume_holders_by_name,
            image_inspect_by_ref=image_inspect_by_ref,
        )

    warnings: list[str] = []
    verification_limits: list[str] = []
    server_cluster_name: Optional[str] = None

    try:
        with psycopg.connect(
            **target.connect_kwargs(dbname=target.maintenance_db),
            autocommit=True,
        ) as maint_conn:
            with maint_conn.cursor() as cur:
                cur.execute(
                    "SELECT version(), current_setting('server_version_num')::int, "
                    "COALESCE(current_setting('cluster_name', true), ''), "
                    "CASE WHEN pg_has_role(current_user, 'pg_read_all_settings', 'MEMBER') "
                    "THEN COALESCE(current_setting('data_directory', true), '') ELSE '' END;"
                )
                row1 = cur.fetchone()
                ver_full, ver_num, cluster_raw = row1[0], row1[1], row1[2]
                live_data_dir = str(row1[3] or "").strip().rstrip("/").lower() if len(row1) >= 4 else ""
                server_major = int(ver_num) // 10000
                server_cluster_name = str(cluster_raw or "").strip() or None
                if container_summary is not None and live_data_dir:
                    expected_pgdata = container_summary["storage_proof"]["effective_pgdata"]
                    if live_data_dir != expected_pgdata:
                        raise RestoreSafetyError(
                            f"Live PostgreSQL data_directory={live_data_dir!r} does not match container-verified "
                            f"PGDATA={expected_pgdata!r}; refusing unverified storage path.",
                            category="protected_target_violation",
                        )

                warnings.extend(
                    validate_pg_version_compatibility(
                        target_server_major=server_major,
                        target_server_version=str(ver_full),
                        pg_restore_major=tools.pg_restore_major,
                        psql_major=tools.psql_major,
                        expected_major=target.expected_pg_major,
                        manifest_postgres_version=manifest_postgres_version,
                    )
                )

                cur.execute(
                    """
                    SELECT rolsuper, rolcreatedb, rolcreaterole, rolcanlogin
                    FROM pg_roles
                    WHERE rolname = current_user;
                    """
                )
                role_row = cur.fetchone()
                if role_row is None:
                    raise RestoreCompatibilityError(
                        f"Restore admin user '{target.admin_user}' not found in pg_roles.",
                        category="insufficient_privileges",
                    )
                is_super, can_createdb, can_createrole, can_login = (bool(x) for x in role_row)
                if not can_login:
                    raise RestoreCompatibilityError(
                        f"Restore admin user '{target.admin_user}' lacks LOGIN attribute.",
                        category="insufficient_privileges",
                    )

                if target.apply_globals and not is_super:
                    raise RestoreCompatibilityError(
                        f"Applying cluster globals requires PostgreSQL superuser privileges; "
                        f"role '{target.admin_user}' has rolsuper=false.",
                        category="insufficient_privileges",
                    )
                if require_admin_privileges and not is_super:
                    raise RestoreCompatibilityError(
                        f"Restoring ownership, ACLs, and DDL on target cluster requires superuser privileges; "
                        f"role '{target.admin_user}' has rolsuper=false.",
                        category="insufficient_privileges",
                    )

                cur.execute(
                    """
                    SELECT datname
                    FROM pg_database
                    WHERE NOT datistemplate
                    ORDER BY datname;
                    """
                )
                cluster_dbs = [str(row[0]) for row in cur.fetchall()]
                target_exists = target.target_database in cluster_dbs

                if not target_exists:
                    if not target.create_target_db:
                        raise RestoreConfigError(
                            f"Target database '{target.target_database}' does not exist and create_target_db=False."
                        )
                    if not (is_super or can_createdb):
                        raise RestoreCompatibilityError(
                            f"Cannot create missing target database '{target.target_database}': "
                            f"role '{target.admin_user}' lacks CREATEDB/SUPERUSER.",
                            category="insufficient_privileges",
                        )
                elif not target.allow_existing_empty_db:
                    raise RestoreSafetyError(
                        f"Target database '{target.target_database}' already exists and allow_existing_empty_db=False.",
                        category="destination_not_empty",
                    )

                cur.execute(
                    """
                    SELECT rolname
                    FROM pg_roles
                    WHERE rolname NOT LIKE 'pg_%%'
                      AND rolname <> 'postgres'
                    ORDER BY rolname;
                    """
                )
                custom_roles = [str(row[0]) for row in cur.fetchall()]

                # Fail-closed disposable cluster verification on server side
                if target.disposable_isolation_required:
                    if target.approved_disposable_cluster_name is not None:
                        if server_cluster_name != target.approved_disposable_cluster_name:
                            raise RestoreSafetyError(
                                f"Server PostgreSQL cluster_name={server_cluster_name!r} does not match "
                                f"approved disposable marker {target.approved_disposable_cluster_name!r}; "
                                "refusing unverified target cluster.",
                                category="protected_target_violation",
                            )

                    unexpected_dbs = sorted(set(cluster_dbs) - {"postgres", target.target_database})
                    if unexpected_dbs:
                        raise RestoreSafetyError(
                            f"Target cluster contains pre-existing database(s) {unexpected_dbs}; "
                            "refusing cluster as unsafe/non-disposable.",
                            category="protected_target_violation",
                        )

                    prod_roles_found = sorted(set(custom_roles) & STREAMFORGE_PRODUCTION_ROLES)
                    if prod_roles_found or custom_roles:
                        raise RestoreSafetyError(
                            f"Target cluster already defines custom/StreamForge role(s) {prod_roles_found or custom_roles}; "
                            "disposable restore cluster must be freshly initialized with built-in roles only.",
                            category="protected_target_violation",
                        )

                    cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM pg_stat_activity
                        WHERE usename IN ('streamforge_writer', 'streamforge_reader', 'streamforge_backup', 'streamforge_backup_reader');
                        """
                    )
                    active_sf_sessions = int(cur.fetchone()[0])
                    if active_sf_sessions > 0:
                        raise RestoreSafetyError(
                            f"Detected {active_sf_sessions} active StreamForge runtime session(s) on target cluster; "
                            "refusing live StreamForge cluster.",
                            category="protected_target_violation",
                        )

                    cur.execute(
                        """
                        SELECT obj_kind, obj_name FROM (
                            SELECT 'subscription' AS obj_kind, subname::text AS obj_name FROM pg_subscription
                            UNION ALL
                            SELECT 'replication_origin', roname::text FROM pg_replication_origin
                            UNION ALL
                            SELECT 'replication_slot', (slot_name || ':' || COALESCE(slot_type, '')) FROM pg_replication_slots
                            UNION ALL
                            SELECT 'prepared_xact', gid::text FROM pg_prepared_xacts
                            UNION ALL
                            SELECT 'tablespace', spcname::text
                            FROM pg_tablespace
                            WHERE spcname NOT IN ('pg_default', 'pg_global')
                            UNION ALL
                            SELECT 'db_role_setting', (
                                COALESCE((SELECT d.datname::text FROM pg_database d WHERE d.oid = s.setdatabase), '<all_dbs>')
                                || ':' ||
                                CASE WHEN s.setrole = 0 THEN '<all_roles>' ELSE pg_get_userbyid(s.setrole)::text END
                            )
                            FROM pg_db_role_setting s
                            UNION ALL
                            SELECT 'parameter_acl', parname::text FROM pg_parameter_acl
                            UNION ALL
                            SELECT 'shseclabel', (provider || ':' || label) FROM pg_shseclabel
                            UNION ALL
                            SELECT 'shdescription', (
                                CASE
                                    WHEN sd.classoid = 'pg_database'::regclass
                                        THEN 'database:' || COALESCE(d.datname::text, sd.objoid::text) || ':' || LEFT(sd.description, 80)
                                    WHEN sd.classoid = 'pg_authid'::regclass
                                        THEN 'role:' || COALESCE(r.rolname::text, sd.objoid::text) || ':' || LEFT(sd.description, 80)
                                    WHEN sd.classoid = 'pg_tablespace'::regclass
                                        THEN 'tablespace:' || COALESCE(ts.spcname::text, sd.objoid::text) || ':' || LEFT(sd.description, 80)
                                    ELSE sd.classoid::regclass::text || ':' || sd.objoid::text || ':' || LEFT(sd.description, 80)
                                END
                            )
                            FROM pg_shdescription sd
                            LEFT JOIN pg_database d
                                   ON sd.classoid = 'pg_database'::regclass AND d.oid = sd.objoid
                            LEFT JOIN pg_authid r
                                   ON sd.classoid = 'pg_authid'::regclass AND r.oid = sd.objoid
                            LEFT JOIN pg_tablespace ts
                                   ON sd.classoid = 'pg_tablespace'::regclass AND ts.oid = sd.objoid
                            WHERE NOT (
                                sd.classoid = 'pg_database'::regclass
                                AND d.oid IS NOT NULL
                                AND d.oid < 16384
                                AND (
                                    (d.datname = 'postgres' AND sd.description = 'default administrative connection database')
                                    OR (d.datname = 'template0' AND sd.description = 'unmodifiable empty database')
                                    OR (d.datname = 'template1' AND sd.description = 'default template for new databases')
                                )
                            )
                        ) r
                        ORDER BY obj_kind, obj_name;
                        """
                    )
                    repl_rows = cur.fetchall()
                    if repl_rows:
                        repl_items = [f"{k}:{n}" for k, n in repl_rows]
                        raise RestoreSafetyError(
                            f"Target cluster contains active/residual replication state or non-fresh cluster objects {repl_items}; "
                            "refusing cluster as unsafe/non-fresh disposable target.",
                            category="protected_target_violation",
                        )
    except psycopg.Error as exc:
        raise _classify_psycopg_error(exc, target=target, stage="preflight maintenance connection") from exc

    existing_public_relations: list[str] = []
    existing_user_objects: list[str] = []
    audit_categories: dict[str, list[str]] = {}
    target_empty = True

    if target_exists:
        try:
            with psycopg.connect(
                **target.connect_kwargs(dbname=target.target_database),
                autocommit=True,
            ) as db_conn:
                with db_conn.cursor() as db_cur:
                    existing_public_relations, existing_user_objects, audit_categories = (
                        _audit_target_database_emptiness(db_cur)
                    )
        except psycopg.Error as exc:
            raise _classify_psycopg_error(exc, target=target, stage="target database inspection") from exc

        if existing_user_objects:
            target_empty = False
            raise RestoreSafetyError(
                f"Refusing to restore into non-empty database '{target.target_database}': "
                f"detected existing objects {existing_user_objects[:10]}.",
                category="destination_not_empty",
            )

    if not target.disposable_isolation_required:
        provenance_method = "disposable_isolation_disabled"
        verification_limits.append(
            "disposable_isolation_required=False: host/container disposable provenance not enforced."
        )
    elif container_summary is not None and target.approved_disposable_cluster_name is not None:
        provenance_method = "docker_container_and_network_inspect_plus_cluster_name_and_clean_cluster"
    else:
        provenance_method = "docker_container_and_network_inspect_plus_clean_cluster"
        verification_limits.append(
            "Verified Docker container mounts, AutoRemove/ephemeral storage, RestartPolicy=='no', full network metadata, "
            "and endpoint binding plus clean-cluster SQL checks; SQL cluster_name consistency check was not requested."
        )

    if target.apply_globals:
        warnings.append(
            "apply_globals=True: Day 15 globals backups intentionally omit role password hashes "
            "(--no-role-passwords); role credentials must be provisioned separately after recovery."
        )

    return RestorePreflightReport(
        target_host=target.host,
        target_port=target.port,
        target_database=target.target_database,
        maintenance_database=target.maintenance_db,
        admin_user=target.admin_user,
        server_version=str(ver_full),
        server_major=server_major,
        pg_restore_version=tools.pg_restore_version,
        pg_restore_major=tools.pg_restore_major,
        psql_version=tools.psql_version,
        psql_major=tools.psql_major,
        manifest_postgres_version=manifest_postgres_version,
        version_compatible=True,
        is_superuser=is_super,
        can_create_db=can_createdb,
        can_create_role=can_createrole,
        target_database_exists=target_exists,
        target_database_empty=target_empty,
        existing_public_relations=existing_public_relations,
        existing_user_objects=existing_user_objects,
        emptiness_audit_categories=audit_categories,
        emptiness_policy=EMPTY_TARGET_DATABASE_POLICY,
        existing_cluster_databases=cluster_dbs,
        existing_custom_roles=custom_roles,
        apply_globals=target.apply_globals,
        create_target_db=target.create_target_db,
        disposable_isolation_verified=target.disposable_isolation_required,
        disposable_provenance_method=provenance_method,
        disposable_cluster_name=server_cluster_name,
        disposable_container_summary=container_summary,
        verification_limits=verification_limits,
        temp_workspace_root=str(temp_root_resolved),
        temp_workspace_free_bytes=free_bytes,
        required_min_free_bytes=req_free,
        warnings=warnings,
    )


# ---------------------------------------------------------------------------
# M6.4.2 — Verified Generation Selection & Isolated Decryption Workspace
# ---------------------------------------------------------------------------

_PGDMP_MAGIC = b"PGDMP"
_ZERO_SCRUB_CHUNK_BYTES = 1024 * 1024
_SYSTEM_SID = "S-1-5-18"
PLAINTEXT_CLEANUP_SECURITY_MODEL: Mapping[str, Any] = MappingProxyType(
    {
        "cleanup_guarantee": (
            "Mandatory on every normal exit, caller exception, authentication/AEAD failure, limit breach, "
            "timeout, or signal interrupt: temporary plaintext files are overwritten in bounded 1 MiB zero chunks "
            "on a best-effort basis, unlinked, and workspace directories are removed without following symlinks."
        ),
        "unlink_independence": (
            "Unlinking plaintext files and removing workspace directories execute deterministically even if the "
            "best-effort zero-overwrite fails."
        ),
        "physical_erasure_non_guarantee": (
            "Best-effort overwriting + unlinking does NOT guarantee physical-media or forensic erasure due to "
            "SSD wear leveling, copy-on-write filesystems, storage snapshots / Volume Shadow Copies (VSS), "
            "filesystem journaling, and Windows NTFS resident small-file / delayed-allocation behavior."
        ),
        "staging_visibility": (
            "Artifacts stream into hidden staging filenames (.database.dump.part / .globals.sql.part) and are "
            "promoted atomically to final names only after AEAD, SHA-256, byte-count, and structural validation pass."
        ),
    }
)


def _win32_is_reparse_point(path: Path) -> bool:
    """Return True if path exists on Windows with FILE_ATTRIBUTE_REPARSE_POINT (symlink/junction)."""
    if os.name != "nt":
        return False
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.GetFileAttributesW.argtypes = [wintypes.LPCWSTR]
    k32.GetFileAttributesW.restype = wintypes.DWORD
    attrs = k32.GetFileAttributesW(str(path))
    invalid_attrs = 0xFFFFFFFF
    reparse_flag = 0x0400
    if attrs == invalid_attrs:
        return False
    return bool(attrs & reparse_flag)


def _is_symlink_or_reparse(path: Path) -> bool:
    """Return True if path is a POSIX symlink or Windows symlink/junction reparse point."""
    try:
        if os.path.islink(path):
            return True
    except OSError:
        return True
    return _win32_is_reparse_point(path)


def _win32_setup_api():
    """Return configured kernel32 and advapi32 WinDLL handles with 64-bit safe argtypes/restype."""
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    adv = ctypes.WinDLL("advapi32", use_last_error=True)

    k32.GetCurrentProcess.restype = wintypes.HANDLE
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    k32.CloseHandle.restype = wintypes.BOOL
    k32.LocalFree.argtypes = [ctypes.c_void_p]
    k32.LocalFree.restype = ctypes.c_void_p
    k32.GetFileType.argtypes = [wintypes.HANDLE]
    k32.GetFileType.restype = wintypes.DWORD
    k32.CreateDirectoryW.argtypes = [wintypes.LPCWSTR, ctypes.c_void_p]
    k32.CreateDirectoryW.restype = wintypes.BOOL
    k32.CreateFileW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    ]
    k32.CreateFileW.restype = wintypes.HANDLE

    adv.OpenProcessToken.argtypes = [wintypes.HANDLE, wintypes.DWORD, ctypes.POINTER(wintypes.HANDLE)]
    adv.OpenProcessToken.restype = wintypes.BOOL
    adv.GetTokenInformation.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    adv.GetTokenInformation.restype = wintypes.BOOL
    adv.ConvertSidToStringSidW.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR)]
    adv.ConvertSidToStringSidW.restype = wintypes.BOOL
    adv.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.c_void_p,
    ]
    adv.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wintypes.BOOL
    adv.GetNamedSecurityInfoW.argtypes = [
        wintypes.LPCWSTR,
        ctypes.c_int,
        wintypes.DWORD,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    adv.GetNamedSecurityInfoW.restype = wintypes.DWORD
    adv.GetSecurityDescriptorControl.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.WORD),
        ctypes.POINTER(wintypes.DWORD),
    ]
    adv.GetSecurityDescriptorControl.restype = wintypes.BOOL
    adv.GetSecurityDescriptorDacl.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.BOOL),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wintypes.BOOL),
    ]
    adv.GetSecurityDescriptorDacl.restype = wintypes.BOOL
    adv.GetAclInformation.argtypes = [ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.c_int]
    adv.GetAclInformation.restype = wintypes.BOOL
    adv.GetAce.argtypes = [ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p)]
    adv.GetAce.restype = wintypes.BOOL
    return k32, adv


def _win32_get_current_user_sid() -> str:
    """Query executing Windows process TokenUser SID strictly via Win32 advapi32."""
    k32, adv = _win32_setup_api()
    h_tok = wintypes.HANDLE()
    if not adv.OpenProcessToken(k32.GetCurrentProcess(), 0x0008, ctypes.byref(h_tok)):
        raise RestoreSafetyError(
            "Unable to query current Windows process token for workspace ACL enforcement.",
            category="protected_target_violation",
        )
    try:
        needed = wintypes.DWORD(0)
        adv.GetTokenInformation(h_tok, 1, None, 0, ctypes.byref(needed))
        if needed.value == 0:
            raise RestoreSafetyError(
                "Windows TokenUser query returned empty buffer size.",
                category="protected_target_violation",
            )
        buf = ctypes.create_string_buffer(needed.value)
        if not adv.GetTokenInformation(h_tok, 1, buf, needed, ctypes.byref(needed)):
            raise RestoreSafetyError(
                "Failed to read Windows TokenUser SID for workspace ACL enforcement.",
                category="protected_target_violation",
            )
        sid_ptr = ctypes.cast(buf, ctypes.POINTER(ctypes.c_void_p))[0]
        sid_w = wintypes.LPWSTR()
        if not adv.ConvertSidToStringSidW(sid_ptr, ctypes.byref(sid_w)):
            raise RestoreSafetyError(
                "Failed to convert Windows user SID to string form.",
                category="protected_target_violation",
            )
        try:
            if not sid_w.value or not sid_w.value.startswith("S-1-"):
                raise RestoreSafetyError(
                    f"Unexpected Windows user SID {sid_w.value!r}.",
                    category="protected_target_violation",
                )
            return sid_w.value
        finally:
            k32.LocalFree(sid_w)
    finally:
        k32.CloseHandle(h_tok)


class _WinSecurityAttributes(ctypes.Structure):
    if os.name == "nt":
        _fields_ = [
            ("nLength", wintypes.DWORD),
            ("lpSecurityDescriptor", ctypes.c_void_p),
            ("bInheritHandle", wintypes.BOOL),
        ]


class _WinAclSizeInfo(ctypes.Structure):
    if os.name == "nt":
        _fields_ = [
            ("AceCount", wintypes.DWORD),
            ("AclBytesInUse", wintypes.DWORD),
            ("AclBytesFree", wintypes.DWORD),
        ]


class _WinAceHeader(ctypes.Structure):
    if os.name == "nt":
        _fields_ = [
            ("AceType", ctypes.c_ubyte),
            ("AceFlags", ctypes.c_ubyte),
            ("AceSize", wintypes.WORD),
        ]


class _WinByHandleFileInfo(ctypes.Structure):
    if os.name == "nt":
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]


def verify_workspace_acl_strict(path: Path, *, is_dir: bool) -> dict[str, Any]:
    """Verify actual resulting filesystem security (POSIX 0700/0600 or Windows Protected NTFS DACL)."""
    if _is_symlink_or_reparse(path):
        raise RestoreSafetyError(
            f"Refusing symlink or reparse point in restore workspace: '{path}'.",
            category="protected_target_violation",
        )

    if os.name != "nt":
        st = os.lstat(path)
        if stat.S_ISLNK(st.st_mode):
            raise RestoreSafetyError(
                f"Refusing symlink in restore workspace: '{path}'.",
                category="protected_target_violation",
            )
        if is_dir and not stat.S_ISDIR(st.st_mode):
            raise RestoreSafetyError(
                f"Expected directory in restore workspace: '{path}'.",
                category="protected_target_violation",
            )
        if not is_dir and not stat.S_ISREG(st.st_mode):
            raise RestoreSafetyError(
                f"Expected regular file in restore workspace: '{path}'.",
                category="protected_target_violation",
            )
        expected_mode = 0o700 if is_dir else 0o600
        actual_mode = stat.S_IMODE(st.st_mode)
        if actual_mode != expected_mode:
            raise RestoreSafetyError(
                f"Restore workspace path '{path}' has unsafe POSIX mode {oct(actual_mode)}; expected {oct(expected_mode)}.",
                category="protected_target_violation",
            )
        if hasattr(os, "getuid") and st.st_uid != os.getuid():
            raise RestoreSafetyError(
                f"Restore workspace path '{path}' uid={st.st_uid} does not match executing uid={os.getuid()}.",
                category="protected_target_violation",
            )
        return {
            "platform": "posix",
            "mode": oct(actual_mode),
            "uid": getattr(st, "st_uid", None),
        }

    k32, adv = _win32_setup_api()
    user_sid = _win32_get_current_user_sid()
    allowed_sids = {user_sid, _SYSTEM_SID}
    p_dacl = ctypes.c_void_p()
    p_sd = ctypes.c_void_p()
    rc = adv.GetNamedSecurityInfoW(str(path), 1, 4, None, None, ctypes.byref(p_dacl), None, ctypes.byref(p_sd))
    if rc != 0:
        raise RestoreSafetyError(
            f"Unable to inspect NTFS DACL for '{path}' (Win32 error={rc}); failing closed.",
            category="protected_target_violation",
        )
    try:
        ctrl = wintypes.WORD(0)
        rev = wintypes.DWORD(0)
        if not adv.GetSecurityDescriptorControl(p_sd, ctypes.byref(ctrl), ctypes.byref(rev)):
            raise RestoreSafetyError(
                f"Unable to read Windows SecurityDescriptorControl for '{path}'.",
                category="protected_target_violation",
            )
        se_dacl_protected = 0x1000
        if not (ctrl.value & se_dacl_protected):
            raise RestoreSafetyError(
                f"Restore path '{path}' lacks SE_DACL_PROTECTED; inherited parent ACEs could expose plaintext.",
                category="protected_target_violation",
            )
        dacl_present = wintypes.BOOL(0)
        dacl_defaulted = wintypes.BOOL(0)
        p_dacl_check = ctypes.c_void_p()
        if not adv.GetSecurityDescriptorDacl(
            p_sd, ctypes.byref(dacl_present), ctypes.byref(p_dacl_check), ctypes.byref(dacl_defaulted)
        ) or not dacl_present.value or not p_dacl_check.value:
            raise RestoreSafetyError(
                f"Restore path '{path}' has missing or NULL NTFS DACL.",
                category="protected_target_violation",
            )

        acl_info = _WinAclSizeInfo()
        if not adv.GetAclInformation(p_dacl_check, ctypes.byref(acl_info), ctypes.sizeof(acl_info), 2):
            raise RestoreSafetyError(
                f"Unable to read NTFS ACL size info for '{path}'.",
                category="protected_target_violation",
            )

        observed_sids: list[str] = []
        user_seen = False
        inherited_ace_flag = 0x10
        for idx in range(acl_info.AceCount):
            p_ace = ctypes.c_void_p()
            if not adv.GetAce(p_dacl_check, idx, ctypes.byref(p_ace)):
                raise RestoreSafetyError(
                    f"Unable to read NTFS ACE[{idx}] on '{path}'.",
                    category="protected_target_violation",
                )
            hdr = _WinAceHeader.from_address(p_ace.value)
            if hdr.AceType != 0:
                raise RestoreSafetyError(
                    f"Unexpected non-allow ACE type {hdr.AceType} on '{path}'.",
                    category="protected_target_violation",
                )
            if hdr.AceFlags & inherited_ace_flag:
                raise RestoreSafetyError(
                    f"Inherited ACE detected on restore path '{path}'; refusing unprotected DACL.",
                    category="protected_target_violation",
                )
            sid_w = wintypes.LPWSTR()
            if not adv.ConvertSidToStringSidW(p_ace.value + 8, ctypes.byref(sid_w)):
                raise RestoreSafetyError(
                    f"Unable to decode ACE SID on '{path}'.",
                    category="protected_target_violation",
                )
            try:
                sid_str = str(sid_w.value)
            finally:
                k32.LocalFree(sid_w)
            if sid_str not in allowed_sids:
                raise RestoreSafetyError(
                    f"Unauthorized Windows principal SID {sid_str!r} in NTFS DACL on '{path}' "
                    f"(allowed={sorted(allowed_sids)}).",
                    category="protected_target_violation",
                )
            if sid_str == user_sid:
                user_seen = True
            if sid_str not in observed_sids:
                observed_sids.append(sid_str)

        if not user_seen:
            raise RestoreSafetyError(
                f"Executing user SID {user_sid!r} absent from NTFS DACL on '{path}'.",
                category="protected_target_violation",
            )
        return {
            "platform": "windows",
            "dacl_protected": True,
            "allowed_sids": observed_sids,
        }
    finally:
        k32.LocalFree(p_sd)


def _create_secured_workspace_dir(temp_root_resolved: Path, op_id: str) -> tuple[Path, dict[str, Any]]:
    """Atomically create an unpredictable workspace directory with OS-native restrictive permissions and verify it."""
    if _is_symlink_or_reparse(temp_root_resolved):
        raise RestoreSafetyError(
            f"Refusing symlink/reparse temp_root '{temp_root_resolved}'.",
            category="protected_target_violation",
        )
    ws_path = temp_root_resolved / f"sf_restore_{op_id}_{secrets.token_hex(4)}"

    if os.name != "nt":
        if not hasattr(os, "O_NOFOLLOW"):
            raise RestoreSafetyError(
                "POSIX os.O_NOFOLLOW is unavailable on this platform; failing closed.",
                category="protected_target_violation",
            )
        os.mkdir(ws_path, 0o700)
        try:
            os.chmod(ws_path, 0o700)
            acl_proof = verify_workspace_acl_strict(ws_path, is_dir=True)
        except Exception:
            try:
                secure_cleanup_decryption_workspace(ws_path, allowed_parent=temp_root_resolved)
            except Exception:
                pass
            raise
        return ws_path, acl_proof

    k32, adv = _win32_setup_api()
    user_sid = _win32_get_current_user_sid()
    sddl = f"D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)"
    p_sd = ctypes.c_void_p()
    if not adv.ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, 1, ctypes.byref(p_sd), None):
        raise RestoreSafetyError(
            "Failed to construct protected Windows SDDL for workspace directory.",
            category="protected_target_violation",
        )
    try:
        sa = _WinSecurityAttributes(
            nLength=ctypes.sizeof(_WinSecurityAttributes),
            lpSecurityDescriptor=p_sd.value,
            bInheritHandle=False,
        )
        if not k32.CreateDirectoryW(str(ws_path), ctypes.byref(sa)):
            err = ctypes.get_last_error()
            raise RestoreSafetyError(
                f"CreateDirectoryW with protected DACL failed for '{ws_path}' (Win32 error={err}).",
                category="protected_target_violation",
            )
    finally:
        k32.LocalFree(p_sd)

    try:
        acl_proof = verify_workspace_acl_strict(ws_path, is_dir=True)
    except Exception:
        try:
            secure_cleanup_decryption_workspace(ws_path, allowed_parent=temp_root_resolved)
        except Exception:
            pass
        raise
    return ws_path, acl_proof


def _open_new_nofollow_secure_file(dest_path: Path):
    """Create a brand-new 0600 / Protected-DACL file without following symlinks or reparse points."""
    if _is_symlink_or_reparse(dest_path.parent) or dest_path.exists() or _is_symlink_or_reparse(dest_path):
        raise RestoreSafetyError(
            f"Destination staging path already exists or parent is symlink/reparse: '{dest_path}'.",
            category="protected_target_violation",
        )

    if os.name != "nt":
        if not hasattr(os, "O_NOFOLLOW"):
            raise RestoreSafetyError(
                "POSIX os.O_NOFOLLOW is unavailable; refusing insecure plaintext creation.",
                category="protected_target_violation",
            )
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        fd = os.open(str(dest_path), flags, 0o600)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise RestoreSafetyError(
                    f"Opened destination descriptor is not a regular file: '{dest_path}'.",
                    category="protected_target_violation",
                )
            verify_workspace_acl_strict(dest_path, is_dir=False)
            return os.fdopen(fd, "wb")
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            raise

    k32, adv = _win32_setup_api()
    user_sid = _win32_get_current_user_sid()
    sddl = f"D:P(A;;FA;;;{user_sid})(A;;FA;;;SY)"
    p_sd = ctypes.c_void_p()
    if not adv.ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, 1, ctypes.byref(p_sd), None):
        raise RestoreSafetyError(
            "Failed to build protected Windows SDDL for plaintext staging file.",
            category="protected_target_violation",
        )
    handle = wintypes.HANDLE()
    try:
        sa = _WinSecurityAttributes(
            nLength=ctypes.sizeof(_WinSecurityAttributes),
            lpSecurityDescriptor=p_sd.value,
            bInheritHandle=False,
        )
        generic_write = 0x40000000
        create_new = 1
        file_attr_normal = 0x80
        file_flag_open_reparse_point = 0x00200000
        handle = k32.CreateFileW(
            str(dest_path),
            generic_write,
            0,  # exclusive share=0 during creation/write
            ctypes.byref(sa),
            create_new,
            file_attr_normal | file_flag_open_reparse_point,
            None,
        )
    finally:
        k32.LocalFree(p_sd)

    invalid_handle = wintypes.HANDLE(-1).value
    if handle == invalid_handle or not handle:
        err = ctypes.get_last_error()
        raise RestoreSafetyError(
            f"CreateFileW(CREATE_NEW | OPEN_REPARSE_POINT) failed for '{dest_path}' (Win32 error={err}).",
            category="protected_target_violation",
        )

    file_type_disk = 1
    if k32.GetFileType(handle) != file_type_disk:
        k32.CloseHandle(handle)
        raise RestoreSafetyError(
            f"Refusing non-disk handle created at '{dest_path}'.",
            category="protected_target_violation",
        )

    fd = msvcrt.open_osfhandle(int(handle), os.O_WRONLY | os.O_BINARY)
    fh = os.fdopen(fd, "wb")
    try:
        verify_workspace_acl_strict(dest_path, is_dir=False)
        return fh
    except Exception:
        try:
            fh.close()
        except OSError:
            pass
        raise


def _open_existing_nofollow_fd(file_path: Path, *, write: bool) -> int:
    """Open an existing regular file without following POSIX symlinks or Windows reparse points."""
    if _is_symlink_or_reparse(file_path):
        raise RestoreSafetyError(
            f"Refusing symlink/reparse open of '{file_path}'.",
            category="protected_target_violation",
        )
    if os.name != "nt":
        if not hasattr(os, "O_NOFOLLOW"):
            raise RestoreSafetyError(
                "POSIX os.O_NOFOLLOW is unavailable; failing closed.",
                category="protected_target_violation",
            )
        mode_flag = os.O_WRONLY if write else os.O_RDONLY
        fd = os.open(str(file_path), mode_flag | os.O_NOFOLLOW)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise RestoreSafetyError(
                    f"Refusing non-regular file '{file_path}'.",
                    category="protected_target_violation",
                )
            return fd
        except Exception:
            os.close(fd)
            raise

    k32, _adv = _win32_setup_api()
    k32.GetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.POINTER(_WinByHandleFileInfo)]
    k32.GetFileInformationByHandle.restype = wintypes.BOOL

    access = 0x40000000 if write else 0x80000000
    share_mode = 0 if write else 1
    open_existing = 3
    file_flag_open_reparse_point = 0x00200000
    handle = k32.CreateFileW(
        str(file_path),
        access,
        share_mode,
        None,
        open_existing,
        file_flag_open_reparse_point,
        None,
    )
    invalid_handle = wintypes.HANDLE(-1).value
    if handle == invalid_handle or not handle:
        err = ctypes.get_last_error()
        raise OSError(f"Win32 CreateFileW open failed for '{file_path}' (error={err}).")

    info = _WinByHandleFileInfo()
    if not k32.GetFileInformationByHandle(handle, ctypes.byref(info)):
        k32.CloseHandle(handle)
        raise OSError(f"GetFileInformationByHandle failed for '{file_path}'.")
    reparse_flag = 0x0400
    dir_flag = 0x0010
    if info.dwFileAttributes & (reparse_flag | dir_flag):
        k32.CloseHandle(handle)
        raise RestoreSafetyError(
            f"Refusing Windows reparse point / directory handle at '{file_path}'.",
            category="protected_target_violation",
        )
    osf_flags = (os.O_WRONLY if write else os.O_RDONLY) | os.O_BINARY
    return msvcrt.open_osfhandle(int(handle), osf_flags)


def _compute_file_sha256_nofollow(path: Path) -> tuple[str, int]:
    """Compute SHA-256 and byte length over bounded 1 MiB chunks without following symlinks/reparse points."""
    fd = _open_existing_nofollow_fd(path, write=False)
    hasher = hashlib.sha256()
    total = 0
    with os.fdopen(fd, "rb") as fh:
        while True:
            chunk = fh.read(_ZERO_SCRUB_CHUNK_BYTES)
            if not chunk:
                break
            hasher.update(chunk)
            total += len(chunk)
    return hasher.hexdigest(), total


@dataclass(frozen=True)
class DecryptedRestoreArtifact:
    """Metadata and integrity measurements for a decrypted backup artifact inside the temporary workspace."""

    artifact_role: str
    artifact_id: str
    key_id: str
    source_encrypted_path: Path
    source_sidecar_path: Path
    plaintext_path: Path
    encrypted_size_bytes: int
    plaintext_size_bytes: int
    ciphertext_sha256: str
    plaintext_sha256: str
    chunk_count: int
    duration_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact_role": self.artifact_role,
            "artifact_id": self.artifact_id,
            "key_id": self.key_id,
            "source_encrypted_path": str(self.source_encrypted_path),
            "source_sidecar_path": str(self.source_sidecar_path),
            "plaintext_path": str(self.plaintext_path),
            "encrypted_size_bytes": self.encrypted_size_bytes,
            "plaintext_size_bytes": self.plaintext_size_bytes,
            "ciphertext_sha256": self.ciphertext_sha256,
            "plaintext_sha256": self.plaintext_sha256,
            "chunk_count": self.chunk_count,
            "duration_seconds": self.duration_seconds,
        }


@dataclass
class DecryptedWorkspaceBundle:
    """Isolated temporary workspace containing authenticated plaintext restore artifacts (M6.4.2)."""

    operation_id: str
    backup_id: str
    backup_root: Path
    generation_dir: Path
    workspace_root: Path
    workspace_dir: Path
    manifest_postgres_version: str
    manifest_created_at_utc: str
    manifest_key_id: str
    database_dump: DecryptedRestoreArtifact
    globals_dump: DecryptedRestoreArtifact
    globals_structural_summary: dict[str, Any]
    dump_header_magic_verified: bool
    acl_security_proof: dict[str, Any]
    limits_enforced: dict[str, int]
    keyring_source: str
    verified_at_utc: str
    duration_seconds: float
    cleaned_up: bool = False
    cleanup_error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "operation_id": self.operation_id,
            "backup_id": self.backup_id,
            "backup_root": str(self.backup_root),
            "generation_dir": str(self.generation_dir),
            "workspace_root": str(self.workspace_root),
            "workspace_dir": str(self.workspace_dir),
            "manifest_postgres_version": self.manifest_postgres_version,
            "manifest_created_at_utc": self.manifest_created_at_utc,
            "manifest_key_id": self.manifest_key_id,
            "database_dump": self.database_dump.to_dict(),
            "globals_dump": self.globals_dump.to_dict(),
            "globals_structural_summary": self.globals_structural_summary,
            "dump_header_magic_verified": self.dump_header_magic_verified,
            "acl_security_proof": self.acl_security_proof,
            "limits_enforced": self.limits_enforced,
            "keyring_source": self.keyring_source,
            "verified_at_utc": self.verified_at_utc,
            "duration_seconds": self.duration_seconds,
            "cleaned_up": self.cleaned_up,
            "cleanup_error": self.cleanup_error,
        }


def _select_generation_directory(
    canonical_root: Path,
    *,
    backup_id: Optional[str] = None,
) -> Path:
    """Resolve target generation directory inside canonical_root without following symlinks."""
    if not canonical_root.exists() or os.path.islink(canonical_root) or not canonical_root.is_dir():
        raise RestoreArtifactError(
            f"Backup root directory does not exist or is invalid: '{canonical_root}'.",
            category="corrupted_artifact",
        )

    if backup_id is not None:
        clean_id = validate_requested_backup_id(backup_id)
        candidate = canonical_root / clean_id
        if os.path.islink(candidate):
            raise RestoreSafetyError(
                f"Refusing symlinked backup generation directory '{clean_id}'.",
                category="protected_target_violation",
            )
        if not candidate.exists() or not candidate.is_dir():
            raise RestoreArtifactError(
                f"Requested backup generation '{clean_id}' does not exist in '{canonical_root}'.",
                category="corrupted_artifact",
            )
    else:
        completed: list[Path] = []
        with os.scandir(canonical_root) as it:
            for entry in sorted(it, key=lambda e: e.name):
                if entry.name in (LOCK_FILENAME, STAGING_DIRNAME, QUARANTINE_DIRNAME):
                    continue
                candidate_entry = canonical_root / entry.name
                if entry.is_symlink():
                    raise RestoreSafetyError(
                        f"Refusing symlinked entry '{entry.name}' in backup root '{canonical_root}'.",
                        category="protected_target_violation",
                    )
                if entry.is_dir(follow_symlinks=False):
                    if (candidate_entry / ".in_progress.json").exists():
                        continue
                    completed.append(candidate_entry)
        if not completed:
            raise RestoreArtifactError(
                f"No completed backup generations found in '{canonical_root}'.",
                category="corrupted_artifact",
            )
        # Lexicographically newest generation ID (streamforge_YYYYMMDDTHHMMSSZ_*); fail closed if corrupt.
        candidate = completed[-1]

    resolved_gen = _resolve_canonical_path(candidate, label="backup generation directory")
    if resolved_gen.parent != canonical_root or not _is_within(resolved_gen, canonical_root):
        raise RestoreSafetyError(
            f"Backup generation path escapes backup root: '{resolved_gen}'.",
            category="protected_target_violation",
        )
    nested_sym = _contains_symlink_descendant(resolved_gen)
    if nested_sym is not None:
        raise RestoreSafetyError(
            f"Refusing symlink inside backup generation directory: '{nested_sym.name}'.",
            category="protected_target_violation",
        )
    if (resolved_gen / ".in_progress.json").exists():
        raise RestoreArtifactError(
            f"Backup generation '{resolved_gen.name}' is incomplete (.in_progress.json present).",
            category="corrupted_artifact",
        )
    return resolved_gen


def _verify_generation_manifest_and_ciphertext(
    resolved_gen: Path,
    *,
    keyring: BackupKeyring,
    expected_backup_id: Optional[str] = None,
    expected_pg_major: Optional[int] = DEFAULT_PG_MAJOR,
) -> dict[str, Any]:
    """Authenticate manifest HMAC, check absent legacy plaintext files, and verify sidecars + ciphertext SHA-256."""
    manifest_path = resolved_gen / "manifest.json"
    if os.path.islink(manifest_path) or not manifest_path.is_file():
        raise RestoreArtifactError(
            f"Missing or symlinked manifest.json in generation '{resolved_gen.name}'.",
            category="manifest_error",
        )
    try:
        raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RestoreArtifactError(
            f"Failed to read/parse manifest.json in '{resolved_gen.name}': {type(exc).__name__}",
            category="manifest_error",
        ) from exc

    manifest = verify_manifest_dict(
        raw_manifest,
        keyring=keyring,
        expected_backup_id=expected_backup_id,
    )
    b_id = str(manifest["backup_id"])

    manifest_pg_ver = str(manifest.get("postgres_version") or "").strip()
    if expected_pg_major is not None:
        manifest_pg_major, _ = parse_postgres_version_string(manifest_pg_ver)
        if manifest_pg_major != expected_pg_major:
            raise RestoreCompatibilityError(
                f"Backup manifest PostgreSQL major version {manifest_pg_major} "
                f"('{manifest_pg_ver}') does not match expected PostgreSQL {expected_pg_major}.",
                category="version_incompatible",
            )

    for forbidden_plain in (f"{b_id}.dump", f"{b_id}.globals.sql", "database.dump", "globals.sql"):
        if (resolved_gen / forbidden_plain).exists():
            raise RestoreSafetyError(
                f"Forbidden unencrypted plaintext file '{forbidden_plain}' found inside backup generation '{b_id}'.",
                category="protected_target_violation",
            )

    artifacts = manifest["artifacts"]
    for role_key in ("database_dump", "globals_dump"):
        meta = artifacts[role_key]
        enc_name = str(meta["filename"])
        sidecar_name = str(meta["checksum_file"])
        if Path(enc_name).name != enc_name or Path(sidecar_name).name != sidecar_name:
            raise RestoreArtifactError(
                f"Manifest artifact filename contains unsafe path components: {enc_name!r} / {sidecar_name!r}.",
                category="manifest_error",
            )
        enc_path = resolved_gen / enc_name
        sidecar_path = resolved_gen / sidecar_name
        if os.path.islink(enc_path) or not enc_path.is_file():
            raise RestoreArtifactError(
                f"Missing or symlinked encrypted artifact '{enc_name}'.",
                category="corrupted_artifact",
            )
        if os.path.islink(sidecar_path) or not sidecar_path.is_file():
            raise RestoreArtifactError(
                f"Missing or symlinked checksum sidecar '{sidecar_name}'.",
                category="corrupted_artifact",
            )

        sidecar_hex = parse_sha256_sidecar(sidecar_path, expected_filename=enc_name)
        if not hmac.compare_digest(sidecar_hex, meta["ciphertext_sha256"]):
            raise RestoreArtifactError(
                f"Sidecar SHA-256 mismatch for '{enc_name}' against manifest ciphertext_sha256.",
                category="corrupted_artifact",
            )

        actual_ct_sha, actual_ct_size = compute_file_sha256(enc_path)
        if actual_ct_size != meta["size_bytes"] or not hmac.compare_digest(
            actual_ct_sha, meta["ciphertext_sha256"]
        ):
            raise RestoreArtifactError(
                f"Encrypted artifact '{enc_name}' failed byte-size ({actual_ct_size} vs {meta['size_bytes']}) "
                "or SHA-256 verification.",
                category="corrupted_artifact",
            )

    return manifest


def _scrub_file_zero_bounded(file_path: Path) -> None:
    """Best-effort bounded zero-overwrite of a regular non-symlink plaintext file before unlinking.

    NOTE: Best-effort overwriting followed by unlinking does NOT guarantee physical-media or forensic
    erasure on SSDs (wear leveling), copy-on-write filesystems, storage snapshots, journaled filesystems,
    or Windows NTFS resident/delayed-allocation storage. Callers MUST unlink even if overwrite fails.
    """
    st = os.lstat(file_path)
    if _is_symlink_or_reparse(file_path) or not stat.S_ISREG(st.st_mode):
        raise RestoreSafetyError(
            f"Refusing scrub of non-regular/symlink/reparse path '{file_path}'.",
            category="protected_target_violation",
        )
    remaining = int(st.st_size)
    if remaining > 0:
        zero_buf = b"\x00" * min(_ZERO_SCRUB_CHUNK_BYTES, remaining)
        fd = _open_existing_nofollow_fd(file_path, write=True)
        try:
            while remaining > 0:
                to_write = min(len(zero_buf), remaining)
                written = os.write(fd, zero_buf[:to_write] if to_write < len(zero_buf) else zero_buf)
                if written <= 0:
                    break
                remaining -= written
            _fsync_file_fd(fd)
        finally:
            os.close(fd)


def _unlink_symlink_or_reparse_entry(entry_path: Path) -> None:
    """Remove a symlink or Windows directory junction link ITSELF without touching its target."""
    if os.path.islink(entry_path):
        try:
            os.unlink(entry_path)
        except OSError:
            if entry_path.is_dir(follow_symlinks=False):
                os.rmdir(entry_path)
            else:
                raise
        return
    if os.name == "nt" and _win32_is_reparse_point(entry_path):
        try:
            os.rmdir(entry_path)
        except OSError:
            os.unlink(entry_path)
        return
    raise RestoreSafetyError(
        f"Expected symlink or reparse entry at '{entry_path}'.",
        category="protected_target_violation",
    )


def secure_cleanup_decryption_workspace(
    workspace_dir: Path,
    *,
    allowed_parent: Path,
) -> None:
    """Best-effort scrub and mandatory symlink-safe removal of workspace_dir strictly inside allowed_parent.

    - Aborts if workspace_dir itself is a symlink/reparse point or escapes allowed_parent.
    - Unlinks symlinks/junctions encountered INSIDE workspace_dir without following or altering targets.
    - Best-effort overwrites regular files with zeros in bounded 1 MiB chunks, then unlinks even if overwrite fails.
    - Never deletes siblings, caller directories, or anything outside allowed_parent.
    """
    resolved_parent = validate_protected_path_isolated(
        allowed_parent,
        label="restore workspace parent",
    )
    if _is_symlink_or_reparse(workspace_dir):
        raise RestoreSafetyError(
            f"Refusing cleanup of symlinked/reparse restore workspace root '{workspace_dir}'.",
            category="protected_target_violation",
        )
    try:
        os.lstat(workspace_dir)
    except FileNotFoundError:
        return
    resolved_ws = _resolve_canonical_path(workspace_dir, label="restore workspace directory")
    if resolved_ws.parent != resolved_parent or not _is_within(resolved_ws, resolved_parent):
        raise RestoreSafetyError(
            f"Refusing cleanup outside verified temp_root '{resolved_parent}': '{resolved_ws}'.",
            category="protected_target_violation",
        )
    if resolved_ws in (resolved_parent, resolved_parent.parent):
        raise RestoreSafetyError(
            f"Refusing deletion of parent directory '{resolved_ws}'.",
            category="protected_target_violation",
        )

    subdirs_postorder: list[Path] = []
    walk_stack: list[tuple[Path, bool, int]] = [(resolved_ws, False, 0)]
    while walk_stack:
        cur, expanded, depth = walk_stack.pop()
        if depth > 16:
            raise RestoreSafetyError(
                f"Restore workspace nesting depth exceeded safe limit at '{cur}'.",
                category="protected_target_violation",
            )
        if _is_symlink_or_reparse(cur):
            _unlink_symlink_or_reparse_entry(cur)
            continue
        cur_resolved = _resolve_canonical_path(cur, label="workspace subdirectory")
        if cur_resolved != resolved_ws and not _is_within(cur_resolved, resolved_ws):
            raise RestoreSafetyError(
                f"Workspace traversal containment violation: '{cur_resolved}' escaped '{resolved_ws}'.",
                category="protected_target_violation",
            )
        if expanded:
            subdirs_postorder.append(cur)
            continue
        walk_stack.append((cur, True, depth))
        with os.scandir(cur) as it:
            for entry in it:
                ep = Path(entry.path)
                if entry.is_symlink() or _win32_is_reparse_point(ep):
                    _unlink_symlink_or_reparse_entry(ep)
                elif entry.is_dir(follow_symlinks=False):
                    walk_stack.append((ep, False, depth + 1))
                else:
                    try:
                        _scrub_file_zero_bounded(ep)
                    except (OSError, RestoreError):
                        pass
                    os.unlink(ep)

    for subdir in subdirs_postorder:
        os.rmdir(subdir)
    fsync_dir(resolved_parent)


def _check_restore_deadline(
    deadline_mono: Optional[float],
    interrupted_signal: Optional[list[int]] = None,
) -> None:
    if interrupted_signal and interrupted_signal[0] != 0:
        raise RestoreError(
            f"Restore workspace preparation interrupted by signal {interrupted_signal[0]}.",
            category="process_interrupted",
        )
    if deadline_mono is not None and time.monotonic() > deadline_mono:
        raise RestoreTimeoutError("Restore workspace decryption exceeded configured timeout.")


def _stream_decrypt_artifact_to_file(
    *,
    role_key: str,
    meta: Mapping[str, Any],
    generation_dir: Path,
    dest_path: Path,
    keyring: BackupKeyring,
    backup_id: str,
    max_artifact_plaintext_bytes: int,
    max_total_plaintext_bytes: int,
    prior_plaintext_bytes: int = 0,
    deadline_mono: Optional[float] = None,
    interrupted_signal: Optional[list[int]] = None,
) -> tuple[DecryptedRestoreArtifact, bool, Optional[dict[str, Any]], dict[str, Any]]:
    """Stream-decrypt one verified .sfbkpenc artifact via hidden .part staging under strict limits and DACL/0600."""
    enc_path = generation_dir / str(meta["filename"])
    sidecar_path = generation_dir / str(meta["checksum_file"])
    declared_pt_bytes = int(meta["plaintext_size_bytes"])
    staging_path = dest_path.parent / f".{dest_path.name}.part"
    started = time.monotonic()

    _check_restore_deadline(deadline_mono, interrupted_signal)
    if _is_symlink_or_reparse(dest_path) or dest_path.exists():
        raise RestoreSafetyError(
            f"Destination final path already exists or is a symlink/reparse point: '{dest_path}'.",
            category="protected_target_violation",
        )

    fh = _open_new_nofollow_secure_file(staging_path)
    pgdmp_head = bytearray()
    globals_validator = StreamingGlobalsStructuralValidator() if role_key == "globals_dump" else None
    written_total = 0

    def _sink(chunk: bytes) -> None:
        nonlocal written_total
        _check_restore_deadline(deadline_mono, interrupted_signal)
        next_written = written_total + len(chunk)
        if next_written > max_artifact_plaintext_bytes:
            raise RestoreArtifactError(
                f"Runtime decrypted '{role_key}' stream size ({next_written} bytes) exceeded configured "
                f"limit ({max_artifact_plaintext_bytes} bytes).",
                category="plaintext_limit_exceeded",
            )
        if prior_plaintext_bytes + next_written > max_total_plaintext_bytes:
            raise RestoreArtifactError(
                f"Runtime combined plaintext size ({prior_plaintext_bytes + next_written} bytes) exceeded "
                f"configured total limit ({max_total_plaintext_bytes} bytes).",
                category="plaintext_limit_exceeded",
            )
        if next_written > declared_pt_bytes:
            raise RestoreArtifactError(
                f"Runtime decrypted '{role_key}' stream size ({next_written} bytes) exceeded manifest "
                f"plaintext_size_bytes ({declared_pt_bytes} bytes).",
                category="corrupted_artifact",
            )
        if role_key == "database_dump" and len(pgdmp_head) < len(_PGDMP_MAGIC):
            needed = len(_PGDMP_MAGIC) - len(pgdmp_head)
            pgdmp_head.extend(chunk[:needed])
        if globals_validator is not None:
            globals_validator.feed(chunk)
        try:
            fh.write(chunk)
            written_total = next_written
        except OSError as exc:
            if exc.errno == errno.ENOSPC or "no space left on device" in str(exc).lower():
                raise RestoreDiskSpaceError(
                    f"Insufficient free disk space writing decrypted '{role_key}' to '{staging_path}'."
                ) from exc
            raise

    try:
        dec_stats = decrypt_file(
            enc_path,
            keyring=keyring,
            expected_backup_id=backup_id,
            expected_artifact_id=str(meta["artifact_id"]),
            expected_key_id=str(meta["key_id"]),
            plaintext_sink=_sink,
        )
        _check_restore_deadline(deadline_mono, interrupted_signal)
        fh.flush()
        _fsync_file_fd(fh.fileno())
    finally:
        try:
            fh.close()
        except OSError:
            pass

    if dec_stats.plaintext_size_bytes != declared_pt_bytes or written_total != declared_pt_bytes:
        raise RestoreArtifactError(
            f"Decrypted '{role_key}' byte size mismatch: wrote {written_total}, expected {declared_pt_bytes}.",
            category="corrupted_artifact",
        )
    if dec_stats.chunk_count != int(meta["chunk_count"]):
        raise RestoreArtifactError(
            f"Decrypted '{role_key}' chunk count mismatch: got {dec_stats.chunk_count}, expected {meta['chunk_count']}.",
            category="corrupted_artifact",
        )
    if not hmac.compare_digest(dec_stats.plaintext_sha256, str(meta["plaintext_sha256"])):
        raise RestoreArtifactError(
            f"Decrypted '{role_key}' plaintext SHA-256 mismatch against manifest.",
            category="corrupted_artifact",
        )

    # Independent bounded-chunk no-follow verification on written staging file before atomic promotion
    disk_sha256, disk_size = _compute_file_sha256_nofollow(staging_path)
    if disk_size != declared_pt_bytes or not hmac.compare_digest(
        disk_sha256, str(meta["plaintext_sha256"])
    ):
        raise RestoreArtifactError(
            f"On-disk plaintext '{role_key}' failed post-write SHA-256 verification.",
            category="corrupted_artifact",
        )

    header_ok = True
    globals_summary: Optional[dict[str, Any]] = None
    if role_key == "database_dump":
        header_ok = bytes(pgdmp_head[: len(_PGDMP_MAGIC)]) == _PGDMP_MAGIC
        if not header_ok:
            raise RestoreArtifactError(
                f"Decrypted database dump '{meta['filename']}' lacks PostgreSQL custom-format 'PGDMP' header.",
                category="corrupted_artifact",
            )
    elif globals_validator is not None:
        globals_summary = globals_validator.finalize()

    # Promote verified staging file atomically so partial plaintext NEVER exists at final filename
    if _is_symlink_or_reparse(staging_path) or _is_symlink_or_reparse(dest_path) or dest_path.exists():
        raise RestoreSafetyError(
            f"Refusing unsafe final artifact promotion for '{dest_path}'.",
            category="protected_target_violation",
        )
    os.replace(staging_path, dest_path)
    fsync_dir(dest_path.parent)
    file_acl_proof = verify_workspace_acl_strict(dest_path, is_dir=False)

    artifact = DecryptedRestoreArtifact(
        artifact_role=role_key,
        artifact_id=str(meta["artifact_id"]),
        key_id=str(meta["key_id"]),
        source_encrypted_path=enc_path,
        source_sidecar_path=sidecar_path,
        plaintext_path=dest_path,
        encrypted_size_bytes=int(meta["size_bytes"]),
        plaintext_size_bytes=disk_size,
        ciphertext_sha256=str(meta["ciphertext_sha256"]),
        plaintext_sha256=disk_sha256,
        chunk_count=int(meta["chunk_count"]),
        duration_seconds=round(time.monotonic() - started, 4),
    )
    return artifact, header_ok, globals_summary, file_acl_proof


@contextmanager
def isolated_restore_decryption_workspace(
    backup_root: str | Path,
    *,
    backup_id: Optional[str] = None,
    temp_root: Optional[str | Path] = None,
    keyring_file: Optional[str | Path] = None,
    keyring: Optional[BackupKeyring] = None,
    expected_pg_major: Optional[int] = DEFAULT_PG_MAJOR,
    min_free_bytes: int = 0,
    max_database_plaintext_bytes: int = DEFAULT_MAX_DB_PLAINTEXT_BYTES,
    max_globals_plaintext_bytes: int = DEFAULT_MAX_GLOBALS_PLAINTEXT_BYTES,
    max_total_plaintext_bytes: int = DEFAULT_MAX_TOTAL_PLAINTEXT_BYTES,
    timeout_seconds: Optional[float] = None,
) -> Iterator[DecryptedWorkspaceBundle]:
    """Authenticate and stream-decrypt a backup generation into an ACL-verified workspace with mandatory cleanup."""
    if timeout_seconds is not None and (
        isinstance(timeout_seconds, bool) or float(timeout_seconds) <= 0
    ):
        raise RestoreConfigError(f"timeout_seconds must be > 0, got {timeout_seconds!r}.")
    for limit_name, limit_val in (
        ("max_database_plaintext_bytes", max_database_plaintext_bytes),
        ("max_globals_plaintext_bytes", max_globals_plaintext_bytes),
        ("max_total_plaintext_bytes", max_total_plaintext_bytes),
    ):
        if isinstance(limit_val, bool) or not isinstance(limit_val, int) or limit_val <= 0:
            raise RestoreConfigError(f"{limit_name} must be a positive integer (> 0), got {limit_val!r}.")

    started = time.monotonic()
    deadline_mono = started + float(timeout_seconds) if timeout_seconds is not None else None
    canonical_root = validate_backup_destination(backup_root)

    if keyring is not None:
        resolved_keyring = keyring
    else:
        resolved_keyring = load_backup_keyring(keyring_file, backup_root=canonical_root)

    secrets_for_scrub = resolved_keyring.secret_values_for_redaction()
    temp_root_resolved, _ = validate_restore_temp_root(
        temp_root,
        backup_root=canonical_root,
        min_free_bytes=max(0, int(min_free_bytes)),
    )

    interrupted_signal = [0]
    in_main_thread = threading.current_thread() is threading.main_thread()
    previous_handlers: dict[int, Any] = {}

    def _handle_signal(signum: int, _frame: Any) -> None:
        interrupted_signal[0] = signum
        raise RestoreError(
            f"Restore decryption workspace interrupted by signal {signum}.",
            category="process_interrupted",
        )

    if in_main_thread:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig_obj = getattr(signal, sig_name, None)
            if sig_obj is not None:
                try:
                    previous_handlers[sig_obj] = signal.getsignal(sig_obj)
                    signal.signal(sig_obj, _handle_signal)
                except (OSError, ValueError):
                    pass

    op_id = secrets.token_hex(8)
    workspace_dir: Optional[Path] = None
    bundle: Optional[DecryptedWorkspaceBundle] = None

    try:
        try:
            with shared_backup_lock(
                canonical_root,
                operation="restore_decrypt",
                create_if_missing=False,
            ):
                _check_restore_deadline(deadline_mono, interrupted_signal)
                resolved_gen = _select_generation_directory(canonical_root, backup_id=backup_id)
                manifest = _verify_generation_manifest_and_ciphertext(
                    resolved_gen,
                    keyring=resolved_keyring,
                    expected_backup_id=backup_id,
                    expected_pg_major=expected_pg_major,
                )
                resolved_backup_id = str(manifest["backup_id"])
                artifacts = manifest["artifacts"]
                db_decl_bytes = int(artifacts["database_dump"]["plaintext_size_bytes"])
                glob_decl_bytes = int(artifacts["globals_dump"]["plaintext_size_bytes"])
                required_plaintext = db_decl_bytes + glob_decl_bytes

                if db_decl_bytes < 0 or db_decl_bytes > max_database_plaintext_bytes:
                    raise RestoreArtifactError(
                        f"Manifest database_dump plaintext_size_bytes={db_decl_bytes} exceeds configured "
                        f"max_database_plaintext_bytes={max_database_plaintext_bytes}.",
                        category="plaintext_limit_exceeded",
                    )
                if glob_decl_bytes < 0 or glob_decl_bytes > max_globals_plaintext_bytes:
                    raise RestoreArtifactError(
                        f"Manifest globals_dump plaintext_size_bytes={glob_decl_bytes} exceeds configured "
                        f"max_globals_plaintext_bytes={max_globals_plaintext_bytes}.",
                        category="plaintext_limit_exceeded",
                    )
                if required_plaintext > max_total_plaintext_bytes:
                    raise RestoreArtifactError(
                        f"Manifest combined plaintext size ({required_plaintext} bytes) exceeds configured "
                        f"max_total_plaintext_bytes={max_total_plaintext_bytes}.",
                        category="plaintext_limit_exceeded",
                    )

                temp_root_resolved, _ = validate_restore_temp_root(
                    temp_root_resolved,
                    backup_root=canonical_root,
                    min_free_bytes=max(int(min_free_bytes), required_plaintext),
                )

                temp_root_resolved.mkdir(parents=True, exist_ok=True)
                workspace_dir, dir_acl_proof = _create_secured_workspace_dir(temp_root_resolved, op_id)

                db_artifact, pgdmp_ok, _, db_acl_proof = _stream_decrypt_artifact_to_file(
                    role_key="database_dump",
                    meta=artifacts["database_dump"],
                    generation_dir=resolved_gen,
                    dest_path=workspace_dir / "database.dump",
                    keyring=resolved_keyring,
                    backup_id=resolved_backup_id,
                    max_artifact_plaintext_bytes=max_database_plaintext_bytes,
                    max_total_plaintext_bytes=max_total_plaintext_bytes,
                    prior_plaintext_bytes=0,
                    deadline_mono=deadline_mono,
                    interrupted_signal=interrupted_signal,
                )
                globals_artifact, _, globals_summary, globals_acl_proof = _stream_decrypt_artifact_to_file(
                    role_key="globals_dump",
                    meta=artifacts["globals_dump"],
                    generation_dir=resolved_gen,
                    dest_path=workspace_dir / "globals.sql",
                    keyring=resolved_keyring,
                    backup_id=resolved_backup_id,
                    max_artifact_plaintext_bytes=max_globals_plaintext_bytes,
                    max_total_plaintext_bytes=max_total_plaintext_bytes,
                    prior_plaintext_bytes=db_artifact.plaintext_size_bytes,
                    deadline_mono=deadline_mono,
                    interrupted_signal=interrupted_signal,
                )
        except Exception as exc:
            if not isinstance(exc, (RestoreError, BackupError)):
                raise RestoreExecutionError(
                    redact_restore_secrets(f"Decryption workspace failure: {exc}", extra_secrets=secrets_for_scrub),
                    category="unexpected_error",
                ) from exc
            scrubbed = redact_restore_secrets(str(exc), extra_secrets=secrets_for_scrub)
            if scrubbed != str(exc):
                cls = type(exc)
                if issubclass(cls, RestoreError):
                    raise cls(scrubbed, category=exc.category) from exc
            raise

        bundle = DecryptedWorkspaceBundle(
            operation_id=op_id,
            backup_id=resolved_backup_id,
            backup_root=canonical_root,
            generation_dir=resolved_gen,
            workspace_root=temp_root_resolved,
            workspace_dir=workspace_dir,
            manifest_postgres_version=str(manifest["postgres_version"]),
            manifest_created_at_utc=str(manifest["created_at_utc"]),
            manifest_key_id=str(manifest["encryption"]["key_id"]),
            database_dump=db_artifact,
            globals_dump=globals_artifact,
            globals_structural_summary=globals_summary or {},
            dump_header_magic_verified=pgdmp_ok,
            acl_security_proof={
                "workspace_dir": dir_acl_proof,
                "database_dump": db_acl_proof,
                "globals_dump": globals_acl_proof,
            },
            limits_enforced={
                "max_database_plaintext_bytes": max_database_plaintext_bytes,
                "max_globals_plaintext_bytes": max_globals_plaintext_bytes,
                "max_total_plaintext_bytes": max_total_plaintext_bytes,
            },
            keyring_source=str(resolved_keyring.source_path or "<in-memory>"),
            verified_at_utc=datetime.now(timezone.utc).isoformat(),
            duration_seconds=round(time.monotonic() - started, 4),
        )
        yield bundle
    finally:
        for sig_obj, prev in previous_handlers.items():
            try:
                signal.signal(sig_obj, prev)
            except (OSError, ValueError):
                pass
        if workspace_dir is not None:
            try:
                secure_cleanup_decryption_workspace(workspace_dir, allowed_parent=temp_root_resolved)
                if bundle is not None:
                    bundle.cleaned_up = True
            except Exception as cleanup_exc:
                if bundle is not None:
                    bundle.cleaned_up = False
                    bundle.cleanup_error = redact_restore_secrets(
                        str(cleanup_exc),
                        extra_secrets=secrets_for_scrub,
                    )
                if bundle is None:
                    raise


# ---------------------------------------------------------------------------
# M6.4.3 & M6.4.4 — Selective Globals Replay & Database Archive Restoration
# ---------------------------------------------------------------------------

BOOTSTRAP_CLUSTER_ROLES = frozenset({"postgres"})
BOOTSTRAP_TABLESPACES = frozenset({"pg_default", "pg_global"})

_GLOBALS_CREATE_ROLE_RE = re.compile(r"^\s*CREATE\s+ROLE\s+(\S+)\s*", re.IGNORECASE)
_GLOBALS_ALTER_ROLE_RE = re.compile(r"^\s*ALTER\s+ROLE\s+(\S+)\s*", re.IGNORECASE)
_GLOBALS_GRANT_ROLE_RE = re.compile(r"^\s*GRANT\s+(\S+)\s+TO\s+(\S+)", re.IGNORECASE)
_GLOBALS_TABLESPACE_RE = re.compile(r"^\s*(CREATE|ALTER)\s+TABLESPACE\s+(\S+)", re.IGNORECASE)
_GLOBALS_SESSION_RE = re.compile(
    r"^\s*(SET\s+\S+\s*=|SELECT\s+pg_catalog\.set_config\s*\()",
    re.IGNORECASE,
)
_PG_ERRORS_IGNORED_RE = re.compile(r"errors\s+ignored\s+on\s+restore:\s*([1-9]\d*)", re.IGNORECASE)


def _unquote_sql_ident(token: str) -> str:
    clean = token.strip().rstrip(";").strip()
    if clean.startswith('"') and clean.endswith('"') and len(clean) >= 2:
        return clean[1:-1].replace('""', '"')
    return clean


@contextmanager
def _temporary_restore_pgpass_file(
    target: RestoreTargetConfig,
    *,
    temp_root: Path,
) -> Iterator[Optional[Path]]:
    """Create ephemeral 0600 / Protected-DACL PGPASSFILE outside backup/repo/PGDATA and scrub on exit."""
    if not target.password:
        yield None
        return

    host_f = format_pgpass_field(target.host, field_name="host")
    port_f = format_pgpass_field(str(target.port), field_name="port")
    user_f = format_pgpass_field(target.admin_user, field_name="user")
    pw_f = format_pgpass_field(target.password, field_name="password")

    dbs: list[str] = []
    for db_name in (target.target_database, target.maintenance_db):
        if db_name not in dbs:
            dbs.append(db_name)

    content = "\n".join(
        f"{host_f}:{port_f}:{format_pgpass_field(db_name, field_name='database')}:{user_f}:{pw_f}"
        for db_name in dbs
    ) + "\n"

    temp_root_resolved, _ = validate_restore_temp_root(temp_root, min_free_bytes=0)
    temp_root_resolved.mkdir(parents=True, exist_ok=True)
    priv_dir, _ = _create_secured_workspace_dir(temp_root_resolved, f"pgpass_{secrets.token_hex(4)}")
    pgpass_path = priv_dir / "pgpass"
    try:
        fh = _open_new_nofollow_secure_file(pgpass_path)
        try:
            fh.write(content.encode("utf-8"))
            fh.flush()
            _fsync_file_fd(fh.fileno())
        finally:
            fh.close()
        verify_workspace_acl_strict(pgpass_path, is_dir=False)
        yield pgpass_path
    finally:
        secure_cleanup_decryption_workspace(priv_dir, allowed_parent=temp_root_resolved)


@dataclass(frozen=True)
class FilteredGlobalsPlan:
    """Selective global-object replay plan excluding bootstrap roles and tablespaces by policy."""

    roles_to_restore: list[str]
    memberships_to_restore: list[str]
    skipped_bootstrap_roles: list[str]
    skipped_bootstrap_statements: list[str]
    skipped_tablespaces: list[str]
    applied_statement_count: int
    rendered_sql: str
    password_recovery_policy: str = "role_password_hashes_omitted_manual_reprovision_required"
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "roles_to_restore": list(self.roles_to_restore),
            "memberships_to_restore": list(self.memberships_to_restore),
            "skipped_bootstrap_roles": list(self.skipped_bootstrap_roles),
            "skipped_bootstrap_statements": list(self.skipped_bootstrap_statements),
            "skipped_tablespaces": list(self.skipped_tablespaces),
            "applied_statement_count": self.applied_statement_count,
            "password_recovery_policy": self.password_recovery_policy,
            "warnings": list(self.warnings),
        }


@dataclass(frozen=True)
class GlobalsRestoreResult:
    """Structured result of selective cluster-global role & membership replay (M6.4.4)."""

    roles_restored: list[str]
    verified_roles_present: list[str]
    memberships_replayed: list[str]
    skipped_bootstrap_roles: list[str]
    skipped_tablespaces: list[str]
    applied_statement_count: int
    exit_code: int
    duration_seconds: float
    password_recovery_policy: str
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DatabaseRestoreResult:
    """Structured outcome of isolated PostgreSQL custom-dump restoration (M6.4.3)."""

    target_database: str
    database_created: bool
    dump_path: str
    pg_restore_exit_code: int
    jobs: int
    no_owner: bool
    restored_relation_count: int
    duration_seconds: float
    stderr_summary: str
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_and_filter_globals_sql(
    globals_path: Path,
    *,
    allow_tablespaces: bool = False,
) -> FilteredGlobalsPlan:
    """Read verified globals.sql without symlinks, exclude bootstrap roles/tablespaces, and validate safety."""
    if _is_symlink_or_reparse(globals_path):
        raise RestoreSafetyError(
            f"Refusing symlink/reparse globals SQL file '{globals_path}'.",
            category="protected_target_violation",
        )

    validator = StreamingGlobalsStructuralValidator()
    chunks: list[bytes] = []
    fd = _open_existing_nofollow_fd(globals_path, write=False)
    with os.fdopen(fd, "rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            validator.feed(chunk)
            chunks.append(chunk)
    validator.finalize()

    raw_text = b"".join(chunks).decode("utf-8", errors="strict")
    lines_clean: list[str] = []
    for raw_line in raw_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        if stripped.startswith("\\"):
            cmd_token = stripped.split(None, 1)[0].lower()
            if cmd_token in ("\\restrict", "\\unrestrict", "\\connect", "\\encoding"):
                continue
            raise RestoreSafetyError(
                f"Globals SQL contains disallowed psql meta-command '{cmd_token}'.",
                category="protected_target_violation",
            )
        lines_clean.append(stripped)

    statements: list[str] = []
    buf = ""
    for line in lines_clean:
        buf = f"{buf} {line}".strip() if buf else line
        while ";" in buf:
            head, buf = buf.split(";", 1)
            stmt_clean = head.strip()
            if stmt_clean:
                statements.append(stmt_clean)
    if buf.strip():
        statements.append(buf.strip())

    session_stmts: list[str] = []
    role_stmts: list[str] = []
    grant_stmts: list[str] = []
    ts_stmts: list[str] = []
    roles_to_restore: list[str] = []
    memberships_to_restore: list[str] = []
    skipped_bootstrap_roles: list[str] = []
    skipped_bootstrap_statements: list[str] = []
    skipped_tablespaces: list[str] = []
    warnings: list[str] = [
        "Day 15 globals backups intentionally omit role passwords (--no-role-passwords); "
        "provision credentials separately after restore."
    ]

    for stmt in statements:
        m_cr = _GLOBALS_CREATE_ROLE_RE.match(stmt)
        if m_cr:
            rname = _unquote_sql_ident(m_cr.group(1))
            if rname.lower() in BOOTSTRAP_CLUSTER_ROLES or rname.lower().startswith("pg_"):
                if rname not in skipped_bootstrap_roles:
                    skipped_bootstrap_roles.append(rname)
                skipped_bootstrap_statements.append(f"CREATE ROLE {rname}")
                continue
            if "$sf_role$" in stmt:
                raise RestoreSafetyError(
                    "Globals CREATE ROLE statement contains reserved dollar-quote delimiter.",
                    category="protected_target_violation",
                )
            if rname not in roles_to_restore:
                roles_to_restore.append(rname)
            role_stmts.append(
                f"DO $sf_role$ BEGIN {stmt}; EXCEPTION WHEN duplicate_object THEN NULL; END $sf_role$;"
            )
            continue

        m_ar = _GLOBALS_ALTER_ROLE_RE.match(stmt)
        if m_ar:
            rname = _unquote_sql_ident(m_ar.group(1))
            if rname.lower() in BOOTSTRAP_CLUSTER_ROLES or rname.lower().startswith("pg_"):
                if rname not in skipped_bootstrap_roles:
                    skipped_bootstrap_roles.append(rname)
                skipped_bootstrap_statements.append(f"ALTER ROLE {rname}")
                continue
            if rname not in roles_to_restore:
                roles_to_restore.append(rname)
            role_stmts.append(f"{stmt};")
            continue

        m_gr = _GLOBALS_GRANT_ROLE_RE.match(stmt)
        if m_gr:
            role_a = _unquote_sql_ident(m_gr.group(1))
            role_b = _unquote_sql_ident(m_gr.group(2))
            membership = f"{role_a}->{role_b}"
            if membership not in memberships_to_restore:
                memberships_to_restore.append(membership)
            grant_stmts.append(f"{stmt};")
            continue

        m_ts = _GLOBALS_TABLESPACE_RE.match(stmt)
        if m_ts:
            ts_name = _unquote_sql_ident(m_ts.group(2))
            if ts_name.lower() in BOOTSTRAP_TABLESPACES or not allow_tablespaces:
                if ts_name not in skipped_tablespaces:
                    skipped_tablespaces.append(ts_name)
                warnings.append(
                    f"Skipped TABLESPACE statement for '{ts_name}' (allow_tablespaces={allow_tablespaces})."
                )
                continue
            ts_stmts.append(f"{stmt};")
            continue

        if _GLOBALS_SESSION_RE.match(stmt):
            session_stmts.append(f"{stmt};")
            continue

        raise RestoreSafetyError(
            f"Globals SQL contains unsupported or unsafe cluster statement: {stmt[:120]!r}",
            category="protected_target_violation",
        )

    applied = [*session_stmts, *role_stmts, *ts_stmts, *grant_stmts]
    rendered = "\n".join(applied) + ("\n" if applied else "")
    return FilteredGlobalsPlan(
        roles_to_restore=roles_to_restore,
        memberships_to_restore=memberships_to_restore,
        skipped_bootstrap_roles=skipped_bootstrap_roles,
        skipped_bootstrap_statements=skipped_bootstrap_statements,
        skipped_tablespaces=skipped_tablespaces,
        applied_statement_count=len(applied),
        rendered_sql=rendered,
        warnings=warnings,
    )


def restore_globals_to_cluster(
    target: RestoreTargetConfig,
    *,
    preflight: RestorePreflightReport,
    globals_path: Path,
    psql_bin: Optional[str] = None,
    timeout_seconds: int = 300,
    allow_tablespaces: bool = False,
) -> GlobalsRestoreResult:
    """Safely replay filtered non-bootstrap roles/memberships into an isolated disposable PG16 cluster."""
    target.validate()
    if not preflight.disposable_isolation_verified:
        raise RestoreSafetyError(
            "Refusing cluster-global role replay without verified disposable cluster isolation.",
            category="protected_target_violation",
        )
    if not target.apply_globals:
        raise RestoreConfigError("restore_globals_to_cluster called while target.apply_globals=False.")
    if isinstance(timeout_seconds, bool) or int(timeout_seconds) < 1:
        raise RestoreConfigError(f"timeout_seconds must be >= 1, got {timeout_seconds!r}.")

    started = time.monotonic()
    plan = parse_and_filter_globals_sql(globals_path, allow_tablespaces=allow_tablespaces)
    psql_exe = _resolve_executable(psql_bin or target.psql_bin)
    secrets_list = target.secrets_for_redaction()
    ws_root = Path(preflight.temp_workspace_root)
    script_dir, _ = _create_secured_workspace_dir(ws_root, f"globals_{secrets.token_hex(4)}")
    filtered_script = script_dir / "filtered_globals.sql"
    try:
        fh = _open_new_nofollow_secure_file(filtered_script)
        try:
            fh.write(plan.rendered_sql.encode("utf-8"))
            fh.flush()
            _fsync_file_fd(fh.fileno())
        finally:
            fh.close()
        verify_workspace_acl_strict(filtered_script, is_dir=False)

        with _temporary_restore_pgpass_file(target, temp_root=ws_root) as pgpass_path:
            child_env = os.environ.copy()
            child_env.pop("PGPASSWORD", None)
            if pgpass_path is not None:
                child_env["PGPASSFILE"] = str(pgpass_path)
            else:
                child_env.pop("PGPASSFILE", None)

            cmd = [
                psql_exe,
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "--no-password",
                "-h",
                target.host,
                "-p",
                str(target.port),
                "-U",
                target.admin_user,
                "-d",
                target.maintenance_db,
                "-f",
                str(filtered_script),
            ]
            try:
                proc = subprocess.run(
                    cmd,
                    env=child_env,
                    capture_output=True,
                    text=True,
                    check=False,
                    shell=False,
                    timeout=int(timeout_seconds),
                )
            except subprocess.TimeoutExpired as exc:
                raise RestoreTimeoutError(
                    f"psql globals replay exceeded {timeout_seconds}s timeout."
                ) from exc
    finally:
        secure_cleanup_decryption_workspace(script_dir, allowed_parent=ws_root)

    redacted_stderr = redact_restore_secrets(proc.stderr or "", extra_secrets=secrets_list)
    if proc.returncode != 0 or "FATAL:" in redacted_stderr or "ERROR:" in redacted_stderr:
        raise RestoreExecutionError(
            f"Global objects replay failed (exit={proc.returncode}): {redacted_stderr.strip()}",
            category="globals_restore_failed",
        )

    verified_roles: list[str] = []
    if plan.roles_to_restore:
        try:
            with psycopg.connect(
                **target.connect_kwargs(dbname=target.maintenance_db),
                autocommit=True,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY rolname;",
                        (plan.roles_to_restore,),
                    )
                    verified_roles = [str(r[0]) for r in cur.fetchall()]
        except psycopg.Error as exc:
            raise _classify_psycopg_error(exc, target=target, stage="globals role verification") from exc

        missing_roles = sorted(set(plan.roles_to_restore) - set(verified_roles))
        if missing_roles:
            raise RestoreExecutionError(
                f"Global objects replay exited 0 but expected role(s) {missing_roles} are absent from pg_roles.",
                category="globals_restore_failed",
            )

    return GlobalsRestoreResult(
        roles_restored=plan.roles_to_restore,
        verified_roles_present=verified_roles,
        memberships_replayed=plan.memberships_to_restore,
        skipped_bootstrap_roles=plan.skipped_bootstrap_roles,
        skipped_tablespaces=plan.skipped_tablespaces,
        applied_statement_count=plan.applied_statement_count,
        exit_code=int(proc.returncode),
        duration_seconds=round(time.monotonic() - started, 4),
        password_recovery_policy=plan.password_recovery_policy,
        warnings=list(plan.warnings),
    )


def create_target_database_if_needed(
    target: RestoreTargetConfig,
    *,
    preflight: RestorePreflightReport,
) -> bool:
    """Create destination database using template0/UTF8 when absent; never overwrites non-empty DB."""
    if target.target_database.lower() in RESERVED_SYSTEM_DATABASES:
        raise RestoreSafetyError(
            f"Refusing reserved system database '{target.target_database}'.",
            category="protected_target_violation",
        )
    if preflight.target_database_exists:
        if not preflight.target_database_empty:
            raise RestoreSafetyError(
                f"Refusing restore into existing non-empty database '{target.target_database}'.",
                category="destination_not_empty",
            )
        return False

    if not target.create_target_db:
        raise RestoreConfigError(
            f"Target database '{target.target_database}' does not exist and create_target_db=False."
        )

    try:
        with psycopg.connect(
            **target.connect_kwargs(dbname=target.maintenance_db),
            autocommit=True,
        ) as conn:
            with conn.cursor() as cur:
                stmt = pg_sql.SQL(
                    "CREATE DATABASE {} WITH TEMPLATE = template0 ENCODING = 'UTF8';"
                ).format(pg_sql.Identifier(target.target_database))
                cur.execute(stmt)
        return True
    except psycopg.Error as exc:
        raise _classify_psycopg_error(exc, target=target, stage="create target database") from exc


def _drop_disposable_target_database_on_abort(
    target: RestoreTargetConfig,
    *,
    preflight: RestorePreflightReport,
) -> None:
    """Cleanly remove a newly created failed disposable DB so partial corrupt data is not left behind."""
    if not preflight.disposable_isolation_verified:
        return
    if target.target_database.lower() in RESERVED_SYSTEM_DATABASES:
        return
    try:
        with psycopg.connect(
            **target.connect_kwargs(dbname=target.maintenance_db),
            autocommit=True,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    pg_sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE);").format(
                        pg_sql.Identifier(target.target_database)
                    )
                )
    except psycopg.Error:
        pass


def restore_database_archive(
    target: RestoreTargetConfig,
    *,
    preflight: RestorePreflightReport,
    dump_path: Path,
    pg_restore_bin: Optional[str] = None,
    jobs: int = 1,
    no_owner: bool = False,
    timeout_seconds: int = 1800,
    cleanup_failed_target_db: bool = True,
) -> DatabaseRestoreResult:
    """Restore a verified custom-format dump into target_database via pg_restore with fail-closed checks."""
    target.validate()
    if not preflight.version_compatible:
        raise RestoreCompatibilityError(
            "Cannot execute restore: preflight version compatibility failed.",
            category="version_incompatible",
        )
    if target.target_database.lower() in RESERVED_SYSTEM_DATABASES:
        raise RestoreSafetyError(
            f"Refusing restore into reserved PostgreSQL system database '{target.target_database}'.",
            category="protected_target_violation",
        )
    if isinstance(jobs, bool) or int(jobs) < 1 or int(jobs) > 16:
        raise RestoreConfigError(f"jobs must be 1..16, got {jobs!r}.")
    if isinstance(timeout_seconds, bool) or int(timeout_seconds) < 1:
        raise RestoreConfigError(f"timeout_seconds must be >= 1, got {timeout_seconds!r}.")
    if _is_symlink_or_reparse(dump_path) or not dump_path.is_file():
        raise RestoreSafetyError(
            f"Refusing missing or symlinked dump archive '{dump_path}'.",
            category="protected_target_violation",
        )

    # Confirm PGDMP magic via no-follow open prior to executing pg_restore
    fd = _open_existing_nofollow_fd(dump_path, write=False)
    with os.fdopen(fd, "rb") as fh:
        magic = fh.read(len(_PGDMP_MAGIC))
    if magic != _PGDMP_MAGIC:
        raise RestoreArtifactError(
            f"Restore archive '{dump_path}' lacks PostgreSQL custom-format 'PGDMP' header.",
            category="corrupted_artifact",
        )

    started = time.monotonic()
    pg_restore_exe = _resolve_executable(pg_restore_bin or target.pg_restore_bin)
    secrets_list = target.secrets_for_redaction()
    db_created = create_target_database_if_needed(target, preflight=preflight)
    warnings: list[str] = []

    try:
        with _temporary_restore_pgpass_file(
            target,
            temp_root=Path(preflight.temp_workspace_root),
        ) as pgpass_path:
            child_env = os.environ.copy()
            child_env.pop("PGPASSWORD", None)
            if pgpass_path is not None:
                child_env["PGPASSFILE"] = str(pgpass_path)
            else:
                child_env.pop("PGPASSFILE", None)

            cmd = [
                pg_restore_exe,
                "--format=custom",
                "--exit-on-error",
                "--no-password",
                "--verbose",
                "-h",
                target.host,
                "-p",
                str(target.port),
                "-U",
                target.admin_user,
                "-d",
                target.target_database,
            ]
            if no_owner:
                cmd.append("--no-owner")
            if int(jobs) > 1:
                cmd.extend(["-j", str(int(jobs))])
            cmd.append(str(dump_path))

            try:
                proc = subprocess.run(
                    cmd,
                    env=child_env,
                    capture_output=True,
                    text=True,
                    check=False,
                    shell=False,
                    timeout=int(timeout_seconds),
                )
            except subprocess.TimeoutExpired as exc:
                raise RestoreTimeoutError(
                    f"pg_restore exceeded {timeout_seconds}s timeout on '{target.target_database}'."
                ) from exc

        redacted_stderr = redact_restore_secrets(proc.stderr or "", extra_secrets=secrets_list)
        if proc.returncode != 0 or _PG_ERRORS_IGNORED_RE.search(redacted_stderr):
            cat = "partial_restore_aborted" if db_created else "pg_restore_failed"
            raise RestoreExecutionError(
                f"pg_restore failed on '{target.target_database}' (exit={proc.returncode}): "
                f"{redacted_stderr.strip()[:500]}",
                category=cat,
            )

        # Do NOT treat exit code 0 alone as sufficient: confirm restored user tables exist!
        try:
            with psycopg.connect(
                **target.connect_kwargs(dbname=target.target_database),
                autocommit=True,
            ) as check_conn:
                with check_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT COUNT(*)
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                          AND n.nspname NOT LIKE 'pg_toast%%'
                          AND c.relkind IN ('r', 'p');
                        """
                    )
                    restored_rel_count = int(cur.fetchone()[0])
        except psycopg.Error as exc:
            raise _classify_psycopg_error(exc, target=target, stage="post-restore relation check") from exc

        if restored_rel_count < 1:
            raise RestoreExecutionError(
                f"pg_restore exited 0 on '{target.target_database}' but zero user tables were restored.",
                category="pg_restore_failed",
            )
    except Exception:
        if cleanup_failed_target_db and db_created:
            _drop_disposable_target_database_on_abort(target, preflight=preflight)
        raise

    return DatabaseRestoreResult(
        target_database=target.target_database,
        database_created=db_created,
        dump_path=str(dump_path),
        pg_restore_exit_code=int(proc.returncode),
        jobs=int(jobs),
        no_owner=no_owner,
        restored_relation_count=restored_rel_count,
        duration_seconds=round(time.monotonic() - started, 4),
        stderr_summary=redacted_stderr.strip()[:500],
        warnings=warnings,
    )


# ---------------------------------------------------------------------------
# M6.4.5 — Recovery Validation & Equivalence (Schema, Digests, ACLs, Sequences)
# ---------------------------------------------------------------------------

NON_COMPARABLE_RESTORE_DIFFERENCES: tuple[str, ...] = (
    "PostgreSQL internal planner/vacuum statistics (pg_stat_user_tables, pg_stat_all_indexes, dead tuples).",
    "Physical heap layout, MVCC tuple headers (xmin/xmax/ctid), and relation byte sizes.",
    "Internal TOAST chunk OIDs and sequence cache preallocation slots.",
    "Cluster role password hashes when globals.sql was generated with pg_dumpall --no-role-passwords.",
)


@dataclass(frozen=True)
class EquivalenceTableDigest:
    """Canonical structural, security, and row-digest summary for one restored table."""

    schema: str
    table: str
    row_count: int
    row_digest_sha256: str
    owner: str
    acl: tuple[str, ...] = ()
    role_privileges: Mapping[str, Mapping[str, bool]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "table": self.table,
            "row_count": self.row_count,
            "row_digest_sha256": self.row_digest_sha256,
            "owner": self.owner,
            "acl": list(self.acl),
            "role_privileges": {
                role: dict(privs) for role, privs in sorted(self.role_privileges.items())
            },
        }


@dataclass(frozen=True)
class EquivalenceColumnSpec:
    """Normalized column definition for schema equivalence comparison."""

    schema: str
    table: str
    column: str
    data_type: str
    not_null: bool
    default_expr: Optional[str]


@dataclass(frozen=True)
class EquivalenceIndexSpec:
    """Normalized index definition for equivalence comparison."""

    schema: str
    table: str
    index_name: str
    indexdef: str


@dataclass(frozen=True)
class EquivalenceConstraintSpec:
    """Normalized table constraint definition for equivalence comparison."""

    schema: str
    table: str
    constraint_name: str
    contype: str
    constraintdef: str


@dataclass(frozen=True)
class EquivalenceSequenceSpec:
    """Sequence ownership and state snapshot."""

    schema: str
    sequence_name: str
    last_value: Optional[int]
    is_called: Optional[bool]
    owner: str


@dataclass(frozen=True)
class RestoreEquivalenceSnapshot:
    """Deterministic logical snapshot of a PostgreSQL database for equivalence checks."""

    database: str
    captured_at_utc: str
    schemas: Mapping[str, str]
    extensions: tuple[tuple[str, str, str], ...]
    tables: tuple[EquivalenceTableDigest, ...]
    columns: tuple[EquivalenceColumnSpec, ...]
    indexes: tuple[EquivalenceIndexSpec, ...]
    constraints: tuple[EquivalenceConstraintSpec, ...]
    sequences: tuple[EquivalenceSequenceSpec, ...]
    alembic_revisions: tuple[str, ...] = ()

    @property
    def total_rows(self) -> int:
        return sum(t.row_count for t in self.tables)

    def to_dict(self) -> dict[str, Any]:
        return {
            "database": self.database,
            "captured_at_utc": self.captured_at_utc,
            "schemas": dict(self.schemas),
            "extensions": [list(ext) for ext in self.extensions],
            "tables": [t.to_dict() for t in self.tables],
            "columns": [asdict(c) for c in self.columns],
            "indexes": [asdict(i) for i in self.indexes],
            "constraints": [asdict(c) for c in self.constraints],
            "sequences": [asdict(s) for s in self.sequences],
            "alembic_revisions": list(self.alembic_revisions),
        }


@dataclass(frozen=True)
class EquivalenceValidationResult:
    """Structured result of M6.4.5 source-vs-restored database validation."""

    matched: bool
    source_database: Optional[str]
    target_database: str
    table_count: int
    total_rows: int
    index_count: int
    constraint_count: int
    sequence_count: int
    differences: tuple[str, ...] = ()
    non_comparable_notes: tuple[str, ...] = NON_COMPARABLE_RESTORE_DIFFERENCES
    duration_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "matched": self.matched,
            "source_database": self.source_database,
            "target_database": self.target_database,
            "table_count": self.table_count,
            "total_rows": self.total_rows,
            "index_count": self.index_count,
            "constraint_count": self.constraint_count,
            "sequence_count": self.sequence_count,
            "differences": list(self.differences),
            "non_comparable_notes": list(self.non_comparable_notes),
            "duration_seconds": self.duration_seconds,
        }


def _normalize_acl_tuple(raw_acl: Any) -> tuple[str, ...]:
    if raw_acl is None:
        return ()
    if isinstance(raw_acl, (list, tuple)):
        return tuple(sorted(str(item) for item in raw_acl))
    return (str(raw_acl),)


def _compute_deterministic_table_digest(
    cur: Any,
    *,
    schema: str,
    table: str,
    order_columns: Sequence[str],
) -> tuple[int, str]:
    """Compute row count and ordered SHA-256 content digest for a table.

    Row counts alone cannot detect swapped or altered records. Ordering rows by
    primary key (or all column values) and hashing canonical row payloads detects
    content drift with bounded streaming memory.
    """
    tbl_ident = pg_sql.SQL("{}.{}").format(pg_sql.Identifier(schema), pg_sql.Identifier(table))
    if order_columns:
        order_expr = pg_sql.SQL(", ").join(
            pg_sql.SQL("{} ASC NULLS LAST").format(pg_sql.Identifier(col))
            for col in order_columns
        )
        query = pg_sql.SQL(
            "SELECT row_to_json(t)::text FROM (SELECT * FROM {tbl} ORDER BY {order}) AS t;"
        ).format(tbl=tbl_ident, order=order_expr)
    else:
        query = pg_sql.SQL(
            "SELECT row_to_json(t)::text FROM (SELECT * FROM {tbl}) AS t;"
        ).format(tbl=tbl_ident)

    cur.execute(query)
    hasher = hashlib.sha256()
    row_count = 0
    while True:
        batch = cur.fetchmany(500)
        if not batch:
            break
        for row in batch:
            row_count += 1
            payload = row[0] if isinstance(row[0], str) else json.dumps(row[0], sort_keys=True, default=str)
            hasher.update(payload.encode("utf-8"))
            hasher.update(b"\n")
    return row_count, hasher.hexdigest()


def capture_database_equivalence_snapshot(
    conn_kwargs: Mapping[str, Any],
    *,
    database: str,
    expected_roles: Sequence[str] = ("streamforge_writer", "streamforge_reader"),
) -> RestoreEquivalenceSnapshot:
    """Capture schemas, extensions, columns, indexes, constraints, sequences, ACLs, and row digests."""
    kwargs = dict(conn_kwargs)
    kwargs["dbname"] = database

    with psycopg.connect(**kwargs, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("BEGIN TRANSACTION READ ONLY;")

            cur.execute(
                """
                SELECT n.nspname, pg_get_userbyid(n.nspowner)
                FROM pg_namespace n
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                ORDER BY n.nspname;
                """
            )
            schemas = {str(r[0]): str(r[1]) for r in (cur.fetchall() or [])}

            cur.execute(
                """
                SELECT e.extname, n.nspname, e.extversion
                FROM pg_extension e
                JOIN pg_namespace n ON n.oid = e.extnamespace
                ORDER BY e.extname;
                """
            )
            extensions = tuple((str(r[0]), str(r[1]), str(r[2])) for r in (cur.fetchall() or []))

            cur.execute(
                """
                SELECT n.nspname, c.relname, pg_get_userbyid(c.relowner), c.relacl::text[]
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                  AND c.relkind IN ('r', 'p')
                ORDER BY n.nspname, c.relname;
                """
            )
            raw_tables = cur.fetchall() or []

            cur.execute(
                """
                SELECT n.nspname, c.relname, a.attname,
                       format_type(a.atttypid, a.atttypmod),
                       a.attnotnull,
                       pg_get_expr(ad.adbin, ad.adrelid)
                FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                  AND c.relkind IN ('r', 'p')
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY n.nspname, c.relname, a.attnum;
                """
            )
            raw_columns = cur.fetchall() or []
            columns: list[EquivalenceColumnSpec] = []
            columns_by_table: dict[tuple[str, str], list[str]] = {}
            for row in raw_columns:
                spec = EquivalenceColumnSpec(
                    schema=str(row[0]),
                    table=str(row[1]),
                    column=str(row[2]),
                    data_type=str(row[3]),
                    not_null=bool(row[4]),
                    default_expr=str(row[5]) if row[5] is not None else None,
                )
                columns.append(spec)
                columns_by_table.setdefault((spec.schema, spec.table), []).append(spec.column)

            cur.execute(
                """
                SELECT n.nspname, c.relname, a.attname, array_position(con.conkey, a.attnum) AS pk_pos
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(con.conkey)
                WHERE con.contype = 'p'
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                ORDER BY n.nspname, c.relname, pk_pos;
                """
            )
            pk_cols_by_table: dict[tuple[str, str], list[str]] = {}
            for row in (cur.fetchall() or []):
                pk_cols_by_table.setdefault((str(row[0]), str(row[1])), []).append(str(row[2]))

            cur.execute(
                "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY rolname;",
                (list(expected_roles),),
            )
            existing_roles = [str(r[0]) for r in (cur.fetchall() or [])]

            table_digests: list[EquivalenceTableDigest] = []
            for row in raw_tables:
                schema_name = str(row[0])
                table_name = str(row[1])
                owner = str(row[2])
                acl = _normalize_acl_tuple(row[3])
                order_cols = pk_cols_by_table.get((schema_name, table_name)) or columns_by_table.get(
                    (schema_name, table_name), []
                )
                row_count, row_digest = _compute_deterministic_table_digest(
                    cur,
                    schema=schema_name,
                    table=table_name,
                    order_columns=order_cols,
                )
                role_privs: dict[str, dict[str, bool]] = {}
                qualified = f'"{schema_name}"."{table_name}"'
                for role in existing_roles:
                    cur.execute(
                        """
                        SELECT has_table_privilege(%s, %s, 'SELECT'),
                               has_table_privilege(%s, %s, 'INSERT'),
                               has_table_privilege(%s, %s, 'UPDATE'),
                               has_table_privilege(%s, %s, 'DELETE');
                        """,
                        (role, qualified, role, qualified, role, qualified, role, qualified),
                    )
                    p = cur.fetchone()
                    role_privs[role] = {
                        "SELECT": bool(p[0]),
                        "INSERT": bool(p[1]),
                        "UPDATE": bool(p[2]),
                        "DELETE": bool(p[3]),
                    }
                table_digests.append(
                    EquivalenceTableDigest(
                        schema=schema_name,
                        table=table_name,
                        row_count=row_count,
                        row_digest_sha256=row_digest,
                        owner=owner,
                        acl=acl,
                        role_privileges=role_privs,
                    )
                )

            cur.execute(
                """
                SELECT schemaname, tablename, indexname, indexdef
                FROM pg_indexes
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                  AND schemaname NOT LIKE 'pg_toast%%'
                ORDER BY schemaname, tablename, indexname;
                """
            )
            indexes = tuple(
                EquivalenceIndexSpec(
                    schema=str(r[0]),
                    table=str(r[1]),
                    index_name=str(r[2]),
                    indexdef=str(r[3]),
                )
                for r in (cur.fetchall() or [])
            )

            cur.execute(
                """
                SELECT n.nspname, c.relname, con.conname, con.contype::text, pg_get_constraintdef(con.oid)
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                ORDER BY n.nspname, c.relname, con.conname;
                """
            )
            constraints = tuple(
                EquivalenceConstraintSpec(
                    schema=str(r[0]),
                    table=str(r[1]),
                    constraint_name=str(r[2]),
                    contype=str(r[3]),
                    constraintdef=str(r[4]),
                )
                for r in (cur.fetchall() or [])
            )

            cur.execute(
                """
                SELECT n.nspname, c.relname, pg_get_userbyid(c.relowner)
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%%'
                  AND c.relkind = 'S'
                ORDER BY n.nspname, c.relname;
                """
            )
            seq_rows = cur.fetchall() or []
            sequences: list[EquivalenceSequenceSpec] = []
            for seq_row in seq_rows:
                seq_schema = str(seq_row[0])
                seq_name = str(seq_row[1])
                seq_owner = str(seq_row[2])
                cur.execute(
                    pg_sql.SQL("SELECT last_value, is_called FROM {}.{};").format(
                        pg_sql.Identifier(seq_schema),
                        pg_sql.Identifier(seq_name),
                    )
                )
                seq_state = cur.fetchone()
                sequences.append(
                    EquivalenceSequenceSpec(
                        schema=seq_schema,
                        sequence_name=seq_name,
                        last_value=int(seq_state[0]) if seq_state and seq_state[0] is not None else None,
                        is_called=bool(seq_state[1]) if seq_state and seq_state[1] is not None else None,
                        owner=seq_owner,
                    )
                )

            alembic_revisions: tuple[str, ...] = ()
            if any(t.schema == "public" and t.table == "alembic_version" for t in table_digests):
                cur.execute("SELECT version_num FROM public.alembic_version ORDER BY version_num;")
                alembic_revisions = tuple(str(r[0]) for r in (cur.fetchall() or []))

            conn.rollback()

    return RestoreEquivalenceSnapshot(
        database=database,
        captured_at_utc=datetime.now(timezone.utc).isoformat(),
        schemas=schemas,
        extensions=extensions,
        tables=tuple(table_digests),
        columns=tuple(columns),
        indexes=indexes,
        constraints=constraints,
        sequences=tuple(sequences),
        alembic_revisions=alembic_revisions,
    )


def compare_equivalence_snapshots(
    source: RestoreEquivalenceSnapshot,
    restored: RestoreEquivalenceSnapshot,
    *,
    ignore_tables: Sequence[str] = (),
    check_sequences: bool = True,
    check_permissions: bool = True,
) -> EquivalenceValidationResult:
    """Compare source and restored logical snapshots across structure, digests, ACLs, and sequences."""
    started = time.monotonic()
    diffs: list[str] = []
    ignored = set(ignore_tables)

    if dict(source.schemas) != dict(restored.schemas):
        if check_permissions or set(source.schemas.keys()) != set(restored.schemas.keys()):
            diffs.append(
                f"Schema mismatch: source={dict(source.schemas)} vs restored={dict(restored.schemas)}"
            )

    if source.extensions != restored.extensions:
        diffs.append(
            f"Extensions mismatch: source={source.extensions} vs restored={restored.extensions}"
        )

    src_tables = {
        f"{t.schema}.{t.table}": t
        for t in source.tables
        if f"{t.schema}.{t.table}" not in ignored and t.table not in ignored
    }
    dst_tables = {
        f"{t.schema}.{t.table}": t
        for t in restored.tables
        if f"{t.schema}.{t.table}" not in ignored and t.table not in ignored
    }
    if set(src_tables.keys()) != set(dst_tables.keys()):
        missing = sorted(set(src_tables.keys()) - set(dst_tables.keys()))
        extra = sorted(set(dst_tables.keys()) - set(src_tables.keys()))
        diffs.append(f"Table set mismatch: missing={missing}, extra={extra}")

    for fq in sorted(set(src_tables.keys()) & set(dst_tables.keys())):
        st = src_tables[fq]
        dt = dst_tables[fq]
        if st.row_count != dt.row_count:
            diffs.append(f"Row count mismatch on {fq}: source={st.row_count} vs restored={dt.row_count}")
        if st.row_digest_sha256 != dt.row_digest_sha256:
            diffs.append(
                f"Row content digest mismatch on {fq}: source={st.row_digest_sha256[:16]} vs restored={dt.row_digest_sha256[:16]}"
            )
        if check_permissions:
            if st.owner != dt.owner:
                diffs.append(f"Owner mismatch on {fq}: source={st.owner} vs restored={dt.owner}")
            if st.acl != dt.acl:
                diffs.append(f"ACL mismatch on {fq}: source={st.acl} vs restored={dt.acl}")
            if {k: dict(v) for k, v in st.role_privileges.items()} != {
                k: dict(v) for k, v in dt.role_privileges.items()
            }:
                diffs.append(
                    f"Role privileges mismatch on {fq}: source={dict(st.role_privileges)} vs restored={dict(dt.role_privileges)}"
                )

    src_cols = [c for c in source.columns if f"{c.schema}.{c.table}" not in ignored and c.table not in ignored]
    dst_cols = [c for c in restored.columns if f"{c.schema}.{c.table}" not in ignored and c.table not in ignored]
    if src_cols != dst_cols:
        diffs.append(f"Column schema mismatch: {len(src_cols)} source columns vs {len(dst_cols)} restored columns")

    src_idx = {
        f"{i.schema}.{i.table}.{i.index_name}": i.indexdef
        for i in source.indexes
        if f"{i.schema}.{i.table}" not in ignored and i.table not in ignored
    }
    dst_idx = {
        f"{i.schema}.{i.table}.{i.index_name}": i.indexdef
        for i in restored.indexes
        if f"{i.schema}.{i.table}" not in ignored and i.table not in ignored
    }
    if src_idx != dst_idx:
        missing_idx = sorted(set(src_idx) - set(dst_idx))
        extra_idx = sorted(set(dst_idx) - set(src_idx))
        changed_idx = sorted(k for k in (set(src_idx) & set(dst_idx)) if src_idx[k] != dst_idx[k])
        diffs.append(f"Index mismatch: missing={missing_idx}, extra={extra_idx}, changed={changed_idx}")

    src_con = {
        f"{c.schema}.{c.table}.{c.constraint_name}": (c.contype, c.constraintdef)
        for c in source.constraints
        if f"{c.schema}.{c.table}" not in ignored and c.table not in ignored
    }
    dst_con = {
        f"{c.schema}.{c.table}.{c.constraint_name}": (c.contype, c.constraintdef)
        for c in restored.constraints
        if f"{c.schema}.{c.table}" not in ignored and c.table not in ignored
    }
    if src_con != dst_con:
        diffs.append("Constraint mismatch between source and restored schemas.")

    if check_sequences:
        src_seq = {f"{s.schema}.{s.sequence_name}": s for s in source.sequences}
        dst_seq = {f"{s.schema}.{s.sequence_name}": s for s in restored.sequences}
        if set(src_seq.keys()) != set(dst_seq.keys()):
            diffs.append("Sequence set mismatch between source and restored schemas.")
        else:
            for sk in sorted(src_seq.keys()):
                ss, ds = src_seq[sk], dst_seq[sk]
                if ss.last_value != ds.last_value or ss.is_called != ds.is_called:
                    diffs.append(
                        f"Sequence state mismatch on {sk}: "
                        f"source=({ss.last_value},{ss.is_called}) vs restored=({ds.last_value},{ds.is_called})"
                    )
                if check_permissions and ss.owner != ds.owner:
                    diffs.append(f"Sequence owner mismatch on {sk}: source={ss.owner} vs restored={ds.owner}")

    if source.alembic_revisions != restored.alembic_revisions:
        diffs.append(
            f"Alembic revision mismatch: source={source.alembic_revisions} vs restored={restored.alembic_revisions}"
        )

    return EquivalenceValidationResult(
        matched=(len(diffs) == 0),
        source_database=source.database,
        target_database=restored.database,
        table_count=len(dst_tables),
        total_rows=sum(t.row_count for t in dst_tables.values()),
        index_count=len(dst_idx),
        constraint_count=len(dst_con),
        sequence_count=len(restored.sequences),
        differences=tuple(diffs),
        duration_seconds=round(time.monotonic() - started, 4),
    )


def validate_restored_database_equivalence(
    target: RestoreTargetConfig,
    *,
    preflight: RestorePreflightReport,
    source_snapshot: Optional[RestoreEquivalenceSnapshot] = None,
    expected_tables: Sequence[str] = (),
    expected_alembic_revision: Optional[str] = None,
    ignore_tables: Sequence[str] = (),
    check_sequences: bool = True,
    check_permissions: bool = True,
) -> EquivalenceValidationResult:
    """Validate restored database against a source snapshot or expected canonical invariants."""
    target.validate()
    if not preflight.version_compatible:
        raise RestoreCompatibilityError(
            "Cannot run equivalence validation without compatible PostgreSQL versions in preflight."
        )
    if target.disposable_isolation_required and not preflight.disposable_isolation_verified:
        raise RestoreSafetyError(
            "Cannot run equivalence validation without verified disposable-target isolation in preflight."
        )

    started = time.monotonic()
    restored = capture_database_equivalence_snapshot(
        target.connect_kwargs(dbname=target.target_database),
        database=target.target_database,
    )

    diffs: list[str] = []
    if source_snapshot is not None:
        result = compare_equivalence_snapshots(
            source_snapshot,
            restored,
            ignore_tables=ignore_tables,
            check_sequences=check_sequences,
            check_permissions=check_permissions,
        )
        diffs.extend(result.differences)

    restored_table_names = {t.table for t in restored.tables}
    missing_expected = [tbl for tbl in expected_tables if tbl not in restored_table_names]
    if missing_expected:
        diffs.append(f"Expected tables missing in restored DB: {missing_expected}")

    if expected_alembic_revision is not None and expected_alembic_revision not in restored.alembic_revisions:
        diffs.append(
            f"Expected Alembic revision '{expected_alembic_revision}' missing; got {restored.alembic_revisions}"
        )

    final_result = EquivalenceValidationResult(
        matched=(len(diffs) == 0),
        source_database=source_snapshot.database if source_snapshot else None,
        target_database=restored.database,
        table_count=len(restored.tables),
        total_rows=restored.total_rows,
        index_count=len(restored.indexes),
        constraint_count=len(restored.constraints),
        sequence_count=len(restored.sequences),
        differences=tuple(diffs),
        duration_seconds=round(time.monotonic() - started, 4),
    )
    if not final_result.matched:
        raise RestoreValidationError(
            "Restored database failed M6.4.5 equivalence validation: "
            + "; ".join(final_result.differences)
        )
    return final_result


# ---------------------------------------------------------------------------
# M6.4.6 & M6.4.7 — End-to-End Orchestration, RTO Benchmarking & CLI
# ---------------------------------------------------------------------------

DEFAULT_PROPOSED_RTO_SECONDS: float = 300.0


@dataclass(frozen=True)
class RestoreBenchmarkMetrics:
    """Measured stage timings separately reported from any proposed RTO threshold."""

    backup_id: Optional[str]
    rto_status: str
    proposed_rto_seconds: Optional[float]
    measured_within_proposed_rto: Optional[bool]
    preflight_seconds: float
    decrypt_and_verify_seconds: float
    globals_restore_seconds: float
    pg_restore_seconds: float
    equivalence_validation_seconds: float
    cleanup_seconds: float
    measured_total_seconds: float
    encrypted_bytes_total: int
    plaintext_bytes_total: int
    restored_tables: int
    restored_rows: int
    throughput_mib_per_sec: Optional[float]
    jobs: int
    pg_major: int
    environment_note: str = "measured_in_current_execution_environment"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RestoreExecutionResult:
    """Full structured outcome of M6.4 end-to-end restoration and verification."""

    status: str
    failure_category: Optional[str]
    error_message: Optional[str]
    backup_id: Optional[str]
    target_database: str
    preflight: Optional[RestorePreflightReport]
    globals_result: Optional[GlobalsRestoreResult]
    database_result: Optional[DatabaseRestoreResult]
    validation_result: Optional[EquivalenceValidationResult]
    benchmark: RestoreBenchmarkMetrics
    workspace_cleaned: bool
    failed_target_db_cleaned: bool
    secrets_redacted: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "failure_category": self.failure_category,
            "error_message": self.error_message,
            "backup_id": self.backup_id,
            "target_database": self.target_database,
            "preflight": self.preflight.to_dict() if self.preflight else None,
            "globals_result": self.globals_result.to_dict() if self.globals_result else None,
            "database_result": self.database_result.to_dict() if self.database_result else None,
            "validation_result": self.validation_result.to_dict() if self.validation_result else None,
            "benchmark": self.benchmark.to_dict(),
            "workspace_cleaned": self.workspace_cleaned,
            "failed_target_db_cleaned": self.failed_target_db_cleaned,
            "secrets_redacted": self.secrets_redacted,
        }


def run_database_restore(
    target: RestoreTargetConfig,
    *,
    backup_root: str | Path,
    backup_id: Optional[str] = None,
    keyring_file: Optional[str | Path] = None,
    keyring: Optional[BackupKeyring] = None,
    manifest_postgres_version: Optional[str] = None,
    source_snapshot: Optional[RestoreEquivalenceSnapshot] = None,
    expected_tables: Sequence[str] = (),
    expected_alembic_revision: Optional[str] = None,
    jobs: int = 1,
    timeout_seconds: int = 1800,
    proposed_rto_seconds: Optional[float] = DEFAULT_PROPOSED_RTO_SECONDS,
    cleanup_failed_target_db: bool = True,
    raise_on_error: bool = True,
    check_sequences: bool = True,
    check_permissions: bool = True,
    container_inspect: Optional[Mapping[str, Any]] = None,
    network_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_inspect_by_name: Optional[Mapping[str, Mapping[str, Any]]] = None,
    volume_holders_by_name: Optional[Mapping[str, Sequence[tuple[str, str]]]] = None,
    image_inspect_by_ref: Optional[Mapping[str, Mapping[str, Any]]] = None,
    environment_note: str = "measured_in_current_execution_environment",
) -> RestoreExecutionResult:
    """Orchestrate M6.4.1-M6.4.7 restore pipeline with mandatory cleanup and RTO timing."""
    started_total = time.monotonic()
    target.validate()
    secrets_list = target.secrets_for_redaction()

    preflight: Optional[RestorePreflightReport] = None
    globals_res: Optional[GlobalsRestoreResult] = None
    db_res: Optional[DatabaseRestoreResult] = None
    val_res: Optional[EquivalenceValidationResult] = None

    preflight_s = 0.0
    decrypt_s = 0.0
    globals_s = 0.0
    pg_restore_s = 0.0
    validation_s = 0.0
    cleanup_s = 0.0

    resolved_backup_id: Optional[str] = backup_id
    encrypted_bytes = 0
    plaintext_bytes = 0
    pg_major = int(target.expected_pg_major)
    workspace_dir_path: Optional[Path] = None
    workspace_cleaned = True
    failed_target_db_cleaned = False

    def _build_benchmark(status: str) -> RestoreBenchmarkMetrics:
        total_s = round(max(0.0, time.monotonic() - started_total), 4)
        throughput: Optional[float] = None
        if total_s > 0 and plaintext_bytes > 0:
            throughput = round((plaintext_bytes / (1024.0 * 1024.0)) / total_s, 4)
        within_rto: Optional[bool] = None
        if status == "measured" and proposed_rto_seconds is not None:
            within_rto = total_s <= float(proposed_rto_seconds)
        return RestoreBenchmarkMetrics(
            backup_id=resolved_backup_id,
            rto_status=status,
            proposed_rto_seconds=float(proposed_rto_seconds) if proposed_rto_seconds is not None else None,
            measured_within_proposed_rto=within_rto,
            preflight_seconds=round(preflight_s, 4),
            decrypt_and_verify_seconds=round(decrypt_s, 4),
            globals_restore_seconds=round(globals_s, 4),
            pg_restore_seconds=round(pg_restore_s, 4),
            equivalence_validation_seconds=round(validation_s, 4),
            cleanup_seconds=round(cleanup_s, 4),
            measured_total_seconds=total_s,
            encrypted_bytes_total=int(encrypted_bytes),
            plaintext_bytes_total=int(plaintext_bytes),
            restored_tables=val_res.table_count if val_res else (db_res.restored_relation_count if db_res else 0),
            restored_rows=val_res.total_rows if val_res else 0,
            throughput_mib_per_sec=throughput,
            jobs=int(jobs),
            pg_major=pg_major,
            environment_note=environment_note,
        )

    try:
        t0 = time.monotonic()
        preflight = preflight_restore_target(
            target,
            backup_root=backup_root,
            manifest_postgres_version=manifest_postgres_version,
            container_inspect=container_inspect,
            network_inspect_by_name=network_inspect_by_name,
            volume_inspect_by_name=volume_inspect_by_name,
            volume_holders_by_name=volume_holders_by_name,
            image_inspect_by_ref=image_inspect_by_ref,
        )
        preflight_s = time.monotonic() - t0
        pg_major = preflight.server_major

        dec_started = time.monotonic()
        with isolated_restore_decryption_workspace(
            backup_root=backup_root,
            backup_id=backup_id,
            temp_root=preflight.temp_workspace_root,
            keyring_file=keyring_file,
            keyring=keyring,
            expected_pg_major=preflight.server_major,
            min_free_bytes=target.min_free_bytes,
            timeout_seconds=float(timeout_seconds),
        ) as bundle:
            decrypt_s = max(float(bundle.duration_seconds), time.monotonic() - dec_started)
            workspace_dir_path = bundle.workspace_dir
            resolved_backup_id = bundle.backup_id
            encrypted_bytes = int(
                bundle.database_dump.encrypted_size_bytes + bundle.globals_dump.encrypted_size_bytes
            )
            plaintext_bytes = int(
                bundle.database_dump.plaintext_size_bytes + bundle.globals_dump.plaintext_size_bytes
            )

            if target.apply_globals:
                tg0 = time.monotonic()
                globals_res = restore_globals_to_cluster(
                    target,
                    preflight=preflight,
                    globals_path=bundle.globals_dump.plaintext_path,
                    timeout_seconds=timeout_seconds,
                )
                globals_s = time.monotonic() - tg0

            tr0 = time.monotonic()
            db_res = restore_database_archive(
                target,
                preflight=preflight,
                dump_path=bundle.database_dump.plaintext_path,
                jobs=jobs,
                timeout_seconds=timeout_seconds,
                cleanup_failed_target_db=cleanup_failed_target_db,
            )
            pg_restore_s = time.monotonic() - tr0

            tv0 = time.monotonic()
            try:
                val_res = validate_restored_database_equivalence(
                    target,
                    preflight=preflight,
                    source_snapshot=source_snapshot,
                    expected_tables=expected_tables,
                    expected_alembic_revision=expected_alembic_revision,
                    check_sequences=check_sequences,
                    check_permissions=check_permissions,
                )
            except Exception:
                if cleanup_failed_target_db and db_res.database_created:
                    _drop_disposable_target_database_on_abort(target, preflight=preflight)
                    failed_target_db_cleaned = True
                raise
            finally:
                validation_s = time.monotonic() - tv0

        tc0 = time.monotonic()
        if workspace_dir_path is not None:
            workspace_cleaned = not workspace_dir_path.exists()
        cleanup_s = time.monotonic() - tc0

        return RestoreExecutionResult(
            status="succeeded",
            failure_category=None,
            error_message=None,
            backup_id=resolved_backup_id,
            target_database=target.target_database,
            preflight=preflight,
            globals_result=globals_res,
            database_result=db_res,
            validation_result=val_res,
            benchmark=_build_benchmark("measured"),
            workspace_cleaned=workspace_cleaned,
            failed_target_db_cleaned=failed_target_db_cleaned,
            secrets_redacted=True,
        )
    except Exception as exc:
        if workspace_dir_path is not None:
            workspace_cleaned = not workspace_dir_path.exists()
        if cleanup_failed_target_db and db_res is not None and db_res.database_created and preflight is not None:
            failed_target_db_cleaned = True
        if raise_on_error:
            raise
        taxonomy_entry = classify_restore_failure(exc)
        safe_err = redact_restore_secrets(str(exc), extra_secrets=secrets_list)
        return RestoreExecutionResult(
            status="failed",
            failure_category=taxonomy_entry.failure_category,
            error_message=safe_err,
            backup_id=resolved_backup_id,
            target_database=target.target_database,
            preflight=preflight,
            globals_result=globals_res,
            database_result=db_res,
            validation_result=val_res,
            benchmark=_build_benchmark("unmeasured"),
            workspace_cleaned=workspace_cleaned,
            failed_target_db_cleaned=failed_target_db_cleaned,
            secrets_redacted=True,
        )


def _target_from_cli_args(args: argparse.Namespace) -> RestoreTargetConfig:
    overrides: dict[str, Any] = {}
    if getattr(args, "host", None):
        overrides["host"] = args.host
    if getattr(args, "port", None) is not None:
        overrides["port"] = int(args.port)
    if getattr(args, "target_db", None):
        overrides["target_database"] = args.target_db
    if getattr(args, "admin_user", None):
        overrides["admin_user"] = args.admin_user
    if getattr(args, "temp_root", None):
        overrides["temp_root"] = Path(args.temp_root)
    if getattr(args, "container_name", None):
        overrides["disposable_container_name"] = args.container_name
    if getattr(args, "apply_globals", False):
        overrides["apply_globals"] = True
    if getattr(args, "no_create_db", False):
        overrides["create_target_db"] = False
    if getattr(args, "allow_existing_empty_db", False):
        overrides["allow_existing_empty_db"] = True
    base = RestoreTargetConfig.from_env()
    return replace(base, **overrides) if overrides else base


def _build_restore_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m streamforge.storage.backup_restore",
        description="StreamForge M6.4 PostgreSQL 16 encrypted backup restore CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common_target_flags(p: argparse.ArgumentParser) -> None:
        p.add_argument("--host", default=None, help="Disposable PostgreSQL target host.")
        p.add_argument("--port", type=int, default=None, help="Disposable PostgreSQL target port.")
        p.add_argument("--target-db", default=None, help="Target database name.")
        p.add_argument("--admin-user", default=None, help="PostgreSQL role used for restore.")
        p.add_argument("--temp-root", default=None, help="Isolated temporary decryption root.")
        p.add_argument("--container-name", default=None, help="Approved disposable Docker container name.")
        p.add_argument("--apply-globals", action="store_true", help="Replay filtered non-bootstrap roles from globals.sql.")
        p.add_argument("--no-create-db", action="store_true", help="Require target database to already exist and be empty.")
        p.add_argument("--allow-existing-empty-db", action="store_true", help="Allow restore into an audited empty DB.")
        p.add_argument("--json", action="store_true", help="Emit machine-readable JSON output.")

    p_pre = sub.add_parser("preflight", help="Run read-only safety, isolation, version, and emptiness preflight.")
    p_pre.add_argument("--backup-root", default=None, help="Optional backup root for boundary validation.")
    _add_common_target_flags(p_pre)

    p_dec = sub.add_parser("decrypt-check", help="Authenticate, verify, decrypt in isolation, validate, and clean up.")
    p_dec.add_argument("--backup-root", required=True, help="Backup root directory.")
    p_dec.add_argument("--backup-id", default=None, help="Backup generation ID (defaults to latest).")
    p_dec.add_argument("--keyring-file", default=None, help="Backup decryption keyring JSON file.")
    p_dec.add_argument("--temp-root", default=None, help="Isolated temporary decryption root.")
    p_dec.add_argument("--json", action="store_true", help="Emit machine-readable JSON output.")

    p_res = sub.add_parser("restore", help="Execute full M6.4 encrypted backup restoration pipeline.")
    p_res.add_argument("--backup-root", required=True, help="Backup root directory.")
    p_res.add_argument("--backup-id", default=None, help="Backup generation ID (defaults to latest).")
    p_res.add_argument("--keyring-file", default=None, help="Backup decryption keyring JSON file.")
    p_res.add_argument("--jobs", type=int, default=1, help="Parallel pg_restore workers.")
    p_res.add_argument("--timeout-seconds", type=int, default=1800, help="Per-phase timeout in seconds.")
    p_res.add_argument("--expected-table", action="append", default=[], help="Expected restored table name (repeatable).")
    p_res.add_argument("--expected-alembic-revision", default=None, help="Expected Alembic revision in restored DB.")
    p_res.add_argument(
        "--proposed-rto-seconds",
        type=float,
        default=DEFAULT_PROPOSED_RTO_SECONDS,
        help="Proposed RTO threshold compared against measured total duration.",
    )
    _add_common_target_flags(p_res)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning structured taxonomy exit codes without leaking credentials."""
    parser = _build_restore_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    extra_secrets: list[str] = []

    try:
        if args.command == "preflight":
            target = _target_from_cli_args(args)
            extra_secrets = target.secrets_for_redaction()
            report = preflight_restore_target(target, backup_root=args.backup_root)
            print(redact_restore_secrets(json.dumps(report.to_dict(), indent=2), extra_secrets=extra_secrets))
            return 0

        if args.command == "decrypt-check":
            temp_root = (
                args.temp_root
                or os.getenv("STREAMFORGE_RESTORE_TEMP_DIR")
                or os.getenv("STREAMFORGE_RESTORE_TEMP_ROOT")
            )
            with isolated_restore_decryption_workspace(
                backup_root=args.backup_root,
                backup_id=args.backup_id,
                temp_root=temp_root,
                keyring_file=args.keyring_file,
            ) as bundle:
                ws_dir = bundle.workspace_dir
                payload = {
                    "status": "succeeded",
                    "backup_id": bundle.backup_id,
                    "key_id": bundle.manifest_key_id,
                    "dump_plaintext_bytes": bundle.database_dump.plaintext_size_bytes,
                    "globals_plaintext_bytes": bundle.globals_dump.plaintext_size_bytes,
                    "decrypt_duration_seconds": bundle.duration_seconds,
                    "workspace_cleaned": None,
                }
            payload["workspace_cleaned"] = not ws_dir.exists()
            print(json.dumps(payload, indent=2))
            return 0

        if args.command == "restore":
            target = _target_from_cli_args(args)
            extra_secrets = target.secrets_for_redaction()
            result = run_database_restore(
                target,
                backup_root=args.backup_root,
                backup_id=args.backup_id,
                keyring_file=args.keyring_file,
                jobs=args.jobs,
                timeout_seconds=args.timeout_seconds,
                expected_tables=tuple(args.expected_table or ()),
                expected_alembic_revision=args.expected_alembic_revision,
                proposed_rto_seconds=args.proposed_rto_seconds,
                raise_on_error=False,
            )
            print(redact_restore_secrets(json.dumps(result.to_dict(), indent=2), extra_secrets=extra_secrets))
            if result.status == "succeeded":
                return 0
            entry = RESTORE_FAILURE_TAXONOMY.get(result.failure_category or "")
            return entry.exit_code if entry is not None else 1

        parser.error(f"Unsupported command: {args.command}")
        return 2
    except Exception as exc:
        entry = classify_restore_failure(exc)
        safe_msg = redact_restore_secrets(str(exc), extra_secrets=extra_secrets)
        err_payload = {
            "status": "failed",
            "failure_category": entry.failure_category,
            "error_message": safe_msg,
        }
        print(json.dumps(err_payload, indent=2), file=sys.stderr)
        return entry.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
