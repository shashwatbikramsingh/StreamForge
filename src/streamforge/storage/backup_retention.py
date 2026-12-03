"""Automated encrypted backup retention, safe quarantine deletion, and locking (M6.3.3).

Implements strict fail-closed lifecycle management for SFBKPENC v1 PostgreSQL
backup generations:
- Exclusive non-blocking advisory locking on ``<backup_root>/.lock`` preventing
  overlapping ``backup`` and ``prune`` executions across POSIX (``fcntl.flock``)
  and Windows (``msvcrt.locking``).
- Cryptographic candidate discovery & verification using M6.3.2
  ``verify_generation_crypto()`` so incomplete, unverified, missing-key, or
  tampered directories NEVER count toward ``retain_count`` and are preserved
  for manual investigation.
- Unconditional protection of the newest verified backup generation and exact
  configurable ``retain_count >= 1``.
- Full ``--dry-run`` simulation without filesystem mutations.
- Same-filesystem ``.deleting/`` quarantine and symlink-safe bottom-up removal
  with idempotent recovery of interrupted cleanups.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

if os.name == "nt":
    import ctypes
    from ctypes import wintypes as _wintypes
    import msvcrt

    class _WinOverlapped(ctypes.Structure):
        _fields_ = [
            ("Internal", ctypes.c_size_t),
            ("InternalHigh", ctypes.c_size_t),
            ("Offset", _wintypes.DWORD),
            ("OffsetHigh", _wintypes.DWORD),
            ("hEvent", _wintypes.HANDLE),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.LockFileEx.argtypes = [
        _wintypes.HANDLE,
        _wintypes.DWORD,
        _wintypes.DWORD,
        _wintypes.DWORD,
        _wintypes.DWORD,
        ctypes.POINTER(_WinOverlapped),
    ]
    _kernel32.LockFileEx.restype = _wintypes.BOOL
    _kernel32.UnlockFileEx.argtypes = [
        _wintypes.HANDLE,
        _wintypes.DWORD,
        _wintypes.DWORD,
        _wintypes.DWORD,
        ctypes.POINTER(_WinOverlapped),
    ]
    _kernel32.UnlockFileEx.restype = _wintypes.BOOL
    _LOCKFILE_FAIL_IMMEDIATELY = 0x00000001
    _LOCKFILE_EXCLUSIVE_LOCK = 0x00000002
else:
    import fcntl

from streamforge.storage.backup_crypto import (
    BackupCryptoError,
    BackupError,
    BackupKeyError,
    BackupKeyring,
    BackupManifestError,
    BackupSafetyError,
    _best_effort_chmod,
    _is_within,
    _resolve_canonical_path,
    fsync_dir,
    verify_generation_crypto,
)

LOCK_FILENAME = ".lock"
STAGING_DIRNAME = ".staging"
QUARANTINE_DIRNAME = ".deleting"
_RESERVED_CONTROL_NAMES = frozenset({LOCK_FILENAME, STAGING_DIRNAME, QUARANTINE_DIRNAME})


class BackupLockError(BackupSafetyError):
    """Raised when an exclusive backup/prune lock is already held."""


class BackupRetentionError(BackupError):
    """Raised when retention configuration, discovery, or safe cleanup fails."""


@dataclass(frozen=True)
class VerifiedGeneration:
    """Metadata for a single cryptographically verified backup generation."""

    backup_id: str
    path: Path
    created_at_utc: str
    created_at_dt: datetime
    key_id: str
    verification_status: str
    verification_scope: str

    def to_audit_dict(self) -> dict[str, Any]:
        return {
            "backup_id": self.backup_id,
            "path": str(self.path),
            "created_at_utc": self.created_at_utc,
            "key_id": self.key_id,
            "verification_status": self.verification_status,
            "verification_scope": self.verification_scope,
        }


@dataclass(frozen=True)
class SuspiciousGenerationRecord:
    """Non-verified, incomplete, or suspicious directory/entry preserved for inspection."""

    name: str
    path: str
    category: str
    reason: str
    detail: str
    counted_toward_retention: bool = False
    deleted: bool = False


@dataclass(frozen=True)
class DeletionAuditRecord:
    """Explicit audit entry for an expired verified backup deletion or dry-run proposal."""

    backup_id: str
    created_at_utc: str
    key_id: str
    generation_path: str
    quarantine_path: str
    action: str
    verified_before_delete: bool
    reason: str


@dataclass(frozen=True)
class QuarantineRecoveryRecord:
    """Audit entry for an abandoned deletion recovered cleanly from .deleting/."""

    name: str
    quarantine_path: str
    action: str


@dataclass(frozen=True)
class RetentionResult:
    """Complete structured output from a backup retention / prune run."""

    status: str
    dry_run: bool
    retain_count: int
    backup_root: str
    executed_at_utc: str
    protected_newest_backup_id: Optional[str]
    verified_count: int
    retained_backup_ids: list[str]
    expired_backup_ids: list[str]
    retained_generations: list[dict[str, Any]] = field(default_factory=list)
    deletion_audit: list[DeletionAuditRecord] = field(default_factory=list)
    suspicious_generations: list[SuspiciousGenerationRecord] = field(default_factory=list)
    ignored_staging_entries: list[str] = field(default_factory=list)
    quarantine_recoveries: list[QuarantineRecoveryRecord] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def format_human(self) -> str:
        """Render concise operational report suitable for operator review/logs."""
        mode = "DRY-RUN" if self.dry_run else "EXECUTED"
        lines = [
            f"StreamForge Backup Retention [{mode}] status={self.status}",
            f"  Backup Root      : {self.backup_root}",
            f"  Executed At UTC  : {self.executed_at_utc}",
            f"  Retain Count     : {self.retain_count}",
            f"  Verified Found   : {self.verified_count}",
            f"  Newest Protected : {self.protected_newest_backup_id or 'NONE'}",
            f"  Retained ({len(self.retained_backup_ids)})     : {', '.join(self.retained_backup_ids) or 'none'}",
            f"  {'Proposed Delete' if self.dry_run else 'Deleted'} ({len(self.expired_backup_ids)}) : {', '.join(self.expired_backup_ids) or 'none'}",
        ]
        if self.quarantine_recoveries:
            lines.append("  Quarantine Recoveries:")
            for rec in self.quarantine_recoveries:
                lines.append(f"    - {rec.name} ({rec.action}) path={rec.quarantine_path}")
        if self.deletion_audit:
            lines.append("  Deletion Audit:")
            for item in self.deletion_audit:
                lines.append(
                    f"    - [{item.action}] backup_id={item.backup_id} "
                    f"created={item.created_at_utc} key_id={item.key_id} "
                    f"verified={item.verified_before_delete} path={item.generation_path}"
                )
        if self.suspicious_generations:
            lines.append("  Preserved Unverified/Suspicious Entries (NOT counted toward quota):")
            for sus in self.suspicious_generations:
                lines.append(
                    f"    - {sus.name} [{sus.category}] reason={sus.reason}: {sus.detail}"
                )
        if self.ignored_staging_entries:
            lines.append(
                f"  Ignored Staging Entries : {', '.join(self.ignored_staging_entries)}"
            )
        return "\n".join(lines)


def ensure_safe_backup_root_for_retention(
    root_input: str | Path,
    canonical_root: Path,
) -> Path:
    """Verify backup root itself is not a symlink and exists as an isolated directory."""
    candidate = Path(str(root_input).strip()).expanduser()
    try:
        if os.path.islink(candidate):
            raise BackupSafetyError(
                f"Refusing symlink as backup destination root: '{candidate}'."
            )
    except OSError as exc:
        raise BackupSafetyError(
            f"Unable to inspect backup destination root '{candidate}': {type(exc).__name__}"
        ) from exc

    if canonical_root != _resolve_canonical_path(canonical_root, label="backup root"):
        raise BackupSafetyError(
            f"Backup root failed canonical path verification: '{canonical_root}'."
        )
    if canonical_root.exists():
        if os.path.islink(canonical_root) or not canonical_root.is_dir():
            raise BackupSafetyError(
                f"Backup destination must be a real non-symlink directory: '{canonical_root}'."
            )
    return canonical_root


def _acquire_nonblocking_fd_lock(
    fd: int,
    lock_path: Path,
    *,
    operation: str,
    shared: bool = False,
) -> None:
    if os.name == "nt":
        handle = msvcrt.get_osfhandle(fd)
        flags = _LOCKFILE_FAIL_IMMEDIATELY if shared else (_LOCKFILE_FAIL_IMMEDIATELY | _LOCKFILE_EXCLUSIVE_LOCK)
        ov = _WinOverlapped()
        ok = _kernel32.LockFileEx(handle, flags, 0, 1, 0, ctypes.byref(ov))
        if not ok:
            mode_label = "shared" if shared else "exclusive"
            raise BackupLockError(
                f"Cannot acquire {mode_label} backup lock '{lock_path}' for '{operation}': "
                "conflicting backup, prune, or verify operation is already running."
            )
    else:
        lock_flag = (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB
        try:
            fcntl.flock(fd, lock_flag)
        except OSError as exc:
            mode_label = "shared" if shared else "exclusive"
            raise BackupLockError(
                f"Cannot acquire {mode_label} backup lock '{lock_path}' for '{operation}': "
                "conflicting backup, prune, or verify operation is already running."
            ) from exc


def _release_fd_lock(fd: int) -> None:
    if os.name == "nt":
        try:
            handle = msvcrt.get_osfhandle(fd)
            ov = _WinOverlapped()
            _kernel32.UnlockFileEx(handle, 0, 1, 0, ctypes.byref(ov))
        except OSError:
            pass
    else:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass


def _root_has_mutable_state_without_lock(canonical_root: Path) -> Optional[str]:
    """Return reason if canonical_root has generations or quarantine/staging state while .lock is absent."""
    if not canonical_root.exists():
        return None
    with os.scandir(canonical_root) as it:
        for entry in it:
            if entry.name == LOCK_FILENAME:
                continue
            if entry.name == QUARANTINE_DIRNAME:
                if entry.is_symlink():
                    return "a symlinked .deleting/ directory"
                if entry.is_dir(follow_symlinks=False):
                    with os.scandir(entry.path) as q_it:
                        if any(q_it):
                            return "existing .deleting/ quarantine entries"
                else:
                    return "an unexpected .deleting file"
                continue
            if entry.name == STAGING_DIRNAME:
                if entry.is_symlink():
                    return "a symlinked .staging/ directory"
                if entry.is_dir(follow_symlinks=False):
                    with os.scandir(entry.path) as s_it:
                        if any(s_it):
                            return "existing .staging/ entries"
                else:
                    return "an unexpected .staging file"
                continue
            return f"existing backup generation/entry '{entry.name}'"
    return None


@contextmanager
def backup_advisory_lock(
    canonical_root: Path,
    *,
    operation: str,
    shared: bool = False,
    create_if_missing: bool = True,
) -> Iterator[Optional[Path]]:
    """Acquire non-blocking shared or exclusive advisory lock on <backup_root>/.lock.

    - ``shared=False`` (default): exclusive lock for ``backup`` and ``prune``.
    - ``shared=True``: shared lock for concurrent read-only ``verify`` while
      blocking against exclusive ``backup`` or ``prune``.
    - When ``create_if_missing=False``, never creates or writes ``.lock``; if ``.lock``
      is absent alongside mutable backup/quarantine/staging entries, fails closed.
    """
    lock_path = canonical_root / LOCK_FILENAME
    try:
        if os.path.islink(lock_path):
            raise BackupSafetyError(f"Refusing symlink lock file '{lock_path}'.")
    except OSError as exc:
        raise BackupSafetyError(
            f"Unable to inspect lock file '{lock_path}': {type(exc).__name__}"
        ) from exc

    if not create_if_missing and not lock_path.exists():
        mutable_reason = _root_has_mutable_state_without_lock(canonical_root)
        if mutable_reason is not None:
            raise BackupLockError(
                f"Cannot execute '{operation}' without advisory lock '{lock_path}': "
                f"backup root contains {mutable_reason}; aborting rather than scanning "
                "without coordination against concurrent writers."
            )
        yield None
        return

    if shared and not create_if_missing:
        flags = os.O_RDONLY
    elif not create_if_missing:
        flags = os.O_RDWR
    else:
        flags = os.O_CREAT | os.O_RDWR

    fd = os.open(str(lock_path), flags, 0o600)
    try:
        _acquire_nonblocking_fd_lock(fd, lock_path, operation=operation, shared=shared)
        if create_if_missing and not shared:
            _best_effort_chmod(lock_path, 0o600)
            # Record non-secret advisory metadata inside locked descriptor
            meta = json.dumps(
                {
                    "pid": os.getpid(),
                    "operation": operation,
                    "acquired_at_utc": datetime.now(timezone.utc).isoformat(),
                }
            ).encode("utf-8")
            if os.name == "nt":
                os.lseek(fd, 1, os.SEEK_SET)
                os.write(fd, meta.ljust(512, b" ") + b"\n")
            else:
                os.lseek(fd, 0, os.SEEK_SET)
                os.ftruncate(fd, 0)
                os.write(fd, meta + b"\n")
        yield lock_path
    finally:
        try:
            _release_fd_lock(fd)
        finally:
            try:
                os.close(fd)
            except OSError:
                pass


@contextmanager
def exclusive_backup_lock(
    canonical_root: Path,
    *,
    operation: str,
    create_if_missing: bool = True,
) -> Iterator[Optional[Path]]:
    """Backward-compatible alias acquiring an exclusive non-blocking advisory lock."""
    with backup_advisory_lock(
        canonical_root,
        operation=operation,
        shared=False,
        create_if_missing=create_if_missing,
    ) as lock_path:
        yield lock_path


@contextmanager
def shared_backup_lock(
    canonical_root: Path,
    *,
    operation: str = "verify",
    create_if_missing: bool = False,
) -> Iterator[Optional[Path]]:
    """Acquire shared non-blocking advisory lock allowing concurrent read-only verification."""
    with backup_advisory_lock(
        canonical_root,
        operation=operation,
        shared=True,
        create_if_missing=create_if_missing,
    ) as lock_path:
        yield lock_path


def _contains_symlink_descendant(directory: Path, *, max_depth: int = 8) -> Optional[Path]:
    """Traverse directory tree without following symlinks and return first symlink found."""
    stack: list[tuple[Path, int]] = [(directory, 0)]
    while stack:
        current, depth = stack.pop()
        if depth > max_depth:
            raise BackupSafetyError(
                f"Directory nesting depth exceeded safe limit inside '{directory}'."
            )
        with os.scandir(current) as it:
            for entry in it:
                entry_path = Path(entry.path)
                if entry.is_symlink():
                    return entry_path
                if entry.is_dir(follow_symlinks=False):
                    stack.append((entry_path, depth + 1))
    return None


def _safe_remove_tree_no_symlinks(
    target_dir: Path,
    *,
    allowed_parent: Path,
) -> None:
    """Delete target_dir strictly inside allowed_parent without following or traversing symlinks."""
    resolved_parent = _resolve_canonical_path(allowed_parent, label="allowed parent")
    if os.path.islink(target_dir):
        raise BackupSafetyError(f"Refusing symlink directory deletion: '{target_dir}'.")
    resolved_target = _resolve_canonical_path(target_dir, label="deletion target")
    if resolved_target.parent != resolved_parent or not _is_within(resolved_target, resolved_parent):
        raise BackupSafetyError(
            f"Refusing unauthorized deletion outside allowed directory '{resolved_parent}': '{resolved_target}'."
        )
    if resolved_target in (resolved_parent, resolved_parent.parent):
        raise BackupSafetyError(f"Refusing deletion of root/parent directory '{resolved_target}'.")

    # Reject any nested symlink before modifying any child entry
    nested_link = _contains_symlink_descendant(resolved_target)
    if nested_link is not None:
        raise BackupSafetyError(
            f"Refusing recursive deletion because symlink exists inside target: '{nested_link}'."
        )

    # Bottom-up manual unlink + rmdir strictly within verified directory tree
    subdirs_postorder: list[Path] = []
    walk_stack: list[tuple[Path, bool]] = [(resolved_target, False)]
    while walk_stack:
        cur, expanded = walk_stack.pop()
        if expanded:
            subdirs_postorder.append(cur)
            continue
        walk_stack.append((cur, True))
        with os.scandir(cur) as it:
            for entry in it:
                ep = Path(entry.path)
                if entry.is_symlink():
                    raise BackupSafetyError(
                        f"Refusing symlink encountered during deletion: '{ep}'."
                    )
                if entry.is_dir(follow_symlinks=False):
                    walk_stack.append((ep, False))
                else:
                    os.unlink(ep)

    for d in subdirs_postorder:
        os.rmdir(d)
    fsync_dir(resolved_parent)


def _parse_utc_timestamp(ts_raw: str) -> datetime:
    dt = datetime.fromisoformat(ts_raw)
    if dt.tzinfo is None:
        raise BackupManifestError(f"Manifest timestamp lacks UTC/timezone offset: {ts_raw!r}.")
    return dt.astimezone(timezone.utc)


def _classify_and_verify_generations(
    canonical_root: Path,
    *,
    keyring: BackupKeyring,
) -> tuple[list[VerifiedGeneration], list[SuspiciousGenerationRecord], list[str]]:
    """Discover children of canonical_root, verify candidates cryptographically, and classify."""
    verified: list[VerifiedGeneration] = []
    suspicious: list[SuspiciousGenerationRecord] = []
    ignored_staging: list[str] = []

    if not canonical_root.exists():
        return verified, suspicious, ignored_staging

    staging_dir = canonical_root / STAGING_DIRNAME
    if staging_dir.exists() and not os.path.islink(staging_dir) and staging_dir.is_dir():
        with os.scandir(staging_dir) as st_it:
            for st_entry in sorted(st_it, key=lambda e: e.name):
                ignored_staging.append(st_entry.name)

    with os.scandir(canonical_root) as it:
        entries = sorted(list(it), key=lambda e: e.name)

    for entry in entries:
        name = entry.name
        entry_path = canonical_root / name

        if name in _RESERVED_CONTROL_NAMES:
            if name in (STAGING_DIRNAME, QUARANTINE_DIRNAME) and entry.is_symlink():
                suspicious.append(
                    SuspiciousGenerationRecord(
                        name=name,
                        path=str(entry_path),
                        category="symlink_control_directory",
                        reason="symlink_not_allowed",
                        detail=f"Control directory '{name}' was replaced by a symlink.",
                    )
                )
            continue

        if entry.is_symlink():
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(entry_path),
                    category="symlink_entry",
                    reason="symlink_generation_directory",
                    detail=f"Refusing symlink directory/file '{entry_path}'; preserved without dereferencing.",
                )
            )
            continue

        if not entry.is_dir(follow_symlinks=False):
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(entry_path),
                    category="unexpected_file",
                    reason="not_a_directory",
                    detail="Unexpected non-directory file inside backup root; preserved.",
                )
            )
            continue

        canonical_entry = _resolve_canonical_path(entry_path, label="generation candidate")
        if canonical_entry.parent != canonical_root:
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(entry_path),
                    category="path_escape",
                    reason="outside_backup_root",
                    detail=f"Canonical entry '{canonical_entry}' is not a direct child of '{canonical_root}'.",
                )
            )
            continue

        nested_symlink = _contains_symlink_descendant(canonical_entry)
        if nested_symlink is not None:
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(canonical_entry),
                    category="symlink_inside_generation",
                    reason="symlink_inside_generation",
                    detail=f"Symlink detected inside generation directory: '{nested_symlink.name}'.",
                )
            )
            continue

        if (canonical_entry / ".in_progress.json").exists():
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(canonical_entry),
                    category="incomplete_generation",
                    reason="in_progress_marker_present",
                    detail="Found .in_progress.json marker inside generation directory.",
                )
            )
            continue

        if not (canonical_entry / "manifest.json").is_file():
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(canonical_entry),
                    category="missing_manifest",
                    reason="missing_manifest",
                    detail="manifest.json is missing or not a regular file.",
                )
            )
            continue

        try:
            manifest = verify_generation_crypto(
                canonical_entry,
                keyring=keyring,
                expected_backup_id=name,
            )
            if manifest.get("generation_status") != "completed":
                raise BackupManifestError(
                    f"Generation status is {manifest.get('generation_status')!r}, expected 'completed'."
                )
            created_dt = _parse_utc_timestamp(str(manifest["created_at_utc"]))
            ver_block = manifest["verification"]
            enc_block = manifest["encryption"]
            verified.append(
                VerifiedGeneration(
                    backup_id=str(manifest["backup_id"]),
                    path=canonical_entry,
                    created_at_utc=str(manifest["created_at_utc"]),
                    created_at_dt=created_dt,
                    key_id=str(enc_block["key_id"]),
                    verification_status=str(ver_block["status"]),
                    verification_scope=str(ver_block["scope"]),
                )
            )
        except (BackupCryptoError, BackupSafetyError, BackupError) as exc:
            suspicious.append(
                SuspiciousGenerationRecord(
                    name=name,
                    path=str(canonical_entry),
                    category="unverified_or_corrupted",
                    reason=type(exc).__name__,
                    detail=str(exc),
                )
            )

    # Deterministic newest-first ordering by authenticated UTC creation timestamp, then backup_id
    verified.sort(key=lambda g: (g.created_at_dt, g.backup_id), reverse=True)
    return verified, suspicious, ignored_staging


def _recover_quarantine_dir(
    quarantine_root: Path,
    *,
    dry_run: bool,
) -> list[QuarantineRecoveryRecord]:
    """Recover and safely purge abandoned generations in .deleting/ under exclusive lock."""
    recoveries: list[QuarantineRecoveryRecord] = []
    if not quarantine_root.exists():
        return recoveries
    if os.path.islink(quarantine_root) or not quarantine_root.is_dir():
        raise BackupSafetyError(
            f"Quarantine directory '{quarantine_root}' must be a real non-symlink directory."
        )

    with os.scandir(quarantine_root) as it:
        q_entries = sorted(list(it), key=lambda e: e.name)

    for entry in q_entries:
        q_path = quarantine_root / entry.name
        if entry.is_symlink():
            raise BackupSafetyError(
                f"Refusing symlink inside quarantine directory '{quarantine_root}': '{q_path}'."
            )
        if not entry.is_dir(follow_symlinks=False):
            if dry_run:
                recoveries.append(
                    QuarantineRecoveryRecord(
                        name=entry.name,
                        quarantine_path=str(q_path),
                        action="dry_run_would_recover_file",
                    )
                )
            else:
                os.unlink(q_path)
                fsync_dir(quarantine_root)
                recoveries.append(
                    QuarantineRecoveryRecord(
                        name=entry.name,
                        quarantine_path=str(q_path),
                        action="recovered_unlinked_file",
                    )
                )
            continue

        if dry_run:
            recoveries.append(
                QuarantineRecoveryRecord(
                    name=entry.name,
                    quarantine_path=str(q_path),
                    action="dry_run_would_recover_quarantine",
                )
            )
        else:
            _safe_remove_tree_no_symlinks(q_path, allowed_parent=quarantine_root)
            recoveries.append(
                QuarantineRecoveryRecord(
                    name=entry.name,
                    quarantine_path=str(q_path),
                    action="recovered_deleted",
                )
            )
    return recoveries


def prune_generations_locked(
    canonical_root: Path,
    *,
    keyring: BackupKeyring,
    retain_count: int,
    dry_run: bool = False,
    _post_quarantine_hook: Optional[Callable[[Path], None]] = None,
) -> RetentionResult:
    """Execute retention discovery, verification, quarantine, and safe cleanup under active lock."""
    if isinstance(retain_count, bool) or not isinstance(retain_count, int) or retain_count < 1:
        raise BackupRetentionError(
            f"retain_count must be an integer >= 1, got {retain_count!r}."
        )

    quarantine_root = canonical_root / QUARANTINE_DIRNAME
    quarantine_recoveries = _recover_quarantine_dir(quarantine_root, dry_run=dry_run)

    verified, suspicious, ignored_staging = _classify_and_verify_generations(
        canonical_root,
        keyring=keyring,
    )

    if not verified:
        return RetentionResult(
            status="dry_run" if dry_run else "completed",
            dry_run=dry_run,
            retain_count=retain_count,
            backup_root=str(canonical_root),
            executed_at_utc=datetime.now(timezone.utc).isoformat(),
            protected_newest_backup_id=None,
            verified_count=0,
            retained_backup_ids=[],
            expired_backup_ids=[],
            retained_generations=[],
            deletion_audit=[],
            suspicious_generations=suspicious,
            ignored_staging_entries=ignored_staging,
            quarantine_recoveries=quarantine_recoveries,
            warnings=(
                ["No verified backup generations found; zero deletions performed."]
                if suspicious or ignored_staging
                else []
            ),
        )

    newest_protected = verified[0]
    retained = verified[:retain_count]
    expired = verified[retain_count:]

    # Mandatory safety assertions before any deletion occurs
    if newest_protected not in retained or len(retained) < 1:
        raise BackupRetentionError("Retention safety invariant violated: newest backup not protected.")

    deletion_audit: list[DeletionAuditRecord] = []
    if expired and not dry_run:
        quarantine_root.mkdir(parents=True, exist_ok=True)
        _best_effort_chmod(quarantine_root, 0o700)
        fsync_dir(canonical_root)

    for candidate in expired:
        if candidate.backup_id == newest_protected.backup_id:
            raise BackupRetentionError(
                f"Refusing to delete protected newest generation '{candidate.backup_id}'."
            )
        if os.path.islink(candidate.path) or candidate.path.parent != canonical_root:
            raise BackupSafetyError(
                f"Refusing unsafe deletion candidate outside canonical root: '{candidate.path}'."
            )
        if _contains_symlink_descendant(candidate.path) is not None:
            raise BackupSafetyError(
                f"Refusing deletion candidate containing symlinks: '{candidate.path}'."
            )

        q_target = quarantine_root / candidate.backup_id
        if dry_run:
            deletion_audit.append(
                DeletionAuditRecord(
                    backup_id=candidate.backup_id,
                    created_at_utc=candidate.created_at_utc,
                    key_id=candidate.key_id,
                    generation_path=str(candidate.path),
                    quarantine_path=str(q_target),
                    action="dry_run_would_delete",
                    verified_before_delete=True,
                    reason="expired_verified_beyond_retain_count",
                )
            )
            continue

        if q_target.exists():
            raise BackupSafetyError(
                f"Quarantine target already exists unexpectedly: '{q_target}'."
            )
        os.replace(candidate.path, q_target)
        fsync_dir(canonical_root)

        if _post_quarantine_hook is not None:
            _post_quarantine_hook(q_target)

        _safe_remove_tree_no_symlinks(q_target, allowed_parent=quarantine_root)
        deletion_audit.append(
            DeletionAuditRecord(
                backup_id=candidate.backup_id,
                created_at_utc=candidate.created_at_utc,
                key_id=candidate.key_id,
                generation_path=str(candidate.path),
                quarantine_path=str(q_target),
                action="deleted",
                verified_before_delete=True,
                reason="expired_verified_beyond_retain_count",
            )
        )

    return RetentionResult(
        status="dry_run" if dry_run else "completed",
        dry_run=dry_run,
        retain_count=retain_count,
        backup_root=str(canonical_root),
        executed_at_utc=datetime.now(timezone.utc).isoformat(),
        protected_newest_backup_id=newest_protected.backup_id,
        verified_count=len(verified),
        retained_backup_ids=[g.backup_id for g in retained],
        expired_backup_ids=[g.backup_id for g in expired],
        retained_generations=[g.to_audit_dict() for g in retained],
        deletion_audit=deletion_audit,
        suspicious_generations=suspicious,
        ignored_staging_entries=ignored_staging,
        quarantine_recoveries=quarantine_recoveries,
        warnings=[],
    )
