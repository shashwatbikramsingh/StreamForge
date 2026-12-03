"""Automated backup scheduling, isolated job status tracking, and template rendering (M6.3.5).

Provides strictly one-shot scheduled backup orchestration and scheduler configuration
generators without introducing an always-on background scheduler loop or auto-enabling
system-level scheduled jobs during development or testing:
- Windows Task Scheduler XML rendering & structural/security validation (explicit UTC,
  ``IgnoreNew`` non-overlap, ``StartWhenAvailable`` missed-run recovery,
  ``ExecutionTimeLimit``, zero embedded credentials).
- Linux systemd ``streamforge-backup.service`` (``Type=oneshot``) and
  ``streamforge-backup.timer`` (explicit ``UTC`` ``OnCalendar``, ``Persistent=true``)
  template rendering & INI/security validation.
- 10-step single-lock runtime execution: config -> destination -> keyring ->
  exclusive ``.lock`` -> encrypted ``pg_dump`` + ``pg_dumpall`` -> cryptographic
  self-check -> atomic promotion -> independent ``pg_restore --list`` & globals
  verification -> conditional retention (only if explicitly configured AND verified) ->
  atomic isolated ``backup_status.json`` persistence + structured redacted logging.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import errno
import json
import os
from pathlib import Path
import re
import shutil
import sys
import threading
import time
from typing import Any, Callable, Iterator, Optional, Sequence
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape as _xml_escape

from streamforge.storage.backup_crypto import (
    BackupCryptoError,
    BackupError,
    BackupKeyError,
    BackupKeyring,
    BackupManifestError,
    BackupSafetyError,
    _best_effort_chmod,
    _collect_protected_pgdata_prefixes,
    _is_within,
    _resolve_canonical_path,
    atomic_write_text,
    load_backup_keyring,
    validate_keyring_path,
)
from streamforge.storage.backup_retention import (
    LOCK_FILENAME,
    BackupLockError,
    BackupRetentionError,
    _acquire_nonblocking_fd_lock,
    _release_fd_lock,
)
from streamforge.storage.backup_verify import BackupVerificationError

_REPO_ROOT = Path(__file__).resolve().parents[3]
_FORBIDDEN_STATUS_PARTS = frozenset({"streamforge_postgres_data"})
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_VALID_CADENCES = frozenset({"daily", "hourly", "weekly", "interval"})
_VALID_DAYS = frozenset({"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"})
_VALID_MODES = frozenset({"container", "python_cli"})
_VALID_LOGON_TYPES = frozenset({"InteractiveToken", "Password", "S4U"})
_WINDOWS_USER_RE = re.compile(r"^[A-Za-z0-9_.@-][A-Za-z0-9_.\\@ -]{0,127}$")
_ABS_HOST_PATH_RE = re.compile(r"^(?:[A-Za-z]:[\\/]|\\\\|/)")
_WINDOWS_TASK_NS = "http://schemas.microsoft.com/windows/2004/02/mit/task"

_SYSTEMD_DAY_MAP = {
    "Sun": "Sun",
    "Mon": "Mon",
    "Tue": "Tue",
    "Wed": "Wed",
    "Thu": "Thu",
    "Fri": "Fri",
    "Sat": "Sat",
}

_WINDOWS_DAY_ELEMENT_MAP = {
    "Sun": "Sunday",
    "Mon": "Monday",
    "Tue": "Tuesday",
    "Wed": "Wednesday",
    "Thu": "Thursday",
    "Fri": "Friday",
    "Sat": "Saturday",
}

_ENV_SECRET_ASSIGN_RE = re.compile(
    r"((?:STREAMFORGE_BACKUP_DB_PASSWORD|POSTGRES_PASSWORD|STREAMFORGE_BACKUP_KEYS|"
    r"BACKUP_PASSWORD|KEY_MATERIAL)\s*=\s*)(\S+)",
    re.IGNORECASE,
)


class BackupScheduleConfigError(BackupError):
    """Raised when schedule configuration, status path, or template validation fails."""


class BackupTimeoutError(BackupError):
    """Raised when a scheduled backup exceeds its configured bounded execution timeout."""


class BackupDiskSpaceError(BackupError):
    """Raised when destination storage lacks required free space or hits ENOSPC."""


def _redact_operational_text(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """Redact DSNs, PGPASSWORD, key/password env assignments, and literal secrets."""
    from streamforge.storage.backups import redact_secrets

    cleaned = redact_secrets(text, extra_secrets=extra_secrets)
    cleaned = _ENV_SECRET_ASSIGN_RE.sub(r"\1***", cleaned)
    return cleaned


def validate_status_file_path(
    status_file: str | Path,
    *,
    backup_root: Optional[Path] = None,
    allow_repo_root: bool = False,
) -> Path:
    """Validate isolated backup_status.json path outside repo, PGDATA, and backup_root."""
    raw = str(status_file).strip() if status_file is not None else ""
    if not raw:
        raise BackupScheduleConfigError("Status file path cannot be empty.")

    candidate = Path(raw).expanduser()
    if candidate.name in ("", ".", "..", LOCK_FILENAME) or candidate.name.startswith(".staging"):
        raise BackupScheduleConfigError(f"Invalid status file filename: '{candidate}'.")

    try:
        # Check ancestors before canonical resolution so symlinks cannot bypass isolation checks
        probe = candidate
        while True:
            if probe.exists() and os.path.islink(probe):
                raise BackupSafetyError(f"Refusing symlink in status file path: '{probe}'.")
            if probe.parent == probe:
                break
            probe = probe.parent
    except OSError as exc:
        raise BackupSafetyError(
            f"Unable to inspect status file path '{candidate}': {type(exc).__name__}"
        ) from exc

    resolved = _resolve_canonical_path(candidate, label="status file")
    if resolved.exists() and resolved.is_dir():
        raise BackupScheduleConfigError(
            f"Status file path points to a directory instead of a file: '{resolved}'."
        )

    repo_resolved = _resolve_canonical_path(_REPO_ROOT, label="repository root")
    if not allow_repo_root and (resolved == repo_resolved or _is_within(resolved, repo_resolved)):
        raise BackupSafetyError(
            f"Refusing status/log file inside Git repository worktree: '{resolved}'."
        )

    parts_lower = {p.lower() for p in resolved.parts}
    if any(p in parts_lower for p in _FORBIDDEN_STATUS_PARTS):
        raise BackupSafetyError(
            f"Refusing status/log file inside PostgreSQL persistent volume: '{resolved}'."
        )

    posix_lower = resolved.as_posix().rstrip("/").lower()
    for prefix in _collect_protected_pgdata_prefixes():
        if posix_lower == prefix or posix_lower.startswith(f"{prefix}/"):
            raise BackupSafetyError(
                f"Refusing status/log file inside PostgreSQL data directory: '{resolved}'."
            )

    if backup_root is not None:
        bkp_resolved = _resolve_canonical_path(backup_root, label="backup root")
        if resolved == bkp_resolved or _is_within(resolved, bkp_resolved):
            raise BackupSafetyError(
                f"Refusing status/log file inside backup artifact directory '{bkp_resolved}'; "
                "use an isolated status directory so backup verification/retention remain unaffected."
            )

    return resolved


class StructuredBackupLogger:
    """Emit secret-redacted single-line JSON operational logs to stderr and optional file."""

    def __init__(
        self,
        *,
        job_id: str,
        log_file: Optional[Path] = None,
        extra_secrets: Sequence[str] = (),
        stderr_stream: Any = None,
    ) -> None:
        self.job_id = job_id
        self.log_file = log_file
        self._extra_secrets = tuple(s for s in extra_secrets if s)
        self._stderr = stderr_stream if stderr_stream is not None else sys.stderr
        self._lock = threading.Lock()
        if self.log_file is not None:
            parent = self.log_file.parent
            existed = parent.exists()
            parent.mkdir(parents=True, exist_ok=True)
            if not existed or (hasattr(os, "geteuid") and parent.stat().st_uid == os.geteuid()):
                _best_effort_chmod(parent, 0o700)

    def update_secrets(self, extra_secrets: Sequence[str]) -> None:
        merged = {s for s in (*self._extra_secrets, *extra_secrets) if s}
        self._extra_secrets = tuple(sorted(merged))

    def _sanitize_value(self, value: Any) -> Any:
        if isinstance(value, str):
            return _redact_operational_text(value, self._extra_secrets)
        if isinstance(value, list):
            return [self._sanitize_value(item) for item in value]
        if isinstance(value, dict):
            return {str(k): self._sanitize_value(v) for k, v in value.items()}
        return value

    def emit(self, level: str, event: str, **fields: Any) -> dict[str, Any]:
        record: dict[str, Any] = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "level": level.upper(),
            "event": event,
            "job_id": self.job_id,
        }
        for key, val in fields.items():
            record[key] = self._sanitize_value(val)
        line = json.dumps(record, sort_keys=False)
        with self._lock:
            try:
                self._stderr.write(line + "\n")
                self._stderr.flush()
            except OSError:
                pass
            if self.log_file is not None:
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
                fd = os.open(str(self.log_file), flags, 0o600)
                try:
                    os.write(fd, (line + "\n").encode("utf-8"))
                finally:
                    os.close(fd)
                _best_effort_chmod(self.log_file, 0o600)
        return record


@dataclass(frozen=True)
class BackupScheduleConfig:
    """Validated one-shot schedule and reporting configuration (UTC semantics)."""

    job_id: str = "streamforge-backup-daily"
    cadence: str = "daily"
    utc_hour: int = 2
    utc_minute: int = 0
    interval_hours: Optional[int] = None
    day_of_week: str = "Sun"
    timezone_mode: str = "UTC"
    backup_dir: Path = Path("/backups")
    status_file: Path = Path("/var/lib/streamforge/backup-status/backup_status.json")
    keyring_file: Optional[Path] = None
    log_file: Optional[Path] = None
    retain_count: Optional[int] = None
    prune_dry_run: bool = False
    compression_level: int = 6
    timeout_seconds: int = 1800
    min_free_bytes: int = 0
    execution_mode: str = "container"
    container_image: str = "streamforge-backup:latest"
    docker_network: str = "streamforge_default"
    docker_env_file: Optional[Path] = None
    docker_db_password_host_path: Optional[Path] = None
    docker_keyring_host_path: Optional[Path] = None
    docker_backup_host_dir: Optional[Path] = None
    docker_status_host_dir: Optional[Path] = None
    wrapper_script_path: Path = (_REPO_ROOT / "scripts" / "scheduled_backup.ps1").resolve()
    windows_working_dir: Optional[Path] = None
    windows_user_id: Optional[str] = None
    windows_logon_type: str = "InteractiveToken"
    start_boundary_utc: Optional[str] = None
    systemd_service_user: str = "streamforge"
    systemd_service_group: str = "streamforge"
    systemd_env_file: Path = Path("/etc/streamforge/backup.env")
    systemd_db_password_file: Path = Path("/etc/streamforge/backup_db_password")
    systemd_keyring_file: Path = Path("/etc/streamforge/backup-keyring.json")
    python_bin: str = "/opt/venv/bin/python"
    enabled: bool = False

    def validate(self) -> None:
        if not isinstance(self.job_id, str) or not _JOB_ID_RE.match(self.job_id):
            raise BackupScheduleConfigError(
                f"Invalid job_id {self.job_id!r}; expected [A-Za-z0-9._-] starting alphanumeric."
            )
        if self.timezone_mode != "UTC":
            raise BackupScheduleConfigError(
                f"Scheduling timezone_mode must be explicit 'UTC', got {self.timezone_mode!r}."
            )
        if self.cadence not in _VALID_CADENCES:
            raise BackupScheduleConfigError(
                f"Unsupported schedule cadence {self.cadence!r}; choose from {sorted(_VALID_CADENCES)}."
            )
        if isinstance(self.utc_hour, bool) or not isinstance(self.utc_hour, int) or not 0 <= self.utc_hour <= 23:
            raise BackupScheduleConfigError(f"utc_hour must be 0..23, got {self.utc_hour!r}.")
        if isinstance(self.utc_minute, bool) or not isinstance(self.utc_minute, int) or not 0 <= self.utc_minute <= 59:
            raise BackupScheduleConfigError(f"utc_minute must be 0..59, got {self.utc_minute!r}.")
        if self.cadence == "interval":
            if (
                self.interval_hours is None
                or isinstance(self.interval_hours, bool)
                or not isinstance(self.interval_hours, int)
                or not 1 <= self.interval_hours <= 23
            ):
                raise BackupScheduleConfigError(
                    f"interval_hours must be 1..23 when cadence='interval', got {self.interval_hours!r}."
                )
        if self.day_of_week not in _VALID_DAYS:
            raise BackupScheduleConfigError(
                f"day_of_week must be one of {sorted(_VALID_DAYS)}, got {self.day_of_week!r}."
            )
        if self.retain_count is not None:
            if isinstance(self.retain_count, bool) or not isinstance(self.retain_count, int) or self.retain_count < 1:
                raise BackupScheduleConfigError(
                    f"retain_count must be an integer >= 1 when enabled, got {self.retain_count!r}."
                )
        elif self.prune_dry_run:
            raise BackupScheduleConfigError("prune_dry_run=True requires explicit retain_count >= 1.")
        if isinstance(self.compression_level, bool) or not 0 <= self.compression_level <= 9:
            raise BackupScheduleConfigError(
                f"compression_level must be 0..9, got {self.compression_level!r}."
            )
        if isinstance(self.timeout_seconds, bool) or self.timeout_seconds < 1:
            raise BackupScheduleConfigError(
                f"timeout_seconds must be >= 1, got {self.timeout_seconds!r}."
            )
        if isinstance(self.min_free_bytes, bool) or self.min_free_bytes < 0:
            raise BackupScheduleConfigError(
                f"min_free_bytes must be >= 0, got {self.min_free_bytes!r}."
            )
        if self.execution_mode not in _VALID_MODES:
            raise BackupScheduleConfigError(
                f"execution_mode must be one of {sorted(_VALID_MODES)}, got {self.execution_mode!r}."
            )
        if self.windows_logon_type not in _VALID_LOGON_TYPES:
            raise BackupScheduleConfigError(
                f"windows_logon_type must be one of {sorted(_VALID_LOGON_TYPES)}, got {self.windows_logon_type!r}."
            )
        if self.windows_user_id is not None:
            clean_uid = self.windows_user_id.strip()
            if not clean_uid or not _WINDOWS_USER_RE.match(clean_uid):
                raise BackupScheduleConfigError(
                    f"Invalid windows_user_id {self.windows_user_id!r}."
                )
        if self.start_boundary_utc is not None:
            _parse_utc_boundary(self.start_boundary_utc)
        if not _SAFE_IDENT_RE.match(self.systemd_service_user) or not _SAFE_IDENT_RE.match(
            self.systemd_service_group
        ):
            raise BackupScheduleConfigError("Invalid systemd user or group identifier.")
        # Prevent newline/control injection in generated XML/INI templates
        for label, value in (
            ("container_image", self.container_image),
            ("docker_network", self.docker_network),
            ("python_bin", self.python_bin),
        ):
            if any(ch in value for ch in ("\n", "\r", "\x00")) or not value.strip():
                raise BackupScheduleConfigError(f"Invalid control characters or empty value in {label}.")
        if self.enabled and os.getenv("STREAMFORGE_ALLOW_ENABLED_TEMPLATE") != "1":
            # Allow explicit opt-in via CLI flag or config, still never auto-registers with OS
            pass

    @classmethod
    def from_env(cls, *, default_status_file: Optional[Path] = None) -> "BackupScheduleConfig":
        job_id = os.getenv("STREAMFORGE_BACKUP_JOB_ID", "streamforge-backup-daily").strip()
        cadence = os.getenv("STREAMFORGE_BACKUP_SCHEDULE_CADENCE", "daily").strip().lower()
        utc_hour = int(os.getenv("STREAMFORGE_BACKUP_SCHEDULE_UTC_HOUR", "2").strip())
        utc_minute = int(os.getenv("STREAMFORGE_BACKUP_SCHEDULE_UTC_MINUTE", "0").strip())
        interval_raw = os.getenv("STREAMFORGE_BACKUP_SCHEDULE_INTERVAL_HOURS", "").strip()
        interval_hours = int(interval_raw) if interval_raw else None
        day_of_week = os.getenv("STREAMFORGE_BACKUP_SCHEDULE_DOW", "Sun").strip()
        tz_mode = os.getenv("STREAMFORGE_BACKUP_SCHEDULE_TZ", "UTC").strip()
        win_uid_raw = os.getenv("STREAMFORGE_BACKUP_WINDOWS_USER_ID", "").strip()
        windows_user_id = win_uid_raw or None
        windows_logon_type = os.getenv("STREAMFORGE_BACKUP_WINDOWS_LOGON_TYPE", "InteractiveToken").strip()
        start_raw = os.getenv("STREAMFORGE_BACKUP_START_BOUNDARY_UTC", "").strip()
        start_boundary_utc = start_raw or None
        wd_raw = os.getenv("STREAMFORGE_BACKUP_WORKING_DIR", "").strip()
        windows_working_dir = Path(wd_raw) if wd_raw else None
        backup_dir_raw = os.getenv("STREAMFORGE_BACKUP_DIR", "").strip()
        backup_dir = Path(backup_dir_raw) if backup_dir_raw else Path("/backups")
        status_raw = os.getenv("STREAMFORGE_BACKUP_STATUS_FILE", "").strip()
        status_file = (
            Path(status_raw)
            if status_raw
            else (default_status_file or Path("/var/lib/streamforge/backup-status/backup_status.json"))
        )
        keyring_raw = os.getenv("STREAMFORGE_BACKUP_KEYRING_FILE", "").strip()
        keyring_file = Path(keyring_raw) if keyring_raw else None
        log_raw = os.getenv("STREAMFORGE_BACKUP_LOG_FILE", "").strip()
        log_file = Path(log_raw) if log_raw else None
        retain_raw = os.getenv("STREAMFORGE_BACKUP_RETAIN_COUNT", "").strip()
        retain_count = int(retain_raw) if retain_raw else None
        compression = int(os.getenv("STREAMFORGE_BACKUP_COMPRESSION", "6").strip())
        timeout_seconds = int(os.getenv("STREAMFORGE_BACKUP_TIMEOUT_SECONDS", "1800").strip())
        min_free = int(os.getenv("STREAMFORGE_BACKUP_MIN_FREE_BYTES", "0").strip())
        cfg = cls(
            job_id=job_id,
            cadence=cadence,
            utc_hour=utc_hour,
            utc_minute=utc_minute,
            interval_hours=interval_hours,
            day_of_week=day_of_week,
            timezone_mode=tz_mode,
            backup_dir=backup_dir,
            status_file=status_file,
            keyring_file=keyring_file,
            log_file=log_file,
            retain_count=retain_count,
            compression_level=compression,
            timeout_seconds=timeout_seconds,
            min_free_bytes=min_free,
            windows_working_dir=windows_working_dir,
            windows_user_id=windows_user_id,
            windows_logon_type=windows_logon_type,
            start_boundary_utc=start_boundary_utc,
        )
        cfg.validate()
        return cfg


@dataclass(frozen=True)
class BackupJobStatus:
    """Isolated status payload persisted atomically to backup_status.json."""

    schema_version: int
    job_id: str
    trigger_source: str
    timezone: str
    started_at_utc: str
    completed_at_utc: Optional[str]
    last_successful_backup_id: Optional[str]
    last_success_at_utc: Optional[str]
    last_failure_at_utc: Optional[str]
    last_verified_backup_id: Optional[str]
    execution_status: str
    exit_code: Optional[int]
    duration_seconds: Optional[float]
    retention_enabled: bool
    retention_count: Optional[int]
    retention_status: str
    verification_status: str
    restore_tested: bool
    failure_category: Optional[str]
    redacted_error_summary: Optional[str]
    consecutive_failures: int = 0
    backup_root: Optional[str] = None
    key_id: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def format_human(self) -> str:
        lines = [
            f"StreamForge Scheduled Backup Status job_id={self.job_id} status={self.execution_status}",
            f"  Trigger Source   : {self.trigger_source} ({self.timezone})",
            f"  Started At UTC   : {self.started_at_utc}",
            f"  Completed At UTC : {self.completed_at_utc or 'in_progress'}",
            f"  Exit Code        : {self.exit_code if self.exit_code is not None else 'pending'}",
            f"  Duration Seconds : {self.duration_seconds if self.duration_seconds is not None else 'pending'}",
            f"  Verification     : {self.verification_status} (restore_tested={self.restore_tested})",
            f"  Retention        : enabled={self.retention_enabled} retain_count={self.retention_count} status={self.retention_status}",
            f"  Last Success ID  : {self.last_successful_backup_id or 'none'} (at {self.last_success_at_utc or 'never'})",
            f"  Last Verified ID : {self.last_verified_backup_id or 'none'}",
            f"  Last Failure UTC : {self.last_failure_at_utc or 'never'} (consecutive_failures={self.consecutive_failures})",
        ]
        if self.failure_category:
            lines.append(f"  Failure Category : {self.failure_category}")
        if self.redacted_error_summary:
            lines.append(f"  Error Summary    : {self.redacted_error_summary}")
        return "\n".join(lines)


@contextmanager
def _status_update_lock(status_path: Path) -> Iterator[None]:
    """Brief sibling advisory lock around status_file read-modify-write."""
    parent = status_path.parent
    existed = parent.exists()
    parent.mkdir(parents=True, exist_ok=True)
    if not existed or (hasattr(os, "geteuid") and parent.stat().st_uid == os.geteuid()):
        _best_effort_chmod(parent, 0o700)

    lock_path = parent / f".{status_path.name}.lock"
    if os.path.islink(lock_path):
        raise BackupSafetyError(f"Refusing symlink status lock file '{lock_path}'.")

    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        _best_effort_chmod(lock_path, 0o600)
        deadline = time.monotonic() + 5.0
        while True:
            try:
                _acquire_nonblocking_fd_lock(fd, lock_path, operation="status_update", shared=False)
                break
            except BackupLockError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)
        try:
            yield
        finally:
            _release_fd_lock(fd)
    finally:
        os.close(fd)


def read_backup_status(status_file: Path) -> Optional[dict[str, Any]]:
    """Read existing backup_status.json safely if present."""
    if os.path.islink(status_file):
        raise BackupSafetyError(f"Refusing symlink status file '{status_file}'.")
    if not status_file.exists():
        return None
    if not status_file.is_file():
        raise BackupScheduleConfigError(f"Status path is not a regular file: '{status_file}'.")
    try:
        raw = json.loads(status_file.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _persist_status_locked(
    status_file: Path,
    builder_fn: Callable[[Optional[dict[str, Any]]], BackupJobStatus],
) -> BackupJobStatus:
    with _status_update_lock(status_file):
        prior = read_backup_status(status_file)
        next_status = builder_fn(prior)
        atomic_write_text(
            status_file,
            json.dumps(next_status.to_dict(), indent=2),
            mode=0o600,
        )
        return next_status


def check_destination_free_space(root_dir: Path, *, min_free_bytes: int) -> None:
    """Verify minimum free bytes are available on the existing destination path."""
    if min_free_bytes <= 0:
        return
    probe = root_dir if root_dir.exists() else root_dir.parent
    while probe != probe.parent and not probe.exists():
        probe = probe.parent
    usage = shutil.disk_usage(probe)
    if usage.free < min_free_bytes:
        raise BackupDiskSpaceError(
            f"Insufficient free disk space for backup destination '{root_dir}': "
            f"available={usage.free} bytes, required={min_free_bytes} bytes."
        )


def classify_backup_failure(exc: BaseException) -> tuple[int, str, str]:
    """Map an exception accurately to (exit_code, execution_status, failure_category)."""
    if isinstance(exc, BackupLockError):
        return 2, "lock_contention", "lock_contention"
    if isinstance(exc, BackupTimeoutError):
        return 124, "timed_out", "execution_timeout"
    if isinstance(exc, KeyboardInterrupt):
        return 130, "interrupted", "process_interrupted"
    if isinstance(exc, BackupDiskSpaceError):
        return 1, "failed", "insufficient_disk_space"
    if isinstance(exc, OSError):
        if exc.errno == errno.ENOSPC or "no space left on device" in str(exc).lower():
            return 1, "failed", "insufficient_disk_space"
        return 1, "failed", "filesystem_error"

    msg = str(exc)
    msg_lower = msg.lower()
    if "no space left on device" in msg_lower or "insufficient free disk space" in msg_lower:
        return 1, "failed", "insufficient_disk_space"
    if "interrupted by signal" in msg_lower:
        return 130, "interrupted", "process_interrupted"
    if isinstance(exc, BackupScheduleConfigError):
        return 2, "failed", "configuration_error"
    if isinstance(exc, BackupKeyError) or isinstance(exc, BackupManifestError):
        return 1, "failed", "missing_or_invalid_key"
    if isinstance(exc, BackupVerificationError):
        return 1, "failed", "verification_failed"
    if isinstance(exc, BackupRetentionError):
        return 1, "failed", "retention_failed"
    if isinstance(exc, BackupSafetyError):
        if "keyring" in msg_lower:
            return 2, "failed", "missing_or_invalid_key"
        return 2, "failed", "destination_error"
    if isinstance(exc, BackupCryptoError):
        return 1, "failed", "encryption_failed"

    from streamforge.storage.backups import (
        BackupExecutionError,
        BackupPrivilegeError,
        BackupToolError,
    )

    if isinstance(exc, BackupPrivilegeError):
        if (
            "password authentication failed" in msg_lower
            or "authentication failed" in msg_lower
            or "no password supplied" in msg_lower
        ):
            return 1, "failed", "authentication_failed"
        if (
            "connection" in msg_lower
            or "could not connect" in msg_lower
            or "connection refused" in msg_lower
            or "timed out" in msg_lower
            or "timeout expired" in msg_lower
            or "pre-flight could not connect" in msg_lower
        ):
            return 1, "failed", "database_unavailable"
        return 2, "failed", "configuration_error"
    if isinstance(exc, BackupToolError):
        return 1, "failed", "tool_unavailable"
    if isinstance(exc, BackupExecutionError):
        if "pg_dumpall" in msg_lower:
            return 1, "failed", "pg_dumpall_failed"
        if "pg_dump" in msg_lower:
            return 1, "failed", "pg_dump_failed"
        return 1, "failed", "execution_error"
    return 1, "failed", "unexpected_error"


def _is_absolute_host_path(raw_path: str) -> bool:
    """Return True if raw_path is an absolute Windows (C:\\ or UNC) or POSIX (/...) path."""
    return bool(_ABS_HOST_PATH_RE.match(raw_path.strip()))


def _parse_utc_boundary(raw_boundary: str) -> datetime:
    """Parse explicit UTC ISO-8601 boundary string requiring 'Z' or '+00:00'."""
    cleaned = raw_boundary.strip() if isinstance(raw_boundary, str) else ""
    if not cleaned or not (cleaned.endswith("Z") or cleaned.endswith("+00:00")):
        raise BackupScheduleConfigError(
            f"start_boundary_utc must be explicit UTC ending in 'Z' or '+00:00', got {raw_boundary!r}."
        )
    iso_norm = cleaned[:-1] + "+00:00" if cleaned.endswith("Z") else cleaned
    try:
        dt = datetime.fromisoformat(iso_norm)
    except ValueError as exc:
        raise BackupScheduleConfigError(
            f"Invalid start_boundary_utc ISO-8601 timestamp {raw_boundary!r}."
        ) from exc
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise BackupScheduleConfigError(
            f"start_boundary_utc must have zero UTC offset, got {raw_boundary!r}."
        )
    return dt.astimezone(timezone.utc)


def resolve_windows_start_boundary(
    config: BackupScheduleConfig,
    *,
    now_utc: Optional[datetime] = None,
) -> str:
    """Compute or validate the next future UTC StartBoundary for Windows Task Scheduler."""
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if config.start_boundary_utc is not None:
        explicit_dt = _parse_utc_boundary(config.start_boundary_utc)
        if explicit_dt <= now:
            raise BackupScheduleConfigError(
                f"start_boundary_utc '{config.start_boundary_utc}' is historical/expired "
                f"(must be strictly after current UTC '{now.strftime('%Y-%m-%dT%H:%M:%SZ')}')."
            )
        return explicit_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    if config.cadence == "daily":
        candidate = now.replace(hour=config.utc_hour, minute=config.utc_minute, second=0, microsecond=0)
        if candidate <= now:
            candidate += timedelta(days=1)
    elif config.cadence == "hourly":
        candidate = now.replace(minute=config.utc_minute, second=0, microsecond=0)
        if candidate <= now:
            candidate += timedelta(hours=1)
    elif config.cadence == "weekly":
        weekday_idx = {"Mon": 0, "Tue": 1, "Wed": 2, "Thu": 3, "Fri": 4, "Sat": 5, "Sun": 6}[
            config.day_of_week
        ]
        days_ahead = (weekday_idx - now.weekday()) % 7
        candidate = (now + timedelta(days=days_ahead)).replace(
            hour=config.utc_hour, minute=config.utc_minute, second=0, microsecond=0
        )
        if candidate <= now:
            candidate += timedelta(days=7)
    else:
        assert config.interval_hours is not None
        step = timedelta(hours=config.interval_hours)
        candidate = now.replace(hour=0, minute=config.utc_minute, second=0, microsecond=0)
        while candidate <= now:
            candidate += step
    return candidate.strftime("%Y-%m-%dT%H:%M:%SZ")


def render_windows_task_xml(
    config: BackupScheduleConfig,
    *,
    now_utc: Optional[datetime] = None,
) -> str:
    """Render an explicit-UTC Windows Task Scheduler XML definition (disabled by default)."""
    config.validate()
    if not config.windows_user_id or not config.windows_user_id.strip():
        raise BackupScheduleConfigError(
            "Explicit windows_user_id (--windows-user-id or STREAMFORGE_BACKUP_WINDOWS_USER_ID) "
            "is required when generating Windows Task Scheduler XML."
        )
    clean_user_id = config.windows_user_id.strip()

    raw_script = str(config.wrapper_script_path).strip()
    if any(ch in raw_script for ch in ("\n", "\r", "\x00", '"')):
        raise BackupScheduleConfigError("Invalid characters in wrapper_script_path.")
    if not _is_absolute_host_path(raw_script):
        raise BackupScheduleConfigError(
            f"wrapper_script_path must be an explicit absolute path, got {raw_script!r}."
        )

    working_dir = str(config.windows_working_dir or _REPO_ROOT.resolve()).strip()
    if any(ch in working_dir for ch in ("\n", "\r", "\x00")):
        raise BackupScheduleConfigError("Invalid control characters in windows_working_dir.")
    if not _is_absolute_host_path(working_dir):
        raise BackupScheduleConfigError(
            f"windows_working_dir must be an explicit absolute path, got {working_dir!r}."
        )

    start_boundary = resolve_windows_start_boundary(config, now_utc=now_utc)
    mode_arg = "Container" if config.execution_mode == "container" else "PythonCli"
    arg_parts = [
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        f'"{raw_script}"',
        "-Mode",
        mode_arg,
        "-JobId",
        f'"{config.job_id}"',
        "-TriggerSource",
        "task_scheduler",
        "-TimeoutSeconds",
        str(config.timeout_seconds),
    ]
    if config.retain_count is not None:
        arg_parts.extend(["-RetainCount", str(config.retain_count)])
    if config.execution_mode == "container":
        bkp_host = config.docker_backup_host_dir or config.backup_dir
        status_host = config.docker_status_host_dir or config.status_file.parent
        kr_host = config.docker_keyring_host_path or config.keyring_file
        db_pw_host = config.docker_db_password_host_path
        arg_parts.extend(["-BackupHostDir", f'"{bkp_host}"', "-StatusHostDir", f'"{status_host}"'])
        if config.log_file is not None:
            arg_parts.extend(["-LogHostDir", f'"{config.log_file.parent}"'])
        if db_pw_host is not None:
            arg_parts.extend(["-DbPasswordHostFile", f'"{db_pw_host}"'])
        if kr_host is not None:
            arg_parts.extend(["-KeyringHostFile", f'"{kr_host}"'])
        if config.docker_env_file is not None:
            arg_parts.extend(["-EnvFile", f'"{config.docker_env_file}"'])
        arg_parts.extend(
            ["-Image", f'"{config.container_image}"', "-Network", f'"{config.docker_network}"']
        )
    else:
        arg_parts.extend(
            [
                "-BackupDir",
                f'"{config.backup_dir}"',
                "-StatusFile",
                f'"{config.status_file}"',
            ]
        )
        if config.keyring_file is not None:
            arg_parts.extend(["-KeyringFile", f'"{config.keyring_file}"'])

    arguments_text = " ".join(arg_parts)
    if config.cadence == "daily":
        trigger_block = (
            "    <CalendarTrigger>\n"
            f"      <StartBoundary>{start_boundary}</StartBoundary>\n"
            "      <Enabled>true</Enabled>\n"
            "      <ScheduleByDay>\n"
            "        <DaysInterval>1</DaysInterval>\n"
            "      </ScheduleByDay>\n"
            "    </CalendarTrigger>"
        )
    elif config.cadence == "weekly":
        day_elem = _WINDOWS_DAY_ELEMENT_MAP[config.day_of_week]
        trigger_block = (
            "    <CalendarTrigger>\n"
            f"      <StartBoundary>{start_boundary}</StartBoundary>\n"
            "      <Enabled>true</Enabled>\n"
            "      <ScheduleByWeek>\n"
            "        <WeeksInterval>1</WeeksInterval>\n"
            "        <DaysOfWeek>\n"
            f"          <{day_elem} />\n"
            "        </DaysOfWeek>\n"
            "      </ScheduleByWeek>\n"
            "    </CalendarTrigger>"
        )
    else:
        repeat_hours = 1 if config.cadence == "hourly" else int(config.interval_hours or 1)
        trigger_block = (
            "    <TimeTrigger>\n"
            f"      <StartBoundary>{start_boundary}</StartBoundary>\n"
            "      <Enabled>true</Enabled>\n"
            "      <Repetition>\n"
            f"        <Interval>PT{repeat_hours}H</Interval>\n"
            "        <StopAtDurationEnd>false</StopAtDurationEnd>\n"
            "      </Repetition>\n"
            "    </TimeTrigger>"
        )

    enabled_str = "true" if config.enabled else "false"
    desc_xml = _xml_escape(
        f"StreamForge one-shot encrypted PostgreSQL backup ({config.job_id}). "
        "Registered disabled by default; requires operator activation."
    )
    uri_xml = _xml_escape(f"\\StreamForge\\{config.job_id}")
    user_id_xml = _xml_escape(clean_user_id)
    logon_xml = _xml_escape(config.windows_logon_type)
    arguments_xml = _xml_escape(arguments_text)
    working_dir_xml = _xml_escape(working_dir)

    xml_doc = f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="{_WINDOWS_TASK_NS}">
  <RegistrationInfo>
    <Description>{desc_xml}</Description>
    <URI>{uri_xml}</URI>
  </RegistrationInfo>
  <Triggers>
{trigger_block}
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>{user_id_xml}</UserId>
      <LogonType>{logon_xml}</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>{enabled_str}</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT{config.timeout_seconds}S</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>powershell.exe</Command>
      <Arguments>{arguments_xml}</Arguments>
      <WorkingDirectory>{working_dir_xml}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""
    return xml_doc


def validate_windows_task_xml(
    xml_text: str,
    *,
    forbidden_secrets: Sequence[str] = (),
    now_utc: Optional[datetime] = None,
    require_future_boundary: bool = True,
) -> dict[str, Any]:
    """Validate Task Scheduler XML principal, future UTC trigger, absolute paths, and zero secrets."""
    for secret in forbidden_secrets:
        if secret and secret in xml_text:
            raise BackupSafetyError("Windows Task Scheduler XML contains forbidden secret material.")
    lower = xml_text.lower()
    for bad_token in (
        "pgpassword",
        "password=",
        "streamforge_backup_db_password=",
        "streamforge_backup_keys=",
        "backup_keys",
        "postgresql://",
    ):
        if bad_token in lower:
            raise BackupSafetyError(
                f"Windows Task Scheduler XML contains forbidden credential token '{bad_token}'."
            )

    root = ET.fromstring(xml_text)
    ns = {"t": _WINDOWS_TASK_NS}

    user_el = root.find("./t:Principals/t:Principal/t:UserId", ns)
    if user_el is None or not (user_el.text or "").strip():
        raise BackupScheduleConfigError("Task XML Principal must specify an explicit non-empty <UserId>.")
    logon_el = root.find("./t:Principals/t:Principal/t:LogonType", ns)
    if logon_el is None or (logon_el.text or "") not in _VALID_LOGON_TYPES:
        raise BackupScheduleConfigError(
            f"Task XML Principal LogonType must be one of {sorted(_VALID_LOGON_TYPES)}."
        )
    runlevel_el = root.find("./t:Principals/t:Principal/t:RunLevel", ns)
    if runlevel_el is None or runlevel_el.text != "LeastPrivilege":
        raise BackupScheduleConfigError("Task XML Principal must specify RunLevel=LeastPrivilege.")

    start_el = root.find(".//t:Triggers//t:StartBoundary", ns)
    if start_el is None or not (start_el.text or "").strip():
        raise BackupScheduleConfigError("Task XML StartBoundary is missing.")
    start_dt = _parse_utc_boundary(start_el.text or "")
    ref_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if require_future_boundary and start_dt <= ref_now:
        raise BackupScheduleConfigError(
            f"Task XML StartBoundary '{start_el.text}' is not in the future (now={ref_now.isoformat()})."
        )

    multi_el = root.find("./t:Settings/t:MultipleInstancesPolicy", ns)
    if multi_el is None or multi_el.text != "IgnoreNew":
        raise BackupScheduleConfigError("Task XML must set MultipleInstancesPolicy=IgnoreNew.")
    missed_el = root.find("./t:Settings/t:StartWhenAvailable", ns)
    if missed_el is None or missed_el.text != "true":
        raise BackupScheduleConfigError("Task XML must set StartWhenAvailable=true for missed runs.")
    limit_el = root.find("./t:Settings/t:ExecutionTimeLimit", ns)
    if limit_el is None or not (limit_el.text or "").startswith("PT"):
        raise BackupScheduleConfigError("Task XML must declare bounded ExecutionTimeLimit.")
    exec_cmd = root.find("./t:Actions/t:Exec/t:Command", ns)
    exec_args = root.find("./t:Actions/t:Exec/t:Arguments", ns)
    exec_wd = root.find("./t:Actions/t:Exec/t:WorkingDirectory", ns)
    enabled_el = root.find("./t:Settings/t:Enabled", ns)
    if exec_cmd is None or not (exec_cmd.text or "").strip():
        raise BackupScheduleConfigError("Task XML Exec Command missing.")
    if exec_wd is None or not _is_absolute_host_path(exec_wd.text or ""):
        raise BackupScheduleConfigError(
            "Task XML Exec must specify an explicit absolute <WorkingDirectory>."
        )
    args_str = exec_args.text if exec_args is not None and exec_args.text is not None else ""
    file_match = re.search(r'-File\s+"([^"]+)"', args_str)
    if file_match is None or not _is_absolute_host_path(file_match.group(1)):
        raise BackupScheduleConfigError(
            "Task XML Exec -File wrapper script path must be an explicit absolute path."
        )

    return {
        "valid": True,
        "principal_user_id": user_el.text.strip(),
        "logon_type": logon_el.text,
        "run_level": runlevel_el.text,
        "start_boundary_utc": start_el.text,
        "multiple_instances_policy": multi_el.text,
        "start_when_available": missed_el.text == "true",
        "execution_time_limit": limit_el.text,
        "enabled": (enabled_el.text == "true") if enabled_el is not None else False,
        "command": exec_cmd.text,
        "working_directory": exec_wd.text,
        "script_path": file_match.group(1),
        "arguments": args_str,
    }


def _systemd_on_calendar(config: BackupScheduleConfig) -> str:
    if config.cadence == "daily":
        return f"*-*-* {config.utc_hour:02d}:{config.utc_minute:02d}:00 UTC"
    if config.cadence == "hourly":
        return f"*-*-* *:{config.utc_minute:02d}:00 UTC"
    if config.cadence == "weekly":
        dow = _SYSTEMD_DAY_MAP[config.day_of_week]
        return f"{dow} *-*-* {config.utc_hour:02d}:{config.utc_minute:02d}:00 UTC"
    assert config.interval_hours is not None
    return f"*-*-* 00/{config.interval_hours}:{config.utc_minute:02d}:00 UTC"


def render_systemd_service(config: BackupScheduleConfig) -> str:
    """Render Type=oneshot streamforge-backup.service with external EnvironmentFile secrets."""
    config.validate()
    if config.execution_mode == "container":
        bkp_mount = str(config.docker_backup_host_dir or config.backup_dir)
        status_mount = str(config.docker_status_host_dir or config.status_file.parent)
        db_pw_host = str(config.docker_db_password_host_path or config.systemd_db_password_file)
        kr_host = str(config.docker_keyring_host_path or config.keyring_file or config.systemd_keyring_file)
        cli_tail = (
            f"--backup-dir /backups --keyring-file /secrets/backup_keyring.json "
            f"scheduled-run --job-id {config.job_id} --trigger-source systemd_timer "
            f"--status-file /status/{config.status_file.name} "
            f"--compression {config.compression_level} "
            f"--timeout-seconds {config.timeout_seconds}"
        )
        if config.retain_count is not None:
            cli_tail += f" --retain-count {config.retain_count}"
        exec_start = (
            f"/usr/bin/docker run --rm --user 10001:10001 "
            f"--cap-drop=ALL --security-opt=no-new-privileges:true "
            f"--network {config.docker_network} "
            f"--env-file {config.systemd_env_file} "
            f"-e STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password "
            f"-v {db_pw_host}:/run/secrets/backup_db_password:ro "
            f"-v {bkp_mount}:/backups:rw "
            f"-v {status_mount}:/status:rw "
            f"-v {kr_host}:/secrets/backup_keyring.json:ro "
            f"{config.container_image} "
            f"python -m streamforge.storage.backups {cli_tail}"
        )
        rw_paths = f"{bkp_mount} {status_mount}"
        user_group_block = (
            "# Non-secret env vars only in EnvironmentFile; DB password & keyring delivered via read-only secret files.\n"
            "# Host privilege note: invoking docker requires host Docker daemon socket access (/var/run/docker.sock),\n"
            "# which is root-equivalent on the host even though the backup container runs non-root UID 10001.\n"
        )
    else:
        kr_arg = f"--keyring-file {config.systemd_keyring_file} "
        cli_tail = (
            f"--backup-dir {config.backup_dir} {kr_arg}"
            f"scheduled-run --job-id {config.job_id} --trigger-source systemd_timer "
            f"--status-file {config.status_file} "
            f"--compression {config.compression_level} "
            f"--timeout-seconds {config.timeout_seconds}"
        )
        if config.retain_count is not None:
            cli_tail += f" --retain-count {config.retain_count}"
        exec_start = f"{config.python_bin} -m streamforge.storage.backups {cli_tail}"
        rw_paths = f"{config.backup_dir} {config.status_file.parent}"
        exec_user = config.systemd_service_user
        user_group_block = (
            f"User={exec_user}\n"
            f"Group={config.systemd_service_group}\n"
        )

    return f"""[Unit]
Description=StreamForge One-Shot Encrypted PostgreSQL Backup ({config.job_id})
Documentation=https://github.com/streamforge/streamforge
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
{user_group_block}EnvironmentFile={config.systemd_env_file}
TimeoutStartSec={config.timeout_seconds + 30}
KillMode=mixed
KillSignal=SIGTERM
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ReadWritePaths={rw_paths}
ExecStart={exec_start}

[Install]
# Intentionally activated via streamforge-backup.timer; operator must enable manually:
#   systemctl enable --now streamforge-backup.timer
WantedBy=multi-user.target
"""


def render_systemd_timer(config: BackupScheduleConfig) -> str:
    """Render UTC streamforge-backup.timer with Persistent=true missed-run recovery."""
    config.validate()
    on_cal = _systemd_on_calendar(config)
    return f"""[Unit]
Description=StreamForge Scheduled Encrypted PostgreSQL Backup Timer ({config.job_id})
Requires=streamforge-backup.service

[Timer]
OnCalendar={on_cal}
AccuracySec=1s
Persistent=true
Unit=streamforge-backup.service

[Install]
WantedBy=timers.target
"""


def validate_systemd_units(
    service_text: str,
    timer_text: str,
    *,
    forbidden_secrets: Sequence[str] = (),
) -> dict[str, Any]:
    """Parse and validate systemd oneshot service + UTC timer units with zero secret leaks."""
    combined = service_text + "\n" + timer_text
    for secret in forbidden_secrets:
        if secret and secret in combined:
            raise BackupSafetyError("Systemd unit template contains forbidden secret material.")
    lower = combined.lower()
    for bad_token in ("pgpassword=", "streamforge_backup_db_password=", "streamforge_backup_keys=", "postgresql://"):
        if bad_token in lower:
            raise BackupSafetyError(
                f"Systemd unit template contains forbidden credential directive '{bad_token}'."
            )

    def _parse_ini(raw: str) -> dict[str, dict[str, str]]:
        sections: dict[str, dict[str, str]] = {}
        current: Optional[str] = None
        for line in raw.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or stripped.startswith(";"):
                continue
            if stripped.startswith("[") and stripped.endswith("]"):
                current = stripped[1:-1].strip()
                sections.setdefault(current, {})
                continue
            if "=" not in stripped or current is None:
                raise BackupScheduleConfigError(f"Malformed systemd unit line: {line!r}")
            k, v = stripped.split("=", 1)
            sections[current][k.strip()] = v.strip()
        return sections

    svc = _parse_ini(service_text)
    tmr = _parse_ini(timer_text)

    if svc.get("Service", {}).get("Type") != "oneshot":
        raise BackupScheduleConfigError("streamforge-backup.service must specify Type=oneshot.")
    if "EnvironmentFile" not in svc.get("Service", {}):
        raise BackupScheduleConfigError("streamforge-backup.service must read secrets via EnvironmentFile.")
    if "TimeoutStartSec" not in svc.get("Service", {}):
        raise BackupScheduleConfigError("streamforge-backup.service must specify TimeoutStartSec.")
    exec_start_val = svc.get("Service", {}).get("ExecStart", "")
    if not exec_start_val:
        raise BackupScheduleConfigError("streamforge-backup.service must specify ExecStart.")
    if "docker run" in exec_start_val:
        if "STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password" not in exec_start_val:
            raise BackupScheduleConfigError(
                "Container ExecStart must pass STREAMFORGE_BACKUP_DB_PASSWORD_FILE secret-file path rather than env password."
            )
        if ":/run/secrets/backup_db_password:ro" not in exec_start_val:
            raise BackupScheduleConfigError(
                "Container ExecStart must mount database credential file read-only at /run/secrets/backup_db_password:ro."
            )
        if "--cap-drop=ALL" not in exec_start_val and "--cap-drop ALL" not in exec_start_val:
            raise BackupScheduleConfigError(
                "Container ExecStart must drop all Linux capabilities (--cap-drop=ALL)."
            )
        if ":/secrets/backup_keyring.json:ro" not in exec_start_val:
            raise BackupScheduleConfigError(
                "Container ExecStart must mount encryption keyring read-only separately at /secrets/backup_keyring.json:ro."
            )
    on_cal = tmr.get("Timer", {}).get("OnCalendar", "")
    if "UTC" not in on_cal.split():
        raise BackupScheduleConfigError(
            f"streamforge-backup.timer OnCalendar must declare explicit UTC timezone, got {on_cal!r}."
        )
    if tmr.get("Timer", {}).get("Persistent") != "true":
        raise BackupScheduleConfigError("streamforge-backup.timer must specify Persistent=true.")
    if tmr.get("Timer", {}).get("Unit") != "streamforge-backup.service":
        raise BackupScheduleConfigError(
            "streamforge-backup.timer must target Unit=streamforge-backup.service."
        )

    return {
        "valid": True,
        "service_type": svc["Service"]["Type"],
        "environment_file": svc["Service"]["EnvironmentFile"],
        "timeout_start_sec": svc["Service"]["TimeoutStartSec"],
        "on_calendar": on_cal,
        "persistent": True,
    }


def export_schedule_artifacts(
    config: BackupScheduleConfig,
    output_dir: str | Path,
    *,
    target: str = "all",
    forbidden_secrets: Sequence[str] = (),
) -> dict[str, str]:
    """Write validated scheduler templates cleanly to output_dir without OS registration."""
    out = Path(output_dir).expanduser()
    if out.exists() and os.path.islink(out):
        raise BackupSafetyError(f"Refusing symlink template output directory: '{out}'.")
    out.mkdir(parents=True, exist_ok=True)
    written: dict[str, str] = {}

    if target in ("windows", "all"):
        xml_text = render_windows_task_xml(config)
        validate_windows_task_xml(xml_text, forbidden_secrets=forbidden_secrets)
        xml_path = out / f"{config.job_id}.task.xml"
        # Write UTF-16 in binary mode so Windows C runtime text translation cannot break byte alignment
        tmp_xml = out / f".{xml_path.name}.tmp.{os.getpid()}"
        try:
            with open(tmp_xml, "wb") as fh:
                fh.write(xml_text.encode("utf-16"))
                fh.flush()
                os.fsync(fh.fileno())
            _best_effort_chmod(tmp_xml, 0o600)
            os.replace(tmp_xml, xml_path)
            _best_effort_chmod(xml_path, 0o600)
        except BaseException:
            if tmp_xml.exists():
                tmp_xml.unlink()
            raise
        written["windows_task_xml"] = str(xml_path)

    if target in ("systemd", "all"):
        svc_text = render_systemd_service(config)
        tmr_text = render_systemd_timer(config)
        validate_systemd_units(svc_text, tmr_text, forbidden_secrets=forbidden_secrets)
        svc_path = out / "streamforge-backup.service"
        tmr_path = out / "streamforge-backup.timer"
        atomic_write_text(svc_path, svc_text, encoding="utf-8", mode=0o644)
        atomic_write_text(tmr_path, tmr_text, encoding="utf-8", mode=0o644)
        written["systemd_service"] = str(svc_path)
        written["systemd_timer"] = str(tmr_path)

    return written


@dataclass(frozen=True)
class ScheduledBackupResult:
    """Complete operational summary returned by a one-shot scheduled backup run."""

    status: BackupJobStatus
    backup: Optional[Any] = None
    verification: Optional[dict[str, Any]] = None
    retention: Optional[dict[str, Any]] = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "status": self.status.to_dict(),
            "backup": self.backup.to_dict() if self.backup is not None else None,
            "verification": self.verification,
            "retention": self.retention,
        }
        return payload

    def format_human(self) -> str:
        lines = [self.status.format_human()]
        if self.backup is not None:
            lines.append(f"  Created Backup ID: {self.backup.backup_id}")
        if self.retention is not None:
            lines.append(
                f"  Retention Summary: retained={len(self.retention.get('retained_backup_ids', []))}, "
                f"deleted={len(self.retention.get('expired_backup_ids', []))}"
            )
        return "\n".join(lines)


def run_scheduled_backup(
    source: Any,
    schedule_config: BackupScheduleConfig,
    *,
    keyring: Optional[BackupKeyring] = None,
    trigger_source: str = "scheduled_cli",
    chunk_size_bytes: int = 4 * 1024 * 1024,
    require_non_superuser: bool = True,
    expected_reader_role: Optional[str] = "streamforge_backup_reader",
    allow_repo_root: bool = False,
    _pre_promote_hook: Optional[Callable[[Path], None]] = None,
) -> ScheduledBackupResult:
    """Execute the 10-step one-shot scheduled backup workflow under single exclusive lock.

    Steps:
    1. Validate schedule & isolated status/log paths.
    2. Validate backup destination & free-space threshold.
    3. Validate encryption keyring availability & path isolation.
    4. Validate PG 16 client tools (pg_dump, pg_dumpall, pg_restore) & acquire exclusive lock.
    5. Run encrypted pg_dump + pg_dumpall under timeout watchdog.
    6. Verify staging cryptographic integrity & promote generation atomically.
    7. Run independent verification (`pg_restore --list` + globals SQL) BEFORE retention.
    8. Run retention ONLY if explicitly configured AND independent verification passed.
    9. Persist atomic isolated `backup_status.json` & redacted operational log.
    10. Cancel timers and release exclusive advisory lock & temporary resources.
    """
    from streamforge.storage.backups import (
        DEFAULT_PG_MAJOR,
        BackupToolError,
        _execute_locked_backup_pipeline,
        inspect_pg_client_tools,
        inspect_pg_restore_tool,
        preflight_backup_source,
        validate_backup_destination,
    )
    from streamforge.storage.backup_retention import (
        ensure_safe_backup_root_for_retention,
        exclusive_backup_lock,
    )

    started_dt = datetime.now(timezone.utc)
    started_mono = time.monotonic()
    retention_enabled = schedule_config.retain_count is not None

    base_secrets: list[str] = [source.password] if getattr(source, "password", None) else []
    if keyring is not None:
        base_secrets.extend(keyring.secret_values_for_redaction())

    # Validate isolated status & log paths first (without trusting invalid backup_dir yet)
    status_path = validate_status_file_path(
        schedule_config.status_file,
        allow_repo_root=allow_repo_root,
    )
    log_path: Optional[Path] = None
    if schedule_config.log_file is not None:
        log_path = validate_status_file_path(
            schedule_config.log_file,
            allow_repo_root=allow_repo_root,
        )

    logger = StructuredBackupLogger(
        job_id=schedule_config.job_id if _JOB_ID_RE.match(schedule_config.job_id or "") else "invalid-job",
        log_file=log_path,
        extra_secrets=base_secrets,
    )

    status_context: dict[str, Any] = {
        "promoted_backup_id": None,
        "key_id": None,
        "verification_result": None,
        "retention_result": None,
        "retention_status": "not_configured" if not retention_enabled else "pending",
    }
    lock_acquired = False
    root_dir: Optional[Path] = None

    def _finalize_failure(exc: BaseException) -> None:
        completed_dt = datetime.now(timezone.utc)
        duration_sec = round(max(0.0, time.monotonic() - started_mono), 3)
        exit_code, exec_status, failure_cat = classify_backup_failure(exc)
        redacted_err = _redact_operational_text(str(exc), logger._extra_secrets)

        if failure_cat == "verification_failed":
            ver_status = "verification_failed"
        elif status_context.get("verification_result") is not None:
            ver_status = "cryptographically_verified"
        else:
            ver_status = "not_run"

        if failure_cat == "retention_failed":
            ret_status = "failed"
        elif retention_enabled:
            ret_status = "skipped_on_failure"
        else:
            ret_status = "not_configured"

        def _build_fail_status(prior: Optional[dict[str, Any]]) -> BackupJobStatus:
            prior = prior or {}
            prev_fail_count = int(prior.get("consecutive_failures") or 0)
            return BackupJobStatus(
                schema_version=1,
                job_id=schedule_config.job_id,
                trigger_source=trigger_source,
                timezone="UTC",
                started_at_utc=started_dt.isoformat(),
                completed_at_utc=completed_dt.isoformat(),
                last_successful_backup_id=prior.get("last_successful_backup_id"),
                last_success_at_utc=prior.get("last_success_at_utc"),
                last_failure_at_utc=completed_dt.isoformat(),
                last_verified_backup_id=prior.get("last_verified_backup_id"),
                execution_status=exec_status,
                exit_code=exit_code,
                duration_seconds=duration_sec,
                retention_enabled=retention_enabled,
                retention_count=schedule_config.retain_count,
                retention_status=ret_status,
                verification_status=ver_status,
                restore_tested=False,
                failure_category=failure_cat,
                redacted_error_summary=redacted_err,
                consecutive_failures=prev_fail_count + 1,
                backup_root=str(root_dir) if root_dir is not None else str(schedule_config.backup_dir),
                key_id=status_context.get("key_id"),
            )

        _persist_status_locked(status_path, _build_fail_status)
        logger.emit(
            "WARNING" if failure_cat == "lock_contention" else "ERROR",
            f"scheduled_backup_{exec_status}",
            trigger_source=trigger_source,
            exit_code=exit_code,
            failure_category=failure_cat,
            duration_seconds=duration_sec,
            verification_status=ver_status,
            retention_status=ret_status,
            error=redacted_err,
        )

    try:
        # 1. Validate schedule configuration
        schedule_config.validate()

        # 2. Validate destination & enforce isolation of status/log paths from backup_root
        root_dir = validate_backup_destination(
            schedule_config.backup_dir, allow_repo_root=allow_repo_root
        )
        ensure_safe_backup_root_for_retention(schedule_config.backup_dir, root_dir)
        validate_status_file_path(
            status_path, backup_root=root_dir, allow_repo_root=allow_repo_root
        )
        if log_path is not None:
            validate_status_file_path(
                log_path, backup_root=root_dir, allow_repo_root=allow_repo_root
            )
        check_destination_free_space(root_dir, min_free_bytes=schedule_config.min_free_bytes)

        # 3. Validate encryption key availability & path isolation
        resolved_keyring = keyring or load_backup_keyring(
            schedule_config.keyring_file, backup_root=root_dir
        )
        if resolved_keyring.source_path is not None:
            validate_keyring_path(resolved_keyring.source_path, backup_root=root_dir)
        logger.update_secrets(resolved_keyring.secret_values_for_redaction())
        status_context["key_id"] = resolved_keyring.current_key_id

        # Ensure destination exists & is writable before acquiring advisory lock
        root_existed = root_dir.exists()
        root_dir.mkdir(parents=True, exist_ok=True)
        if not root_existed or (hasattr(os, "geteuid") and root_dir.stat().st_uid == os.geteuid()):
            _best_effort_chmod(root_dir, 0o700)
        elif not os.access(root_dir, os.W_OK | os.X_OK):
            raise BackupSafetyError(
                f"Backup destination '{root_dir}' is not writable by "
                f"uid={os.geteuid() if hasattr(os, 'geteuid') else 'current'}."
            )

        # 4. Acquire single non-blocking exclusive advisory lock
        with exclusive_backup_lock(
            root_dir, operation=f"scheduled:{schedule_config.job_id}", create_if_missing=True
        ):
            lock_acquired = True
            _persist_status_locked(
                status_path,
                lambda prior: BackupJobStatus(
                    schema_version=1,
                    job_id=schedule_config.job_id,
                    trigger_source=trigger_source,
                    timezone="UTC",
                    started_at_utc=started_dt.isoformat(),
                    completed_at_utc=None,
                    last_successful_backup_id=(prior or {}).get("last_successful_backup_id"),
                    last_success_at_utc=(prior or {}).get("last_success_at_utc"),
                    last_failure_at_utc=(prior or {}).get("last_failure_at_utc"),
                    last_verified_backup_id=(prior or {}).get("last_verified_backup_id"),
                    execution_status="running",
                    exit_code=None,
                    duration_seconds=None,
                    retention_enabled=retention_enabled,
                    retention_count=schedule_config.retain_count,
                    retention_status="pending" if retention_enabled else "not_configured",
                    verification_status="not_run",
                    restore_tested=False,
                    failure_category=None,
                    redacted_error_summary=None,
                    consecutive_failures=int((prior or {}).get("consecutive_failures") or 0),
                    backup_root=str(root_dir),
                    key_id=resolved_keyring.current_key_id,
                ),
            )
            logger.emit(
                "INFO",
                "scheduled_backup_started",
                trigger_source=trigger_source,
                backup_root=str(root_dir),
                retain_count=schedule_config.retain_count,
                timeout_seconds=schedule_config.timeout_seconds,
                key_id=resolved_keyring.current_key_id,
            )

            cancel_event = threading.Event()
            active_proc_holder: dict[str, Any] = {"proc": None}

            def _on_timeout() -> None:
                cancel_event.set()
                proc = active_proc_holder.get("proc")
                if proc is not None and proc.poll() is None:
                    try:
                        proc.terminate()
                    except OSError:
                        pass

            timer = threading.Timer(schedule_config.timeout_seconds, _on_timeout)
            timer.daemon = True
            timer.start()
            try:
                if cancel_event.is_set():
                    raise BackupTimeoutError("Scheduled backup exceeded configured timeout.")

                tools = inspect_pg_client_tools(
                    source.pg_dump_bin,
                    source.pg_dumpall_bin,
                    required_major=DEFAULT_PG_MAJOR,
                )
                restore_path, restore_ver, restore_major = inspect_pg_restore_tool(
                    source.pg_restore_bin,
                    required_major=DEFAULT_PG_MAJOR,
                )
                if restore_major < DEFAULT_PG_MAJOR:
                    raise BackupToolError(
                        f"pg_restore major version {restore_major} < required {DEFAULT_PG_MAJOR}."
                    )

                preflight = preflight_backup_source(
                    source,
                    expected_major=DEFAULT_PG_MAJOR,
                    require_non_superuser=require_non_superuser,
                    expected_reader_role=expected_reader_role,
                )
                if (
                    tools.pg_dump_major < preflight.server_major
                    or tools.pg_dumpall_major < preflight.server_major
                ):
                    raise BackupToolError(
                        f"Client tool major versions (pg_dump={tools.pg_dump_major}, "
                        f"pg_dumpall={tools.pg_dumpall_major}) must be >= server major "
                        f"{preflight.server_major}."
                    )

                backup_res = _execute_locked_backup_pipeline(
                    source,
                    root_dir,
                    resolved_keyring=resolved_keyring,
                    tools=tools,
                    preflight=preflight,
                    extra_secrets=logger._extra_secrets,
                    compression_level=schedule_config.compression_level,
                    chunk_size_bytes=chunk_size_bytes,
                    retain_count=schedule_config.retain_count,
                    prune_dry_run=schedule_config.prune_dry_run,
                    verify_after_backup=True,
                    pg_restore_path=restore_path,
                    pg_restore_version=restore_ver,
                    cleanup_failed_staging=True,
                    _pre_promote_hook=_pre_promote_hook,
                    cancel_event=cancel_event,
                    active_proc_holder=active_proc_holder,
                    status_context_out=status_context,
                )
            finally:
                timer.cancel()

        # 9. Record terminal success status atomically after lock release & verified pipeline
        completed_dt = datetime.now(timezone.utc)
        duration_sec = round(max(0.0, time.monotonic() - started_mono), 3)
        ret_dict = status_context.get("retention_result")
        ret_status = (
            ("dry_run" if schedule_config.prune_dry_run else "completed")
            if retention_enabled
            else "not_configured"
        )
        final_status = _persist_status_locked(
            status_path,
            lambda prior: BackupJobStatus(
                schema_version=1,
                job_id=schedule_config.job_id,
                trigger_source=trigger_source,
                timezone="UTC",
                started_at_utc=started_dt.isoformat(),
                completed_at_utc=completed_dt.isoformat(),
                last_successful_backup_id=backup_res.backup_id,
                last_success_at_utc=completed_dt.isoformat(),
                last_failure_at_utc=(prior or {}).get("last_failure_at_utc"),
                last_verified_backup_id=backup_res.backup_id,
                execution_status="succeeded",
                exit_code=0,
                duration_seconds=duration_sec,
                retention_enabled=retention_enabled,
                retention_count=schedule_config.retain_count,
                retention_status=ret_status,
                verification_status="cryptographically_verified",
                restore_tested=False,
                failure_category=None,
                redacted_error_summary=None,
                consecutive_failures=0,
                backup_root=str(root_dir),
                key_id=backup_res.key_id,
            ),
        )
        logger.emit(
            "INFO",
            "scheduled_backup_succeeded",
            trigger_source=trigger_source,
            backup_id=backup_res.backup_id,
            key_id=backup_res.key_id,
            duration_seconds=duration_sec,
            verification_status="cryptographically_verified",
            restore_tested=False,
            retention_status=ret_status,
        )
        return ScheduledBackupResult(
            status=final_status,
            backup=backup_res,
            verification=status_context.get("verification_result"),
            retention=ret_dict,
        )
    except BaseException as exc:
        _ = lock_acquired
        _finalize_failure(exc)
        raise
