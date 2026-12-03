"""Cryptographic container, key management, checksum, and manifest primitives (M6.3.2).

Implements the ``SFBKPENC`` v1 streaming authenticated encryption format:
- Per-artifact 256-bit ``AES-256-GCM`` subkey derived via ``HKDF-SHA256`` from a
  256-bit master key, fresh 256-bit random ``file_salt``, and backup/artifact/key
  domain separation context.
- Bounded-memory chunked framing with a fresh 64-bit random ``nonce_prefix`` per
  artifact concatenated with a monotonic 32-bit big-endian ``chunk_index``.
  (Sequential chunk indexes guarantee no nonce reuse within one derived file key;
  fresh random per-artifact salts and prefixes make cross-artifact collisions
  negligibly probable rather than an absolute mathematical impossibility.)
- Additional Authenticated Data (``AAD_i``) on every chunk binding the full
  header, exact zero-based ``chunk_index``, ``is_final`` flag byte, and the
  serialized record ciphertext length prefix.
- Canonical ``HMAC-SHA256`` manifest authentication using an ``HKDF-SHA256`` derived
  MAC subkey.
"""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import stat
import struct
from types import MappingProxyType
from typing import Any, BinaryIO, Callable, Mapping, Optional, Sequence
import uuid

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

CONTAINER_MAGIC = b"SFBKPENC"
CONTAINER_FORMAT_VERSION = 1
MANIFEST_SCHEMA_VERSION = 1
KEYRING_SCHEMA_VERSION = 1

DEFAULT_CHUNK_SIZE_BYTES = 4 * 1024 * 1024  # 4 MiB
MIN_CHUNK_SIZE_BYTES = 1024  # 1 KiB minimum bounded chunk size
MAX_CHUNK_SIZE_BYTES = 64 * 1024 * 1024  # 64 MiB maximum defensive ceiling

AES_KEY_BYTES = 32  # 256 bits
FILE_SALT_BYTES = 32  # 256 bits
MANIFEST_SALT_BYTES = 32  # 256 bits
NONCE_PREFIX_BYTES = 8  # 64 bits
GCM_NONCE_BYTES = 12  # 96 bits
GCM_TAG_BYTES = 16  # 128 bits
MAX_CHUNK_INDEX = 0xFFFFFFFF

ENCRYPTION_ALGORITHM = "AES-256-GCM"
KDF_ALGORITHM = "HKDF-SHA256"
HASH_ALGORITHM = "SHA-256"
MANIFEST_MAC_ALGORITHM = "HMAC-SHA256"
CONTAINER_FORMAT_NAME = "SFBKPENC"
VERIFICATION_STATUS_CRYPTO = "cryptographically_verified"
VERIFICATION_SCOPE_CRYPTO = "cryptographic_artifacts_only"

_REPO_ROOT = Path(__file__).resolve().parents[3]
_FORBIDDEN_KEY_PATH_PARTS = frozenset({"streamforge_postgres_data"})
_KEY_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_HEX_64_RE = re.compile(r"^[0-9a-f]{64}$")

_HEADER_FIXED_PREFIX_STRUCT = struct.Struct(">8sBB")
_HEADER_MID_STRUCT = struct.Struct(f">I{FILE_SALT_BYTES}s{NONCE_PREFIX_BYTES}s")
_UINT16_STRUCT = struct.Struct(">H")
_FRAME_PREFIX_STRUCT = struct.Struct(">BI")
_AAD_TAIL_STRUCT = struct.Struct(">QBI")


class BackupError(RuntimeError):
    """Base exception for StreamForge backup failures."""


class BackupSafetyError(BackupError):
    """Raised when destination, filesystem, or key isolation invariants are violated."""


class BackupCryptoError(BackupError):
    """Raised on authenticated encryption, decryption, framing, or tamper errors."""


class BackupKeyError(BackupCryptoError):
    """Raised when encryption keys or keyrings are missing, invalid, or malformed."""


class BackupManifestError(BackupCryptoError):
    """Raised when manifest.json schema, integrity metadata, or HMAC fails validation."""


def _is_within(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False


def _best_effort_chmod(path: Path, mode: int) -> None:
    try:
        os.chmod(path, mode)
    except OSError:
        if os.name != "nt":
            raise


def _fsync_file_fd(fd: int) -> None:
    os.fsync(fd)


def fsync_file(path: Path) -> None:
    """Flush OS buffers cleanly across POSIX and Windows."""
    mode = "r+b" if os.name == "nt" else "rb"
    with open(path, mode) as fh:
        _fsync_file_fd(fh.fileno())


def fsync_dir(path: Path) -> None:
    if os.name == "nt":
        return
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_text(
    target_path: Path,
    content: str,
    *,
    mode: int = 0o600,
    encoding: str = "utf-8",
) -> None:
    """Atomically write text file via temporary sibling, fsync, chmod, and os.replace."""
    parent = target_path.parent
    tmp_path = parent / f".{target_path.name}.tmp.{uuid.uuid4().hex[:8]}"
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        fd = os.open(str(tmp_path), flags, mode)
        try:
            data = content.encode(encoding)
            view = memoryview(data)
            written = 0
            while written < len(view):
                written += os.write(fd, view[written:])
            _fsync_file_fd(fd)
        finally:
            os.close(fd)
        _best_effort_chmod(tmp_path, mode)
        os.replace(tmp_path, target_path)
        _best_effort_chmod(target_path, mode)
        fsync_dir(parent)
    except BaseException:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def validate_key_id(key_id: str) -> str:
    """Validate non-secret encryption key identifier."""
    if not isinstance(key_id, str) or not _KEY_ID_RE.match(key_id):
        raise BackupKeyError(
            "Key identifier must be 1-64 characters matching [A-Za-z0-9._-] "
            "and start with an alphanumeric character."
        )
    return key_id


def decode_key_material(raw_value: str, *, key_id: str) -> bytes:
    """Decode strict 256-bit (32-byte) key material from base64, urlsafe-base64, or hex."""
    if not isinstance(raw_value, str) or not raw_value.strip():
        raise BackupKeyError(f"Key material for key_id='{key_id}' must be a non-empty string.")
    cleaned = raw_value.strip()

    if len(cleaned) == 64 and all(ch in "0123456789abcdefABCDEF" for ch in cleaned):
        raw_bytes = bytes.fromhex(cleaned)
    else:
        padded = cleaned
        try:
            if "-" in cleaned or "_" in cleaned:
                if len(cleaned) % 4 != 0:
                    padded = cleaned + ("=" * (4 - len(cleaned) % 4))
                raw_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
            else:
                raw_bytes = base64.b64decode(cleaned.encode("ascii"), validate=True)
        except (binascii.Error, UnicodeEncodeError, ValueError) as exc:
            raise BackupKeyError(
                f"Key material for key_id='{key_id}' is not valid base64 or 64-char hex."
            ) from exc

    if len(raw_bytes) != AES_KEY_BYTES:
        raise BackupKeyError(
            f"Key '{key_id}' must decode to exactly {AES_KEY_BYTES} bytes (256 bits), "
            f"got {len(raw_bytes)} bytes."
        )
    return raw_bytes


def _resolve_canonical_path(path: Path, *, label: str) -> Path:
    """Resolve symlinks strictly to canonical path, failing closed on loops/OS errors."""
    try:
        return Path(os.path.realpath(str(path), strict=False))
    except (OSError, RuntimeError) as exc:
        raise BackupSafetyError(
            f"Unable to safely resolve {label} path '{path}': {type(exc).__name__}"
        ) from exc


def _collect_protected_pgdata_prefixes() -> list[str]:
    prefixes = ["/var/lib/postgresql/data", "/var/lib/postgresql"]
    pgdata_env = os.getenv("PGDATA")
    if pgdata_env:
        pgdata_resolved = _resolve_canonical_path(
            Path(pgdata_env).expanduser(), label="PGDATA"
        )
        prefixes.append(pgdata_resolved.as_posix().rstrip("/").lower())
    return prefixes


def _reject_forbidden_keyring_target(
    check_path: Path,
    *,
    resolved_display: Path,
    repo_root_resolved: Path,
    backup_root_resolved: Optional[Path],
    protected_pgdata_prefixes: Sequence[str],
) -> None:
    normalized_parts = {part.lower() for part in check_path.parts}
    if any(part in normalized_parts for part in _FORBIDDEN_KEY_PATH_PARTS):
        raise BackupSafetyError(
            f"Refusing keyring path inside PostgreSQL persistent volume: '{resolved_display}'."
        )

    check_posix = check_path.as_posix().rstrip("/").lower()
    for prefix in protected_pgdata_prefixes:
        if check_posix == prefix or check_posix.startswith(f"{prefix}/"):
            raise BackupSafetyError(
                f"Refusing keyring path inside PostgreSQL data directory: '{resolved_display}'."
            )

    if check_path == repo_root_resolved or _is_within(check_path, repo_root_resolved):
        raise BackupSafetyError(
            f"Refusing encryption keyring inside Git repository worktree: '{resolved_display}'. "
            "Store keyrings in a restricted external secret mount or host path."
        )

    if backup_root_resolved is not None and (
        check_path == backup_root_resolved or _is_within(check_path, backup_root_resolved)
    ):
        raise BackupSafetyError(
            f"Refusing encryption keyring inside backup destination directory: '{resolved_display}'."
        )


def validate_keyring_path(
    keyring_path: str | Path,
    *,
    backup_root: Optional[str | Path] = None,
) -> Path:
    """Resolve symlinks canonically and enforce isolation outside repo, backup_root, and PGDATA."""
    raw = str(keyring_path).strip()
    if not raw:
        raise BackupKeyError(
            "Encryption keyring path is required (--keyring-file or STREAMFORGE_BACKUP_KEYRING_FILE)."
        )

    candidate = Path(raw).expanduser()
    resolved = _resolve_canonical_path(candidate, label="keyring")

    if resolved == resolved.parent:
        raise BackupSafetyError(f"Refusing filesystem root as keyring path: '{resolved}'.")

    repo_root_resolved = _resolve_canonical_path(_REPO_ROOT, label="repository root")
    backup_root_resolved = (
        _resolve_canonical_path(Path(backup_root).expanduser(), label="backup root")
        if backup_root is not None
        else None
    )
    protected_pgdata_prefixes = _collect_protected_pgdata_prefixes()

    paths_to_check: list[Path] = [candidate, resolved]
    try:
        is_sym = os.path.islink(candidate)
    except OSError:
        is_sym = False
    if is_sym:
        try:
            raw_link_target = Path(os.readlink(candidate))
        except OSError as exc:
            raise BackupSafetyError(
                f"Unable to inspect keyring symlink target for '{candidate}': {type(exc).__name__}"
            ) from exc
        paths_to_check.append(raw_link_target)
        if not raw_link_target.is_absolute():
            paths_to_check.append(
                _resolve_canonical_path(candidate.parent / raw_link_target, label="symlink target")
            )
        else:
            paths_to_check.append(_resolve_canonical_path(raw_link_target, label="symlink target"))

    for check_p in paths_to_check:
        _reject_forbidden_keyring_target(
            check_p,
            resolved_display=resolved,
            repo_root_resolved=repo_root_resolved,
            backup_root_resolved=backup_root_resolved,
            protected_pgdata_prefixes=protected_pgdata_prefixes,
        )

    if not resolved.exists():
        raise BackupKeyError(f"Encryption keyring file does not exist: '{resolved}'.")
    if not resolved.is_file():
        raise BackupSafetyError(f"Encryption keyring path is not a regular file: '{resolved}'.")

    if os.name != "nt":
        file_mode = stat.S_IMODE(resolved.stat().st_mode)
        if file_mode & 0o077 != 0:
            raise BackupSafetyError(
                f"Keyring file '{resolved}' has overly permissive mode {oct(file_mode)}; "
                "group/other permissions must be disabled (0600 or 0400)."
            )

    return resolved


class BackupKeyring:
    """Isolated encryption keyring supporting active key selection and key rotation."""

    def __init__(
        self,
        *,
        current_key_id: str,
        keys: Mapping[str, bytes],
        raw_literals: Sequence[str] = (),
        source_path: Optional[Path] = None,
    ) -> None:
        validated_keys: dict[str, bytes] = {}
        for kid, key_bytes in keys.items():
            clean_id = validate_key_id(kid)
            if not isinstance(key_bytes, (bytes, bytearray)) or len(key_bytes) != AES_KEY_BYTES:
                raise BackupKeyError(
                    f"Key '{clean_id}' must be exact {AES_KEY_BYTES}-byte 256-bit material."
                )
            validated_keys[clean_id] = bytes(key_bytes)

        if not validated_keys:
            raise BackupKeyError("Keyring must define at least one 256-bit encryption key.")

        clean_current = validate_key_id(current_key_id)
        if clean_current not in validated_keys:
            raise BackupKeyError(
                f"Keyring current_key_id='{clean_current}' is missing from 'keys'."
            )

        self._current_key_id = clean_current
        self._keys = MappingProxyType(validated_keys)
        self._source_path = source_path

        secrets: list[str] = [s for s in raw_literals if s]
        for key_bytes in validated_keys.values():
            secrets.append(base64.b64encode(key_bytes).decode("ascii"))
            secrets.append(base64.urlsafe_b64encode(key_bytes).decode("ascii"))
            secrets.append(key_bytes.hex())
        self._redaction_secrets = tuple(dict.fromkeys(secrets))

    def __repr__(self) -> str:
        return (
            f"BackupKeyring(current_key_id={self._current_key_id!r}, "
            f"key_ids={sorted(self._keys.keys())!r}, keys='***REDACTED***')"
        )

    __str__ = __repr__

    @property
    def current_key_id(self) -> str:
        return self._current_key_id

    @property
    def key_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._keys.keys()))

    @property
    def source_path(self) -> Optional[Path]:
        return self._source_path

    def secret_values_for_redaction(self) -> tuple[str, ...]:
        """Return encoded/hex secret forms solely for error/log redaction."""
        return self._redaction_secrets

    def get_current(self) -> tuple[str, bytes]:
        """Return active encryption (key_id, 32-byte key)."""
        return self._current_key_id, self._keys[self._current_key_id]

    def get_key(self, key_id: str) -> bytes:
        """Strictly look up key material by exact key_id with zero fallback."""
        clean_id = validate_key_id(key_id)
        key = self._keys.get(clean_id)
        if key is None:
            raise BackupKeyError(
                f"Encryption key '{clean_id}' is not present in keyring; "
                "refusing silent fallback to any other key."
            )
        return key

    @classmethod
    def from_dict(
        cls,
        payload: Mapping[str, Any],
        *,
        source_path: Optional[Path] = None,
    ) -> "BackupKeyring":
        if not isinstance(payload, Mapping):
            raise BackupKeyError("Keyring JSON root must be an object.")

        schema_ver = payload.get("schema_version", KEYRING_SCHEMA_VERSION)
        if schema_ver != KEYRING_SCHEMA_VERSION or isinstance(schema_ver, bool):
            raise BackupKeyError(
                f"Unsupported keyring schema_version={schema_ver!r}; expected {KEYRING_SCHEMA_VERSION}."
            )

        current_key_id = payload.get("current_key_id")
        raw_keys = payload.get("keys")
        if not isinstance(current_key_id, str) or not current_key_id.strip():
            raise BackupKeyError("Keyring JSON must contain non-empty 'current_key_id'.")
        if not isinstance(raw_keys, Mapping) or not raw_keys:
            raise BackupKeyError("Keyring JSON must contain non-empty 'keys' mapping.")

        decoded: dict[str, bytes] = {}
        raw_literals: list[str] = []
        for kid, mat in raw_keys.items():
            clean_id = validate_key_id(str(kid))
            if not isinstance(mat, str):
                raise BackupKeyError(f"Key material for '{clean_id}' must be a string.")
            raw_literals.append(mat.strip())
            decoded[clean_id] = decode_key_material(mat, key_id=clean_id)

        return cls(
            current_key_id=current_key_id.strip(),
            keys=decoded,
            raw_literals=raw_literals,
            source_path=source_path,
        )

    @classmethod
    def from_file(
        cls,
        keyring_path: str | Path,
        *,
        backup_root: Optional[str | Path] = None,
    ) -> "BackupKeyring":
        validated_path = validate_keyring_path(keyring_path, backup_root=backup_root)
        try:
            raw_text = validated_path.read_text(encoding="utf-8")
            parsed = json.loads(raw_text)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BackupKeyError(
                f"Failed to parse encryption keyring JSON '{validated_path}': {type(exc).__name__}"
            ) from exc
        return cls.from_dict(parsed, source_path=validated_path)


def resolve_backup_keyring_path(cli_keyring_file: Optional[str | Path] = None) -> str:
    """Resolve keyring file path from CLI flag or environment variables."""
    if cli_keyring_file is not None and str(cli_keyring_file).strip():
        return str(cli_keyring_file).strip()
    for env_name in ("STREAMFORGE_BACKUP_KEYRING_FILE", "STREAMFORGE_BACKUP_ENCRYPTION_KEY_FILE"):
        val = os.getenv(env_name, "").strip()
        if val:
            return val
    raise BackupKeyError(
        "Encryption keyring is required (--keyring-file or STREAMFORGE_BACKUP_KEYRING_FILE)."
    )


def load_backup_keyring(
    cli_keyring_file: Optional[str | Path] = None,
    *,
    backup_root: Optional[str | Path] = None,
) -> BackupKeyring:
    """Resolve, path-validate, permission-check, and parse backup keyring."""
    path_str = resolve_backup_keyring_path(cli_keyring_file)
    return BackupKeyring.from_file(path_str, backup_root=backup_root)


def derive_file_key(
    master_key: bytes,
    *,
    file_salt: bytes,
    backup_id: str,
    artifact_id: str,
    key_id: str,
) -> bytes:
    """Derive 256-bit per-artifact AEAD key via HKDF-SHA256."""
    if len(master_key) != AES_KEY_BYTES:
        raise BackupKeyError("Master encryption key must be 32 bytes.")
    if len(file_salt) != FILE_SALT_BYTES:
        raise BackupCryptoError("Artifact salt must be 32 bytes.")
    info = (
        b"sf-bkp-v1-aead|"
        + backup_id.encode("utf-8")
        + b"|"
        + artifact_id.encode("utf-8")
        + b"|"
        + key_id.encode("utf-8")
    )
    return HKDF(
        algorithm=hashes.SHA256(),
        length=AES_KEY_BYTES,
        salt=file_salt,
        info=info,
    ).derive(master_key)


def derive_manifest_mac_key(
    master_key: bytes,
    *,
    manifest_salt: bytes,
    backup_id: str,
    key_id: str,
) -> bytes:
    """Derive 256-bit manifest HMAC key via HKDF-SHA256."""
    if len(master_key) != AES_KEY_BYTES:
        raise BackupKeyError("Master key for manifest HMAC must be 32 bytes.")
    if len(manifest_salt) != MANIFEST_SALT_BYTES:
        raise BackupManifestError("Manifest salt must be 32 bytes.")
    info = (
        b"sf-bkp-v1-manifest|"
        + backup_id.encode("utf-8")
        + b"|"
        + key_id.encode("utf-8")
    )
    return HKDF(
        algorithm=hashes.SHA256(),
        length=AES_KEY_BYTES,
        salt=manifest_salt,
        info=info,
    ).derive(master_key)


def build_chunk_nonce(nonce_prefix: bytes, chunk_index: int) -> bytes:
    """Build 96-bit GCM nonce = nonce_prefix (8B) || uint32_be(chunk_index)."""
    if len(nonce_prefix) != NONCE_PREFIX_BYTES:
        raise BackupCryptoError(f"nonce_prefix must be {NONCE_PREFIX_BYTES} bytes.")
    if isinstance(chunk_index, bool) or not isinstance(chunk_index, int):
        raise BackupCryptoError("chunk_index must be an integer.")
    if not 0 <= chunk_index <= MAX_CHUNK_INDEX:
        raise BackupCryptoError(
            f"GCM 32-bit chunk counter exhausted/out of uint32 range [0, {MAX_CHUNK_INDEX}]: {chunk_index}."
        )
    return nonce_prefix + struct.pack(">I", chunk_index)


def build_chunk_aad(
    header_bytes: bytes,
    *,
    chunk_index: int,
    is_final: int,
    frame_ciphertext_len: int,
) -> bytes:
    """Authenticate full container header, chunk index, final flag, and serialized record length."""
    return header_bytes + _AAD_TAIL_STRUCT.pack(chunk_index, is_final, frame_ciphertext_len)


@dataclass(frozen=True)
class EncryptedArtifactHeader:
    """Self-delimiting SFBKPENC v1 binary container header."""

    version: int
    key_id: str
    chunk_size_bytes: int
    file_salt: bytes
    nonce_prefix: bytes
    backup_id: str
    artifact_id: str

    def __post_init__(self) -> None:
        if self.version != CONTAINER_FORMAT_VERSION:
            raise BackupCryptoError(
                f"Unsupported encrypted container version {self.version}; "
                f"expected {CONTAINER_FORMAT_VERSION}."
            )
        validate_key_id(self.key_id)
        if not MIN_CHUNK_SIZE_BYTES <= self.chunk_size_bytes <= MAX_CHUNK_SIZE_BYTES:
            raise BackupCryptoError(
                f"chunk_size_bytes={self.chunk_size_bytes} outside allowed range "
                f"[{MIN_CHUNK_SIZE_BYTES}, {MAX_CHUNK_SIZE_BYTES}]."
            )
        if len(self.file_salt) != FILE_SALT_BYTES:
            raise BackupCryptoError("Invalid header file_salt length.")
        if len(self.nonce_prefix) != NONCE_PREFIX_BYTES:
            raise BackupCryptoError("Invalid header nonce_prefix length.")
        if not self.backup_id or len(self.backup_id.encode("utf-8")) > 256:
            raise BackupCryptoError("Invalid backup_id length in container header.")
        if not self.artifact_id or len(self.artifact_id.encode("utf-8")) > 256:
            raise BackupCryptoError("Invalid artifact_id length in container header.")

    def to_bytes(self) -> bytes:
        key_id_b = self.key_id.encode("utf-8")
        backup_id_b = self.backup_id.encode("utf-8")
        artifact_id_b = self.artifact_id.encode("utf-8")
        return b"".join(
            [
                _HEADER_FIXED_PREFIX_STRUCT.pack(CONTAINER_MAGIC, self.version, len(key_id_b)),
                key_id_b,
                _HEADER_MID_STRUCT.pack(self.chunk_size_bytes, self.file_salt, self.nonce_prefix),
                _UINT16_STRUCT.pack(len(backup_id_b)),
                backup_id_b,
                _UINT16_STRUCT.pack(len(artifact_id_b)),
                artifact_id_b,
            ]
        )

    @classmethod
    def read_from(cls, stream: BinaryIO) -> tuple["EncryptedArtifactHeader", bytes]:
        """Parse header from stream while returning the exact serialized header bytes for AAD."""
        prefix = _read_exact_len(stream, _HEADER_FIXED_PREFIX_STRUCT.size)
        if len(prefix) != _HEADER_FIXED_PREFIX_STRUCT.size:
            raise BackupCryptoError("Truncated encrypted container header prefix.")

        magic, version, key_id_len = _HEADER_FIXED_PREFIX_STRUCT.unpack(prefix)
        if magic != CONTAINER_MAGIC:
            raise BackupCryptoError(f"Invalid encrypted container magic header: {magic!r}.")
        if version != CONTAINER_FORMAT_VERSION:
            raise BackupCryptoError(
                f"Unsupported encrypted container version {version}; expected {CONTAINER_FORMAT_VERSION}."
            )
        if not 1 <= key_id_len <= 64:
            raise BackupCryptoError(f"Invalid header key_id_len={key_id_len}.")

        key_id_b = _read_exact_len(stream, key_id_len)
        if len(key_id_b) != key_id_len:
            raise BackupCryptoError("Truncated encrypted container header key_id.")
        try:
            key_id = key_id_b.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise BackupCryptoError("Malformed UTF-8 key_id in container header.") from exc

        mid_bytes = _read_exact_len(stream, _HEADER_MID_STRUCT.size)
        if len(mid_bytes) != _HEADER_MID_STRUCT.size:
            raise BackupCryptoError("Truncated encrypted container header crypto parameters.")
        chunk_size_bytes, file_salt, nonce_prefix = _HEADER_MID_STRUCT.unpack(mid_bytes)

        bkp_len_b = _read_exact_len(stream, _UINT16_STRUCT.size)
        if len(bkp_len_b) != _UINT16_STRUCT.size:
            raise BackupCryptoError("Truncated encrypted container header backup_id length.")
        (backup_id_len,) = _UINT16_STRUCT.unpack(bkp_len_b)
        if not 1 <= backup_id_len <= 256:
            raise BackupCryptoError(f"Invalid header backup_id_len={backup_id_len}.")
        backup_id_b = _read_exact_len(stream, backup_id_len)
        if len(backup_id_b) != backup_id_len:
            raise BackupCryptoError("Truncated encrypted container header backup_id.")

        art_len_b = _read_exact_len(stream, _UINT16_STRUCT.size)
        if len(art_len_b) != _UINT16_STRUCT.size:
            raise BackupCryptoError("Truncated encrypted container header artifact_id length.")
        (artifact_id_len,) = _UINT16_STRUCT.unpack(art_len_b)
        if not 1 <= artifact_id_len <= 256:
            raise BackupCryptoError(f"Invalid header artifact_id_len={artifact_id_len}.")
        artifact_id_b = _read_exact_len(stream, artifact_id_len)
        if len(artifact_id_b) != artifact_id_len:
            raise BackupCryptoError("Truncated encrypted container header artifact_id.")

        try:
            backup_id = backup_id_b.decode("utf-8")
            artifact_id = artifact_id_b.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise BackupCryptoError("Malformed UTF-8 identifier in container header.") from exc

        header = cls(
            version=version,
            key_id=key_id,
            chunk_size_bytes=chunk_size_bytes,
            file_salt=file_salt,
            nonce_prefix=nonce_prefix,
            backup_id=backup_id,
            artifact_id=artifact_id,
        )
        raw_header = b"".join(
            [prefix, key_id_b, mid_bytes, bkp_len_b, backup_id_b, art_len_b, artifact_id_b]
        )
        return header, raw_header


@dataclass(frozen=True)
class EncryptedArtifactStats:
    """Metrics produced after streaming AEAD encryption completes."""

    artifact_id: str
    filename: str
    key_id: str
    chunk_size_bytes: int
    chunk_count: int
    plaintext_size_bytes: int
    ciphertext_size_bytes: int
    plaintext_sha256: str
    ciphertext_sha256: str


@dataclass(frozen=True)
class DecryptedArtifactStats:
    """Metrics produced after bounded-memory streaming AEAD verification/decryption."""

    backup_id: str
    artifact_id: str
    key_id: str
    chunk_count: int
    plaintext_size_bytes: int
    ciphertext_size_bytes: int
    plaintext_sha256: str
    ciphertext_sha256: str


def _read_exact_len(stream: BinaryIO, target_len: int) -> bytes:
    """Read up to target_len bytes, looping safely over short pipe/file reads until EOF."""
    if target_len == 0:
        return b""
    first = stream.read(target_len)
    if not first or len(first) == target_len:
        return first
    chunks = [first]
    received = len(first)
    while received < target_len:
        part = stream.read(target_len - received)
        if not part:
            break
        chunks.append(part)
        received += len(part)
    return b"".join(chunks)


def encrypt_stream_to_file(
    plaintext_stream: BinaryIO,
    output_path: Path,
    *,
    keyring: BackupKeyring,
    backup_id: str,
    artifact_id: str,
    chunk_size_bytes: int = DEFAULT_CHUNK_SIZE_BYTES,
    allow_empty_stream: bool = False,
    plaintext_chunk_observer: Optional[Callable[[bytes], None]] = None,
    _initial_chunk_index: int = 0,
) -> EncryptedArtifactStats:
    """Stream plaintext_stream through AES-256-GCM directly into output_path (0600)."""
    if isinstance(_initial_chunk_index, bool) or not 0 <= _initial_chunk_index <= MAX_CHUNK_INDEX:
        raise BackupCryptoError(
            f"Initial chunk index {_initial_chunk_index} outside uint32 range [0, {MAX_CHUNK_INDEX}]."
        )
    key_id, master_key = keyring.get_current()
    file_salt = os.urandom(FILE_SALT_BYTES)
    nonce_prefix = os.urandom(NONCE_PREFIX_BYTES)
    header = EncryptedArtifactHeader(
        version=CONTAINER_FORMAT_VERSION,
        key_id=key_id,
        chunk_size_bytes=chunk_size_bytes,
        file_salt=file_salt,
        nonce_prefix=nonce_prefix,
        backup_id=backup_id,
        artifact_id=artifact_id,
    )
    header_bytes = header.to_bytes()
    file_key = derive_file_key(
        master_key,
        file_salt=file_salt,
        backup_id=backup_id,
        artifact_id=artifact_id,
        key_id=key_id,
    )
    aesgcm = AESGCM(file_key)

    pt_hasher = hashlib.sha256()
    ct_hasher = hashlib.sha256()
    plaintext_total = 0
    ciphertext_total = 0
    chunk_count = 0

    tmp_output = output_path.parent / f".{output_path.name}.part.{uuid.uuid4().hex[:8]}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    try:
        fd = os.open(str(tmp_output), flags, 0o600)
        with os.fdopen(fd, "wb") as out_fh:
            out_fh.write(header_bytes)
            ct_hasher.update(header_bytes)
            ciphertext_total += len(header_bytes)

            current = _read_exact_len(plaintext_stream, chunk_size_bytes)
            if not current:
                if not allow_empty_stream:
                    raise BackupCryptoError(
                        f"Refusing to encrypt empty stream for artifact '{artifact_id}'."
                    )
                # Encrypt explicit final 0-byte frame if allow_empty_stream=True
                next_chunk = b""
                loop_active = True
            else:
                next_chunk = _read_exact_len(plaintext_stream, chunk_size_bytes)
                loop_active = True

            chunk_index = _initial_chunk_index
            while loop_active:
                if chunk_index > MAX_CHUNK_INDEX:
                    raise BackupCryptoError(
                        "GCM 32-bit chunk counter exhausted; refusing to wrap or reuse nonce."
                    )
                is_final = 1 if not next_chunk else 0
                if chunk_index == MAX_CHUNK_INDEX and is_final == 0:
                    raise BackupCryptoError(
                        "Encrypted stream exceeds 32-bit GCM chunk counter range (max 2^32 chunks "
                        "per derived key); aborting before counter wraparound or nonce reuse."
                    )
                if plaintext_chunk_observer is not None and current:
                    plaintext_chunk_observer(current)
                pt_hasher.update(current)
                plaintext_total += len(current)

                expected_ct_len = len(current) + GCM_TAG_BYTES
                nonce_i = build_chunk_nonce(nonce_prefix, chunk_index)
                aad_i = build_chunk_aad(
                    header_bytes,
                    chunk_index=chunk_index,
                    is_final=is_final,
                    frame_ciphertext_len=expected_ct_len,
                )
                ct = aesgcm.encrypt(nonce_i, current, aad_i)
                if len(ct) != expected_ct_len:
                    raise BackupCryptoError("Unexpected AEAD ciphertext length mismatch.")

                frame_prefix = _FRAME_PREFIX_STRUCT.pack(is_final, expected_ct_len)
                out_fh.write(frame_prefix)
                out_fh.write(ct)
                ct_hasher.update(frame_prefix)
                ct_hasher.update(ct)
                ciphertext_total += len(frame_prefix) + len(ct)
                chunk_count += 1

                if is_final == 1:
                    break
                current = next_chunk
                next_chunk = _read_exact_len(plaintext_stream, chunk_size_bytes)
                chunk_index += 1

            out_fh.flush()
            _fsync_file_fd(out_fh.fileno())

        _best_effort_chmod(tmp_output, 0o600)
        os.replace(tmp_output, output_path)
        _best_effort_chmod(output_path, 0o600)
        fsync_dir(output_path.parent)
    except BaseException:
        if tmp_output.exists():
            try:
                tmp_output.unlink()
            except OSError:
                pass
        raise

    return EncryptedArtifactStats(
        artifact_id=artifact_id,
        filename=output_path.name,
        key_id=key_id,
        chunk_size_bytes=chunk_size_bytes,
        chunk_count=chunk_count,
        plaintext_size_bytes=plaintext_total,
        ciphertext_size_bytes=ciphertext_total,
        plaintext_sha256=pt_hasher.hexdigest(),
        ciphertext_sha256=ct_hasher.hexdigest(),
    )


def decrypt_stream(
    encrypted_stream: BinaryIO,
    *,
    keyring: BackupKeyring,
    expected_backup_id: Optional[str] = None,
    expected_artifact_id: Optional[str] = None,
    expected_key_id: Optional[str] = None,
    plaintext_sink: Optional[Callable[[bytes], None]] = None,
    _initial_chunk_index: int = 0,
) -> DecryptedArtifactStats:
    """Verify and decrypt an SFBKPENC v1 stream in strictly bounded chunk memory."""
    if isinstance(_initial_chunk_index, bool) or not 0 <= _initial_chunk_index <= MAX_CHUNK_INDEX:
        raise BackupCryptoError(
            f"Initial chunk index {_initial_chunk_index} outside uint32 range [0, {MAX_CHUNK_INDEX}]."
        )
    ct_hasher = hashlib.sha256()
    pt_hasher = hashlib.sha256()
    header, header_bytes = EncryptedArtifactHeader.read_from(encrypted_stream)
    ct_hasher.update(header_bytes)
    ciphertext_total = len(header_bytes)

    if expected_backup_id is not None and header.backup_id != expected_backup_id:
        raise BackupCryptoError(
            f"Backup identity mismatch: expected '{expected_backup_id}', got '{header.backup_id}'."
        )
    if expected_artifact_id is not None and header.artifact_id != expected_artifact_id:
        raise BackupCryptoError(
            f"Artifact identity mismatch: expected '{expected_artifact_id}', got '{header.artifact_id}'."
        )
    if expected_key_id is not None and header.key_id != expected_key_id:
        raise BackupCryptoError(
            f"Artifact key_id mismatch: expected '{expected_key_id}', got '{header.key_id}'."
        )

    master_key = keyring.get_key(header.key_id)
    file_key = derive_file_key(
        master_key,
        file_salt=header.file_salt,
        backup_id=header.backup_id,
        artifact_id=header.artifact_id,
        key_id=header.key_id,
    )
    aesgcm = AESGCM(file_key)

    max_frame_ct_len = header.chunk_size_bytes + GCM_TAG_BYTES
    chunk_index = _initial_chunk_index
    processed_chunks = 0
    plaintext_total = 0

    while True:
        if chunk_index > MAX_CHUNK_INDEX:
            raise BackupCryptoError(
                "GCM 32-bit chunk counter exhausted while reading encrypted stream."
            )
        frame_prefix = _read_exact_len(encrypted_stream, _FRAME_PREFIX_STRUCT.size)
        if not frame_prefix:
            raise BackupCryptoError(
                "Truncated encrypted artifact: EOF reached before authenticated final chunk."
            )
        if len(frame_prefix) != _FRAME_PREFIX_STRUCT.size:
            raise BackupCryptoError("Truncated encrypted frame prefix header.")

        ct_hasher.update(frame_prefix)
        ciphertext_total += len(frame_prefix)

        is_final, frame_len = _FRAME_PREFIX_STRUCT.unpack(frame_prefix)
        if is_final not in (0, 1):
            raise BackupCryptoError(f"Malformed frame final flag byte: {is_final}.")
        if frame_len < GCM_TAG_BYTES or frame_len > max_frame_ct_len:
            raise BackupCryptoError(
                f"Invalid encrypted frame length {frame_len} (allowed [{GCM_TAG_BYTES}, {max_frame_ct_len}])."
            )
        if is_final == 0 and frame_len == GCM_TAG_BYTES:
            raise BackupCryptoError("Unexpected empty plaintext frame before final chunk.")
        if chunk_index == MAX_CHUNK_INDEX and is_final == 0:
            raise BackupCryptoError(
                "Encrypted stream exceeds 32-bit GCM chunk counter range before final authenticated chunk."
            )

        ct = _read_exact_len(encrypted_stream, frame_len)
        if len(ct) != frame_len:
            raise BackupCryptoError(
                f"Truncated encrypted frame payload at chunk {chunk_index}: "
                f"expected {frame_len} bytes, got {len(ct)} bytes."
            )
        ct_hasher.update(ct)
        ciphertext_total += len(ct)

        nonce_i = build_chunk_nonce(header.nonce_prefix, chunk_index)
        aad_i = build_chunk_aad(
            header_bytes,
            chunk_index=chunk_index,
            is_final=is_final,
            frame_ciphertext_len=frame_len,
        )
        try:
            plaintext = aesgcm.decrypt(nonce_i, ct, aad_i)
        except InvalidTag as exc:
            raise BackupCryptoError(
                f"AEAD authentication failed for artifact '{header.artifact_id}' at chunk {chunk_index}."
            ) from exc

        pt_hasher.update(plaintext)
        plaintext_total += len(plaintext)
        if plaintext_sink is not None and plaintext:
            plaintext_sink(plaintext)

        chunk_index += 1
        processed_chunks += 1
        if is_final == 1:
            trailing = encrypted_stream.read(1)
            if trailing:
                raise BackupCryptoError(
                    "Trailing unauthenticated bytes detected after final encrypted frame."
                )
            break

    return DecryptedArtifactStats(
        backup_id=header.backup_id,
        artifact_id=header.artifact_id,
        key_id=header.key_id,
        chunk_count=processed_chunks,
        plaintext_size_bytes=plaintext_total,
        ciphertext_size_bytes=ciphertext_total,
        plaintext_sha256=pt_hasher.hexdigest(),
        ciphertext_sha256=ct_hasher.hexdigest(),
    )


def decrypt_file(
    encrypted_path: Path,
    *,
    keyring: BackupKeyring,
    expected_backup_id: Optional[str] = None,
    expected_artifact_id: Optional[str] = None,
    expected_key_id: Optional[str] = None,
    plaintext_sink: Optional[Callable[[bytes], None]] = None,
    _initial_chunk_index: int = 0,
) -> DecryptedArtifactStats:
    """Open an encrypted artifact file read-only and verify/decrypt streaming."""
    with open(encrypted_path, "rb") as fh:
        return decrypt_stream(
            fh,
            keyring=keyring,
            expected_backup_id=expected_backup_id,
            expected_artifact_id=expected_artifact_id,
            expected_key_id=expected_key_id,
            plaintext_sink=plaintext_sink,
            _initial_chunk_index=_initial_chunk_index,
        )


def compute_file_sha256(path: Path, *, chunk_size: int = 1024 * 1024) -> tuple[str, int]:
    """Compute SHA-256 hex digest and byte length over an entire file in bounded memory."""
    hasher = hashlib.sha256()
    total = 0
    with open(path, "rb") as fh:
        while True:
            buf = fh.read(chunk_size)
            if not buf:
                break
            hasher.update(buf)
            total += len(buf)
    return hasher.hexdigest(), total


def format_sha256_sidecar(sha256_hex: str, filename: str) -> str:
    """Format standard GNU coreutils `sha256sum -c` compatible sidecar line."""
    return f"{sha256_hex}  {filename}\n"


def parse_sha256_sidecar(sidecar_path: Path, *, expected_filename: str) -> str:
    """Parse and validate a single-entry GNU coreutils SHA-256 sidecar file."""
    text = sidecar_path.read_text(encoding="utf-8")
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        raise BackupCryptoError(
            f"Checksum sidecar '{sidecar_path.name}' must contain exactly 1 checksum line."
        )
    parts = lines[0].split("  ", 1)
    if len(parts) != 2:
        raise BackupCryptoError(f"Malformed SHA-256 sidecar format in '{sidecar_path.name}'.")
    digest_hex, listed_name = parts[0].strip().lower(), parts[1].strip()
    if not _HEX_64_RE.match(digest_hex):
        raise BackupCryptoError(f"Invalid SHA-256 hex digest in '{sidecar_path.name}'.")
    if listed_name != expected_filename:
        raise BackupCryptoError(
            f"Checksum sidecar filename mismatch: expected '{expected_filename}', got '{listed_name}'."
        )
    return digest_hex


def canonical_manifest_bytes(manifest_body: Mapping[str, Any]) -> bytes:
    """Serialize manifest body deterministically without integrity block."""
    clean = {k: v for k, v in manifest_body.items() if k != "integrity"}
    return json.dumps(clean, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sign_manifest(
    manifest_body: Mapping[str, Any],
    *,
    keyring: BackupKeyring,
    key_id: Optional[str] = None,
) -> dict[str, Any]:
    """Attach HKDF-derived HMAC-SHA256 integrity authentication block to manifest."""
    if manifest_body.get("schema_version") != MANIFEST_SCHEMA_VERSION:
        raise BackupManifestError("Manifest must specify supported schema_version.")
    backup_id = manifest_body.get("backup_id")
    if not isinstance(backup_id, str) or not backup_id:
        raise BackupManifestError("Manifest must specify non-empty backup_id before signing.")

    chosen_key_id = key_id or keyring.current_key_id
    master_key = keyring.get_key(chosen_key_id)
    salt = os.urandom(MANIFEST_SALT_BYTES)
    mac_key = derive_manifest_mac_key(
        master_key,
        manifest_salt=salt,
        backup_id=backup_id,
        key_id=chosen_key_id,
    )
    canonical = canonical_manifest_bytes(manifest_body)
    tag_hex = hmac.new(mac_key, canonical, hashlib.sha256).hexdigest()

    signed = dict(manifest_body)
    signed.pop("integrity", None)
    signed["integrity"] = {
        "algorithm": MANIFEST_MAC_ALGORITHM,
        "kdf": KDF_ALGORITHM,
        "key_id": chosen_key_id,
        "salt_hex": salt.hex(),
        "canonicalization": "json-sort-keys-compact-utf8-excluding-integrity",
        "hmac_sha256": tag_hex,
    }
    return signed


def verify_manifest_dict(
    manifest: Mapping[str, Any],
    *,
    keyring: BackupKeyring,
    expected_backup_id: Optional[str] = None,
) -> dict[str, Any]:
    """Strictly validate manifest schema, required fields, key binding, and HMAC-SHA256."""
    if not isinstance(manifest, Mapping):
        raise BackupManifestError("Manifest JSON root must be an object.")

    schema_ver = manifest.get("schema_version")
    if schema_ver != MANIFEST_SCHEMA_VERSION or isinstance(schema_ver, bool):
        raise BackupManifestError(
            f"Unsupported manifest schema_version={schema_ver!r}; expected {MANIFEST_SCHEMA_VERSION}."
        )

    required_str_fields = (
        "backup_id",
        "created_at_utc",
        "completed_at_utc",
        "database_name",
        "maintenance_database",
        "backup_user",
        "postgres_version",
        "pg_dump_version",
        "pg_dumpall_version",
        "backup_format",
        "generation_status",
    )
    for field_name in required_str_fields:
        val = manifest.get(field_name)
        if not isinstance(val, str) or not val.strip():
            raise BackupManifestError(f"Manifest missing required non-empty field '{field_name}'.")

    backup_id = str(manifest["backup_id"])
    if expected_backup_id is not None and backup_id != expected_backup_id:
        raise BackupManifestError(
            f"Manifest backup_id mismatch: expected '{expected_backup_id}', got '{backup_id}'."
        )

    enc_block = manifest.get("encryption")
    if not isinstance(enc_block, Mapping):
        raise BackupManifestError("Manifest missing 'encryption' metadata object.")
    if enc_block.get("algorithm") != ENCRYPTION_ALGORITHM or enc_block.get("kdf") != KDF_ALGORITHM:
        raise BackupManifestError("Unsupported or malformed encryption algorithm metadata in manifest.")
    enc_key_id = enc_block.get("key_id")
    if not isinstance(enc_key_id, str) or not enc_key_id:
        raise BackupManifestError("Manifest missing encryption.key_id.")
    validate_key_id(enc_key_id)

    verification_block = manifest.get("verification")
    if not isinstance(verification_block, Mapping):
        raise BackupManifestError("Manifest missing 'verification' metadata object.")
    if verification_block.get("status") != VERIFICATION_STATUS_CRYPTO:
        raise BackupManifestError(
            f"Unsupported manifest verification.status={verification_block.get('status')!r}; "
            f"expected {VERIFICATION_STATUS_CRYPTO!r}."
        )
    if verification_block.get("scope") != VERIFICATION_SCOPE_CRYPTO:
        raise BackupManifestError(
            f"Unsupported manifest verification.scope={verification_block.get('scope')!r}; "
            f"expected {VERIFICATION_SCOPE_CRYPTO!r}."
        )
    restore_tested = verification_block.get("restore_tested")
    if not isinstance(restore_tested, bool) or restore_tested is not False:
        raise BackupManifestError(
            f"Invalid manifest verification.restore_tested={restore_tested!r}; "
            "M6.3.2 cryptographic verification must record restore_tested=false."
        )

    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, Mapping):
        raise BackupManifestError("Manifest missing 'artifacts' object.")
    expected_ids = {"database_dump": "database.dump", "globals_dump": "globals.sql"}
    for art_key in ("database_dump", "globals_dump"):
        art = artifacts.get(art_key)
        if not isinstance(art, Mapping):
            raise BackupManifestError(f"Manifest missing artifact entry '{art_key}'.")
        for req_s in ("artifact_id", "filename", "checksum_file", "hash_algorithm", "encryption_algorithm", "kdf_algorithm", "key_id"):
            if not isinstance(art.get(req_s), str) or not str(art[req_s]).strip():
                raise BackupManifestError(f"Manifest artifact '{art_key}' missing '{req_s}'.")
        if art["artifact_id"] != expected_ids[art_key]:
            raise BackupManifestError(
                f"Manifest artifact '{art_key}' unexpected artifact_id={art['artifact_id']!r}."
            )
        for name_field in ("filename", "checksum_file"):
            fname = str(art[name_field])
            if "/" in fname or "\\" in fname or Path(fname).name != fname or fname in (".", ".."):
                raise BackupManifestError(
                    f"Manifest artifact '{art_key}' has unsafe {name_field}: {fname!r}."
                )
        if art["key_id"] != enc_key_id:
            raise BackupManifestError(
                f"Manifest artifact '{art_key}' key_id '{art['key_id']}' mismatches encryption key_id '{enc_key_id}'."
            )
        if art["hash_algorithm"] != HASH_ALGORITHM:
            raise BackupManifestError(f"Unsupported hash algorithm in '{art_key}': {art['hash_algorithm']!r}.")
        if art["encryption_algorithm"] != ENCRYPTION_ALGORITHM:
            raise BackupManifestError(
                f"Unsupported encryption algorithm in '{art_key}': {art['encryption_algorithm']!r}."
            )
        for sha_field in ("ciphertext_sha256", "plaintext_sha256"):
            sha_val = art.get(sha_field)
            if not isinstance(sha_val, str) or not _HEX_64_RE.match(sha_val):
                raise BackupManifestError(
                    f"Manifest artifact '{art_key}' has invalid {sha_field}."
                )
        for size_field in ("size_bytes", "plaintext_size_bytes", "chunk_count"):
            sz = art.get(size_field)
            if not isinstance(sz, int) or isinstance(sz, bool) or sz <= 0:
                raise BackupManifestError(
                    f"Manifest artifact '{art_key}' has invalid {size_field}: {sz!r}."
                )

    integrity = manifest.get("integrity")
    if not isinstance(integrity, Mapping):
        raise BackupManifestError("Manifest missing 'integrity' HMAC block.")
    if integrity.get("algorithm") != MANIFEST_MAC_ALGORITHM:
        raise BackupManifestError(
            f"Unsupported manifest HMAC algorithm: {integrity.get('algorithm')!r}."
        )
    if integrity.get("kdf") != KDF_ALGORITHM:
        raise BackupManifestError(f"Unsupported manifest KDF: {integrity.get('kdf')!r}.")

    mac_key_id = integrity.get("key_id")
    if not isinstance(mac_key_id, str) or not mac_key_id:
        raise BackupManifestError("Manifest integrity block missing 'key_id'.")
    validate_key_id(mac_key_id)
    if mac_key_id != enc_key_id:
        raise BackupManifestError(
            f"Manifest key_id mismatch between encryption ('{enc_key_id}') and integrity ('{mac_key_id}')."
        )

    salt_hex = integrity.get("salt_hex")
    if not isinstance(salt_hex, str) or not _HEX_64_RE.match(salt_hex):
        raise BackupManifestError("Manifest integrity block has malformed 'salt_hex'.")
    hmac_hex = integrity.get("hmac_sha256")
    if not isinstance(hmac_hex, str) or not _HEX_64_RE.match(hmac_hex):
        raise BackupManifestError("Manifest integrity block has malformed 'hmac_sha256'.")

    master_key = keyring.get_key(mac_key_id)
    mac_key = derive_manifest_mac_key(
        master_key,
        manifest_salt=bytes.fromhex(salt_hex),
        backup_id=backup_id,
        key_id=mac_key_id,
    )
    expected_hmac = hmac.new(mac_key, canonical_manifest_bytes(manifest), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_hmac, hmac_hex):
        raise BackupManifestError(
            "Manifest HMAC-SHA256 verification failed: manifest tampered or wrong key."
        )

    return dict(manifest)


def verify_generation_crypto(
    generation_dir: Path,
    *,
    keyring: BackupKeyring,
    expected_backup_id: Optional[str] = None,
) -> dict[str, Any]:
    """Cryptographically validate manifest HMAC, .sha256 sidecars, and streaming AEAD decryption."""
    manifest_path = generation_dir / "manifest.json"
    if not manifest_path.is_file():
        raise BackupManifestError(f"Missing manifest.json in '{generation_dir}'.")

    try:
        raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackupManifestError(f"Failed to read/parse manifest.json: {type(exc).__name__}") from exc

    manifest = verify_manifest_dict(
        raw_manifest,
        keyring=keyring,
        expected_backup_id=expected_backup_id,
    )
    backup_id = str(manifest["backup_id"])

    # Ensure zero legacy plaintext dump files exist inside the generation directory
    for forbidden_name in (f"{backup_id}.dump", f"{backup_id}.globals.sql", "database.dump", "globals.sql"):
        if (generation_dir / forbidden_name).exists():
            raise BackupSafetyError(
                f"Forbidden unencrypted plaintext backup artifact found in generation: '{forbidden_name}'."
            )

    artifacts = manifest["artifacts"]
    for art_key in ("database_dump", "globals_dump"):
        meta = artifacts[art_key]
        enc_path = generation_dir / meta["filename"]
        sidecar_path = generation_dir / meta["checksum_file"]
        if not enc_path.is_file():
            raise BackupCryptoError(f"Missing encrypted artifact '{meta['filename']}'.")
        if not sidecar_path.is_file():
            raise BackupCryptoError(f"Missing checksum sidecar '{meta['checksum_file']}'.")

        sidecar_hex = parse_sha256_sidecar(sidecar_path, expected_filename=meta["filename"])
        if not hmac.compare_digest(sidecar_hex, meta["ciphertext_sha256"]):
            raise BackupCryptoError(
                f"Checksum sidecar mismatch for '{meta['filename']}' against manifest ciphertext_sha256."
            )

        actual_ct_sha, actual_ct_size = compute_file_sha256(enc_path)
        if actual_ct_size != meta["size_bytes"] or not hmac.compare_digest(
            actual_ct_sha, meta["ciphertext_sha256"]
        ):
            raise BackupCryptoError(
                f"Ciphertext SHA-256 or byte size mismatch for '{meta['filename']}'."
            )

        dec_stats = decrypt_file(
            enc_path,
            keyring=keyring,
            expected_backup_id=backup_id,
            expected_artifact_id=meta["artifact_id"],
            expected_key_id=meta["key_id"],
        )
        if dec_stats.plaintext_size_bytes != meta["plaintext_size_bytes"] or not hmac.compare_digest(
            dec_stats.plaintext_sha256, meta["plaintext_sha256"]
        ):
            raise BackupCryptoError(
                f"Decrypted plaintext size or SHA-256 mismatch for '{meta['filename']}'."
            )
        if dec_stats.chunk_count != meta["chunk_count"]:
            raise BackupCryptoError(
                f"Chunk count mismatch for '{meta['filename']}': "
                f"expected {meta['chunk_count']}, got {dec_stats.chunk_count}."
            )

    return manifest
