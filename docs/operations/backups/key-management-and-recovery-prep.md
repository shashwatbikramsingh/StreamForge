# Encryption Key Management, Credential Rotation & M6.4 Recovery Prep

---

## 1. Keyring Format & Isolation Rules

StreamForge `SFBKPENC` v1 (`AES-256-GCM` + `HKDF-SHA256`) uses a JSON keyring file (`schema_version = 1`) holding one or more base64/hex 256-bit keys keyed by `key_id` (`[A-Za-z0-9._-]`), plus `current_key_id`:

```json
{
  "schema_version": 1,
  "current_key_id": "k1",
  "keys": {
    "k1": "<BASE64_32_BYTE_MASTER_KEY>"
  }
}
```

Mandatory isolation rules enforced in code (`validate_keyring_path` in `src/streamforge/storage/backup_crypto.py`):
- **Never** place the keyring inside the Git repository worktree.
- **Never** place the keyring inside the backup destination directory (`--backup-dir`).
- **Never** place the keyring inside `PGDATA` or `streamforge_postgres_data`.
- Symlinks are canonically resolved (`realpath`) and rejected if either the link or target enters any forbidden location.
- On POSIX/Linux, permissions must disable all group/other bits (`0600` or `0400`); permissive modes such as `0644` fail immediately (`exit 2`).

---

## 2. Initial Key Generation

Generate a fresh 256-bit cryptographically random key cleanly outside the repository:

### Linux
```bash
umask 077
python3 - <<'EOF' > /etc/streamforge/backup-keyring.json
import base64, json, os
print(json.dumps({
    "schema_version": 1,
    "current_key_id": "k1",
    "keys": {"k1": base64.b64encode(os.urandom(32)).decode("ascii")},
}, indent=2))
EOF
sudo chown 10001:10001 /etc/streamforge/backup-keyring.json
sudo chmod 0400 /etc/streamforge/backup-keyring.json
```

### Windows (PowerShell)
```powershell
python -c "import base64, json, os; print(json.dumps({'schema_version': 1, 'current_key_id': 'k1', 'keys': {'k1': base64.b64encode(os.urandom(32)).decode('ascii')}}, indent=2))" |
  Out-File -FilePath "C:\streamforge-ops\secrets\backup_keyring.json" -Encoding ascii
```

Store an offline, access-controlled copy of the keyring (e.g., encrypted enterprise password vault / KMS / offline escrow) separately from the backup host!

---

## 3. Zero-Downtime Encryption Key Rotation

When rotating keys (e.g., `k1` -> `k2`):
1. **Add, do not remove:** Generate a new 256-bit key under `k2`, add `"k2": "<NEW_KEY>"` to `"keys"`, and update `"current_key_id": "k2"` while **keeping `"k1"` intact** in `"keys"`.
2. **Verify immediately:** Run `verify --all` (`--output text`) so older `k1` generations and new runs confirm compatibility.
3. **Run one backup under `k2`** (manually or via `scheduled-run`) and verify `manifest.json` reports `"encryption": {"key_id": "k2", ...}`.
4. Only retire `"k1"` **after** all `k1`-encrypted backup generations have legitimately aged out via `prune` (or been archived elsewhere with an escrowed `k1` backup).

---

## 4. Database Credential Provisioning & Rotation (`streamforge_backup`)

Rotate the PostgreSQL login password cleanly without recreating tables or stopping Kafka/API services:
1. Update the role password in PostgreSQL using `ALTER ROLE streamforge_backup WITH PASSWORD ...` (or re-run `docker/provision-backup-role.sql` with `:backup_pw` set to the new >=12-character password).
2. Atomically replace `/etc/streamforge/backup_db_password` (Linux) or `C:\streamforge-ops\secrets\backup_db_password` (Windows).
3. Run `preflight` (and a test `verify`/`backup`) to verify zero `authentication_failed` regressions.

---

## 5. Off-Host Protection & M6.4 Restoration Preparation

Because M6.3 stores backups cleanly outside `streamforge_postgres_data`, a PostgreSQL volume failure does not destroy backups on separate storage — **however, single-host disk loss still destroys both DB and local host backups unless `/backups` is mounted/replicated off-host** (NFS/object-sync/snapshot of encrypted `.enc` + `.sha256` + `manifest.json` + escrowed keyring).

Before executing M6.4 restoration workflows (Day 16):
- Retain the generation directory (`manifest.json`, `<id>.dump.enc`, `<id>.dump.enc.sha256`, `<id>.globals.sql.enc`, `<id>.globals.sql.enc.sha256`).
- Retain the keyring file containing the exact `key_id` listed in `manifest.json`.
- Remember that `globals.sql` omits role password hashes (`include_role_passwords: false`), so target recovery runbooks must provision role passwords explicitly after cluster restoration.
