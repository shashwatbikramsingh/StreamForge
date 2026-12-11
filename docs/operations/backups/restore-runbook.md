# StreamForge PostgreSQL 16 Encrypted Database Restore Runbook (`M6.4`)

Operator runbook for authenticating, decrypting, restoring, and validating StreamForge encrypted PostgreSQL 16 backup generations (`src/streamforge/storage/backup_restore.py`) against a verified disposable target.

---

## 1. Non-Negotiable Safety Rules

1. **Never restore into `streamforge_postgres_data` or production `streamforge-postgres:5432`.**
2. **Keep `STREAMFORGE_RESTORE_TEMP_DIR` outside the Git repo, outside `PGDATA`, and outside `--backup-root`.**
3. **Never pass raw PostgreSQL passwords in CLI flags.** Set `STREAMFORGE_RESTORE_DB_PASSWORD_FILE` (or `STREAMFORGE_RESTORE_DB_PASSWORD` in isolated dev terminals).
4. **Keep historical decryption key IDs (`k1`, `k2`, ...) in the isolated keyring file.** Losing older key IDs makes historical backups permanently unreadable.
5. **Provision role passwords out-of-band after recovery.** Day 15 `globals.sql` uses `--no-role-passwords`.

---

## 2. Disposable PostgreSQL 16 Target Setup (Docker)

Spin up an isolated internal bridge network and ephemeral `tmpfs` PostgreSQL 16 container:

```bash
docker network create --driver bridge --internal sf_restore_net
docker run -d --rm \
  --name sf_restore_pg16 \
  --restart=no \
  --network sf_restore_net \
  -p 127.0.0.1:55432:5432 \
  --tmpfs /var/lib/postgresql/data:rw \
  -e POSTGRES_PASSWORD_FILE=/run/secrets/restore_pg_pass \
  -v /path/to/restore_pg_pass:/run/secrets/restore_pg_pass:ro \
  postgres:16-alpine
```

> Both Windows (`SetNamedSecurityInfoW` DACL check) and POSIX (`0700`/`0600`) enforce restrictive permissions on the decryption workspace before any plaintext bytes are written.

---

## 3. CLI Execution Sequence (`python -m streamforge.storage.backup_restore`)

### Step 1 — Read-Only Target Preflight
```bash
STREAMFORGE_RESTORE_DB_PASSWORD_FILE=/path/to/restore_pg_pass \
python -m streamforge.storage.backup_restore preflight \
  --backup-root /backups \
  --host 127.0.0.1 --port 55432 \
  --target-db streamforge_restore_test \
  --container-name sf_restore_pg16 \
  --temp-root /tmp/sf_restore_work \
  --json
```

### Step 2 — Offline Decryption & Format Verification (Optional Dry Run)
```bash
python -m streamforge.storage.backup_restore decrypt-check \
  --backup-root /backups \
  --backup-id 20261203T190000Z_ab12cd34 \
  --keyring-file /secrets/backup_keyring.json \
  --temp-root /tmp/sf_restore_work \
  --json
```

### Step 3 — End-to-End Restore, Selective Globals & Equivalence Check
```bash
STREAMFORGE_RESTORE_DB_PASSWORD_FILE=/path/to/restore_pg_pass \
python -m streamforge.storage.backup_restore restore \
  --backup-root /backups \
  --backup-id 20261203T190000Z_ab12cd34 \
  --keyring-file /secrets/backup_keyring.json \
  --host 127.0.0.1 --port 55432 \
  --target-db streamforge_restore_test \
  --container-name sf_restore_pg16 \
  --temp-root /tmp/sf_restore_work \
  --apply-globals \
  --expected-table processed_events \
  --expected-table rides \
  --expected-table dead_letter_events \
  --expected-table pipeline_counters \
  --proposed-rto-seconds 300.0 \
  --json
```

---

## 4. Failure Taxonomy & Exit Codes

| Exit Code | Category | Meaning / Action |
| --- | --- | --- |
| `0` | *(none)* | Preflight/decrypt/restore succeeded, equivalence validated, temporary workspace cleaned (`workspace_cleaned: true`). |
| `2` | `configuration_error`, `protected_target_violation`, `destination_not_empty`, `lock_contention`, `version_incompatible`, `insufficient_privileges`, `missing_key`, `plaintext_limit_exceeded`, `tool_unavailable` | Policy/safety/config/version gate refused execution fail-closed before mutation. Fix target isolation, permissions, or key availability. |
| `1` | `corrupted_artifact`, `verification_failed`, `insufficient_disk_space`, `database_unavailable`, `authentication_failed`, `globals_restore_failed`, `pg_restore_failed`, `partial_restore_aborted`, `validation_mismatch`, `execution_timeout`, `unexpected_error` | Runtime or cryptographic/equivalence failure; disposable DB and plaintext workspace are cleaned automatically. |
