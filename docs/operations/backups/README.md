# StreamForge PostgreSQL 16 Backup Operations & CLI Reference (`M6.3`)

Operational guides for deploying, running, verifying, pruning, and troubleshooting StreamForge's encrypted PostgreSQL 16 logical backup subsystem.

## Guide Directory

- **Windows Development & Docker Desktop Operations:** [windows-runbook.md](windows-runbook.md)
- **Linux Production & systemd Operations:** [linux-runbook.md](linux-runbook.md)
- **Encryption Key Management & Recovery Preparation:** [key-management-and-recovery-prep.md](key-management-and-recovery-prep.md)
- **Failure Troubleshooting, Corruption, Quarantine & Capacity:** [troubleshooting.md](troubleshooting.md)
- **Database Restore Operations & Recovery Runbook (`M6.4`):** [restore-runbook.md](restore-runbook.md)
- **Architecture & Milestone Records:** [DAY_15_M6_3.md](../../../DAY_15_M6_3.md), [DAY_16_M6_4.md](../../../DAY_16_M6_4.md), and [streamforge_docs/database.md](../../../streamforge_docs/database.md)

---

## Recovery Objectives & Explicit Scope Boundaries (`M6.3`)

> **Important Distinction:** Day 15 (`M6.3`) implements and verifies **backup creation, encryption, integrity checks, retention, and one-shot scheduling**. Actual database restoration is not tested here.

| Metric / Capability | Status in Day 15 (`M6.3`) | Target Milestone |
| --- | --- | --- |
| **Proposed Logical Snapshot RPO** | **<= 24 hours** (proposed daily `02:00:00 UTC` schedule) | M6.3 (scheduled cadence) / M6.5 (`WAL` for sub-hour RPO) |
| **Restoration RTO** | **Unmeasured** (depends on dump size, target cluster rebuild, and manual role credential setup) | **M6.4** (Database Restoration) |
| **Archive Readability (`pg_restore --list`)** | **Verified** (`archive_readable: true`, canonical 4 tables & 2 identity sequences confirmed) | M6.3.4 (`restore_tested` remains `false`) |
| **Full Database Restoration** | **Not tested in M6.3** | **M6.4** |
| **WAL Archiving & PITR** | **Not implemented in M6.3** | **M6.5** |

### Explicit Limitations Operators Must Understand

1. `pg_restore --list` confirms archive framing and canonical table-of-contents entries only; it does **not** guarantee error-free SQL replay into a target server (`restore_status: "restore_not_tested"`, `restore_tested: false`).
2. `pg_dumpall --globals-only --no-role-passwords` omits PostgreSQL password hashes. During cluster recovery, role credentials must be restored or provisioned separately.
3. Historical encryption keys (for example `k1` after rotating to `k2`) must remain present in the keyring to verify or decrypt older backup generations. Losing all copies of an encryption key renders corresponding backups permanently inaccessible.
4. Scheduled Task XML and Linux `systemd` units are shipped **disabled by default** and require explicit operator activation.
5. On Linux container hosts, `/usr/bin/docker` requires `/var/run/docker.sock` access, which is **host root-equivalent** even though the backup container itself runs unprivileged as `--user 10001:10001`.

---

## Validated CLI Command Reference

Primary module entrypoint (also exposed via [`scripts/db_backup.py`](../../../scripts/db_backup.py)):

```bash
python -m streamforge.storage.backups [GLOBAL_FLAGS] <subcommand> [SUBCOMMAND_FLAGS]
```

### Global Flags

| Flag | Environment Fallback | Purpose |
| --- | --- | --- |
| `--backup-dir PATH` | `STREAMFORGE_BACKUP_DIR` | External backup destination directory outside Git repo and `PGDATA`. |
| `--keyring-file PATH` | `STREAMFORGE_BACKUP_KEYRING_FILE` | Isolated JSON keyring outside repo and backup destination (`0600`/`0400` on POSIX). |
| `--allow-superuser` | *(none)* | Diagnostic override for manual `preflight`/`backup` only; **explicitly forbidden on `scheduled-run`** (`exit 2`). |

*(Database password resolution via `BackupSourceConfig.from_env()`: reads `STREAMFORGE_BACKUP_DB_PASSWORD_FILE` first via `_read_env_or_file`, then `STREAMFORGE_BACKUP_DB_PASSWORD`, avoiding plain env vars in containerized runs.)*

### Subcommands & Redacted Examples

#### 1. `preflight` — Validate tools, role attributes, RLS, and large objects
```bash
STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password \
python -m streamforge.storage.backups preflight
```

#### 2. `backup` — Run staged encrypted logical backup (`pg_dump -Fc` + `pg_dumpall --globals-only`)
```bash
STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password \
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  backup --compression 6
```
Optional post-promotion retention under the same exclusive `.lock`: `--retain-count 7 [--prune-dry-run]`.

#### 3. `verify --backup-id` — Independent read-only verification of one generation
```bash
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  verify --backup-id 20261203T190000Z_ab12cd34 --output text
```

#### 4. `verify --all` — Independent read-only verification across all generations (`JSON` or `text`)
```bash
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  verify --all --output json
```

#### 5. `prune --dry-run` — Simulate retention policy without deleting files
```bash
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  prune --retain-count 7 --dry-run --output text
```

#### 6. `prune` — Quarantine and remove verified generations older than `--retain-count`
```bash
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  prune --retain-count 7 --output json
```

#### 7. `scheduled-run` — Full 10-step one-shot scheduled execution with isolated `backup_status.json`
```bash
STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password \
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /secrets/backup_keyring.json \
  scheduled-run \
  --job-id streamforge-backup-daily \
  --trigger-source systemd_timer \
  --status-file /status/backup_status.json \
  --log-file /logs/backup_ops.log \
  --compression 6 \
  --retain-count 7 \
  --timeout-seconds 1800 \
  --min-free-bytes 0 \
  --output json
```

#### 8. `render-schedule` — Generate & validate Task Scheduler XML and systemd templates (disabled by default)
```bash
python -m streamforge.storage.backups \
  --backup-dir /backups \
  --keyring-file /etc/streamforge/backup-keyring.json \
  render-schedule \
  --target all \
  --out-dir /tmp/rendered-schedule \
  --cadence daily \
  --utc-hour 2 \
  --utc-minute 0 \
  --retain-count 7 \
  --timeout-seconds 1800 \
  --execution-mode container \
  --env-file /etc/streamforge/backup.env \
  --db-password-file /etc/streamforge/backup_db_password \
  --status-file /var/lib/streamforge/backup-status/backup_status.json \
  --windows-user-id "WORKSTATION\\StreamForgeBackup" \
  --windows-logon-type InteractiveToken
```
*(Use `--cadence {daily,hourly,weekly,interval}` with `--day-of-week` / `--interval-hours`, `--working-dir`, `--wrapper-script`, `--start-boundary-utc`, `--container-image`, `--docker-network`, or `--enabled` if explicit activation inside XML is intentionally requested.)*

### Standard Exit Codes

| Exit Code | Meaning |
| --- | --- |
| `0` | Success (`backup`, `verify`, `prune`, `scheduled-run`, `render-schedule`). |
| `1` | Backup execution, cryptographic/manifest/checksum, missing key, verification, retention, disk space, auth, or DB availability error. |
| `2` | Lock contention (`BackupLockError`), filesystem/destination/keyring safety error (`BackupSafetyError`), privilege/`--allow-superuser` violation (`BackupPrivilegeError`), or invalid schedule configuration (`BackupScheduleConfigError`). |
| `3` | Docker Engine unavailable (`scripts/scheduled_backup.ps1 -Mode Container`). |
| `124` | Bounded execution timeout exceeded (`BackupTimeoutError`). |
| `130` | Interrupted by operator/process signal (`SIGINT` / `SIGTERM`). |
