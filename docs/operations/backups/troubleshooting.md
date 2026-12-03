# Backup Failure Troubleshooting & Recovery Runbook (`M6.3`)

Diagnose failures using the isolated `backup_status.json` file (outside the backup destination) and structured JSON operational logs (`--log-file` or `journalctl`).

---

## 1. Status Inspection Quick Check

Check `backup_status.json`:
- **`execution_status`:** `running`, `succeeded`, `failed`, `lock_contention`, `timed_out`, `interrupted`.
- **`last_successful_backup_id` / `last_success_at_utc`:** Always preserved across subsequent failures so operators can verify latest known-good recovery coverage.
- **`consecutive_failures`:** Resets to `0` on the next clean `succeeded` run; alerts should trigger when `>= 1` or `last_success_at_utc` ages past RPO.
- **`failure_category` & `redacted_error_summary`:** Pinpoints root cause cleanly with credentials scrubbed.

---

## 2. Failure Category Matrix & Remediation

| `failure_category` | Exit Code | Cause & Immediate Remediation |
| --- | --- | --- |
| `lock_contention` | `2` | Another `backup`, `prune`, `scheduled-run`, or `verify` holds `<backup_dir>/.lock`. Wait for active run to finish (or verify no orphaned process holds `.lock`). Do **not** delete `.lock` while an operation is active. |
| `docker_unavailable` | `3` | Docker Desktop Engine / daemon stopped before `scheduled_backup.ps1` could launch container. Start Docker Desktop / `docker.service` and re-run manually if RPO window requires catch-up. |
| `database_unavailable` | `1` | PostgreSQL container unreachable, stopped, or network mismatch (`--network streamforge_default`). Verify container health (`docker ps`, `pg_isready`) and `backup.env` host/port. |
| `authentication_failed` | `1` | Invalid password in `backup_db_password` or unprovisioned `streamforge_backup` role. Verify password file path (`STREAMFORGE_BACKUP_DB_PASSWORD_FILE`), check trailing whitespace if edited manually, or re-run credential provisioning/rotation. |
| `missing_or_invalid_key` | `1` / `2` | Keyring file missing, `0644` permissive mode on POSIX, symlink into forbidden path, or `key_id` missing from keyring. Fix `0400`/`0600` ownership/permissions or restore missing historical `key_id` from escrow. |
| `destination_error` | `2` | Destination points inside repo/PGDATA/symlink or lacks write permission for UID `10001`. Fix host path/ownership (`chown 10001:10001` & `chmod 0700`). |
| `configuration_error` | `2` | Invalid CLI flag (`--retain-count < 1`, `--timeout-seconds < 1`, `--allow-superuser` on `scheduled-run`, invalid UTC config, or secret passed inside `-EnvFile`). Correct unit/task/env configuration. |
| `insufficient_disk_space` | `1` | Destination hit `--min-free-bytes` threshold or `ENOSPC`. Free space on backup volume or prune expired verified backups once storage recovers. |
| `pg_dump_failed` / `pg_dumpall_failed` | `1` | Subprocess error, PG version mismatch (requires PG 16), RLS/large-object privilege failure, or stderr diagnostics. Check redacted diagnostics in `ops.log` and run `preflight`. |
| `encryption_failed` | `1` | `SFBKPENC` cipher/chunk/counter error. Verify clean staging space and retry. |
| `verification_failed` | `1` | Post-promotion `verify` failed (`checksum_mismatch`, missing canonical table/sequence in `pg_restore --list`, or `globals.sql` structural failure). **Existing valid backups were NOT pruned (`retention_status: "skipped_on_failure"`).** Inspect the failed generation carefully (see Section 3). |
| `retention_failed` | `1` | Pruning expired generations failed after verified backup promotion (e.g. quarantine `.deleting/` permission error). Backup itself succeeded and was verified; fix filesystem permissions and run `prune --dry-run`. |
| `execution_timeout` | `124` | Job exceeded `--timeout-seconds`. Increase `--timeout-seconds` (and systemd `TimeoutStartSec` / Task Scheduler `ExecutionTimeLimit`), verify DB I/O load, and confirm staging was cleaned cleanly. |
| `process_interrupted` | `130` | Stopped via `SIGINT`/`SIGTERM`. Safe to re-run; `.staging/` cleaned and `.lock` released. |

---

## 3. Suspected Backup Corruption & Suspicious Generations

1. **Do NOT manually delete suspicious directories first.** Retention automatically preserves tampered/missing-key/incomplete generations (`counted_toward_retention: false`) without deleting them or counting them against `--retain-count`.
2. Run independent read-only diagnosis:
   ```bash
   python -m streamforge.storage.backups \
     --backup-dir /backups --keyring-file /secrets/backup_keyring.json \
     verify --all --output json
   ```
3. Inspect `failure_category` & `checks`:
   - `manifest_error` / `missing_or_invalid_key`: `manifest.json` edited on disk or wrong keyring (`key_id`). Verify keyring history before concluding tampering.
   - `checksum_mismatch` / `crypto_error`: Bit-rot, partial copy, or tampering in `.enc` or `.sha256`. Inspect host disk health (`dmesg`, SMART) and verify another clean generation immediately.
   - `archive_unreadable`: `cryptographically_verified` may be `true` while `pg_restore --list` failed or canonical tables/sequences were missing from schema `public`. Check schema health in PostgreSQL and re-run `backup` + `verify`.
   - `unexpected_files` / `filesystem_security`: Forbidden unencrypted `.dump`/`.sql` files or symlinks present inside a generation directory — quarantine offline for security investigation.

---

## 4. `.deleting/` Quarantine Recovery

During `prune`, expired verified generations are first moved into `<backup_dir>/.deleting/<backup_id>` before bottom-up deletion. If a process crashes mid-deletion:
- Run **`prune --dry-run --retain-count <N>`** first to confirm `.deleting/` contains the abandoned entry (`quarantine_recoveries` action: `dry_run_would_recover_quarantine`) without touching disk.
- Run **`prune --retain-count <N>`** cleanly (with no conflicting `.lock` holder); `prune` automatically resumes bottom-up deletion inside `.deleting/` (`recovered_deleted`) before checking quotas.
- Note: Do **not** delete `<backup_dir>/.lock` manually if `.deleting/` entries exist — `verify` and `prune --dry-run` fail closed when `.lock` is absent alongside `.deleting/` or existing generations. Only recreate `.lock` cleanly via an authorized `prune` or `backup` run after verifying no other backup process is running.

---

## 5. Destination Capacity Exhaustion

If `--min-free-bytes` or `ENOSPC` blocks new backups:
1. Check valid vs preserved/corrupted generations with `verify --all --output text`.
2. Run `prune --retain-count <N> --dry-run --output text` to see reclaimable verified generations (`retain_count >= 1`, newest valid backup always protected).
3. If disk space is full due to stale incomplete `.staging/` directories after a hard host crash (`SIGKILL` / power loss), verify no active backup holds `.lock`, remove orphaned `.staging/<old_id>` safely (never deleting valid generations), or expand the backup mount capacity.
