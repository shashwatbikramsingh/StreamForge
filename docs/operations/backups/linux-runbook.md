# Linux Production & systemd Backup Runbook

Operational procedures for running, verifying, pruning, and scheduling StreamForge PostgreSQL 16 encrypted backups on Linux hosts using `systemd` one-shot service/timer units and `streamforge-backup:latest`.

---

## 1. Host Directories, Permissions & Secret Isolation

Provision isolated directories outside the Git repo and PostgreSQL `PGDATA`:

```bash
# 1. Backup storage and isolated status/log directories owned by container UID/GID 10001
sudo install -d -m 0700 -o 10001 -g 10001 /backups /var/lib/streamforge/backup-status /var/log/streamforge-backup

# 2. Protected host secret directory
sudo install -d -m 0750 -o root -g 10001 /etc/streamforge
```

Create three strictly separated host configuration files:

1. **Non-Secret Environment File (`/etc/streamforge/backup.env`, mode `0640`, owner `root:10001`):**
   ```ini
   STREAMFORGE_BACKUP_DB_HOST=postgres
   STREAMFORGE_BACKUP_DB_PORT=5432
   STREAMFORGE_BACKUP_DB_NAME=streamforge
   STREAMFORGE_BACKUP_MAINTENANCE_DB=postgres
   STREAMFORGE_BACKUP_DB_USER=streamforge_backup
   ```
   > **Security Rule:** Never store `STREAMFORGE_BACKUP_DB_PASSWORD` or `STREAMFORGE_BACKUP_KEYS` in `/etc/streamforge/backup.env`. Docker `--env-file` copies every key/value into container `Config.Env` where `docker inspect` can read them.

2. **Database Password File (`/etc/streamforge/backup_db_password`, mode `0440` owned `root:10001` or `0400` owned `10001:10001`):**
   Contains strictly the `streamforge_backup` database password. Mounted read-only at `/run/secrets/backup_db_password` while the container environment receives only `STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password`.

3. **Encryption Keyring File (`/etc/streamforge/backup-keyring.json`, mode `0400` owned `10001:10001`):**
   Enforced strictly by `validate_keyring_path()` (`st_mode & 0o077 == 0`). Never share or colocate this file inside `/backups`, the repository, or `PGDATA`.

---

## 2. Manual Opt-In Provisioning of `streamforge_backup`

Provision database-scoped least-privilege roles once using superuser `postgres` (never automated):

```bash
psql -U postgres -d streamforge \
  -v backup_pw='<BACKUP_DB_PASSWORD>' \
  -v target_db='streamforge' \
  -f docker/provision-backup-role.sql
```

Verify least-privilege preflight before running backups:
```bash
docker run --rm --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true \
  --network streamforge_default \
  --env-file /etc/streamforge/backup.env \
  -e STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password \
  -v /etc/streamforge/backup_db_password:/run/secrets/backup_db_password:ro \
  streamforge-backup:latest \
  python -m streamforge.storage.backups preflight
```

---

## 3. Manual Backup, Verification & Retention Commands

### Manual One-Shot Backup
```bash
docker run --rm --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true \
  --network streamforge_default \
  --env-file /etc/streamforge/backup.env \
  -e STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password \
  -v /etc/streamforge/backup_db_password:/run/secrets/backup_db_password:ro \
  -v /backups:/backups:rw \
  -v /etc/streamforge/backup-keyring.json:/secrets/backup_keyring.json:ro \
  streamforge-backup:latest \
  python -m streamforge.storage.backups --backup-dir /backups --keyring-file /secrets/backup_keyring.json backup --compression 6
```

### Independent Read-Only Verification (`verify`)
```bash
docker run --rm --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true \
  -v /backups:/backups:rw \
  -v /etc/streamforge/backup-keyring.json:/secrets/backup_keyring.json:ro \
  streamforge-backup:latest \
  python -m streamforge.storage.backups --backup-dir /backups --keyring-file /secrets/backup_keyring.json verify --all --output text
```
*(Read/write bind on `/backups` is required only if advisory lock uses `O_RDONLY`; `verify` opens `<backup_dir>/.lock` read-only and never modifies any generation file, so `:ro` works when `.lock` already exists. Passing `:rw` avoids container startup issues if `.lock` needs lock syscall semantics cleanly across filesystems.)*

### Retention Dry-Run & Prune (`prune`)
```bash
# Dry-run simulation first
docker run --rm --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true \
  -v /backups:/backups:rw \
  -v /etc/streamforge/backup-keyring.json:/secrets/backup_keyring.json:ro \
  streamforge-backup:latest \
  python -m streamforge.storage.backups --backup-dir /backups --keyring-file /secrets/backup_keyring.json prune --retain-count 7 --dry-run --output text
```

---

## 4. `systemd` One-Shot Service & Timer Installation

Checked-in unit templates live in:
- [`deploy/systemd/streamforge-backup.service`](../../../deploy/systemd/streamforge-backup.service)
- [`deploy/systemd/streamforge-backup.timer`](../../../deploy/systemd/streamforge-backup.timer)

> **Host Privilege Warning:** Container-mode `streamforge-backup.service` invokes `/usr/bin/docker`, which requires host Docker daemon access (`/var/run/docker.sock`). Access to the Docker socket is **host root-equivalent**, even though the backup process itself runs inside the container as UID `10001` with `--cap-drop=ALL --security-opt=no-new-privileges:true`. For Linux hosts where direct Python/PG 16 client execution without Docker socket privileges is preferred, generate `--execution-mode python_cli` units via `render-schedule` running directly under an unprivileged `streamforge` OS user.

### Validate & Install Units (Manual Activation)
```bash
sudo install -m 0644 deploy/systemd/streamforge-backup.service /etc/systemd/system/streamforge-backup.service
sudo install -m 0644 deploy/systemd/streamforge-backup.timer /etc/systemd/system/streamforge-backup.timer
sudo systemctl daemon-reload

# Validate units & UTC timer calendar before enabling
systemd-analyze verify /etc/systemd/system/streamforge-backup.service /etc/systemd/system/streamforge-backup.timer
systemd-analyze calendar "*-*-* 02:00:00 UTC"

# Activate timer ONLY when operationally approved:
# sudo systemctl enable --now streamforge-backup.timer
```

### Checking Scheduled Execution Status & Logs
```bash
systemctl status streamforge-backup.timer streamforge-backup.service
journalctl -u streamforge-backup.service -n 50 --no-pager
sudo cat /var/lib/streamforge/backup-status/backup_status.json
```
*(Because `streamforge-backup.timer` sets `OnCalendar=*-*-* 02:00:00 UTC` and `Persistent=true`, missed runs caused by host downtime trigger once after boot, while `<backup_dir>/.lock` guarantees non-overlapping execution with any manual `backup` or `prune` invocation.)*
