# Windows Development & Docker Desktop Backup Runbook

Operational procedures for running, verifying, pruning, and configuring one-shot StreamForge PostgreSQL 16 backups on Windows hosts running Docker Desktop and Windows PowerShell 5.1.

---

## 1. Prerequisites & Directory Layout

Store backup artifacts, secret files, status files, and logs **strictly outside** the Git repository (`E:\project\Streamforge`) and outside Docker PostgreSQL data volumes (`streamforge_postgres_data`):

| Purpose | Example Isolated Windows Path | Notes |
| --- | --- | --- |
| Encrypted Backup Artifacts | `C:\streamforge-ops\backups` | Holds `.lock`, `.staging/`, `.deleting/`, and `<backup_id>/` directories |
| Isolated Job Status | `C:\streamforge-ops\status\backup_status.json` | Separate directory so `verify`/`prune` never scan status files |
| Isolated JSON Logs | `C:\streamforge-ops\logs\backup_ops.log` | Separate directory from `backups` |
| DB Password File | `C:\streamforge-ops\secrets\backup_db_password` | Plaintext password only (`<BACKUP_DB_PASSWORD>`); NTFS ACL restricted |
| Non-Secret Docker Env File | `C:\streamforge-ops\secrets\backup.env` | Host, port, DB name, maintenance DB, DB user (**zero secrets**) |
| Encryption Keyring | `C:\streamforge-ops\secrets\backup_keyring.json` | Separate from DB password and backup artifacts; NTFS ACL restricted |

Restrict Windows host secret directories and files via NTFS ACLs (`icacls`):
```powershell
New-Item -ItemType Directory -Force -Path `
  "C:\streamforge-ops\backups", `
  "C:\streamforge-ops\status", `
  "C:\streamforge-ops\logs", `
  "C:\streamforge-ops\secrets" | Out-Null

# Replace with the exact Windows user account running Docker Desktop / the scheduled task
$OpUser = "$env:USERDOMAIN\$env:USERNAME"
icacls "C:\streamforge-ops\secrets" /inheritance:r /grant:r "${OpUser}:(OI)(CI)F" "SYSTEM:(OI)(CI)F"
```

Create non-secret `C:\streamforge-ops\secrets\backup.env` (LF line endings recommended for Docker CLI `--env-file`):
```ini
STREAMFORGE_BACKUP_DB_HOST=streamforge-postgres
STREAMFORGE_BACKUP_DB_PORT=5432
STREAMFORGE_BACKUP_DB_NAME=streamforge
STREAMFORGE_BACKUP_MAINTENANCE_DB=postgres
STREAMFORGE_BACKUP_DB_USER=streamforge_backup
```
> **Never put `STREAMFORGE_BACKUP_DB_PASSWORD`, `POSTGRES_PASSWORD`, or `STREAMFORGE_BACKUP_KEYS` inside `backup.env`.** `scripts/scheduled_backup.ps1` runs `Assert-NonSecretEnvFile` and refuses execution (`exit 2`) if any raw secret assignment is detected.

---

## 2. Manual Provisioning of the Target Backup Role

The application never auto-provisions backup roles. When targeting an approved database instance:

```powershell
# Interactive prompt so the password is not saved in PowerShell history
$pw = Read-Host -Prompt "Enter backup password for streamforge_backup (>=12 chars)" -AsSecureString
$bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($pw)
$plainPw = [System.Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
[System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)

Get-Content -Raw docker\provision-backup-role.sql | docker exec -i streamforge-postgres psql `
  -U postgres -d streamforge `
  -v "backup_pw=$plainPw" -v "target_db=streamforge"
$plainPw = $null
```
Store the matching password cleanly (without extra whitespace) in `C:\streamforge-ops\secrets\backup_db_password`.

---

## 3. Manual Execution via Hardened PowerShell Container Wrapper

`scripts\scheduled_backup.ps1` executes `streamforge-backup:latest` as `--user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true`, bind-mounts `backup_db_password` read-only at `/run/secrets/backup_db_password` (passing only `STREAMFORGE_BACKUP_DB_PASSWORD_FILE` in `Config.Env`), and streams `backup_keyring.json` over `stdin` into container-local `0600` `/tmp/sf_keyring.json` (eliminating Docker Desktop `0777` bind-mount exposure and keeping key bytes out of `docker inspect`).

Build the backup image first if needed:
```powershell
docker build -f docker/Dockerfile --target backup -t streamforge-backup:latest .
```

Run a one-shot encrypted, verified, retention-managed backup manually:
```powershell
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass `
  -File "E:\project\Streamforge\scripts\scheduled_backup.ps1" `
  -Mode Container `
  -JobId "streamforge-backup-manual" `
  -TriggerSource manual `
  -TimeoutSeconds 1800 `
  -RetainCount 7 `
  -Image "streamforge-backup:latest" `
  -Network "streamforge_default" `
  -BackupHostDir "C:\streamforge-ops\backups" `
  -StatusHostDir "C:\streamforge-ops\status" `
  -LogHostDir "C:\streamforge-ops\logs" `
  -DbPasswordHostFile "C:\streamforge-ops\secrets\backup_db_password" `
  -KeyringHostFile "C:\streamforge-ops\secrets\backup_keyring.json" `
  -EnvFile "C:\streamforge-ops\secrets\backup.env"
```

---

## 4. Independent Verification & Dry-Run Retention on Windows Host/Container

Using the local `.venv` (for `verify`/`prune`, which do not need `pg_dump` or DB access, except `verify` uses PG 16 `pg_restore`; on Windows, run `verify` via the `streamforge-backup:latest` container so PG 16 `pg_restore` is available):

```powershell
# Independent verification (--all) using container PG 16 pg_restore and stdin 0600 keyring
$kr = [System.IO.File]::ReadAllText("C:\streamforge-ops\secrets\backup_keyring.json", [System.Text.UTF8Encoding]::new($false))
$kr | docker run --rm -i --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true `
  -v "C:\streamforge-ops\backups:/backups:rw" `
  streamforge-backup:latest sh -c `
  "umask 077; trap 'rm -f /tmp/k.json' EXIT; cat > /tmp/k.json; chmod 0600 /tmp/k.json; python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/k.json verify --all --output text"

# Dry-run retention inspection
$kr | docker run --rm -i --user 10001:10001 --cap-drop=ALL --security-opt=no-new-privileges:true `
  -v "C:\streamforge-ops\backups:/backups:rw" `
  streamforge-backup:latest sh -c `
  "umask 077; trap 'rm -f /tmp/k.json' EXIT; cat > /tmp/k.json; chmod 0600 /tmp/k.json; python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/k.json prune --retain-count 7 --dry-run --output text"
```

---

## 5. Windows Task Scheduler Setup (Opt-In Operator Procedure)

Render and validate Task Scheduler XML without activating or registering any task:

```powershell
.\.venv\Scripts\python.exe -m streamforge.storage.backups `
  --backup-dir "C:\streamforge-ops\backups" `
  --keyring-file "C:\streamforge-ops\secrets\backup_keyring.json" `
  render-schedule `
  --target windows `
  --out-dir "C:\streamforge-ops\rendered" `
  --cadence daily --utc-hour 2 --utc-minute 0 `
  --retain-count 7 --timeout-seconds 1800 `
  --windows-user-id "$env:USERDOMAIN\$env:USERNAME" `
  --windows-logon-type InteractiveToken `
  --working-dir "E:\project\Streamforge" `
  --wrapper-script "E:\project\Streamforge\scripts\scheduled_backup.ps1" `
  --env-file "C:\streamforge-ops\secrets\backup.env" `
  --db-password-file "C:\streamforge-ops\secrets\backup_db_password" `
  --status-file "C:\streamforge-ops\status\backup_status.json" `
  --log-file "C:\streamforge-ops\logs\backup_ops.log"
```

### Logon Type Selection Guide
- **`InteractiveToken` (Recommended for Windows Docker Desktop development):** Runs inside the interactive operator desktop session where Docker Desktop executes and exposes local named pipes without storing passwords anywhere.
- **`Password` (For unattended Windows hosts without active desktop login):** Password is provided **out-of-band** to `Register-ScheduledTask` / `schtasks` at operator registration time — never written into the XML file.
- **`S4U` (Explicitly discouraged unless local-only):** Microsoft documents that S4U tokens cannot access network UNC shares or EFS-encrypted files.

### Operator Registration & Status Inspection (Manual Approval Required)
When intentionally deploying on a workstation:
```powershell
# Register disabled first (matches <Enabled>false</Enabled> in XML), then inspect and enable when ready:
$xmlContent = Get-Content -Raw -Encoding Unicode "C:\streamforge-ops\rendered\streamforge-backup-daily.task.xml"
Register-ScheduledTask -TaskPath "\StreamForge\" -TaskName "streamforge-backup-daily" -Xml $xmlContent
# Enable-ScheduledTask -TaskPath "\StreamForge\" -TaskName "streamforge-backup-daily"
```
*(In `Password` logon mode, supply `-User` and `-Password` interactively during `Register-ScheduledTask`.)*

Inspect job status without touching backups:
```powershell
Get-Content -Raw "C:\streamforge-ops\status\backup_status.json" | ConvertFrom-Json | Format-List
Get-Content -Tail 20 "C:\streamforge-ops\logs\backup_ops.log"
```
