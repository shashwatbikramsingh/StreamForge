<#
.SYNOPSIS
One-shot StreamForge PostgreSQL 16 encrypted backup wrapper for Windows Task Scheduler (M6.3.5).

.DESCRIPTION
Executes either a one-shot hardened container (`docker run --rm -i --user 10001:10001`) or direct
Python CLI invocation of `python -m streamforge.storage.backups scheduled-run`.
Never puts passwords or encryption keys into command-line arguments, XML, or Docker `Config.Env`:
- Non-secret operational configuration arrives via `-EnvFile` (explicitly validated not to contain secrets).
- Database password arrives strictly via a separate restricted secret file mounted read-only at
  `/run/secrets/backup_db_password`, with only the path env var `STREAMFORGE_BACKUP_DB_PASSWORD_FILE`
  exposed in container `Config.Env`.
- Encryption keyring arrives separately over `stdin` into container-local `0600` `/tmp/sf_keyring.json`
  and is removed unconditionally on exit.
#>
[CmdletBinding()]
param(
    [ValidateSet("Container", "PythonCli")]
    [string]$Mode = "Container",

    [string]$JobId = "streamforge-backup-daily",

    [ValidateSet("task_scheduler", "scheduled_cli", "manual")]
    [string]$TriggerSource = "task_scheduler",

    [int]$TimeoutSeconds = 1800,

    [Nullable[int]]$RetainCount = $null,

    [int]$Compression = 6,

    [string]$Image = "streamforge-backup:latest",

    [string]$Network = "streamforge_default",

    [string]$ContainerName = "",

    [string]$BackupHostDir = "",

    [string]$StatusHostDir = "",

    [string]$LogHostDir = "",

    [string]$DbPasswordHostFile = "",

    [string]$KeyringHostFile = "",

    [string]$EnvFile = "",

    [string]$BackupDir = "",

    [string]$StatusFile = "",

    [string]$DbPasswordFile = "",

    [string]$KeyringFile = "",

    [string]$PythonExe = "python",

    [string]$DockerBin = "docker",

    [string]$LogFile = ""
)

$ErrorActionPreference = "Stop"

function Redact-Diagnostics {
    param([string]$Text)
    if ([string]::IsNullOrEmpty($Text)) { return $Text }
    $out = [regex]::Replace($Text, '(postgres(?:ql)?(?:\+\w+)?://[^:/@\s]+:)([^@\s]+)(@)', '$1***$3')
    $out = [regex]::Replace($out, '(?i)((?:PGPASSWORD|STREAMFORGE_BACKUP_DB_PASSWORD|POSTGRES_PASSWORD|STREAMFORGE_BACKUP_KEYS)\s*=\s*)(\S+)', '$1***')
    return $out
}

function Assert-SafeToken {
    param([string]$Value, [string]$Name)
    if ([string]::IsNullOrWhiteSpace($Value) -or ($Value -notmatch '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$')) {
        throw "Invalid safe identifier for ${Name}: '$Value'."
    }
}

function Assert-NonSecretEnvFile {
    param([string]$PathToEnv)
    if ([string]::IsNullOrWhiteSpace($PathToEnv)) {
        return
    }
    if (-not (Test-Path -LiteralPath $PathToEnv -PathType Leaf)) {
        throw "Non-secret EnvFile does not exist: '$PathToEnv'."
    }
    $forbiddenKeys = @("STREAMFORGE_BACKUP_DB_PASSWORD", "POSTGRES_PASSWORD", "STREAMFORGE_BACKUP_KEYS", "PGPASSWORD")
    foreach ($line in Get-Content -LiteralPath $PathToEnv -Encoding UTF8) {
        $trimmed = $line.Trim()
        if ([string]::IsNullOrEmpty($trimmed) -or $trimmed.StartsWith("#")) { continue }
        if ($trimmed -match '^([A-Za-z_][A-Za-z0-9_]*)\s*=') {
            $key = $Matches[1].ToUpperInvariant()
            if ($forbiddenKeys -contains $key) {
                throw "EnvFile '$PathToEnv' contains forbidden raw secret key '$key'; use file-based secrets (-DbPasswordHostFile / -KeyringHostFile) instead of container env values."
            }
        }
    }
}

function Write-FallbackStatus {
    param(
        [string]$TargetStatusFile,
        [int]$ExitCode,
        [string]$Category,
        [string]$ErrorMessage
    )
    if ([string]::IsNullOrWhiteSpace($TargetStatusFile)) {
        return
    }
    $resolvedDir = Split-Path -Parent $TargetStatusFile
    if (-not [string]::IsNullOrWhiteSpace($resolvedDir) -and -not (Test-Path -LiteralPath $resolvedDir)) {
        New-Item -ItemType Directory -Path $resolvedDir -Force | Out-Null
    }
    $prior = $null
    if (Test-Path -LiteralPath $TargetStatusFile) {
        try {
            $prior = Get-Content -LiteralPath $TargetStatusFile -Raw -Encoding UTF8 | ConvertFrom-Json
        } catch {
            $prior = $null
        }
    }
    $nowUtc = (Get-Date).ToUniversalTime().ToString("o")
    $prevFailCount = 0
    if ($null -ne $prior -and $null -ne $prior.consecutive_failures) {
        $prevFailCount = [int]$prior.consecutive_failures
    }
    $payload = [ordered]@{
        schema_version             = 1
        job_id                     = $JobId
        trigger_source             = $TriggerSource
        timezone                   = "UTC"
        started_at_utc             = $nowUtc
        completed_at_utc           = $nowUtc
        last_successful_backup_id  = if ($null -ne $prior) { $prior.last_successful_backup_id } else { $null }
        last_success_at_utc        = if ($null -ne $prior) { $prior.last_success_at_utc } else { $null }
        last_failure_at_utc        = $nowUtc
        last_verified_backup_id    = if ($null -ne $prior) { $prior.last_verified_backup_id } else { $null }
        execution_status           = "failed"
        exit_code                  = $ExitCode
        duration_seconds           = 0.0
        retention_enabled          = ($null -ne $RetainCount)
        retention_count            = $RetainCount
        retention_status           = if ($null -ne $RetainCount) { "skipped_on_failure" } else { "not_configured" }
        verification_status        = "not_run"
        restore_tested             = $false
        failure_category           = $Category
        redacted_error_summary     = (Redact-Diagnostics $ErrorMessage)
        consecutive_failures       = ($prevFailCount + 1)
        backup_root                = if (-not [string]::IsNullOrWhiteSpace($BackupHostDir)) { $BackupHostDir } else { $BackupDir }
        key_id                     = $null
    }
    $json = $payload | ConvertTo-Json -Depth 5
    $tmpPath = "$TargetStatusFile.tmp.$([guid]::NewGuid().ToString('N').Substring(0,8))"
    [System.IO.File]::WriteAllText($tmpPath, $json, [System.Text.UTF8Encoding]::new($false))
    Move-Item -LiteralPath $tmpPath -Destination $TargetStatusFile -Force
}

$resolvedStatusTarget = $StatusFile
if ([string]::IsNullOrWhiteSpace($resolvedStatusTarget) -and -not [string]::IsNullOrWhiteSpace($StatusHostDir)) {
    $resolvedStatusTarget = Join-Path $StatusHostDir "backup_status.json"
}

try {
    Assert-SafeToken -Value $JobId -Name "JobId"
} catch {
    Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 2 -Category "configuration_error" -ErrorMessage $_.Exception.Message
    [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "configuration_error"; error = $_.Exception.Message } -Compress))
    exit 2
}

if ($Mode -eq "Container") {
    if ([string]::IsNullOrWhiteSpace($BackupHostDir) -or [string]::IsNullOrWhiteSpace($StatusHostDir) -or [string]::IsNullOrWhiteSpace($KeyringHostFile) -or [string]::IsNullOrWhiteSpace($DbPasswordHostFile)) {
        $msg = "Container mode requires -BackupHostDir, -StatusHostDir, -DbPasswordHostFile, and -KeyringHostFile."
        Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 2 -Category "configuration_error" -ErrorMessage $msg
        [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "configuration_error"; error = $msg } -Compress))
        exit 2
    }

    try {
        Assert-NonSecretEnvFile -PathToEnv $EnvFile
    } catch {
        $errMsg = $_.Exception.Message
        Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 2 -Category "configuration_error" -ErrorMessage $errMsg
        [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "configuration_error"; error = $errMsg } -Compress))
        exit 2
    }

    if (-not (Test-Path -LiteralPath $DbPasswordHostFile -PathType Leaf)) {
        $msg = "Database credential host file does not exist: '$DbPasswordHostFile'."
        Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 2 -Category "configuration_error" -ErrorMessage $msg
        [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "configuration_error"; error = $msg } -Compress))
        exit 2
    }

    if (-not (Test-Path -LiteralPath $KeyringHostFile -PathType Leaf)) {
        $msg = "Encryption keyring host file does not exist: '$KeyringHostFile'."
        Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 1 -Category "missing_or_invalid_key" -ErrorMessage $msg
        [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "missing_or_invalid_key"; error = $msg } -Compress))
        exit 1
    }

    $dockerAvailable = $false
    $dockerCmd = Get-Command -Name $DockerBin -ErrorAction SilentlyContinue
    if ($null -ne $dockerCmd) {
        $prevPref = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        try {
            $null = & $DockerBin info --format "{{.ServerVersion}}" 2>$null
            if ($LASTEXITCODE -eq 0) {
                $dockerAvailable = $true
            }
        } catch {
            $dockerAvailable = $false
        } finally {
            $ErrorActionPreference = $prevPref
        }
    }

    if (-not $dockerAvailable) {
        $msg = "Docker Engine is unavailable or stopped; cannot start one-shot backup container '$Image'."
        Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 3 -Category "docker_unavailable" -ErrorMessage $msg
        [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "docker_unavailable"; job_id = $JobId; error = $msg } -Compress))
        exit 3
    }

    if (-not (Test-Path -LiteralPath $BackupHostDir)) {
        New-Item -ItemType Directory -Path $BackupHostDir -Force | Out-Null
    }
    if (-not (Test-Path -LiteralPath $StatusHostDir)) {
        New-Item -ItemType Directory -Path $StatusHostDir -Force | Out-Null
    }

    $statusName = if (-not [string]::IsNullOrWhiteSpace($StatusFile)) { Split-Path -Leaf $StatusFile } else { "backup_status.json" }
    Assert-SafeToken -Value $statusName -Name "StatusFilename"

    $logMountArgs = @()
    $logCliPart = ""
    if (-not [string]::IsNullOrWhiteSpace($LogHostDir)) {
        if (-not (Test-Path -LiteralPath $LogHostDir)) {
            New-Item -ItemType Directory -Path $LogHostDir -Force | Out-Null
        }
        $logName = if (-not [string]::IsNullOrWhiteSpace($LogFile)) { Split-Path -Leaf $LogFile } else { "backup_ops.log" }
        Assert-SafeToken -Value $logName -Name "LogFilename"
        $logMountArgs = @("-v", "${LogHostDir}:/logs:rw")
        $logCliPart = " --log-file /logs/$logName"
    }

    $retainPart = if ($null -ne $RetainCount) { " --retain-count $RetainCount" } else { "" }
    $containerCmd = (
        "umask 077; " +
        "trap 'rm -f /tmp/sf_keyring.json' EXIT INT TERM; " +
        "cat > /tmp/sf_keyring.json; chmod 0600 /tmp/sf_keyring.json; " +
        "python -m streamforge.storage.backups --backup-dir /backups --keyring-file /tmp/sf_keyring.json " +
        "scheduled-run --job-id $JobId --trigger-source $TriggerSource " +
        "--status-file /status/$statusName --compression $Compression --timeout-seconds $TimeoutSeconds" +
        "$retainPart$logCliPart; " +
        "RC=`$?; rm -f /tmp/sf_keyring.json; exit `$RC"
    )

    $dockerArgs = @("run", "--rm", "-i", "--user", "10001:10001", "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--network", $Network)
    if (-not [string]::IsNullOrWhiteSpace($ContainerName)) {
        Assert-SafeToken -Value $ContainerName -Name "ContainerName"
        $dockerArgs += @("--name", $ContainerName)
    }
    $dockerArgs += @(
        "-e", "STREAMFORGE_BACKUP_DB_PASSWORD_FILE=/run/secrets/backup_db_password",
        "-v", "${DbPasswordHostFile}:/run/secrets/backup_db_password:ro",
        "-v", "${BackupHostDir}:/backups:rw",
        "-v", "${StatusHostDir}:/status:rw"
    )
    $dockerArgs += $logMountArgs
    if (-not [string]::IsNullOrWhiteSpace($EnvFile)) {
        $dockerArgs += @("--env-file", $EnvFile)
    }
    $dockerArgs += @($Image, "sh", "-c", $containerCmd)

    $keyringPayload = [System.IO.File]::ReadAllText($KeyringHostFile, [System.Text.UTF8Encoding]::new($false))
    $prevOutEnc = $OutputEncoding
    $prevPref = $ErrorActionPreference
    $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    $ErrorActionPreference = "Continue"
    try {
        $keyringPayload | & $DockerBin @dockerArgs
        $exitCode = $LASTEXITCODE
    } finally {
        $OutputEncoding = $prevOutEnc
        $ErrorActionPreference = $prevPref
    }
    exit $exitCode
}

if ([string]::IsNullOrWhiteSpace($BackupDir) -or [string]::IsNullOrWhiteSpace($resolvedStatusTarget)) {
    $msg = "PythonCli mode requires -BackupDir and -StatusFile."
    Write-FallbackStatus -TargetStatusFile $resolvedStatusTarget -ExitCode 2 -Category "configuration_error" -ErrorMessage $msg
    [Console]::Error.WriteLine((ConvertTo-Json @{ status = "error"; category = "configuration_error"; error = $msg } -Compress))
    exit 2
}

$pyArgs = @(
    "-m", "streamforge.storage.backups",
    "--backup-dir", $BackupDir
)
if (-not [string]::IsNullOrWhiteSpace($KeyringFile)) {
    $pyArgs += @("--keyring-file", $KeyringFile)
}
$pyArgs += @(
    "scheduled-run",
    "--job-id", $JobId,
    "--trigger-source", $TriggerSource,
    "--status-file", $resolvedStatusTarget,
    "--compression", "$Compression",
    "--timeout-seconds", "$TimeoutSeconds"
)
if ($null -ne $RetainCount) {
    $pyArgs += @("--retain-count", "$RetainCount")
}
if (-not [string]::IsNullOrWhiteSpace($LogFile)) {
    $pyArgs += @("--log-file", $LogFile)
}

$prevPref = $ErrorActionPreference
$prevPwFile = $env:STREAMFORGE_BACKUP_DB_PASSWORD_FILE
$ErrorActionPreference = "Continue"
try {
    if (-not [string]::IsNullOrWhiteSpace($DbPasswordFile)) {
        $env:STREAMFORGE_BACKUP_DB_PASSWORD_FILE = $DbPasswordFile
    }
    & $PythonExe @pyArgs
    $exitCode = $LASTEXITCODE
} finally {
    $env:STREAMFORGE_BACKUP_DB_PASSWORD_FILE = $prevPwFile
    $ErrorActionPreference = $prevPref
}
exit $exitCode
