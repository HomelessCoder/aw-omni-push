<#
.SYNOPSIS
  Temporary test on Windows: start ActivityWatch and push its data to Omnismith
  every few minutes. Ctrl+C stops everything.

.DESCRIPTION
  Nothing is installed and nothing starts at login.
  - If ActivityWatch already runs on port 5600, the script uses it and does not stop it.
  - Otherwise it starts aw-qt.exe from the portable ActivityWatch folder and stops
    all ActivityWatch processes when you press Ctrl+C.
  The token is asked once and kept only in this PowerShell process.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\run-day.ps1
  powershell -ExecutionPolicy Bypass -File .\run-day.ps1 -DryRun
  powershell -ExecutionPolicy Bypass -File .\run-day.ps1 -AwDir D:\tools\activitywatch -IntervalMin 5
#>
param(
    [string]$AwDir = (Join-Path $env:USERPROFILE "activitywatch"),
    [int]$IntervalMin = 1,
    [string]$Config = (Join-Path $PSScriptRoot "config.json"),
    [string]$LogDir = (Join-Path $env:USERPROFILE ".aw-omni-push"),
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$AwUrl = "http://127.0.0.1:5600"
$AwProcessNames = @("aw-qt", "aw-server", "aw-server-rust", "aw-watcher-afk",
                    "aw-watcher-window", "aw-watcher-input", "aw-notify")

function Test-ActivityWatch {
    try {
        Invoke-RestMethod -Uri "$AwUrl/api/0/info" -TimeoutSec 2 | Out-Null
        return $true
    } catch {
        return $false
    }
}

# --- Checks -----------------------------------------------------------------

if (-not (Test-Path $Config)) {
    throw "Config not found: $Config. Copy config.example.json to config.json and edit it."
}

$pyExe = $null
$pyArgs = @()
if (Get-Command py -ErrorAction SilentlyContinue) {
    $pyExe = "py"; $pyArgs = @("-3")
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    $pyExe = "python"
}
if ($pyExe) {
    # "python" can be the Microsoft Store stub: treat any failure as "not found".
    try {
        & $pyExe @pyArgs -c "import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)" 2>$null
        if ($LASTEXITCODE -ne 0) { $pyExe = $null }
    } catch {
        $pyExe = $null
    }
}
if (-not $pyExe) {
    throw "Python 3.9 or newer not found. Install it from https://www.python.org/downloads/ (tick 'Add python.exe to PATH')."
}

$alreadyRunning = Test-ActivityWatch
$awQt = Join-Path $AwDir "aw-qt.exe"
if (-not $alreadyRunning -and -not (Test-Path $awQt)) {
    throw "aw-qt.exe not found in $AwDir. Unzip ActivityWatch there, or pass -AwDir <folder>."
}

if (-not $DryRun -and -not $env:OMNI_TOKEN) {
    $secure = Read-Host "Omnismith token (OMNI_TOKEN, not saved)" -AsSecureString
    $env:OMNI_TOKEN = [System.Net.NetworkCredential]::new("", $secure).Password
    if (-not $env:OMNI_TOKEN) { throw "No token given." }
}

# Python prints Cyrillic app and employee names: use UTF-8 end to end.
$env:PYTHONIOENCODING = "utf-8"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$pushLog = Join-Path $LogDir "push.log"
$script = Join-Path $PSScriptRoot "aw_omni_push.py"
$pushArgs = $pyArgs + @($script, "--config", $Config)
if ($DryRun) { $pushArgs += "--dry-run" }

# --- Run --------------------------------------------------------------------

$startedHere = $false
try {
    if ($alreadyRunning) {
        Write-Host "run-day: ActivityWatch already runs. I use it and do not stop it."
    } else {
        Start-Process -FilePath $awQt -WorkingDirectory $AwDir | Out-Null
        $startedHere = $true
        for ($i = 0; $i -lt 60 -and -not (Test-ActivityWatch); $i++) { Start-Sleep -Seconds 1 }
        if (-not (Test-ActivityWatch)) { throw "ActivityWatch did not start in 60 seconds." }
    }

    Write-Host "run-day: ActivityWatch UI: $AwUrl"
    Write-Host "run-day: log: $pushLog"
    Write-Host "run-day: first push in $IntervalMin min, then every $IntervalMin min. Ctrl+C stops all."

    while ($true) {
        Start-Sleep -Seconds ($IntervalMin * 60)
        $stamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
        "--- $stamp push" | Tee-Object -FilePath $pushLog -Append
        $ErrorActionPreference = "Continue"
        & $pyExe @pushArgs | ForEach-Object { "$_" } | Tee-Object -FilePath $pushLog -Append
        $code = $LASTEXITCODE
        $ErrorActionPreference = "Stop"
        "--- exit code $code" | Tee-Object -FilePath $pushLog -Append
    }
} finally {
    if ($startedHere) {
        Write-Host "run-day: stopping ActivityWatch..."
        Get-Process -Name $AwProcessNames -ErrorAction SilentlyContinue |
            Stop-Process -Force -ErrorAction SilentlyContinue
    }
    Write-Host "run-day: stopped. For the last minutes, run one push by hand:"
    Write-Host "  $pyExe $($pushArgs -join ' ')"
}
