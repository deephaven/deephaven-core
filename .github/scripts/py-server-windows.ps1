#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
CI only, for the Python Server (Windows) workflow. Installs the Deephaven wheels in a fresh venv and runs the Windows
acceptance checks against them.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion, installs the deephaven-server, deephaven-core and pydeephaven wheels from
py/*/build/wheel, then runs, with the venv's Python:
1. .github/py-server-windows/smoke_test.py: starts the embedded server and runs a query
2. .github/py-server-windows/windows_checks.py: the Windows checks (paths, storage service, JS plugins, UDFs, time, CLI)
Each runs even if the other fails. Their output goes to build/py-server-windows/ (smoke_test.log, windows_checks.log).
Exits 1 if either fails. On GitHub Actions, the checks' warnings and known-issue notes also become warning annotations
and a summary on the run page.

Needs uv and the three wheels: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble
(built on Linux; the workflow downloads them into py/).

.EXAMPLE
.github\scripts\py-server-windows.ps1 -PythonVersion 3.14
#>
param(
    # Any version uv accepts, for example 3.10, 3.14 or 3.14t (free-threaded)
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Checks = Join-Path $Root '.github\py-server-windows'
$Build = Join-Path $Root 'build\py-server-windows'
$Venv = Join-Path $Build 'venv'
$Work = Join-Path $Build 'work'

# deephaven-server pins deephaven-core to its own version, so all three wheels must come from one build.
$wheels = foreach ($pattern in @('embedded-server\build\wheel\deephaven_server-*.whl',
        'server\build\wheel\deephaven_core-*.whl', 'client\build\wheel\pydeephaven-*.whl')) {
    $found = @(Get-ChildItem (Join-Path $Root "py\$pattern") -ErrorAction SilentlyContinue)
    if ($found.Count -ne 1) {
        throw ("Expected one py\$pattern, found $($found.Count). " +
            'Run: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble')
    }
    $found[0].FullName
}

if (Test-Path $Build) {
    Remove-Item -Recurse -Force $Build
}
New-Item -ItemType Directory -Force -Path $Work | Out-Null
# --managed-python uses uv's own Python build, at the newest patch release, as the nightly Python test matrix does.
& uv venv --quiet --managed-python --python $PythonVersion $Venv
if ($LASTEXITCODE -ne 0) { throw "uv venv failed for Python $PythonVersion" }
& uv pip install --quiet --python $Venv @wheels
if ($LASTEXITCODE -ne 0) { throw 'Installing the Deephaven wheels failed' }

$python = Join-Path $Venv 'Scripts\python.exe'
& $python -VV
# The checks' output goes to a pipe rather than a console. Python before 3.15 then writes in the Windows code page,
# which can't encode some of the names the checks print. UTF-8 mode makes it write UTF-8, as on a console.
$env:PYTHONUTF8 = '1'
$failed = @()
foreach ($check in @('smoke_test', 'windows_checks')) {
    Write-Host "=== $check"
    # Run from a work folder outside the source tree, so the installed packages are imported, and files the checks
    # leave behind don't land in the repository.
    Push-Location $Work
    # The server logs to stderr. Windows PowerShell 5.1 turns redirected stderr into errors, which 'Stop' would make
    # fatal, so the exit code alone decides the result.
    $ErrorActionPreference = 'Continue'
    try {
        & $python (Join-Path $Checks "$check.py") 2>&1 | Tee-Object -FilePath (Join-Path $Build "$check.log")
        if ($LASTEXITCODE -ne 0) { $failed += $check }
    }
    finally {
        $ErrorActionPreference = 'Stop'
        Pop-Location
    }
}
# Surface the checks' warnings, failures and known-issue notes on the run page
$report = @(Get-Content (Join-Path $Build 'windows_checks.log') -ErrorAction SilentlyContinue |
    Where-Object { $_ -match '^(WARN|FAIL|NOTE)  |^\d+ passed, ' })
if ($env:GITHUB_ACTIONS -eq 'true') {
    foreach ($line in $report | Where-Object { $_ -match '^(WARN|NOTE)  ' }) {
        Write-Host "::warning title=windows_checks::$($line -replace '\s{2,}', ' - ')"
    }
}
if ($env:GITHUB_STEP_SUMMARY) {
    $summary = @("### Python server on Windows (Python $PythonVersion)", '')
    $summary += if ($failed.Count -gt 0) { "Failed: $($failed -join ', ')" } else { 'smoke_test and windows_checks passed.' }
    $summary += @('', '```') + $report + '```'
    Add-Content -Path $env:GITHUB_STEP_SUMMARY -Value $summary -Encoding utf8
}
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
