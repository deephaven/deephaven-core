#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
CI only, for the Python Server (Windows) workflow. Installs the Deephaven wheels in a fresh venv and runs the Windows
acceptance checks against them.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion, installs the deephaven-server, deephaven-core and pydeephaven wheels from
py/*/build/wheel, then runs:
1. .github/py-server-windows/smoke_test.py: starts the embedded server and runs a query
2. .github/py-server-windows/windows_checks.py: the Windows checks (paths, storage service, JS plugins, UDFs, time, CLI)
3. smoke_test.py again, from a second venv in a folder whose path has non-ASCII characters and spaces, under
   %LOCALAPPDATA% on the system drive, where Windows keeps the short (8.3) names the server relies on for such paths
Each runs even if another fails. Their output goes to build/py-server-windows/ (smoke_test.log, windows_checks.log,
non_ascii_smoke_test.log). Exits 1 if any fails. On GitHub Actions, the checks' warnings and known-issue notes also
become warning annotations and a summary on the run page.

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

# A folder with non-ASCII characters and spaces for the second venv. Built from a char code, since Windows PowerShell 5.1
# reads a script without a byte order mark in the ANSI code page.
$NonAsciiRoot = Join-Path $env:LOCALAPPDATA "dh v$([char]0x00E4)st checks"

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

foreach ($dir in @($Build, $NonAsciiRoot)) {
    if (Test-Path $dir) {
        Remove-Item -Recurse -Force $dir
    }
}
New-Item -ItemType Directory -Force -Path $Work | Out-Null

# Makes a fresh venv and installs the wheels. Returns the venv's Python.
function New-DeephavenVenv([string] $Path) {
    # --managed-python uses uv's own Python build, at the newest patch release, as the nightly Python test matrix does.
    & uv venv --quiet --managed-python --python $PythonVersion $Path | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "uv venv failed for Python $PythonVersion" }
    & uv pip install --quiet --python $Path @wheels | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'Installing the Deephaven wheels failed' }
    return (Join-Path $Path 'Scripts\python.exe')
}

# Runs a check script with the given Python and saves its output to build/py-server-windows/<name>.log. Returns whether
# it passed.
function Invoke-Check([string] $Name, [string] $Python, [string] $Script) {
    Write-Host "=== $Name"
    # Run from a work folder outside the source tree, so the installed packages are imported, and files the checks
    # leave behind don't land in the repository.
    Push-Location $Work
    # The server logs to stderr. Windows PowerShell 5.1 turns redirected stderr into errors, which 'Stop' would make
    # fatal, so the exit code alone decides the result.
    $ErrorActionPreference = 'Continue'
    try {
        # Out-Host, so the output isn't part of the function's return value
        & $Python (Join-Path $Checks $Script) 2>&1 | Tee-Object -FilePath (Join-Path $Build "$Name.log") | Out-Host
        return ($LASTEXITCODE -eq 0)
    }
    finally {
        $ErrorActionPreference = 'Stop'
        Pop-Location
    }
}

$python = New-DeephavenVenv $Venv
& $python -VV
# The checks' output goes to a pipe rather than a console. Python before 3.15 then writes in the Windows code page,
# which can't encode some of the names the checks print. UTF-8 mode makes it write UTF-8, as on a console.
$env:PYTHONUTF8 = '1'
$failed = @()
foreach ($check in @('smoke_test', 'windows_checks')) {
    if (-not (Invoke-Check $check $python "$check.py")) { $failed += $check }
}

# The JVM decodes paths in its options in the ANSI code page, so the server passes it the short (8.3) name of a path
# with non-ASCII characters. Check that the system drive still has short names, so a runner change fails clearly here
# rather than as a confusing server failure.
New-Item -ItemType Directory -Force -Path $NonAsciiRoot | Out-Null
$shortRoot = (New-Object -ComObject Scripting.FileSystemObject).GetFolder($NonAsciiRoot).ShortPath
Write-Host "=== non_ascii_smoke_test: venv in $NonAsciiRoot (short name $shortRoot)"
if ($shortRoot -notmatch '^[\x00-\x7F]*$') {
    Write-Host "No ASCII short (8.3) name for $NonAsciiRoot; short names look turned off on that drive."
    $failed += 'non_ascii_smoke_test'
}
else {
    $nonAsciiPython = New-DeephavenVenv (Join-Path $NonAsciiRoot 'venv')
    $passed = Invoke-Check 'non_ascii_smoke_test' $nonAsciiPython 'smoke_test.py'
    # The server warns, and the JVM may fail, when a path has no ASCII short name
    $warned = Select-String -Path (Join-Path $Build 'non_ascii_smoke_test.log') -Pattern 'no ASCII short' -Quiet
    if (-not $passed -or $warned) { $failed += 'non_ascii_smoke_test' }
}
Remove-Item -Recurse -Force $NonAsciiRoot -ErrorAction SilentlyContinue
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
    $summary += if ($failed.Count -gt 0) { "Failed: $($failed -join ', ')" } else {
        'smoke_test, windows_checks and non_ascii_smoke_test passed.'
    }
    $summary += @('', '```') + $report + '```'
    Add-Content -Path $env:GITHUB_STEP_SUMMARY -Value $summary -Encoding utf8
}
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
