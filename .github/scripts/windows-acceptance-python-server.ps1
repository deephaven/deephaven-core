#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
The python-server suite of the Windows Acceptance workflow: installs the Deephaven wheels in a fresh venv and runs the
Windows acceptance checks in py/embedded-server/windows-acceptance against the embedded Python server.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion, installs the deephaven-server, deephaven-core and pydeephaven wheels from
py/*/build/wheel, with their dependencies at the versions -Dependencies selects, then runs:
1. smoke_test.py: starts the embedded server and runs a query
2. windows_checks.py: the Windows checks (paths, storage service, JS plugins, UDFs, time, CLI)
3. smoke_test.py again, from a second venv in a folder whose path has non-ASCII characters and spaces, under
   %LOCALAPPDATA% on the system drive, where Windows keeps the short (8.3) names the server relies on for such paths
Each runs even if another fails. Their output goes to build/windows-acceptance/python-server/ (smoke_test.log,
windows_checks.log, non_ascii_smoke_test.log). Exits 1 if any fails. On GitHub Actions, the checks' warnings and
known-issue notes also become warning annotations and a summary on the run page.

Needs uv and the three wheels: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble
(built on Linux; the workflow downloads them into py/).

.EXAMPLE
.github\scripts\windows-acceptance-python-server.ps1 -PythonVersion 3.14
#>
param(
    # Any version uv accepts, for example 3.10, 3.14 or 3.14t (free-threaded)
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion,

    # pinned: the versions the server Docker image installs, which Check CI's Python tests use. newest: the newest
    # releases, as the nightly Python test matrix uses.
    [ValidateSet('pinned', 'newest')]
    [string] $Dependencies = 'pinned'
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
Import-Module (Join-Path $PSScriptRoot 'windows-acceptance.psm1') -Force

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$CheckDir = Join-Path $Root 'py\embedded-server\windows-acceptance'
$Build = Join-Path $Root 'build\windows-acceptance\python-server'
$Work = Join-Path $Build 'work'
# A folder with non-ASCII characters and spaces for the second venv. Built from a char code, since Windows PowerShell
# 5.1 reads a script without a byte order mark in the ANSI code page.
$NonAsciiRoot = Join-Path $env:LOCALAPPDATA "dh v$([char]0x00E4)st checks"

$wheels = @(Get-DeephavenWheels $Root)
$constraints = if ($Dependencies -eq 'pinned') { Get-DeephavenPins $Root } else { '' }
foreach ($dir in @($Build, $NonAsciiRoot)) {
    if (Test-Path $dir) {
        Remove-Item -Recurse -Force $dir
    }
}
New-Item -ItemType Directory -Force -Path $Work | Out-Null

$python = New-DeephavenVenv (Join-Path $Build 'venv') $PythonVersion $wheels -Constraints $constraints
& $python -VV
# The checks' output goes to a pipe rather than a console. Python before 3.15 then writes in the Windows code page,
# which can't encode some of the names the checks print. UTF-8 mode makes it write UTF-8, as on a console.
$env:PYTHONUTF8 = '1'
$checks = @('smoke_test', 'windows_checks', 'non_ascii_smoke_test')
$failed = @()
foreach ($check in @('smoke_test', 'windows_checks')) {
    if (-not (Invoke-Check $check $python (Join-Path $CheckDir "$check.py") $Work $Build)) { $failed += $check }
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
    $nonAsciiVenv = Join-Path $NonAsciiRoot 'venv'
    $nonAsciiPython = New-DeephavenVenv $nonAsciiVenv $PythonVersion $wheels -Constraints $constraints
    $passed = Invoke-Check 'non_ascii_smoke_test' $nonAsciiPython (Join-Path $CheckDir 'smoke_test.py') $Work $Build
    # The server warns, and the JVM may fail, when a path has no ASCII short name
    $warned = Select-String -Path (Join-Path $Build 'non_ascii_smoke_test.log') -Pattern 'no ASCII short' -Quiet
    if (-not $passed -or $warned) { $failed += 'non_ascii_smoke_test' }
}
Remove-Item -Recurse -Force $NonAsciiRoot -ErrorAction SilentlyContinue

$report = Join-Path $Build 'windows_checks.log'
$title = "Python server on Windows (Python $PythonVersion, $Dependencies dependencies)"
Publish-CheckReport $title $checks $failed $report
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
