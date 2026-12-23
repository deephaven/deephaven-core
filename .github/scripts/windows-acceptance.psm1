#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

# Shared helpers for the Windows Acceptance workflow's suites (.github/scripts/windows-acceptance-<suite>.ps1): install
# the Deephaven wheels built on Linux into a fresh venv, run check scripts with their output logged, and report the
# results on the GitHub Actions run page.

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

<#
.SYNOPSIS
The deephaven-server, deephaven-core and pydeephaven wheels under <Root>/py/*/build/wheel.
#>
function Get-DeephavenWheels([string] $Root) {
    # deephaven-server pins deephaven-core to its own version, so all three wheels must come from one build.
    foreach ($pattern in @('embedded-server\build\wheel\deephaven_server-*.whl',
            'server\build\wheel\deephaven_core-*.whl', 'client\build\wheel\pydeephaven-*.whl')) {
        $found = @(Get-ChildItem (Join-Path $Root "py\$pattern") -ErrorAction SilentlyContinue)
        if ($found.Count -ne 1) {
            throw ("Expected one py\$pattern, found $($found.Count). " +
                'Run: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble')
        }
        $found[0].FullName
    }
}

<#
.SYNOPSIS
The versions the server Docker image installs with the Deephaven packages (numpy, pandas, pyarrow, numba, ...), for
New-DeephavenVenv's -Constraints. They're the versions Check CI's Python tests run on.
#>
function Get-DeephavenPins([string] $Root) {
    return (Join-Path $Root 'docker\server-jetty\src\main\server-jetty\requirements.txt')
}

<#
.SYNOPSIS
Makes a fresh uv venv at Path for PythonVersion and installs the wheels, then ExtraPackages (requirement strings) one at
a time. Returns the venv's python.exe.
.PARAMETER Constraints
A constraints file, such as Get-DeephavenPins, that fixes the versions of the wheels' dependencies. Without it, uv
installs the newest versions. If the pinned versions don't install on PythonVersion (the pins are for the server
image's Python), the venv gets the newest versions instead, with a warning.
#>
function New-DeephavenVenv([string] $Path, [string] $PythonVersion, [string[]] $Wheels, [string] $Constraints = '',
    [string[]] $ExtraPackages = @()) {
    # --managed-python uses uv's own Python build, at the newest patch release, as the nightly Python test matrix does.
    & uv venv --quiet --managed-python --python $PythonVersion $Path | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "uv venv failed for Python $PythonVersion" }
    $constraintArgs = @()
    if ($Constraints) {
        & uv pip install --quiet --python $Path --constraint $Constraints @Wheels | Out-Host
        if ($LASTEXITCODE -eq 0) {
            $constraintArgs = @('--constraint', $Constraints)
            Write-Host "Installed with the versions pinned in $Constraints"
        }
        else {
            $message = "The versions pinned in $Constraints don't install on Python $PythonVersion; using the newest."
            if ($env:GITHUB_ACTIONS -eq 'true') { $message = "::warning title=dependencies::$message" }
            Write-Host $message
        }
    }
    if ($constraintArgs.Count -eq 0) {
        & uv pip install --quiet --python $Path @Wheels | Out-Host
        if ($LASTEXITCODE -ne 0) { throw 'Installing the Deephaven wheels failed' }
    }
    # One at a time, so a package with no wheel for this Python doesn't block the rest. Tests that need it skip or fail.
    foreach ($package in $ExtraPackages) {
        & uv pip install --quiet --python $Path @constraintArgs $package | Out-Host
        if ($LASTEXITCODE -ne 0) { Write-Host "Skipping ${package}: not installable on Python $PythonVersion" }
    }
    $python = Join-Path $Path 'Scripts\python.exe'
    # Record the versions the checks run on. Single quotes only: Windows PowerShell 5.1 mangles double quotes it passes.
    $showVersions = @'
import importlib.metadata as m
names = ('numpy', 'pandas', 'pyarrow', 'jpy', 'grpcio')
found = [d for d in m.distributions() if d.metadata['Name'].lower() in names]
print('Python packages:', ', '.join(sorted(d.metadata['Name'] + '==' + d.version for d in found)))
'@
    & $python -c $showVersions | Out-Host
    return $python
}

<#
.SYNOPSIS
Runs a Python check script from WorkDir and saves its output to <LogDir>/<Name>.log. Returns whether it passed.
#>
function Invoke-Check([string] $Name, [string] $Python, [string] $Script, [string] $WorkDir, [string] $LogDir) {
    Write-Host "=== $Name"
    # Run from a work folder outside the source tree, so the installed packages are imported, and files the checks
    # leave behind don't land in the repository.
    Push-Location $WorkDir
    # The server logs to stderr. Windows PowerShell 5.1 turns redirected stderr into errors, which 'Stop' would make
    # fatal, so the exit code alone decides the result.
    $ErrorActionPreference = 'Continue'
    try {
        # Out-Host, so the output isn't part of the function's return value
        & $Python $Script 2>&1 | Tee-Object -FilePath (Join-Path $LogDir "$Name.log") | Out-Host
        return ($LASTEXITCODE -eq 0)
    }
    finally {
        Pop-Location
    }
}

<#
.SYNOPSIS
On GitHub Actions, turns a check log's WARN and NOTE lines into warning annotations and writes a summary of the run.
.PARAMETER ReportLog
A log with lines starting "PASS  ", "WARN  ", "FAIL  " or "NOTE  " and a "<n> passed, ..." total, like
windows_checks.py writes. Its WARN, FAIL and NOTE lines and the total go into the summary.
#>
function Publish-CheckReport([string] $Title, [string[]] $Checks, [string[]] $Failed, [string] $ReportLog) {
    $report = @(Get-Content $ReportLog -ErrorAction SilentlyContinue |
        Where-Object { $_ -match '^(WARN|FAIL|NOTE)  |^\d+ passed, ' })
    if ($env:GITHUB_ACTIONS -eq 'true') {
        $annotationTitle = [System.IO.Path]::GetFileNameWithoutExtension($ReportLog)
        foreach ($line in $report | Where-Object { $_ -match '^(WARN|NOTE)  ' }) {
            Write-Host "::warning title=${annotationTitle}::$($line -replace '\s{2,}', ' - ')"
        }
    }
    if ($env:GITHUB_STEP_SUMMARY) {
        $summary = @("### $Title", '')
        $summary += if ($Failed.Count -gt 0) {
            "Failed: $($Failed -join ', ')"
        }
        else {
            "Passed: $($Checks -join ', ')"
        }
        $summary += @('', '```') + $report + '```'
        Add-Content -Path $env:GITHUB_STEP_SUMMARY -Value $summary -Encoding utf8
    }
}

Export-ModuleMember -Function Get-DeephavenWheels, Get-DeephavenPins, New-DeephavenVenv, Invoke-Check,
    Publish-CheckReport
