# Windows acceptance checks for the embedded server

These scripts check the `deephaven-server` package, the embedded Python server, on Windows, as a customer installs and
uses it: from the built wheels, in a fresh venv. deephaven-core's own test suites don't run on Windows. These checks
cover the paths that behave differently there.

- `smoke_test.py` starts the embedded server and runs a small query.
- `windows_checks.py` runs about 100 checks:
  - parquet and CSV at Windows paths
  - the storage service (the IDE's File Explorer), including attempts to escape its folder
  - JS plugins configured by path
  - Python UDFs with platform-dependent numpy integer types
  - time conversion before 1970
  - the `deephaven server` command's `--extra-classpath`

  It prints `PASS`, `WARN` or `FAIL` for each check, then a `NOTE` for each known Windows issue that isn't fixed yet,
  and exits with 1 if any check fails.

They aren't part of the wheel, and the Linux test run (`testEmbeddedServer`, which copies only `tests/`) doesn't run
them.

## In CI

The `Windows Acceptance` workflow (`.github/workflows/windows-acceptance.yml`) builds the wheels on Linux, then runs
`.github/scripts/windows-acceptance-python-server.ps1` on a Windows runner. That script:
- makes the venv and runs both scripts;
- runs `smoke_test.py` again from a venv in a folder whose path has non-ASCII characters;
- reports the results on the run page.

## Locally, on Windows

Build the wheels on Linux or in WSL, then copy them under `py\*\build\wheel\` of a checkout on the Windows machine:
```
./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble
```
Then, in PowerShell from the repository root, with `uv` on `PATH` and `JAVA_HOME` set to a JDK 17 or later:
```powershell
.github\scripts\windows-acceptance-python-server.ps1 -PythonVersion 3.14
```
The logs go to `build\windows-acceptance\python-server\`.

To run the checks in a venv you already have, which needs the three wheels installed:
```powershell
python py\embedded-server\windows-acceptance\windows_checks.py
```
