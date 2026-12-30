#!/usr/bin/env bash

set -o errexit
set -o pipefail
set -o nounset

# CI only, for the Nightly Python Test Matrix CI workflow. Makes a fresh venv for one Python version, installs the
# Deephaven wheels and the test dependencies, then calls .github/py-test-matrix/run-tests-venv.sh. Developers call
# that script in their own venv, see .github/py-test-matrix/README.md.
# Each run gets the newest patch release of the Python version that uv knows and the newest release of every
# dependency, so the matrix catches breaking releases early. With --minimum-deps, it gets the oldest dependencies we
# support instead, so the matrix also catches code and tests that need a newer version than setup.py declares.
#
# usage: py-test-matrix.sh [--minimum-deps] <server|client> <python-version> [test ...]
#   --minimum-deps  install each dependency at the minimum version its Deephaven wheel declares
#   python-version  any version uv accepts, for example 3.10, 3.14 or 3.14t (free-threaded)
#   test            optional unittest names, passed on to run-tests-venv.sh. Default: all of tests/.
#
# Needs uv and the three wheels: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble

DEPS=newest
if [[ "${1:-}" == --minimum-deps ]]; then
    DEPS=minimum
    shift
fi
if [[ $# -lt 2 || ( "$1" != server && "$1" != client ) ]]; then
    echo "usage: $0 [--minimum-deps] <server|client> <python-version> [test ...]" >&2
    exit 2
fi
SUITE=$1
PY_VERSION=$2
shift 2

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
VENV="${ROOT}/py/${SUITE}/build/py-test-matrix/${PY_VERSION}-${DEPS}/venv"

# deephaven-server pins deephaven-core to its own version, so all three wheels must come from one build.
WHEELS=()
shopt -s nullglob
# Quoted, so nullglob doesn't expand them against the current folder, where they match nothing.
for pattern in 'embedded-server/build/wheel/deephaven_server-*.whl' 'server/build/wheel/deephaven_core-*.whl' \
        'client/build/wheel/pydeephaven-*.whl'; do
    found=("${ROOT}"/py/${pattern})
    if [[ ${#found[@]} -ne 1 ]]; then
        echo "Expected one py/${pattern}, found ${#found[@]}." >&2
        echo "Run: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble" >&2
        exit 1
    fi
    WHEELS+=("${found[0]}")
done
shopt -u nullglob

rm -rf "${VENV}"
# --managed-python uses uv's own Python build, at the newest patch release. Without it, uv takes any matching installed
# Python, which can be many patches old.
uv venv --quiet --managed-python --python "${PY_VERSION}" "${VENV}"

# Every install below uses this file. It stays empty for the newest dependencies.
CONSTRAINTS="${VENV}/constraints.txt"
: > "${CONSTRAINTS}"
if [[ "${DEPS}" == minimum ]]; then
    # Read the minimums from the wheels, so setup.py is the only place that lists them.
    "${VENV}/bin/python" - "${WHEELS[@]}" > "${CONSTRAINTS}" << 'EOF'
import re, sys, zipfile

minimums = {}
for wheel in sys.argv[1:]:
    with zipfile.ZipFile(wheel) as zf:
        metadata = next(name for name in zf.namelist() if name.endswith(".dist-info/METADATA"))
        text = zf.read(metadata).decode()
    # The rest of the line can hold an upper bound or a marker, as in "pandas<4,>=2.3.0" and
    # 'docstring_parser>=0.16; extra == "autocomplete"'. The ">=" of a marker comes after the semicolon.
    for name, version in re.findall(r"^Requires-Dist: ([\w.-]+)[^;\n]*?>=\s*([\d.]+)", text, re.MULTILINE):
        # Two wheels can require the same package. The higher minimum is the one that applies.
        minimums[name] = max(minimums.get(name, version), version, key=lambda v: [int(n) for n in v.split(".")])
if not minimums:
    sys.exit("Found no minimum versions in the wheels.")
for name, version in sorted(minimums.items()):
    print(f"{name}=={version}")
EOF
    # numba is optional, so no wheel declares it. This is the minimum in docs/python/reference/version-matrix.md.
    echo "numba==0.59.0" >> "${CONSTRAINTS}"
    echo "Minimum versions:"
    cat "${CONSTRAINTS}"
fi

uv pip install --quiet --python "${VENV}/bin/python" --constraints "${CONSTRAINTS}" "${WHEELS[@]}"
# One at a time, so a package with no wheel for this Python doesn't block the rest. Tests that need it skip or fail.
# With the minimum versions, a failed install stops the run. It means the minimums don't work together.
while IFS= read -r req; do
    req="${req%%#*}"
    [[ -z "${req// /}" ]] && continue
    if ! uv pip install --quiet --python "${VENV}/bin/python" --constraints "${CONSTRAINTS}" "${req}"; then
        if [[ "${DEPS}" == minimum ]]; then
            echo "Stopping: ${req} does not install with the minimum versions above." >&2
            exit 1
        fi
        echo "Skipping ${req}: not installable on ${PY_VERSION}"
    fi
done < "${ROOT}/.github/py-test-matrix/requirements-test-${SUITE}.txt"

export VIRTUAL_ENV="${VENV}"
export PATH="${VENV}/bin:${PATH}"
exec "${ROOT}/.github/py-test-matrix/run-tests-venv.sh" "${SUITE}" "$@"
