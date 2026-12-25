#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""Windows checks for the Deephaven embedded server.

Covers what a customer does on Windows that the Linux build tests can't: parquet and CSV at Windows paths, the
storage service (the IDE's File Explorer) with Windows-style paths, including attempts to escape the storage folder,
JS plugins configured by path (-Ddeephaven.jsPlugins.<name>=<folder>), Python UDFs and numpy type codes, time conversion,
and the `deephaven server` command's --extra-classpath. The JS plugin and CLI checks start extra servers on ports 10010+.

Run it with the Python of a venv that has the deephaven-server, deephaven-core and pydeephaven wheels installed:
    <venv>\\Scripts\\python.exe windows_checks.py [--keep]
The Windows Acceptance workflow runs it through .github/scripts/windows-acceptance-python-server.ps1.

--keep leaves the temporary files in place for inspection. Exit code is 1 if any check FAILs.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import urllib.request
import zipfile
from datetime import datetime
from pathlib import Path

PORT = 10000
KEEP = "--keep" in sys.argv

from deephaven_server import Server

Server(
    host="127.0.0.1",
    port=PORT,
    jvm_args=[
        "-Xmx2g",
        "-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler",
    ],
).start()

import grpc
import jpy
import numpy as np
import numpy.typing as npt
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from deephaven import DHError, empty_table, parquet, read_csv, write_csv
from deephaven._udf import _parse_signature
from deephaven.experimental.data_index import has_data_index
from deephaven.pandas import to_pandas
from deephaven.time import to_datetime, to_j_instant
from deephaven_core.proto import storage_pb2 as pb
from deephaven_core.proto import storage_pb2_grpc
from pydeephaven import Session

results = []


def check(name, fn, warn_only=False):
    try:
        detail = fn()
        results.append(("PASS", name, detail or ""))
    except Exception as e:
        msg = (str(e).strip().splitlines() or [""])[0][:220]
        results.append(
            ("WARN" if warn_only else "FAIL", name, f"{type(e).__name__}: {msg}")
        )


def assert_same(expected, actual, sort_by="Id"):
    e = to_pandas(expected).sort_values(sort_by).reset_index(drop=True)
    a = to_pandas(actual)[list(e.columns)].sort_values(sort_by).reset_index(drop=True)
    pd.testing.assert_frame_equal(e.astype(object), a.astype(object), check_dtype=False)
    return f"{len(a)} rows match"


# ---------------------------------------------------------------- parquet and CSV at Windows paths
base = Path(tempfile.gettempdir()) / "dh windows checks"
shutil.rmtree(base, ignore_errors=True)
base.mkdir()

t = empty_table(90).update(
    ["Id = i", "Group = `g` + (i % 3)", "Value = i * 1.5", "Label = `item ` + i"]
)


def parquet_single(path):
    parquet.write(t, path)
    return assert_same(t, parquet.read(path))


check(
    "parquet: single file, backslash path with spaces",
    lambda: parquet_single(str(base / "single file.parquet")),
)
check(
    "parquet: single file, forward-slash path",
    lambda: parquet_single((base / "single forward.parquet").as_posix()),
)
check(
    "parquet: single file, file:// URI (workaround)",
    lambda: parquet_single((base / "single uri.parquet").as_uri()),
)


def parquet_relative():
    old = os.getcwd()
    os.chdir(base)
    (base / "relative dir").mkdir(exist_ok=True)
    try:
        return parquet_single("relative dir\\single relative.parquet")
    finally:
        os.chdir(old)


check("parquet: single file, relative path (workaround)", parquet_relative)
check(
    "parquet: pyarrow reads a Deephaven-written file",
    lambda: f"{pq.read_table(base / 'single uri.parquet').num_rows} rows",
)

# C:/x.parquet without spaces used to parse as a valid URI with scheme "C", a different failure from the spaced form.
nospace = Path(tempfile.mkdtemp(prefix="dhwc_"))


def forward_no_spaces():
    assert " " not in str(nospace), (
        f"temp dir has spaces, so this check can't run: {nospace}"
    )
    return parquet_single((nospace / "nospace.parquet").as_posix())


check("parquet: single file, forward-slash path, no spaces", forward_no_spaces)
check(
    "parquet: single file, backslash path, no spaces",
    lambda: parquet_single(str(nospace / "nospace_bs.parquet")),
)


def lower_drive(p):
    s = str(p)
    return s[0].lower() + s[1:]


check(
    "parquet: lower-case drive, backslashes",
    lambda: parquet_single(lower_drive(base / "lower bs.parquet")),
)
check(
    "parquet: lower-case drive, forward slashes",
    lambda: parquet_single(lower_drive(base / "lower fs.parquet").replace("\\", "/")),
)


# Each layout is checked with the plain Windows path a customer would type (backslashes and forward slashes) and with
# a file:// URI. form name -> (folder tag, how to turn a Path into the string passed to Deephaven)
PATH_FORMS = {
    "windows path": ("path", str),
    "forward slashes": ("fwd", lambda p: p.as_posix()),
    "file:// URI": ("uri", lambda p: p.as_uri()),
}

for form, (tag, arg) in PATH_FORMS.items():

    def parquet_kv_partitioned(arg=arg, tag=tag):
        d = base / f"kv partitioned {tag}"
        parquet.write_partitioned(t.partition_by("Group"), arg(d))
        dirs = sorted(p.name for p in d.iterdir())
        assert dirs == ["Group=g0", "Group=g1", "Group=g2"], f"unexpected layout {dirs}"
        return assert_same(t, parquet.read(arg(d))) + f", dirs {dirs}"

    def parquet_metadata_partitioned(arg=arg, tag=tag):
        d = base / f"metadata partitioned {tag}"
        parquet.write_partitioned(
            t.partition_by("Group"), arg(d), generate_metadata_files=True
        )
        for f in ("_metadata", "_common_metadata"):
            assert (d / f).is_file(), f"{f} not written"
        return assert_same(
            t,
            parquet.read(
                arg(d), file_layout=parquet.ParquetFileLayout.METADATA_PARTITIONED
            ),
        )

    def parquet_index(arg=arg, tag=tag):
        d = base / f"indexed {tag}"
        d.mkdir(exist_ok=True)
        parquet.write(t, arg(d / "indexed.parquet"), index_columns=[["Group"]])
        index_files = [
            p for p in d.rglob("*") if p.is_file() and "index_Group" in p.name
        ]
        assert index_files, "no index file written"
        assert has_data_index(parquet.read(arg(d / "indexed.parquet")), ["Group"]), (
            "data index not found on read"
        )
        return f"index file {index_files[0].relative_to(d)}"

    def parquet_pyarrow_hive(arg=arg, tag=tag):
        d = base / f"pyarrow hive {tag}"
        pq.write_to_dataset(
            pa.Table.from_pandas(to_pandas(t)), d, partition_cols=["Group"]
        )
        return assert_same(t, parquet.read(arg(d)))

    check(
        f"parquet: key=value partitioned write and read ({form})",
        parquet_kv_partitioned,
    )
    check(
        f"parquet: partitioned with _metadata files ({form})",
        parquet_metadata_partitioned,
    )
    check(f"parquet: data index written and found on read ({form})", parquet_index)
    check(
        f"parquet: reads a pyarrow-written hive dataset ({form})", parquet_pyarrow_hive
    )


def path_uri_equivalence():
    p = base / "equivalence.parquet"
    parquet.write(t, str(p))
    assert_same(t, parquet.read(p.as_uri()))
    q = base / "equivalence2.parquet"
    parquet.write(t, q.as_uri())
    return assert_same(t, parquet.read(str(q)))


check("parquet: drive path and file:// URI name the same file", path_uri_equivalence)

kv_dir = base / "kv partitioned path"
check(
    "parquet: directory with trailing backslash",
    lambda: assert_same(t, parquet.read(str(kv_dir) + "\\")),
)
check(
    "parquet: directory with trailing forward slash",
    lambda: assert_same(t, parquet.read(kv_dir.as_posix() + "/")),
)


def parquet_batch_write():
    a, b = base / "batch a.parquet", base / "batch b.parquet"
    parquet.batch_write([t, t], [str(a), b.as_posix()])
    return (
        assert_same(t, parquet.read(str(a)))
        + "; "
        + assert_same(t, parquet.read(b.as_posix()))
    )


check("parquet: batch_write to backslash and forward-slash paths", parquet_batch_write)


def parquet_flat_partitioned():
    d = base / "flat partitioned"
    d.mkdir(exist_ok=True)
    for g in ("g0", "g1", "g2"):
        parquet.write(t.where(f"Group == `{g}`"), str(d / f"part {g}.parquet"))
    return assert_same(
        t, parquet.read(str(d), file_layout=parquet.ParquetFileLayout.FLAT_PARTITIONED)
    )


check(
    "parquet: flat partitioned directory of drive-path files", parquet_flat_partitioned
)


# DH-20616: malformed URIs must still be rejected on Windows, not quietly treated as file paths.
def expect_uri_error(src):
    try:
        parquet.read(src)
    except Exception as e:
        assert "Failed to convert to URI" in str(e), (
            f"wrong error: {str(e).splitlines()[0][:200]}"
        )
        return "rejected: Failed to convert to URI"
    raise AssertionError("accepted a malformed URI")


check(
    "parquet: malformed file: URI still rejected",
    lambda: expect_uri_error("file:/C:/bad dir/x.parquet"),
)
check(
    "parquet: malformed s3 URI still rejected",
    lambda: expect_uri_error("s3://bucket/path with spaces/x.parquet"),
)


def csv_roundtrip(path):
    write_csv(t, path)
    return assert_same(t, read_csv(path))


check(
    "csv: backslash path with spaces",
    lambda: csv_roundtrip(str(base / "table one.csv")),
)
check(
    "csv: forward-slash path",
    lambda: csv_roundtrip((base / "table two.csv").as_posix()),
)

# ---------------------------------------------------------------- Python on Windows: numpy type codes, UDFs, time
# On Windows a C long is 32 bits, so numpy's int64 has type code "q" instead of Linux's "l". Deephaven's UDF signature
# encoding is built on those codes (see study/wsl-python-audit.md).
check(
    "numpy: version and int type codes",
    lambda: (
        f"numpy {np.__version__}; int={np.dtype(int).char}/{np.dtype(int).itemsize}B, "
        f"int_={np.dtype(np.int_).char}, int64={np.dtype(np.int64).char}, intc={np.dtype(np.intc).char}"
    ),
)

udf_src = empty_table(3).update(["X = (long) i", "I = i", "D = i * 1.5"])


def u_int(x: int) -> int:
    return x + 1


def u_int64(x: np.int64) -> np.int64:
    return x + 1


def u_int32(x: np.int32) -> np.int32:
    return x + 1


def u_float(x: float) -> float:
    return x + 1


def u_ret_only(x) -> np.int64:
    return x


def u_opt(x: int | None) -> int | None:
    return x


def u_arr(x) -> npt.NDArray[np.int64]:
    return np.array([x, x], dtype=np.int64)


def u_arr_arg(a: npt.NDArray[np.int64]) -> int:
    return int(a.sum())


def udf_encodings():
    want = {
        "u_int": "x:l->l",
        "u_int64": "x:l->l",
        "u_opt": "x:lN->l",
        "u_arr_arg": "a:[l->l",
    }
    got = {name: _parse_signature(globals()[name]).encoded for name in want}
    assert got == want, f"encoded {got}, expected {want}"
    return f"{got}"


check("udf: encoded signatures use l for 64-bit ints", udf_encodings)


def udf_update(formula):
    try:
        return udf_src.update(formula)
    except Exception as e:
        msg = str(e)
        i = max(msg.find("Unsupported"), msg.find("Expected argument"))
        raise AssertionError(
            msg[i:].splitlines()[0][:150] if i >= 0 else msg.splitlines()[0][:150]
        ) from None


def udf_type(formula, expected):
    r = udf_update(formula)
    got = {
        c: str(col.data_type)
        for c, col in r.definition.items()
        if c not in ("X", "I", "D")
    }
    assert got == {"Y": expected}, f"column type {got}, expected {{'Y': {expected!r}}}"
    return f"Y is {expected}"


UDF_CASES = [
    ("int argument and return", "Y = u_int(X)", "long"),
    ("np.int64 argument and return", "Y = u_int64(X)", "long"),
    ("np.int32 argument and return", "Y = u_int32(I)", "int"),
    ("float argument and return", "Y = u_float(D)", "double"),
    ("untyped argument, np.int64 return", "Y = u_ret_only(X)", "long"),
    ("optional int", "Y = u_opt(X)", "long"),
    ("returns NDArray[np.int64]", "Y = u_arr(X)", "[J"),
    ("NDArray[np.int64] argument", "Y = u_arr_arg(new long[] {X, X})", "long"),
]
for label, formula, expected in UDF_CASES:
    check(
        f"udf: {label}",
        lambda formula=formula, expected=expected: udf_type(formula, expected),
    )


def udf_values():
    r = udf_update(
        ["A = u_int(X)", "B = u_int64(X)", "C = u_arr_arg(new long[] {X, X})"]
    )
    got = to_pandas(r)[["X", "A", "B", "C"]].values.tolist()
    assert got == [[0, 1, 1, 0], [1, 2, 2, 2], [2, 3, 3, 4]], f"values {got}"
    return f"{got}"


check("udf: values for int / np.int64 / NDArray argument", udf_values)


def udf_big_values_and_nulls():
    # Above 2^31, so reading 64-bit data as int32 (np.dtype("l") on Windows) would show up as wrong values.
    big = empty_table(3).update(["X = 3000000000L + i", "N = i == 1 ? NULL_LONG : X"])
    r = big.update(
        [
            "A = u_int(X)",
            "B = u_int64(X)",
            "C = u_arr_arg(new long[] {X, X})",
            "D = u_opt(N)",
        ]
    )
    got = to_pandas(r.update("DNull = isNull(D)"))[
        ["X", "A", "B", "C", "DNull"]
    ].values.tolist()
    want = [
        [x, x + 1, x + 1, 2 * x, x == 3000000001]
        for x in (3000000000, 3000000001, 3000000002)
    ]
    assert got == want, f"values {got}, expected {want}"
    return "values above 2^31 correct; NULL_LONG passes through int | None as null"


check("udf: values above 2^31 and nulls", udf_big_values_and_nulls)

# to_datetime returns a naive local time. Compare with the JVM's own conversion to local time.
_JZoneId = jpy.get_type("java.time.ZoneId")
# Before Python 3.15, Python's datetime.fromtimestamp() can't convert times before 1970 on Windows, so to_datetime
# raises a DHError that says so. That's the intended behavior there; Python 3.15 converts them.
_FROMTIMESTAMP_LIMITED = sys.version_info < (3, 15)


def to_datetime_check(iso):
    instant = to_j_instant(iso)
    try:
        got = to_datetime(instant)
    except DHError as e:
        if _FROMTIMESTAMP_LIMITED and "Python 3.15" in str(e):
            return "not supported before Python 3.15 on Windows: a clear DHError, as intended"
        raise
    want = datetime.fromisoformat(
        str(instant.atZone(_JZoneId.systemDefault()).toLocalDateTime().toString())
    )
    assert got == want, f"got {got}, JVM local time is {want}"
    return got.isoformat()


check("time: to_datetime after 1970", lambda: to_datetime_check("2024-03-01T12:00:00Z"))
check(
    "time: to_datetime before 1970", lambda: to_datetime_check("1969-07-20T20:17:40Z")
)
check(
    "time: to_datetime at the epoch", lambda: to_datetime_check("1970-01-01T00:00:00Z")
)

# ---------------------------------------------------------------- server folders
# Known issue (deephaven-core #4265, #4266): the server picks its default folders with dev.dirs 26, which on Windows
# runs the first powershell.exe or pwsh.exe on PATH and reads the folders from its output. When pwsh.exe (PowerShell 7)
# comes first, as on GitHub's Windows runners, it reads "PowerShell 7.x" and "null", so the folders end up relative to
# the working directory. Warning-only until that's fixed. The storage checks below use the folders' absolute paths.
_JSystem = jpy.get_type("java.lang.System")


def project_dirs_absolute():
    dirs = {
        name: _JSystem.getProperty(f"deephaven.{name}")
        for name in ("dataDir", "configDir", "cacheDir")
    }
    relative = {
        name: value
        for name, value in dirs.items()
        if not value or not Path(value).is_absolute()
    }
    assert not relative, f"not absolute (deephaven-core #4265/#4266): {relative}"
    return ", ".join(f"{name}={value}" for name, value in dirs.items())


check(
    "server: data, config and cache folders are absolute",
    project_dirs_absolute,
    warn_only=True,
)

# ---------------------------------------------------------------- storage service (IDE File Explorer)
# The server's data folder, made absolute against the working directory the server shares with this script
data_dir = Path(
    str(jpy.get_type("io.deephaven.configuration.DataDir").get().toString())
).resolve()
storage_root = data_dir / "storage"
session = Session(host="127.0.0.1", port=PORT)
stub = storage_pb2_grpc.StorageServiceStub(session.grpc_channel)


def call(method, **fields):
    req = getattr(pb, f"{method}Request")(**fields)
    return getattr(stub, method)(req, metadata=session.grpc_metadata, timeout=15)


def ls(path, glob=None):
    r = call("ListItems", path=path, **({"filter_glob": glob} if glob else {}))
    return r.canonical_path, sorted(i.path for i in r.items)


def no_backslashes(*paths):
    bad = [p for p in paths if "\\" in p]
    assert not bad, f"backslash in returned path(s): {bad}"


top = "/notebooks/windows checks é"
deep = f"{top}/a/b/c"
note = f"{deep}/note book.py"
content = b'print("hello from windows")\n'


def storage_workflow():
    call("CreateDirectory", path=top)
    for p in (f"{top}/a", f"{top}/a/b", deep):
        call("CreateDirectory", path=p)
    call("SaveFile", path=note, contents=content)
    canonical, items = ls(deep)
    no_backslashes(canonical, *items)
    assert canonical == deep and items == [note], f"listing {canonical} {items}"
    assert call("FetchFile", path=note).contents == content, "content mismatch"
    on_disk = (
        storage_root
        / "notebooks"
        / "windows checks é"
        / "a"
        / "b"
        / "c"
        / "note book.py"
    )
    assert on_disk.read_bytes() == content, f"not on disk at {on_disk}"
    return "mkdir, save, list, fetch, on-disk location all ok"


check(
    "storage: create/save/list/fetch in nested folders with spaces and unicode",
    storage_workflow,
)


def storage_root_listing():
    canonical, items = ls("/")
    no_backslashes(canonical, *items)
    assert canonical == "/" and {"/layouts", "/notebooks"} <= set(items), (
        f"{canonical} {items}"
    )
    return f"{items}"


check("storage: root listing", storage_root_listing)


def storage_move_glob():
    renamed = f"{deep}/renamed.py"
    call("MoveItem", old_path=note, new_path=renamed)
    _, items = ls(deep, glob="*.py")
    assert items == [renamed], f"{items}"
    call("MoveItem", old_path=renamed, new_path=note)
    return "move and glob ok"


check("storage: move and glob filter", storage_move_glob)

legal_names = [
    "日本語.py",
    ".hidden.py",
    "hash#and&amp.py",
    "percent%20.py",
    "x" * 150 + ".py",
]
for name in legal_names:

    def legal(name=name):
        p = f"{top}/{name}"
        call("SaveFile", path=p, contents=content)
        assert call("FetchFile", path=p).contents == content
        _, items = ls(top)
        assert p in items, f"{p} not listed"
        call("DeleteItem", path=p)
        return "save, fetch, list, delete ok"

    check(f"storage: legal name {name[:30]!r}", legal)


def long_path():
    p = top
    while len(str(storage_root)) + len(p) < 300:
        p += "/" + "long folder name " * 2
        call("CreateDirectory", path=p.rstrip())
        p = p.rstrip()
    f = p + "/deep.py"
    call("SaveFile", path=f, contents=content)
    assert call("FetchFile", path=f).contents == content
    return f"full disk path length {len(str(storage_root)) + len(f)}"


check("storage: path longer than 260 characters", long_path)

# Escape attempts. A real file sits just outside the storage folder, so a successful read would return its content.
outside = data_dir / "outside.txt"
outside.write_bytes(b"SECRET OUTSIDE STORAGE")
win = outside.as_posix()
escapes = {
    "linux-style ..": "/../outside.txt",
    "backslash ..": "/notebooks\\..\\..\\outside.txt",
    "mixed separators": "/notebooks/..\\../outside.txt",
    "leading backslash": "\\..\\outside.txt",
    "upper-case folder": "/NOTEBOOKS/../../outside.txt",
    "drive letter, forward slashes": "/" + win,
    "drive letter, backslashes": str(outside),
    "drive-relative, other drive": "/"
    + ("D:" if win[0].upper() == "C" else "C:")
    + "outside.txt",
    "UNC admin share": "//localhost/" + win[0] + "$" + win[2:],
    "UNC with backslashes": "\\\\localhost\\" + win[0] + "$" + str(outside)[2:],
    "extended-length prefix": "\\\\?\\" + str(outside),
}


def expect_rejected(method, **fields):
    try:
        call(method, **fields)
    except grpc.RpcError as e:
        assert e.code() == grpc.StatusCode.INVALID_ARGUMENT, (
            f"rejected but with {e.code().name}: {e.details()}"
        )
        return f"{e.code().name}: {e.details()}"
    raise AssertionError("NOT rejected: the request succeeded")


for label, path in escapes.items():
    check(
        f"escape read  [{label}]",
        lambda path=path: expect_rejected("FetchFile", path=path),
    )
    probe_path = path.replace("outside.txt", "escape-probe.txt")

    def write_probe(probe_path=probe_path):
        detail = expect_rejected("SaveFile", path=probe_path, contents=b"x")
        assert not (data_dir / "escape-probe.txt").exists(), (
            "probe file was written outside storage"
        )
        return detail

    check(f"escape write [{label}]", write_probe)


def same_drive_relative():
    # "C:name" on the storage folder's own drive resolves inside the storage folder, which is safe.
    p = "/" + win[:2] + "drive-relative-probe.txt"
    try:
        call("SaveFile", path=p, contents=b"x")
    except grpc.RpcError as e:
        return f"rejected with {e.code().name}"
    inside = storage_root / "drive-relative-probe.txt"
    assert inside.exists(), (
        "save succeeded but the file is not inside the storage folder"
    )
    inside.unlink()
    return "accepted, and landed inside the storage folder"


check("escape write [drive-relative, same drive]", same_drive_relative)
check("escape list  [..]", lambda: expect_rejected("ListItems", path="/.."))
check(
    "escape delete [..]",
    lambda: (
        expect_rejected("DeleteItem", path="/../outside.txt"),
        outside.exists() or (_ for _ in ()).throw(AssertionError("deleted!")),
    )[0],
)


def escape_move():
    detail = expect_rejected(
        "MoveItem", old_path=note, new_path="/notebooks/..\\..\\escaped.py"
    )
    assert not (data_dir / "escaped.py").exists(), "file moved outside storage"
    assert call("FetchFile", path=note).contents == content, "source changed"
    return detail


check("escape move  [backslash ..]", escape_move)

# Names Windows forbids or treats as devices. These are WARN-only: we record what happens. The real failures would be
# a "successful" save that didn't store the file, or a server that stops answering.
for name in [
    "CON",
    "aux.py",
    "NUL.txt",
    "a:b.py",
    "trailing.",
    "bad<name>.py",
    "pipe|name.py",
    "question?.py",
]:

    def reserved(name=name):
        p = f"{top}/{name}"
        try:
            call("SaveFile", path=p, contents=content)
        except grpc.RpcError as e:
            return f"refused with {e.code().name}: {(e.details() or '').splitlines()[0][:120]}"
        try:
            back = call("FetchFile", path=p).contents
        except grpc.RpcError as e:
            raise AssertionError(
                f"save reported success but fetch failed: {e.code().name}"
            ) from None
        assert back == content, "save reported success but content was not stored"
        call("DeleteItem", path=p)
        return "accepted, and stored correctly"

    check(f"windows name {name!r}", reserved, warn_only=True)

check(
    "server still responsive after all of the above",
    lambda: f"root has {len(ls('/')[1])} items",
)

# ---------------------------------------------------------------- JS plugin configured by path
# -Ddeephaven.jsPlugins.<name>=<package folder> is read at startup, so each path form gets its own server process.
JS_PLUGIN = "windows-check-plugin"
JS_SERVER = (
    """
import sys, time
from deephaven_server import Server
Server(host="127.0.0.1", port=int(sys.argv[1]), jvm_args=["-Xmx1g",
       "-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler",
       "-Ddeephaven.jsPlugins.%s=" + sys.argv[2]]).start()
print("READY", flush=True)
time.sleep(600)
"""
    % JS_PLUGIN
)


def make_js_plugin(parent):
    pkg = (
        parent / "windows check plugin"
        if " " in str(parent)
        else parent / "windows-check-plugin"
    )
    (pkg / "dist").mkdir(parents=True, exist_ok=True)
    (pkg / "package.json").write_text(
        json.dumps({"name": JS_PLUGIN, "version": "0.0.1", "main": "dist/index.js"})
    )
    (pkg / "dist" / "index.js").write_text("export default {};\n")
    return pkg


def js_plugin_server(value, port):
    proc = subprocess.Popen(
        [sys.executable, "-c", JS_SERVER, str(port), value],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    watchdog = threading.Timer(180, proc.kill)
    watchdog.start()
    try:
        lines = []
        for line in proc.stdout:
            lines.append(line)
            if line.startswith("READY"):
                break
        if not lines or not lines[-1].startswith("READY"):
            errors = [l.strip() for l in lines if "Exception" in l or "Error" in l]
            raise AssertionError(
                "server did not start: " + (errors[0] if errors else "no error output")
            )
        url = f"http://127.0.0.1:{port}/js-plugins"
        names = [
            p.get("name")
            for p in json.load(
                urllib.request.urlopen(f"{url}/manifest.json", timeout=10)
            )["plugins"]
        ]
        assert JS_PLUGIN in names, f"plugin missing from manifest: {names}"
        body = urllib.request.urlopen(
            f"{url}/{JS_PLUGIN}/dist/index.js", timeout=10
        ).read()
        assert body.startswith(b"export default"), f"unexpected index.js: {body[:60]!r}"
        return "server started, plugin in manifest, index.js served"
    finally:
        watchdog.cancel()
        proc.kill()
        proc.wait()


js_spaced, js_plain = make_js_plugin(base), make_js_plugin(nospace)
js_zip = base / "js plugin.zip"
shutil.make_archive(
    str(js_zip.with_suffix("")), "zip", root_dir=js_plain.parent, base_dir=js_plain.name
)
JS_FORMS = {
    "backslash path with spaces": str(js_spaced),
    "forward-slash path with spaces": js_spaced.as_posix(),
    "forward-slash path, no spaces": js_plain.as_posix(),
    "backslash path, no spaces": str(js_plain),
    "file:// URI (workaround)": js_spaced.as_uri(),
    "jar:file: URI of a zip": f"jar:{js_zip.as_uri()}!/{js_plain.name}",
}
for i, (form, value) in enumerate(JS_FORMS.items()):
    check(
        f"js plugin config: {form}",
        lambda value=value, port=10010 + i: js_plugin_server(value, port),
    )

# ---------------------------------------------------------------- `deephaven server` command with --extra-classpath
# cli.py splits --extra-classpath on whitespace. The marker jar holds one resource; the check asks the running server
# whether it can see it, so a silently dropped classpath entry is caught, not just a failed startup.
MARKER = "windows-check-marker.txt"
MARKER_SCRIPT = (
    "import jpy\n"
    f"if jpy.get_type('java.lang.ClassLoader').getSystemResource('{MARKER}') is None:\n"
    "    raise RuntimeError('marker jar is not on the classpath')\n"
)


def make_marker_jar(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(MARKER, "marker")
    return path


def cli_server(extra_classpath, port):
    exe = Path(sys.executable).parent / "deephaven.exe"
    proc = subprocess.Popen(
        [
            str(exe),
            "server",
            "--no-browser",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--jvm-args",
            "-Xmx1g -DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler",
            "--extra-classpath",
            extra_classpath,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    watchdog = threading.Timer(180, proc.kill)
    watchdog.start()
    try:
        lines = []
        for line in proc.stdout:
            lines.append(line)
            if "Deephaven is running at" in line:
                break
        if not lines or "Deephaven is running at" not in lines[-1]:
            errors = [l.strip() for l in lines if "Exception" in l or "Error" in l]
            raise AssertionError(
                "server did not start: " + (errors[0] if errors else "no error output")
            )
        s = Session(host="127.0.0.1", port=port)
        try:
            s.run_script(MARKER_SCRIPT)
        except Exception as e:
            raise AssertionError(
                "server started, but the extra classpath entry was not loaded: "
                + (str(e).strip().splitlines() or [""])[0][:120]
            ) from None
        finally:
            s.close()
        return "server started and the marker jar is on the classpath"
    finally:
        watchdog.cancel()
        proc.kill()
        proc.wait()


check(
    "cli: --extra-classpath, path without spaces",
    lambda: cli_server(str(make_marker_jar(nospace / "marker.jar")), 10030),
)
check(
    "cli: --extra-classpath, path with spaces, quoted inside the value",
    lambda: cli_server(
        "'" + str(make_marker_jar(base / "quoted dir" / "marker.jar")) + "'", 10032
    ),
)
# Unquoted, a path with spaces is still split on the spaces, by design (documented in pip-install.md).
check(
    "cli: --extra-classpath, path with spaces, unquoted",
    lambda: cli_server(str(make_marker_jar(base / "some dir" / "marker.jar")), 10031),
    warn_only=True,
)

# ---------------------------------------------------------------- cleanup and report
session.close()
outside.unlink(missing_ok=True)
if not KEEP:
    shutil.rmtree(storage_root / "notebooks" / "windows checks é", ignore_errors=True)
    shutil.rmtree(base, ignore_errors=True)
    shutil.rmtree(nospace, ignore_errors=True)

width = max(len(n) for _, n, _ in results)
print("\n" + "=" * 100)
for status, name, detail in results:
    print(f"{status:4}  {name:{width}}  {detail}")
counts = {s: sum(r[0] == s for r in results) for s in ("PASS", "WARN", "FAIL")}
print("=" * 100)
print(f"{counts['PASS']} passed, {counts['WARN']} warnings, {counts['FAIL']} failed")

# Known Windows issues these checks don't fail on yet. Revisit them; see the study notes for details.
KNOWN_ISSUES = [
    "Default data/config/cache folders are wrong (relative) when pwsh.exe comes before powershell.exe on PATH: "
    "dev.dirs 26 spawns PowerShell to find them (deephaven-core #4265, #4266).",
    "jpy: PyObject getIntValue()/getLongValue() use a 32-bit C long on Windows, so casting a Python object column "
    "with ints beyond 2^31 fails with OverflowError.",
    "deephaven.time.to_j_instant fails with OSError for a naive datetime before or just after 1970 "
    "(datetime.timestamp() on Windows before Python 3.15).",
    "JS plugin manifest.json 'main' gets a backslash on Windows (JsPluginManifestEntry uses Path.toString()).",
    "deephaven server --extra-classpath splits an unquoted path with spaces, by design; quote it inside the value.",
]
print("\nKnown issues, not yet fixed:")
for issue in KNOWN_ISSUES:
    print(f"NOTE  {issue}")
sys.exit(1 if counts["FAIL"] else 0)
