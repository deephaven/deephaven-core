#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import glob
import itertools
import os
import pathlib
import re
import sys
import types
import warnings
from collections.abc import Callable, Iterator

from deephaven_internal import jvm

# TODO(deephaven-core#2592): Generalize start_jvm to work with importlib.resources


def _jars_path() -> pathlib.Path:
    return pathlib.Path(__file__).parent / "jars"


def _compiler_directives() -> pathlib.Path:
    return _jars_path() / "dh-compiler-directives.txt"


def _default_vmoptions(java_major_version: int | None = None) -> pathlib.Path:
    """The default VM options file for a Java major version, falling back to the generic file when there is no
    version-specific one or the version is unknown."""
    if java_major_version is not None:
        versioned = _jars_path() / f"dh-default-{java_major_version}.vmoptions"
        if versioned.is_file():
            return versioned
    return _jars_path() / "dh-default.vmoptions"


def _find_jvm_dll(java_home: str | None, config: types.ModuleType | None) -> str | None:
    """The JVM shared library that jpyutil.init_jvm would load for these arguments, found with its precedence: the
    configuration's jvm_dll (the given config, else jpyconfig or JPY_PY_CONFIG), then a search from java_home or the
    configuration's java_home. Returns None when it cannot be determined, leaving the search to jpyutil.init_jvm."""
    try:
        import jpyutil

        config = config or jpyutil._get_python_api_config()
        jvm_dll = getattr(config, "jvm_dll", None)
        if not jvm_dll:
            jvm_dll = jpyutil.find_jvm_dll_file(
                java_home_dir=java_home or getattr(config, "java_home", None)
            )
        return jvm_dll
    except Exception:
        return None


def _java_major_version(jvm_dll: str | None) -> int | None:
    """Best-effort major version of the JDK that holds a JVM shared library, read from that JDK's release file.
    Returns None when it cannot be determined."""
    try:
        # The shared library sits a few directories below the java home, for example <java_home>/lib/server/libjvm.so
        homes = list(pathlib.Path(jvm_dll).parents)[:4] if jvm_dll else []
        for home in homes:
            release = home / "release"
            if release.is_file():
                match = re.search(
                    r'^JAVA_VERSION="(\d+)', release.read_text(), re.MULTILINE
                )
                return int(match.group(1)) if match else None
    except Exception:
        # Not knowing the version only means using the generic VM options
        pass
    return None


def _jars() -> Iterator[pathlib.Path]:
    return _jars_path().glob("*.jar")


def _windows_short_path(path: str) -> str | None:
    """The short (8.3) form of an existing path on Windows, or None when there is none."""
    if sys.platform != "win32":
        return None
    import ctypes
    from ctypes import wintypes

    get_short_path_name = ctypes.windll.kernel32.GetShortPathNameW
    get_short_path_name.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
    get_short_path_name.restype = wintypes.DWORD
    size = get_short_path_name(path, None, 0)
    if size == 0:
        return None
    buffer = ctypes.create_unicode_buffer(size)
    return buffer.value if get_short_path_name(path, buffer, size) else None


def _jvm_option_path(
    path: str | os.PathLike[str],
    is_windows: bool = sys.platform == "win32",
    short_path: Callable[[str], str | None] = _windows_short_path,
) -> str:
    """A path to pass to the JVM in an option. jpy passes options as UTF-8, but the JVM on Windows decodes them in the
    ANSI code page, so on Windows a path with non-ASCII characters is replaced with its short (8.3) form when that is
    ASCII."""
    path = str(path)
    if not is_windows or path.isascii():
        return path
    short = short_path(path)
    if short and short.isascii():
        return short
    warnings.warn(
        f"The JVM may fail to open {path}: the path has non-ASCII characters and no ASCII short (8.3) name. "
        "If the JVM fails to start, install Deephaven and Python in a folder whose path has only ASCII characters."
    )
    return path


def _jpy_path_properties() -> dict[str, str]:
    """jpyutil's own JVM properties that hold paths (jpy.jpyLib, jpy.pythonLib, ...), converted with _jvm_option_path,
    so they can replace the originals. Only the properties that change are returned."""
    try:
        import jpyutil

        values = jpyutil._get_java_api_properties().values
    except Exception:
        return {}
    converted = {}
    for key, value in values.items():
        if key.startswith("jpy.") and isinstance(value, str):
            new_value = _jvm_option_path(value)
            if new_value != value:
                converted[key] = new_value
    return converted


DEFAULT_JVM_PROPERTIES = {
    # Default to no init scripts, the built-in py init script will prevent using python stdin
    "PythonDeephavenSession.initScripts": "",
    # TODO (deephaven-core#XXXX) this doesn't work yet
    # # Disable the browser console by default, this is not yet well supported
    # 'deephaven.console.disable': 'true',
    "LoggerFactory.silenceOnProcessEnvironment": "true",
    "stdout.toLogBuffer": "false",
    "stderr.toLogBuffer": "false",
    "logback.configurationFile": "logback-minimal.xml",
}
_BASE_JVM_ARGS = [
    # Disable the JVM's signal handling for interactive python consoles - if python will
    # not be handling signals like ctrl-c (for KeyboardInterrupt), this should be safe to
    # remove for a small performance gain.
    "-Xrs",
    # Disable JIT in certain cases
    "-XX:+UnlockDiagnosticVMOptions",
    f"-XX:CompilerDirectivesFile={_jvm_option_path(_compiler_directives())}",
]
# The defaults with the generic VM options file. start_jvm uses the VM options file for the Java version it starts
# instead, when there is one.
DEFAULT_JVM_ARGS = _BASE_JVM_ARGS + [
    f"-XX:VMOptionsFile={_jvm_option_path(_default_vmoptions())}"
]


# Provide a util func to start the JVM, will use its own defaults if none are offered
def start_jvm(
    jvm_args: list[str] | None = None,
    default_jvm_args: list[str] | None = None,
    jvm_properties: dict[str, str] | None = None,
    java_home: str | None = None,
    extra_classpath: list[str] | None = None,
    prop_file: str | None = None,
    config: types.ModuleType | None = None,
) -> None:
    """This function uses the default DH property file to embed the Deephaven server and starts a Deephaven Python
    Script session.

    Args:
        jvm_args (list[str] | None): The common, user specific JVM arguments, such as JVM heap size, and other
            related JVM options. Defaults to None.
        default_jvm_args (list[str] | None): The advanced JVM arguments to use instead of the default ones that
            Deephaven recommends, such as a specific garbage collector and related tuning parameters, or whether to
            let Python or Java handle signals. Defaults to None, the Deephaven defaults as defined in DEFAULT_JVM_ARGS,
            using the VM options file for the major version of the JVM being started when there is one.
        jvm_properties (dict[str, str] | None): The JVM properties to use. Defaults to None, meaning to use the
            predefined DEFAULT_JVM_PROPERTIES .
        java_home (str | None): The JAVA_HOME path to use. Defaults to None, meaning using the JAVA_HOME environment
            variable.
        extra_classpath (list[str] | None): The extra classpath to use.
        prop_file (str | None): The property file to use. Defaults to None, meaning not loading any JVM properties from a file.
        config (types.ModuleType | None): The JPY configuration module to use. Defaults to None, meaning not providing
            a JPY configuration module for the jpyutil module to load and config the JVM.
    """
    java_home = java_home or os.environ.get("JAVA_HOME", None)
    # Resolve the JVM once and pass it to init_jvm, so the VM options are chosen for the JVM that is loaded
    jvm_dll = _find_jvm_dll(java_home, config)
    default_jvm_args = default_jvm_args or _BASE_JVM_ARGS + [
        f"-XX:VMOptionsFile={_jvm_option_path(_default_vmoptions(_java_major_version(jvm_dll)))}"
    ]
    jvm_args = default_jvm_args + jvm_args if jvm_args else default_jvm_args

    jvm_properties = jvm_properties or DEFAULT_JVM_PROPERTIES

    # jpyutil's path properties, converted for the JVM, replace jpyutil's originals
    system_properties = _jpy_path_properties()
    if prop_file:
        # Build jvm system properties starting with defaults we accept as args
        system_properties.update(
            {"Configuration.rootFile": _jvm_option_path(prop_file)}
        )

    # Append user-created args, allowing them to override these values
    system_properties.update(jvm_properties)

    # Expand the classpath, so a user can resolve wildcards
    if extra_classpath is None:
        expanded_classpath = []
    else:
        expanded_classpath = list(
            itertools.chain.from_iterable(
                glob.iglob(e, recursive=True) for e in extra_classpath
            )
        )

    # The full classpath is the classpath needed for our server + the expanded extra classpath
    jvm_classpath = [_jvm_option_path(jar) for jar in _jars()] + [
        _jvm_option_path(entry) for entry in expanded_classpath
    ]

    # Append args that, if missing, could cause the jvm to be misconfigured for deephaven and its dependencies
    # TODO make these less required (i.e. at your own risk, remove them)
    required_jvm_args = [
        # Allow access to java.nio.Buffer fields
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        # Allow our hotspot-impl project to access internals
        "--add-exports=java.management/sun.management=ALL-UNNAMED",
        # Allow our clock-impl project to access internals
        "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED",
        # Enable unsafe memory access for Netty 4.2, required as of Arrow 19 on Java 25
        "-Dio.netty.noUnsafe=false",
    ]
    if jvm_args is None:
        jvm_args = required_jvm_args
    else:
        jvm_args.extend(required_jvm_args)

    jvm.init_jvm(
        java_home=java_home,
        jvm_dll=jvm_dll,
        jvm_classpath=jvm_classpath,
        jvm_properties=system_properties,
        jvm_options=jvm_args,
        # config_file=config_file,
        config=config,
    )

    import jpy

    jpy.VerboseExceptions.enabled = True
