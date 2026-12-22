#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import functools
import pathlib
import sys
import tempfile
import types
import unittest
import warnings
from unittest import mock

from deephaven_server import start_jvm

VM_OPTIONS_FILE_ARG = "-XX:VMOptionsFile="


def _fake_short_path(path: str) -> str:
    """Stands in for GetShortPathNameW: replaces each folder or file name that isn't ASCII with an 8.3-style name."""
    parts = pathlib.PurePath(path).parts
    return str(
        pathlib.PurePath(
            *(
                p
                if p.isascii()
                else p.encode("ascii", "ignore").decode()[:6].upper() + "~1"
                for p in parts
            )
        )
    )


class JvmOptionPathTest(unittest.TestCase):
    """jpy passes JVM options as UTF-8, but the JVM on Windows decodes them in the ANSI code page, so paths in options
    must be ASCII there."""

    def test_unchanged_off_windows(self):
        short_path = mock.Mock(side_effect=AssertionError("not called"))
        self.assertEqual(
            start_jvm._jvm_option_path("/opt/dh väst/x.jar", False, short_path),
            "/opt/dh väst/x.jar",
        )

    def test_ascii_unchanged_on_windows(self):
        short_path = mock.Mock(side_effect=AssertionError("not called"))
        self.assertEqual(
            start_jvm._jvm_option_path(r"C:\Users\stan\x.jar", True, short_path),
            r"C:\Users\stan\x.jar",
        )

    def test_non_ascii_uses_short_path_on_windows(self):
        self.assertEqual(
            start_jvm._jvm_option_path(
                r"C:\Users\José\venv\x.jar",
                True,
                lambda p: r"C:\Users\JOS~1\venv\x.jar",
            ),
            r"C:\Users\JOS~1\venv\x.jar",
        )
        self.assertEqual(
            start_jvm._jvm_option_path(
                pathlib.PurePath("dh väst/x.jar"), True, lambda p: "DHVST~1/x.jar"
            ),
            "DHVST~1/x.jar",
        )

    def test_warns_without_ascii_short_path(self):
        for short in (None, r"C:\Users\José\venv\x.jar"):
            with self.subTest(short=short):
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    result = start_jvm._jvm_option_path(
                        r"C:\Users\José\venv\x.jar", True, lambda p: short
                    )
                self.assertEqual(result, r"C:\Users\José\venv\x.jar")
                self.assertEqual(len(caught), 1)
                self.assertIn("non-ASCII", str(caught[0].message))

    def test_windows_short_path_off_windows(self):
        with mock.patch.object(sys, "platform", "linux"):
            self.assertIsNone(start_jvm._windows_short_path("/tmp"))


class StartJvmOptionPathsTest(unittest.TestCase):
    """The paths start_jvm passes to the JVM, with Windows simulated: a jars folder with a non-ASCII name, jpyutil
    properties with non-ASCII paths, and a stand-in for GetShortPathNameW."""

    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.jars = pathlib.Path(self._dir.name) / "dh väst venv" / "jars"
        self.jars.mkdir(parents=True)
        (self.jars / "dh-default.vmoptions").write_text("-XX:+UseG1GC\n")
        (self.jars / "deephaven-server.jar").touch()
        self.extra = pathlib.Path(self._dir.name) / "extra jär.jar"
        self.extra.touch()
        self.prop_file = pathlib.Path(self._dir.name) / "dh värden.prop"
        self.prop_file.touch()
        self.jpy_properties = {
            "jpy.jpyLib": str(
                pathlib.Path(self._dir.name) / "dh väst venv" / "jpy.pyd"
            ),
            "jpy.pythonPrefix": str(pathlib.Path(self._dir.name) / "dh väst venv"),
            "jpy.pythonLib": "/usr/lib/python3.dll",
        }
        windows_option_path = functools.partial(
            start_jvm._jvm_option_path, is_windows=True, short_path=_fake_short_path
        )
        for patcher in (
            mock.patch.object(start_jvm, "_jars_path", return_value=self.jars),
            mock.patch.object(start_jvm, "_jvm_option_path", windows_option_path),
            # start_jvm imports jpy once the (mocked) JVM is up; the real module needs a loaded JVM
            mock.patch.dict(
                sys.modules,
                {
                    "jpy": types.SimpleNamespace(
                        VerboseExceptions=types.SimpleNamespace(enabled=False)
                    )
                },
            ),
            mock.patch(
                "jpyutil._get_java_api_properties",
                return_value=types.SimpleNamespace(values=self.jpy_properties),
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_paths_in_options_are_ascii(self):
        with mock.patch.object(start_jvm.jvm, "init_jvm") as init_jvm:
            start_jvm.start_jvm(
                extra_classpath=[str(self.extra)],
                prop_file=str(self.prop_file),
                config=types.SimpleNamespace(jvm_dll=None),
            )
        kwargs = init_jvm.call_args.kwargs

        self.assertEqual(
            kwargs["jvm_classpath"],
            [
                _fake_short_path(str(self.jars / "deephaven-server.jar")),
                _fake_short_path(str(self.extra)),
            ],
        )
        vmoptions = [
            o[len(VM_OPTIONS_FILE_ARG) :]
            for o in kwargs["jvm_options"]
            if o.startswith(VM_OPTIONS_FILE_ARG)
        ]
        self.assertEqual(
            vmoptions, [_fake_short_path(str(self.jars / "dh-default.vmoptions"))]
        )

        properties = kwargs["jvm_properties"]
        self.assertEqual(
            properties["jpy.jpyLib"],
            _fake_short_path(self.jpy_properties["jpy.jpyLib"]),
        )
        self.assertEqual(
            properties["jpy.pythonPrefix"],
            _fake_short_path(self.jpy_properties["jpy.pythonPrefix"]),
        )
        self.assertNotIn(
            "jpy.pythonLib", properties
        )  # already ASCII, so jpyutil's own value is used
        self.assertEqual(
            properties["Configuration.rootFile"], _fake_short_path(str(self.prop_file))
        )

        for option in kwargs["jvm_options"]:
            if option.startswith(VM_OPTIONS_FILE_ARG):
                self.assertTrue(option.isascii(), option)
        for value in list(properties.values()) + kwargs["jvm_classpath"]:
            self.assertTrue(value.isascii(), value)

    def test_user_properties_win(self):
        with mock.patch.object(start_jvm.jvm, "init_jvm") as init_jvm:
            start_jvm.start_jvm(
                jvm_properties={"jpy.jpyLib": "user value"},
                config=types.SimpleNamespace(jvm_dll=None),
            )
        self.assertEqual(
            init_jvm.call_args.kwargs["jvm_properties"]["jpy.jpyLib"], "user value"
        )


if __name__ == "__main__":
    unittest.main()
