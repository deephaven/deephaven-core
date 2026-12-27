#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import unittest
from unittest import mock

from click.testing import CliRunner

from deephaven_server import cli


class SplitArgsTest(unittest.TestCase):
    def test_space_separated(self):
        self.assertEqual(
            cli._split_args("-Xmx4g   -Dauthentication.psk=PythonR0cks!"),
            ["-Xmx4g", "-Dauthentication.psk=PythonR0cks!"],
        )
        self.assertEqual(
            cli._split_args("/path/to/libs/*.jar /other/x.jar"),
            ["/path/to/libs/*.jar", "/other/x.jar"],
        )
        self.assertIsNone(cli._split_args(None))
        self.assertIsNone(cli._split_args(""))

    def test_quotes_group_values_with_spaces(self):
        self.assertEqual(
            cli._split_args(r'"C:\Program Files\libs\x.jar" C:\libs\y.jar'),
            [r"C:\Program Files\libs\x.jar", r"C:\libs\y.jar"],
        )
        self.assertEqual(
            cli._split_args("'/opt/my libs/*.jar' -Dname=\"First Last\""),
            ["/opt/my libs/*.jar", "-Dname=First Last"],
        )

    def test_documented_examples(self):
        # docs/python/getting-started/pip-install.md, after the shell removes the outer double quotes
        self.assertEqual(
            cli._split_args("-Xmx4g '-Dmy.dir=C:\\My Files'"),
            ["-Xmx4g", r"-Dmy.dir=C:\My Files"],
        )
        self.assertEqual(
            cli._split_args(r"'C:\Program Files\libs\*.jar' C:\libs\other.jar"),
            [r"C:\Program Files\libs\*.jar", r"C:\libs\other.jar"],
        )

    def test_backslashes_and_hashes_are_kept(self):
        self.assertEqual(
            cli._split_args(r"C:\Users\stan\libs\x.jar -Dauthentication.psk=a#b\c"),
            [r"C:\Users\stan\libs\x.jar", r"-Dauthentication.psk=a#b\c"],
        )

    def test_unicode_whitespace_splits_unquoted_values(self):
        # str.split() splits on any Unicode whitespace, such as a non-breaking space copied from a web page
        self.assertEqual(
            cli._split_args("-Xmx4g\u00a0-Dname=demo\u2003-Da=b"),
            ["-Xmx4g", "-Dname=demo", "-Da=b"],
        )
        self.assertEqual(
            cli._split_args("'-Dname=First\u00a0Last' -Xmx1g"),
            ["-Dname=First\u00a0Last", "-Xmx1g"],
        )

    def test_unclosed_quotes_are_errors(self):
        for value in (
            "-Dgreeting=it's -Xmx1g",
            "'C:\\Program Files\\x.jar",
            '-Dname="First Last',
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    cli._split_args(value)

    def test_quote_characters_inside_the_other_quotes(self):
        self.assertEqual(
            cli._split_args('"-Dgreeting=it\'s" -Xmx1g'), ["-Dgreeting=it's", "-Xmx1g"]
        )
        self.assertEqual(cli._split_args("'-Dsay=\"hi\"'"), ['-Dsay="hi"'])


class ServerCommandTest(unittest.TestCase):
    def test_options_reach_the_server(self):
        with mock.patch.object(cli, "Server") as server:
            server.return_value.authentication_handlers = []
            CliRunner().invoke(
                cli.cli,
                [
                    "server",
                    "--no-browser",
                    "--jvm-args",
                    '-Xmx1g -Dname="First Last"',
                    "--extra-classpath",
                    r'"C:\Program Files\libs\x.jar" C:\libs\y.jar',
                ],
            )
        kwargs = server.call_args.kwargs
        self.assertEqual(kwargs["jvm_args"], ["-Xmx1g", "-Dname=First Last"])
        self.assertEqual(
            kwargs["extra_classpath"],
            [r"C:\Program Files\libs\x.jar", r"C:\libs\y.jar"],
        )
        self.assertIsNone(kwargs["default_jvm_args"])

    def test_unclosed_quote_is_a_usage_error(self):
        for option in ("--jvm-args", "--extra-classpath", "--default-jvm-args"):
            with self.subTest(option=option):
                with mock.patch.object(cli, "Server") as server:
                    result = CliRunner().invoke(
                        cli.cli,
                        ["server", "--no-browser", option, "'C:\\Program Files\\x.jar"],
                    )
                server.assert_not_called()
                self.assertEqual(result.exit_code, 2, result.output)
                self.assertIn(f"Invalid value for '{option}'", result.output)
                self.assertIn("No closing quotation", result.output)


if __name__ == "__main__":
    unittest.main()
