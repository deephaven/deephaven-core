#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import shlex
import sys
import webbrowser

import click

from .server import Server


def _split_args(value: str | None) -> list[str] | None:
    """Splits a space-separated option value. Double or single quotes group a value that has spaces, such as
    "C:\\Program Files\\libs\\x.jar". Backslashes are kept as they are, for Windows paths, and '#' is not a comment.
    Raises ValueError if a quote isn't closed."""
    if not value:
        return None
    lexer = shlex.shlex(value, posix=True)
    # Split on any Unicode whitespace, as str.split() does, not only shlex's default space, tab, CR and LF
    lexer.whitespace = "".join({char for char in value if char.isspace()})
    lexer.whitespace_split = True
    lexer.escape = ""
    lexer.commenters = ""
    return list(lexer)


def _split_option(
    ctx: click.Context, param: click.Parameter, value: str | None
) -> list[str] | None:
    """Click callback that splits an option's value with _split_args, and reports an unclosed quote as a usage error."""
    try:
        return _split_args(value)
    except ValueError as e:
        raise click.BadParameter(
            f"{e} in: {value}\n\nQuotes group a value that has spaces. For a quote character inside a value, put the "
            'value in the other kind of quotes, such as "-Dname=it\'s".',
            ctx=ctx,
            param=param,
        ) from None


@click.group()
def cli() -> None:
    """
    Command-line interface entry point for the Deephaven embedded server application.
    Accepts a command to start the application and the arguments to use.
    """
    pass


@cli.command()
@click.option("--host", default=None, help="The host to bind to.")
@click.option("--port", default=None, type=int, help="The port to bind to.")
@click.option(
    "--jvm-args",
    default=None,
    callback=_split_option,
    help="The JVM arguments to use.",
)
@click.option(
    "--extra-classpath",
    default=None,
    callback=_split_option,
    help="The extra classpath to use.",
)
@click.option(
    "--default-jvm-args",
    default=None,
    callback=_split_option,
    help="The advanced JVM arguments to use in place of the default ones that Deephaven recommends.",
)
@click.option(
    "--browser/--no-browser",
    default=True,
    help="Whether to open the browser when the server starts.",
)
def server(
    host: str | None = None,
    port: int | None = None,
    jvm_args: list[str] | None = None,
    extra_classpath: list[str] | None = None,
    default_jvm_args: list[str] | None = None,
    browser: bool = True,
) -> None:
    """
    Start the Deephaven server.
    """
    click.echo("Starting Deephaven server...")

    s = Server(
        host=host,
        port=port,
        jvm_args=jvm_args,
        extra_classpath=extra_classpath,
        default_jvm_args=default_jvm_args,
    )
    s.start()

    target_url_or_default = s.server_config.target_url_or_default
    authentication_type = None
    authentication_url = target_url_or_default
    for authentication_handler in s.authentication_handlers:
        authentication_urls = authentication_handler.urls(target_url_or_default)
        if authentication_urls:
            authentication_type = authentication_handler.auth_type
            authentication_url = authentication_urls[0]
            break

    if browser:
        webbrowser.open(authentication_url)

    click.echo(
        f"Deephaven is running at {authentication_url} with authentication type {authentication_type}"
    )
    click.echo("Press Control-C to exit")

    try:
        while True:
            input()
    except KeyboardInterrupt:
        # signal_handler should already be called
        click.echo("Exiting Deephaven...")
        sys.exit(0)
