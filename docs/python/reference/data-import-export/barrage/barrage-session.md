---
title: barrage_session
---

The `barrage_session` function creates a new Deephaven gRPC session ([`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession)) to a remote server. It runs in the Python session of a Deephaven server and connects that server, as a client, to another Deephaven server over [Barrage](../../../conceptual/what-is-barrage.md). Each call opens its own connection. Use the session's [`subscribe`](./subscribe.md) and [`snapshot`](./snapshot-barrage.md) methods to retrieve remote tables, and [`close`](./close.md) to close the session when it is no longer needed.

<!--TODO: Document client certificate parameters if barrage_session adds them. -->

## Syntax

```python syntax
barrage_session(
  host: str,
  port: int = 10000,
  auth_type: str = 'Anonymous',
  auth_token: str = '',
  use_tls: bool = False,
  tls_root_certs: bytes | None = None,
  extra_headers: dict[str, str] | None = None,
  accept_compression: str | Sequence[str] | None = None
) -> BarrageSession
```

## Parameters

<ParamTable>
<Param name="host" type="str">

The host name or IP address of the Deephaven server.

</Param>
<Param name="port" type="int" optional>

The port number that the remote Deephaven server is listening on. Defaults to `10000`.

</Param>
<Param name="auth_type" type="str" optional>

The authentication type string. Can be `"Anonymous"`, `"Basic"`, or any custom-built authenticator in the server, such as `"io.deephaven.authentication.psk.PskAuthenticationHandler"`. Defaults to `"Anonymous"`.

</Param>
<Param name="auth_token" type="str" optional>

The authentication token string. When `auth_type` is `"Basic"`, it must be the Base64 encoding of `user:password`. `barrage_session` sends the token as is. Unlike [`pydeephaven.Session`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session), it does not encode the token.

When `auth_type` is `"Anonymous"`, leave `auth_token` empty. If `auth_token` is not empty, `barrage_session` sends it to the server, which rejects the connection.

When `auth_type` is a custom-built authenticator, `auth_token` must conform to the specific requirements of the authenticator.

</Param>
<Param name="use_tls" type="bool" optional>

If `True`, `barrage_session` encrypts the connection with TLS. Defaults to `False`.

</Param>
<Param name="tls_root_certs" type="bytes | None" optional>

The PEM-encoded root certificates to use for the TLS connection. Defaults to `None`.

- **`None` or empty, with `use_tls=True`:** `barrage_session` uses the JDK's default trust store plus the outbound TLS configuration of the Deephaven server that runs it. That configuration comes from the server's `outbound.ssl.*` properties, which take the same suffixes as the `ssl.*` properties. The server's own `ssl.*` properties are not used. With no `outbound.ssl.*` property set, only the JDK's default trust store applies. The outbound configuration also supplies any client identity (mutual TLS), because `barrage_session` has no client certificate parameters.
- **Non-empty:** the supplied certificates replace both the outbound TLS configuration, including its client identity, and the JDK's default trust store. The server's certificate must be signed by one of them. A non-empty value requires `use_tls=True`. With `use_tls=False`, `barrage_session` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="extra_headers" type="dict[str, str] | None" optional>

Extra headers to set when configuring the gRPC channel. Defaults to `None`.

</Param>
<Param name="accept_compression" type="str | Sequence[str] | None" optional>

The compression type, or types, that the session accepts, such as `"gzip"`, `"zstd"`, and `"snappy"`. The remote server compresses only tables that allow one of these types; see [Compress Barrage data](../../../how-to-guides/performance/barrage-performance.md#compress-barrage-data). `None` accepts every supported type. An empty sequence accepts none, so the remote server always sends data uncompressed. Defaults to `None`.

</Param>
</ParamTable>

## Returns

A [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession). Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the session cannot be created, for example when:

- The server is unreachable.
- The server rejects the authentication.
- A non-empty `tls_root_certs` is passed without `use_tls=True`.
- `accept_compression` names an unsupported compression type.

## Examples

Every example on this page requires a Deephaven server that is already running at the given host and port; otherwise, `barrage_session` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

Examples that do not set `auth_type` use the default anonymous authentication, so the target server must allow [anonymous authentication](../../../how-to-guides/authentication/auth-anon.md) (`-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler`). The default server configuration uses [pre-shared key (PSK) authentication](../../../how-to-guides/authentication/auth-psk.md) instead.

The following example creates a [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession) to a Deephaven server running on `localhost` at port `10000`, and another to a server running on a remote host at IP address `192.0.2.1` and port `9999`. It then closes both sessions:

```python skip-test
from deephaven.barrage import barrage_session

local_barrage_session = barrage_session("localhost", 10000)
remote_barrage_session = barrage_session("192.0.2.1", 9999)

local_barrage_session.close()
remote_barrage_session.close()
```

The following example uses the session as a context manager, so the session closes when the `with` block exits. Inside the block, it [subscribes](./subscribe.md) to the remote table `remote_table` and takes a [snapshot](./snapshot-barrage.md) of the same table. The ticket `b"s/remote_table"` refers to a table by its variable name in the remote server's global scope. To capture a table that a Python client publishes to a shared ticket, see [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md).

```python skip-test
from deephaven.barrage import barrage_session

with barrage_session("localhost", 10000) as my_barrage_session:
    # A refreshing table that receives the remote table's updates while the session is open
    local_table = my_barrage_session.subscribe(b"s/remote_table")
    # A static copy of the remote table
    static_table = my_barrage_session.snapshot(b"s/remote_table")
```

When the `with` block exits, the session closes and `local_table` stops updating. The table keeps the rows it has received, but it is marked as failed, so operations that derive a new table from it, such as [`update`](../../table-operations/select/update.md), raise an error. Keep the session open for as long as live updates are needed.

The following example uses PSK authentication to connect to a Deephaven server running on `localhost` at port `9999`. The server must use PSK authentication with a matching key:

```python skip-test
from deephaven.barrage import barrage_session

my_barrage_session = barrage_session(
    host="localhost",
    port=9999,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="PASSWORD",
)

my_barrage_session.close()
```

The following example connects with `auth_type="Basic"` to a server that is configured for [username/password authentication](../../../how-to-guides/authentication/auth-uname-pw.md). `barrage_session` sends `auth_token` as is, so the example Base64-encodes `user:password` first:

```python skip-test
import base64

from deephaven.barrage import barrage_session

auth_token = base64.b64encode(b"user:password").decode("ascii")

my_barrage_session = barrage_session(
    host="localhost",
    port=10000,
    auth_type="Basic",
    auth_token=auth_token,
)

my_barrage_session.close()
```

The following example connects to a server that uses TLS. It reads the root certificates that signed the server's certificate from a PEM file and passes them with `use_tls=True`. To use the JDK's default trust store and the outbound TLS configuration of the Deephaven server that runs the code instead, omit `tls_root_certs`:

```python skip-test
from deephaven.barrage import barrage_session

with open("/data/root-ca.pem", "rb") as f:
    root_certs = f.read()

my_barrage_session = barrage_session(
    host="192.0.2.1",
    port=10000,
    use_tls=True,
    tls_root_certs=root_certs,
)

my_barrage_session.close()
```

The following example creates a session that accepts only `zstd` compression from the remote server. Tables that do not allow `zstd` arrive uncompressed:

```python skip-test
from deephaven.barrage import barrage_session

my_barrage_session = barrage_session("localhost", 10000, accept_compression="zstd")

my_barrage_session.close()
```

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md)
- [Enable anonymous authentication](../../../how-to-guides/authentication/auth-anon.md)
- [Configure and use pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [Configure username/password authentication](../../../how-to-guides/authentication/auth-uname-pw.md)
- [Barrage metrics for performance monitoring](../../../how-to-guides/performance/barrage-performance.md)
- [`subscribe`](./subscribe.md)
- [`snapshot`](./snapshot-barrage.md)
- [`close`](./close.md)
- [`update`](../../table-operations/select/update.md)
- [`pydeephaven.Session`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session)
- [`barrage_session` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.barrage_session)
- [`BarrageSession` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
