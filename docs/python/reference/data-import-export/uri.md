---
title: URI
---

A URI, short for [Uniform Resource Identifier](https://en.wikipedia.org/wiki/Uniform_Resource_Identifier), is a sequence of characters that identifies a resource, such as a web page or a file. Deephaven URIs identify tables and other objects on a Deephaven server.

The [`resolve`](/core/pydoc/code/deephaven.uri.html#deephaven.uri.resolve) function finds the object that a URI identifies and returns it. When the URI includes a host, `resolve` connects to that server and returns the remote table as a local table that updates as the remote table changes. `resolve` also reads CSV and Parquet files through their own URI schemes. See [Other URI schemes](#other-uri-schemes).

> [!IMPORTANT]
> `resolve` connects to a remote server with [anonymous authentication](../../how-to-guides/authentication/auth-anon.md), so the remote server must allow it. URI resolution does not support [pre-shared key (PSK) authentication](../../how-to-guides/authentication/auth-psk.md), the default for Deephaven servers. GitHub issues [#5383](https://github.com/deephaven/deephaven-core/issues/5383) and [#3421](https://github.com/deephaven/deephaven-core/issues/3421) track this limitation.
>
> Anyone who can reach a server with anonymous authentication can connect to it, so expose such a server only on a trusted network.

## Syntax

```python syntax
resolve(uri: str) -> Any
```

## Parameters

<ParamTable>
<Param name="uri" type="str">

The URI to resolve. See [URI format](#uri-format).

</Param>
</ParamTable>

## Returns

The object that the URI identifies. See [URI format](#uri-format) for the schemes and the authority.

- A remote `dh` or `dh+plain` URI returns a table.
- A `dh` URI without an authority, such as `dh:///scope/<variable_name>`, returns the object from the current server.
- A `dh` URI without an authority whose variable or field does not exist returns `None`.
- A CSV or Parquet URI returns a table.

[`resolve`](/core/pydoc/code/deephaven.uri.html#deephaven.uri.resolve) wraps an object that has a Python wrapper class, such as a table, in that class. It returns other Java or Python objects as is.

`resolve` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when it cannot resolve the URI — for example, when no resolver supports its scheme or the remote server rejects the connection.

## URI format

A Deephaven URI has one of these forms:

```syntax
dh+plain://<authority>/<path>
dh://<authority>/<path>
dh:///<path>
```

- **Scheme**: For a remote URI, `dh+plain` uses a plaintext connection, and `dh` uses a secure (TLS) connection. A URI without an authority uses `dh` and makes no connection.
- **Authority**: The host and optional port of the Deephaven server that holds the object, such as `192.168.5.1:10000`.
  - For two containers on the same Docker network, the host is the container name or the Docker Compose service name, such as `table-producer`. For a server elsewhere on a network, the host is a hostname or IP address.
  - If the authority has no port, Deephaven uses port `10000` for `dh+plain` and port `443` for `dh`.
  - To resolve an object on the current server, omit the authority and use the `dh` scheme, as in `dh:///scope/<variable_name>`.
- **Path**: The path to the object, in one of these forms:
  - `scope/<variable_name>` refers to a variable in the server's [query scope](../../how-to-guides/query-scope.md), such as a table created in the console. `scope` is a literal prefix.
  - `app/<application_id>/field/<field_name>` refers to a field that an [Application Mode](../../how-to-guides/application-mode.md) application exports.
  - `field/<field_name>` refers, in a remote URI only, to a field of the application whose ID is the same as the URI's host.

  For a remote URI, the path must refer to a table.

### Other URI schemes

[`resolve`](/core/pydoc/code/deephaven.uri.html#deephaven.uri.resolve) also reads files through these schemes:

- CSV files: `csv` or `csv+file` (alias `file+csv`) for a local path, and `csv+http` or `csv+https` (aliases `http+csv` and `https+csv`) over HTTP or HTTPS. For example, `csv:///data/file.csv` or `csv+https://media.githubusercontent.com/media/deephaven/examples/main/Iris/csv/iris.csv`.
- Local Parquet files or directories: `parquet`. For example, `parquet:///data/file.parquet`.

## Examples

### Share a table between containers on one host

This first example shares a table between two Docker containers that each run Deephaven:

- `table-producer` listens on port `10000` and creates a real-time table.
- `table-consumer` maps host port `9999` to its port `10000` and resolves that table with a URI.

Docker Compose puts both containers on one Docker network, so the consumer uses the producer's service name, `table-producer`, as the host.

The following Docker Compose file starts both containers with anonymous authentication:

- `table-producer` needs it, because URI resolution connects to it anonymously.
- `table-consumer` has it only so that its IDE opens without a pre-shared key.

For more about this setup, see the [Docker Compose section of Use URIs to share tables](../../how-to-guides/use-uris.md#docker-compose).

<details>
<summary>Docker Compose file that starts two Deephaven containers</summary>

```yml
services:
  table-producer:
    image: ghcr.io/deephaven/server:latest
    ports:
      - "10000:10000"
    environment:
      - START_OPTS=-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler
  table-consumer:
    image: ghcr.io/deephaven/server:latest
    ports:
      - "9999:10000"
    environment:
      - START_OPTS=-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler
```

</details>

The following code, run on `table-producer`, creates a time table with [`time_table`](../table-operations/create/timeTable.md):

```python ticking-table order=null
from deephaven import time_table

source = time_table("PT1S").update(["X = 0.1 * i", "Y = sin(X)"])
```

![The source table ticking in the table-producer IDE](../../assets/reference/uris/uri1.gif)

The following code, run on `table-consumer`, resolves it:

```python skip-test
from deephaven.uri import resolve

result = resolve("dh+plain://table-producer:10000/scope/source")
```

![The resolved table ticking in the table-consumer IDE](../../assets/reference/uris/uri2.gif)

### Share a table across a network

The following example shares a table across a network. The URI names the producer by IP address or hostname, as described in [URI format](#uri-format). In this case, the hypothetical IP address is `192.168.5.1`, and Deephaven runs on port `10000`.

The following code, run on the producer at `192.168.5.1`, creates a static table named `source` with [`empty_table`](../table-operations/create/emptyTable.md):

```python test-set=1 order=source
from deephaven import empty_table

source = empty_table(50).update(["X = i", "Y = i % 2"])
```

The following code, run on another Deephaven server that can reach `192.168.5.1`, resolves it:

```python skip-test
from deephaven.uri import resolve

result = resolve("dh+plain://192.168.5.1:10000/scope/source")
```

### Resolve a table on the current server

To resolve a table on the same server that holds it, omit the authority. The following code, run on the producer, resolves the static `source` table from the previous example:

```python test-set=1 order=result_local
from deephaven.uri import resolve

result_local = resolve("dh:///scope/source")
```

### Read a CSV file

The following code reads a CSV file over HTTPS with the `csv+https` scheme:

```python order=iris
from deephaven.uri import resolve

iris = resolve(
    "csv+https://media.githubusercontent.com/media/deephaven/examples/main/Iris/csv/iris.csv"
)
```

## Related documentation

- [Use URIs to share tables](../../how-to-guides/use-uris.md)
- [Enable anonymous authentication](../../how-to-guides/authentication/auth-anon.md)
- [Configure and use pre-shared key authentication](../../how-to-guides/authentication/auth-psk.md)
- [Query scope](../../how-to-guides/query-scope.md)
- [Application Mode](../../how-to-guides/application-mode.md)
- [URI cheat sheet](../cheat-sheets/uri-cheat-sheet.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`time_table`](../table-operations/create/timeTable.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`deephaven.uri` Pydoc](/core/pydoc/code/deephaven.uri.html)
