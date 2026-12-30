---
title: snapshot
---

The `snapshot` method of a [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession) returns a static snapshot of the remote table that the specified `ticket` refers to. Create a `BarrageSession` with [`barrage_session`](./barrage-session.md).

A [ticket](../../../conceptual/what-is-barrage.md#shared-tickets) is a reference to a table on a server. Often it is a shared ticket. A client session publishes a table to a shared ticket with [`publish_table`](../../client-api/session/publish-table.md), and other sessions use the ticket to access the table.

> [!NOTE]
> A shared ticket stays valid until the published table is released. Any of these releases the table and invalidates the `ticket`:
>
> - The publishing client calls the published table's [`close`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close) method.
> - The publishing client passes the published table's ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release).
> - The client's reference to the table is garbage collected.
> - The session that published the table closes.
>
> After the ticket is invalidated, new calls to `snapshot` with it fail. A snapshot that was already taken keeps its data, because it is a static local copy.

## Syntax

```python syntax
snapshot(ticket: bytes) -> Table
```

## Parameters

<ParamTable>
<Param name="ticket" type="bytes">

The bytes of a ticket that the remote server can resolve, such as the `bytes` property of a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket) that the remote table was published under, or `b"s/<name>"` for a table named `<name>` in the remote server's global scope.

</Param>
</ParamTable>

## Returns

A static [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) that is a snapshot of the remote table. Each call with the same `ticket` creates a separate snapshot. To receive ticking updates instead, use [`subscribe`](./subscribe.md). The method raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the snapshot fails.

## Examples

The following example runs on one Deephaven server, `deephaven1`, and connects to a second server, `deephaven.local`, on port `10000`. It installs the Deephaven Python client ([`pydeephaven`](/core/client-api/python/)) and connects with [PSK authentication](../../../how-to-guides/authentication/auth-psk.md). The `docker-compose.yml` file below the example starts both servers.

The client creates a table on `deephaven.local` and publishes it to a [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets). A [Barrage](../../../conceptual/what-is-barrage.md) session, created with [`barrage_session`](./barrage-session.md) and connected to the same server, then takes a static snapshot of the table.

```python docker-config=pyclient order=local_table,new_local_table
import os

os.system("pip install pydeephaven")
from deephaven.barrage import barrage_session
from pydeephaven.ticket import SharedTicket
from pydeephaven import Session

# Create a client session connected to the deephaven.local server
client_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
# Create a table on that server with the client session
client_table = client_session.empty_table(10).update(["X = i"])
# Create a ticket through which `client_table` can be published
client_ticket = SharedTicket.random_ticket()
# Publish the table to the shared ticket
client_session.publish_table(client_ticket, client_table)

# Create a Barrage session connected to the deephaven.local server
my_barrage_session = barrage_session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
# Take a static snapshot of the published table
local_table = my_barrage_session.snapshot(client_ticket.bytes)
# Perform operations on this now-local table
new_local_table = local_table.where("X > 5")
```

<details>
  <summary> The `docker-compose.yml` file that starts both servers for the example above </summary>

This file starts two Deephaven servers: `deephaven1`, exposed on host port `10001` with anonymous authentication, and `deephaven.local`, exposed on host port `10000` with PSK authentication. Run the example in the `deephaven1` IDE at `http://localhost:10001/ide/`.

```yaml
services:
  deephaven1:
    image: ghcr.io/deephaven/server:latest
    ports:
      - 10001:10000
    environment:
      - START_OPTS=-Xmx4g -DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler

  deephaven.local:
    image: ghcr.io/deephaven/server:latest
    ports:
      - 10000:10000
    environment:
      - START_OPTS=-Xmx4g -Dauthentication.psk=YOUR_PASSWORD_HERE
```

</details>

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md)
- [Configure and use pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`barrage_session`](./barrage-session.md)
- [`subscribe`](./subscribe.md)
- [`BarrageSession.close`](./close.md)
- [`fetch_table`](../../client-api/session/fetch-table.md)
- [`publish_table`](../../client-api/session/publish-table.md)
- [`BarrageSession.snapshot` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession.snapshot)
- [`BarrageSession` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession)
- [`Table` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`pydeephaven` API reference](/core/client-api/python/)
- [`SharedTicket` (Python client)](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket)
- [`pydeephaven.table.Table.close` (Python client)](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close)
- [`pydeephaven.session.Session.release` (Python client)](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release)
