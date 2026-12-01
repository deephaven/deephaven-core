---
title: subscribe
---

The `subscribe` method of a [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession) subscribes to the remote table that the specified `ticket` refers to and returns a local table that ticks with the remote one. Create a `BarrageSession` with [`barrage_session`](./barrage-session.md).

A [ticket](../../../conceptual/what-is-barrage.md#shared-tickets) is a reference to a table on a server. Often it is a shared ticket. A client session publishes a table to a shared ticket with [`publish_table`](../../client-api/session/publish-table.md), and other sessions use the ticket to access the table.

> [!NOTE]
> A shared ticket stays valid until the published table is released. Any of these releases the table and invalidates the `ticket`:
>
> - The publishing client calls the published table's [`close`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close) method.
> - The publishing client passes the published table's ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release).
> - The client's reference to the table is garbage collected.
> - The session that published the table closes.
>
> After the ticket is invalidated, new calls to `subscribe` with it fail. A subscription that already exists keeps receiving updates.

## Syntax

```python syntax
subscribe(ticket: bytes) -> Table
```

## Parameters

<ParamTable>
<Param name="ticket" type="bytes">

The bytes of a ticket that the remote server can resolve, such as the `bytes` property of a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket) that the remote table was published under, or `b"s/<name>"` for a table named `<name>` in the remote server's global scope.

</Param>
</ParamTable>

## Returns

A refreshing [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) that is subscribed to the remote table. Each call to `subscribe` with the same `ticket` creates a separate subscription. To get a static copy instead, use [`snapshot`](./snapshot-barrage.md). The method raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the subscription fails.

## Examples

The following example runs on one Deephaven server, `deephaven1`, and connects to a second server, `deephaven.local`, on port `10000`. It installs the Deephaven Python client ([`pydeephaven`](/core/client-api/python/)) and connects with [PSK authentication](../../../how-to-guides/authentication/auth-psk.md). The `docker-compose.yml` file below the example starts both servers.

The example then does the following:

1. Creates a ticking table on `deephaven.local` with the client session.
2. Creates a shared ticket and publishes the table to it with [`publish_table`](../../client-api/session/publish-table.md).
3. Connects a [Barrage](../../../conceptual/what-is-barrage.md) session to `deephaven.local` with [`barrage_session`](./barrage-session.md).
4. Subscribes to the shared ticket, which returns a local table that ticks with the published one.

```python docker-config=pyclient ticking-table order=local_table,new_local_table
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
client_table = client_session.time_table("PT1s").update(["X = 0.1 * i", "Y = sin(X)"])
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
# Subscribe to the ticking data of `client_table`
local_table = my_barrage_session.subscribe(client_ticket.bytes)
# Perform operations on this now-local table
new_local_table = local_table.last_by()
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
- [`snapshot`](./snapshot-barrage.md)
- [`BarrageSession.close`](./close.md)
- [`fetch_table`](../../client-api/session/fetch-table.md)
- [`publish_table`](../../client-api/session/publish-table.md)
- [`BarrageSession.subscribe` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession.subscribe)
- [`BarrageSession` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession)
- [`Table` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`pydeephaven` API reference](/core/client-api/python/)
- [`SharedTicket` (Python client)](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket)
- [`pydeephaven.table.Table.close` (Python client)](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close)
- [`pydeephaven.session.Session.release` (Python client)](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release)
