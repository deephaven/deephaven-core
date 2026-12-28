---
title: fetch
---

A [ticket](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket) is a client-side reference to an object on the server. The `fetch` method fetches a server object by ticket and returns an [`ExportTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ExportTicket). This low-level method fetches any server object, not just tables.

Use this method with [`publish`](./publish.md) to share server objects between sessions through a [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets). Another session can fetch the shared ticket only until the publishing session releases its export of the object. The [`publish`](./publish.md) page lists what releases it.

> [!NOTE]
> For tables, use [`fetch_table`](./fetch-table.md) to fetch a table published to a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket), or [`open_table`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.open_table) to open a table in the global scope.

## Syntax

```python syntax
fetch(ticket: Ticket | ServerObject) -> ExportTicket
```

## Parameters

<ParamTable>
<Param name="ticket" type="Ticket | ServerObject">

The ticket for the server object to fetch. This can be any [`Ticket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket) subclass, such as a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket) published by another session, a [`ScopeTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ScopeTicket) for a variable in the server's global scope, an [`ApplicationTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ApplicationTicket) for a field that an [Application Mode](../../../how-to-guides/application-mode.md) application exports, or an [`ExportTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ExportTicket) that this session already holds. It can also be a [`ServerObject`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ServerObject), such as a [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table), [`PluginClient`](/core/client-api/python/code/pydeephaven.experimental.plugin_client.html#pydeephaven.experimental.plugin_client.PluginClient), or [`Fetchable`](/core/client-api/python/code/pydeephaven.experimental.plugin_client.html#pydeephaven.experimental.plugin_client.Fetchable).

</Param>
</ParamTable>

## Returns

An [`ExportTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ExportTicket) object that references the fetched server object. The object remains available on the server until the client passes the export ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release) or closes the session.

## Examples

The following examples connect to a server at `deephaven.local` that uses [pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md). Replace the host and key with your own server's values.

### Fetch a scope variable and share it with another session

The following example fetches a table in the server's global scope through a [`ScopeTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ScopeTicket), then publishes the resulting export ticket to a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket). A second session then calls `fetch` on the shared ticket. The example uses `fetch` rather than the table-specific methods to show the generic path.

For a table, the first session can call [`open_table`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.open_table) and [`publish_table`](./publish-table.md), and the second session can call [`fetch_table`](./fetch-table.md). The second session then gets a [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) instead of an export ticket. In that version, the shared ticket stays valid only while the first session keeps its [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) open, because closing or garbage-collecting that `Table` releases the export.

```python docker-config=pyclient order=:log
from pydeephaven import Session
from pydeephaven.ticket import ScopeTicket, SharedTicket

# Create a session and table
session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
session.run_script("""
from deephaven import empty_table

source = empty_table(20).update("X = i")
""")

# Fetch the table as an export ticket using the generic fetch method
export_ticket = session.fetch(ScopeTicket.scope_ticket("source"))

# Publish the export ticket to a shared ticket so other sessions can access the table
shared_ticket = SharedTicket.random_ticket()
session.publish(export_ticket, shared_ticket)

# Another session fetches the shared ticket and gets its own export ticket for the table
sub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
sub_export_ticket = sub_session.fetch(shared_ticket)
print(type(sub_export_ticket).__name__)

# Release the second session's export ticket when it is no longer needed
sub_session.release(sub_export_ticket)

# Closing the publishing session releases its export, so later fetches of the shared ticket fail
sub_session.close()
session.close()
```

### Fetch and share a plugin object

A plugin object is a server object, such as a [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure), that a client reads through a [`PluginClient`](/core/client-api/python/code/pydeephaven.experimental.plugin_client.html#pydeephaven.experimental.plugin_client.PluginClient). The following example passes the [`ServerObject`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ServerObject) for the [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) from [`exportable_objects`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.exportable_objects) directly to `fetch` and publishes the resulting export ticket to a shared ticket.

A second session then wraps the shared ticket in a [`ServerObject`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ServerObject) and passes it to [`plugin_client`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.plugin_client). The shared ticket is not an export ticket, so [`plugin_client`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.plugin_client) fetches it internally before opening it.

```python docker-config=pyclient order=:log
from pydeephaven import Session
from pydeephaven.ticket import ServerObject, SharedTicket

# Create a session and generate a plot
session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
session.run_script("""
from deephaven.plot.figure import Figure
from deephaven import empty_table

source = empty_table(20).update([
    "X = 0.1 * i",
    "Y = randomDouble(0.0, 5.0)"
])

plot = Figure().plot_xy(
    series_name="Random numbers",
    t=source,
    x="X",
    y="Y"
).show()
""")

# Get the plot object from the session
plot_obj = session.exportable_objects["plot"]

# Fetch the plot object to get an export ticket
export_ticket = session.fetch(plot_obj)

# Publish this export ticket to share it with other sessions
shared_ticket = SharedTicket.random_ticket()
session.publish(export_ticket, shared_ticket)

# Another session creates a ServerObject reference with the appropriate type
sub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
server_obj = ServerObject(type="Figure", ticket=shared_ticket)

# Open the shared Figure with a plugin client
sub_plugin_client = sub_session.plugin_client(server_obj)

# Read the Figure's payload and its references to other server objects
payload, refs = next(sub_plugin_client.resp_stream)
print(f"Figure payload: {len(payload)} bytes, {len(refs)} references")

sub_plugin_client.close()
sub_session.close()
session.close()
```

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Application Mode](../../../how-to-guides/application-mode.md)
- [Pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`publish`](./publish.md)
- [`fetch_table`](./fetch-table.md)
- [`publish_table`](./publish-table.md)
- [`Session.fetch` Pydoc](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.fetch)
- [`pydeephaven.ticket` Pydoc](/core/client-api/python/code/pydeephaven.ticket.html)
- [`pydeephaven.table` Pydoc](/core/client-api/python/code/pydeephaven.table.html)
- [`pydeephaven.experimental.plugin_client` Pydoc](/core/client-api/python/code/pydeephaven.experimental.plugin_client.html)
- [`Figure` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure)
