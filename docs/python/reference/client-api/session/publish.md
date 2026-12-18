---
title: publish
---

The `publish` method publishes a source ticket to a result ticket. A [ticket](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket) is a client-side reference to an object on the server. This low-level method publishes the server object that the source ticket refers to, usually to a [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets). The object does not have to be a table.

Other sessions can then fetch the result ticket to access the object. [Parameters](#parameters) lists which source tickets the server accepts, and the following note describes when the shared ticket stops working.

> [!NOTE]
> For tables specifically, use the higher-level [`publish_table`](./publish-table.md) method instead.

> [!IMPORTANT]
> Other Deephaven sessions can fetch a shared ticket only until the publishing session releases the source object. The publishing session releases it when any of the following happens:
>
> - The publishing session passes the source ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release).
> - The publishing session closes or expires.
> - The source ticket belongs to a [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table), and that table is closed or garbage collected.

## Syntax

```python syntax
publish(source_ticket: Ticket, result_ticket: Ticket) -> None
```

## Parameters

<ParamTable>
<Param name="source_ticket" type="Ticket">

The source ticket to publish from. To publish to a shared ticket, pass an export ticket that the publishing session holds, such as the [`ExportTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ExportTicket) that [`fetch`](./fetch.md) returns. The server rejects a scope, application, or shared ticket as the source of a shared ticket, so pass such a ticket to [`fetch`](./fetch.md) first and publish the export ticket it returns.

</Param>
<Param name="result_ticket" type="Ticket">

The result ticket to publish to, typically a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket). A shared ticket can hold only one published object. Publishing to a shared ticket that is already in use fails, so generate a new one with [`SharedTicket.random_ticket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket.random_ticket).

</Param>
</ParamTable>

## Returns

This method returns `None`. If the server rejects the publish, the method raises a `DHError`.

## Examples

The following examples connect to a server at `deephaven.local` that uses [pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md). Replace the host and key with your own server's values.

### Publish a `Figure` object

The following example publishes a [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) object to a shared ticket. A second session then wraps the shared ticket in a [`ServerObject`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ServerObject) of type `Figure` and opens it with [`plugin_client`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.plugin_client), which receives the figure's serialized payload and its references to other server objects, such as the table it plots.

The example uses the built-in plotting API. The same steps also publish a [Deephaven Express](/core/plotly/docs/) figure. In the second session, set the [`ServerObject`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.ServerObject) type to the type string that [`exportable_objects`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.exportable_objects) reports for that figure.

```python docker-config=pyclient order=:log
from pydeephaven import Session
from pydeephaven.ticket import SharedTicket, ServerObject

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

# Pass the plot object directly to fetch to get an export ticket
export_ticket = session.fetch(plot_obj)

# Publish the plot to a shared ticket
shared_ticket = SharedTicket.random_ticket()
session.publish(export_ticket, shared_ticket)

# Another session opens the published plot through a plugin client
sub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
server_obj = ServerObject(type="Figure", ticket=shared_ticket)
sub_plugin_client = sub_session.plugin_client(server_obj)

# Read the figure's payload and its references to other server objects
payload, refs = next(sub_plugin_client.resp_stream)
print(f"Figure payload: {len(payload)} bytes, {len(refs)} references")

sub_plugin_client.close()
sub_session.close()
session.close()
```

### Publish a table with the generic `publish` method

Although [`publish_table`](./publish-table.md) is the preferred method for tables, the generic `publish` method also works:

```python docker-config=pyclient order=:log
from pydeephaven import Session
from pydeephaven.ticket import SharedTicket, ScopeTicket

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

# Fetch the table as an export ticket
export_ticket = session.fetch(ScopeTicket.scope_ticket("source"))

# Publish using the generic publish method
shared_ticket = SharedTicket.random_ticket()
session.publish(export_ticket, shared_ticket)

# Another session can fetch this table
sub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
table = sub_session.fetch_table(shared_ticket)
print(table.to_arrow())

sub_session.close()
session.close()
```

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Anonymous authentication](../../../how-to-guides/authentication/auth-anon.md)
- [Pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`fetch`](./fetch.md)
- [`publish_table`](./publish-table.md)
- [`fetch_table`](./fetch-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`pydeephaven.session` Pydoc](/core/client-api/python/code/pydeephaven.session.html)
- [`pydeephaven.ticket` Pydoc](/core/client-api/python/code/pydeephaven.ticket.html)
- [`pydeephaven.table` Pydoc](/core/client-api/python/code/pydeephaven.table.html)
- [`Figure` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure)
