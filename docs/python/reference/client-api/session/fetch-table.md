---
title: fetch_table
---

The `fetch_table` method fetches a table by [`Ticket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket), typically a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket). Before `fetch_table` can fetch a table from a shared ticket, a session (typically a different one) must publish the table to the ticket with [`publish_table`](./publish-table.md) or [`publish`](./publish.md).

This is a convenience method for tables. To fetch another type of server object, such as a figure or another plugin object, use the generic [`fetch`](./fetch.md) method. To subscribe to the published table from a server-side Python session instead of from [`pydeephaven`](/core/client-api/python/), pass the ticket's [`bytes`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket.bytes) to the Barrage [`subscribe`](../../data-import-export/barrage/subscribe.md) method.

> [!NOTE]
> A [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets) stays valid until the published table is released. The publishing session releases the table when any of the following happens:
>
> - It calls the table's [`close`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close) method or passes the table's ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release).
> - The session closes or expires.
> - Its Python [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) object is garbage collected.
>
> After the release, `fetch_table` raises a `DHError`. A [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) that `fetch_table` already returned also stops working, because it refers to the published table through the shared ticket.

## Syntax

```python syntax
fetch_table(ticket: Ticket) -> Table
```

## Parameters

<ParamTable>
<Param name="ticket" type="Ticket">

A [`Ticket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.Ticket) that refers to a table, typically a [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket) that another session published.

</Param>
</ParamTable>

## Returns

A [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) object.

## Examples

In the following example, one session creates a table and publishes it to a shared ticket, and a second session fetches the table by the same ticket. Both sessions connect to a server at `deephaven.local` that uses [pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md). Replace the host and key with your own server's values.

```python docker-config=pyclient order=:log
from pydeephaven import Session
from pydeephaven.ticket import SharedTicket

# Publishing session: create a table and publish it to a shared ticket
pub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
table = pub_session.empty_table(10).update(["X = i", "Y = 2 * i"])
shared_ticket = SharedTicket.random_ticket()
pub_session.publish_table(shared_ticket, table)

# A second session fetches the table by the same ticket
sub_session = Session(
    host="deephaven.local",
    port=10000,
    auth_type="io.deephaven.authentication.psk.PskAuthenticationHandler",
    auth_token="YOUR_PASSWORD_HERE",
)
fetched_table = sub_session.fetch_table(shared_ticket)
print(fetched_table.to_arrow())

sub_session.close()
pub_session.close()
```

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md)
- [Pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`publish_table`](./publish-table.md)
- [`fetch`](./fetch.md)
- [`publish`](./publish.md)
- [`subscribe`](../../data-import-export/barrage/subscribe.md)
- [Python client (`pydeephaven`)](/core/client-api/python/)
- [`Session.fetch_table` Pydoc](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.fetch_table)
- [`pydeephaven.ticket` Pydoc](/core/client-api/python/code/pydeephaven.ticket.html)
- [`pydeephaven.table` Pydoc](/core/client-api/python/code/pydeephaven.table.html)
