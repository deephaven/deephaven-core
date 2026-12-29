---
title: publish_table
---

The `publish_table` method publishes a table to a given [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket). Another session can then use the ticket to fetch the table with [`fetch_table`](./fetch-table.md).

This is a convenience method specifically for tables. For publishing other types of server objects, such as figures or other plugin objects, use the generic [`publish`](./publish.md) method.

> [!NOTE]
> The [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets) stays valid until the table is released. The publishing session releases the table when any of the following happens:
>
> - It calls the table's [`close`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table.close) method or passes the table's ticket to [`Session.release`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session.release).
> - The session closes or expires.
> - Its Python [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) object is garbage collected.
>
> After the release, [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) objects that other sessions already fetched with [`fetch_table`](./fetch-table.md) also stop working.
>
> Each shared ticket holds one published object, and publishing to a ticket that is already in use raises a `DHError`. Use [`SharedTicket.random_ticket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket.random_ticket) to generate a new ticket for each publish.

## Syntax

```python syntax
publish_table(ticket: SharedTicket, table: Table) -> None
```

## Parameters

<ParamTable>
<Param name="ticket" type="SharedTicket">

The [`SharedTicket`](/core/client-api/python/code/pydeephaven.ticket.html#pydeephaven.ticket.SharedTicket) to publish the table to. Other sessions use this ticket to fetch the table.

</Param>
<Param name="table" type="Table">

The [`Table`](/core/client-api/python/code/pydeephaven.table.html#pydeephaven.table.Table) to publish.

</Param>
</ParamTable>

## Returns

This method returns `None`.

## Examples

The following example creates a table and publishes it to a shared ticket, and a second session fetches the table by the same ticket. Both sessions connect to a server at `deephaven.local` that uses [pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md). Replace the host and key with your own server's values.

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

For a complete workflow that subscribes to a published table from a Barrage session, see [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md). The Barrage [`subscribe`](../../data-import-export/barrage/subscribe.md) reference documents the subscribe call.

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md)
- [Pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`fetch_table`](./fetch-table.md)
- [`publish`](./publish.md)
- [`fetch`](./fetch.md)
- [`subscribe`](../../data-import-export/barrage/subscribe.md)
- [Python client (`pydeephaven`)](/core/client-api/python/)
- [`Session` Pydoc](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session)
- [`pydeephaven.ticket` Pydoc](/core/client-api/python/code/pydeephaven.ticket.html)
- [`pydeephaven.table` Pydoc](/core/client-api/python/code/pydeephaven.table.html)
