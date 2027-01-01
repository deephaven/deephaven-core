---
title: close
---

The `close` method closes the [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession). `BarrageSession` is also a context manager, so a `with` block calls `close` automatically when the block exits.

> [!NOTE]
> A `BarrageSession` created by [`barrage_session`](./barrage-session.md) owns its gRPC channel. `close` shuts that channel down too. It forces the shutdown, then waits up to 10 seconds for the channel to terminate. If the channel is still running after 10 seconds, `close` returns without raising an error.

## Syntax

```python syntax
close() -> None
```

## Parameters

This method does not take any parameters.

## Returns

`None`. Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if closing the session or shutting down its channel fails.

## Examples

Both examples use [anonymous authentication](../../../how-to-guides/authentication/auth-anon.md), so the target server must allow it (`-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler`). The default server configuration uses [pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md) instead. For a server that requires credentials, pass `auth_type` and `auth_token` to [`barrage_session`](./barrage-session.md).

The following example creates a Barrage session and closes it:

```python skip-test
from deephaven.barrage import barrage_session

my_barrage_session = barrage_session("localhost", 10000)

my_barrage_session.close()
```

The next example uses `with` blocks to close both a session of the Deephaven Python client ([`pydeephaven`](/core/client-api/python/)) and the Barrage session automatically. The client session publishes a table to a [shared ticket](../../../conceptual/what-is-barrage.md#shared-tickets) with [`publish_table`](../../client-api/session/publish-table.md), and the Barrage session takes a [`snapshot`](./snapshot-barrage.md) of that table.

The example nests the Barrage session's `with` block inside the client session's block, because the ticket becomes invalid when the publishing session closes.

The server that runs this example must meet two requirements:

- `pydeephaven` is installed, for example with `pip install pydeephaven` in the server's Python environment.
- If the target server requires credentials, `auth_type` and `auth_token` are passed to the client's [`Session`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session) as well as to `barrage_session`.

```python skip-test
from deephaven.barrage import barrage_session
from pydeephaven import Session
from pydeephaven.ticket import SharedTicket

# Each session closes when its with block exits
with Session(host="localhost", port=10000) as client_session:
    # Publish a table to a shared ticket with the Python client
    client_table = client_session.empty_table(10).update(["X = i"])
    ticket = SharedTicket.random_ticket()
    client_session.publish_table(ticket, client_table)

    with barrage_session("localhost", 10000) as my_barrage_session:
        # The snapshot is a static local copy
        local_table = my_barrage_session.snapshot(ticket.bytes)
```

## Related documentation

- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Capture Python client tables with Barrage](../../../how-to-guides/capture-tables.md)
- [Enable anonymous authentication](../../../how-to-guides/authentication/auth-anon.md)
- [Configure and use pre-shared key authentication](../../../how-to-guides/authentication/auth-psk.md)
- [`barrage_session`](./barrage-session.md)
- [`publish_table`](../../client-api/session/publish-table.md)
- [`snapshot`](./snapshot-barrage.md)
- [`subscribe`](./subscribe.md)
- [`pydeephaven`](/core/client-api/python/)
- [`pydeephaven.Session`](/core/client-api/python/code/pydeephaven.session.html#pydeephaven.session.Session)
- [`BarrageSession`](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`BarrageSession.close` Pydoc](/core/pydoc/code/deephaven.barrage.html#deephaven.barrage.BarrageSession.close)
