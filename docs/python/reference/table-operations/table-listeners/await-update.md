---
title: await_update
---

The `await_update` method blocks the calling thread until the table it is called on updates or the optional timeout elapses. The table must be [refreshing](../metadata/is_refreshing.md).

> [!IMPORTANT]
>
> - `await_update` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the table is not [refreshing](../metadata/is_refreshing.md).
> - `await_update` acquires the [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock) of the table's [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) and releases it while it waits, so the [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) keeps running [update cycles](../../../conceptual/dag.md#update-graph-cycles).
> - Console commands and [Application Mode](../../../how-to-guides/application-mode.md) scripts run while holding this [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock), so a ticking table does not update while the script runs, except while `await_update` waits.
> - Code that this [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) runs during an [update cycle](../../../conceptual/dag.md#update-graph-cycles), such as a [table listener](../../../how-to-guides/table-listeners-python.md), cannot call `await_update`. Such a call raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).
> - `await_update` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the calling thread holds the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock).
> - `await_update` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the calling thread is interrupted while it waits.

## Syntax

```
table.await_update(timeout: int | None = None) -> bool
```

## Parameters

<ParamTable>
<Param name="timeout" type="int | None" optional>

The maximum time to wait, in milliseconds. The default is `None`, meaning the method waits with no timeout.

</Param>
</ParamTable>

## Returns

A `bool`:

- `True` if the table updates or enters a [failure state](../../../how-to-guides/metadata.md#is_failed) before the timeout elapses.
- `False` if the timeout elapses first.
- `True` whenever no timeout is given.
- `True` after a spurious wakeup, even though the table did not update. In a spurious wakeup, the waiting thread resumes without being notified of an update.

## Examples

This example calls `await_update` three times on a [time table](../../../how-to-guides/time-table.md) that ticks once per second, and prints each result:

- The first call has a 0-millisecond timeout, so it returns `False` without waiting for an update.
- The second call waits up to 5000 milliseconds. The [time table](../../../how-to-guides/time-table.md) ticks well within that window, so it returns `True`.
- The third call has no timeout, so it waits for the next tick and returns `True`.

```python ticking-table order=:log
from deephaven import time_table

source = time_table("PT1S")

print(source.await_update(0))
print(source.await_update(5000))
print(source.await_update())
```

Because of spurious wakeups, code that waits for data calls `await_update` in a loop that rechecks the table. For an example, see [Waiting for data: the `await_update` pattern](../../../how-to-guides/initialization-and-updates.md#waiting-for-data-the-await_update-pattern).

## Related documentation

- [Multithreading: synchronization, locks, and snapshots](../../../conceptual/query-engine/engine-locking.md)
- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Create a time table](../../../how-to-guides/time-table.md)
- [Initialization and updates](../../../how-to-guides/initialization-and-updates.md)
- [Listen to ticking tables](../../../how-to-guides/table-listeners-python.md)
- [Application Mode](../../../how-to-guides/application-mode.md)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`is_refreshing`](../metadata/is_refreshing.md)
- [`time_table`](../create/timeTable.md)
- [`await_update` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.await_update)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
