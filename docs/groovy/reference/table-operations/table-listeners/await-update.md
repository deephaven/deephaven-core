---
title: awaitUpdate
---

The `awaitUpdate` method blocks the calling thread until the table it is called on updates or the optional timeout elapses. Only a [refreshing](../metadata/isRefreshing.md) table updates.

> [!IMPORTANT]
>
> - A table that is not [refreshing](../metadata/isRefreshing.md) never updates, so `awaitUpdate` on it never returns because of an update. When the code cannot be sure the table is refreshing, pass a timeout:
>   - `awaitUpdate()` blocks until the calling thread is interrupted or a spurious wakeup occurs. [Returns](#returns) describes spurious wakeups.
>   - `awaitUpdate(timeout)` waits for the full timeout and returns `false`, unless a spurious wakeup ends the wait early.
> - `awaitUpdate` acquires the [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock) of the table's [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) and releases it while it waits, so the [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) keeps running [update cycles](../../../conceptual/dag.md#update-graph-cycles).
> - Console commands and [Application Mode](../../../how-to-guides/application-mode.md) scripts run while holding this [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock), so a ticking table does not update while the script runs, except while `awaitUpdate` waits.
> - Code that this [UpdateGraph](../../../conceptual/dag.md#update-graph-cycles) runs during an [update cycle](../../../conceptual/dag.md#update-graph-cycles), such as a [table listener](../../../how-to-guides/table-listeners-groovy.md), cannot call `awaitUpdate`. Such a call throws an `UnsupportedOperationException`.
> - `awaitUpdate` throws an `UnsupportedOperationException` if the calling thread holds the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock).
> - `awaitUpdate` throws an `InterruptedException` if the calling thread is interrupted while it waits.

## Syntax

```
table.awaitUpdate()
table.awaitUpdate(timeout)
```

## Parameters

<ParamTable>
<Param name="timeout" type="long" optional>

The maximum time to wait, in milliseconds. If omitted, the method waits with no timeout.

</Param>
</ParamTable>

## Returns

- `awaitUpdate()` returns nothing. It returns when the table updates or enters a [failure state](../metadata/isFailed.md).
- `awaitUpdate(timeout)` returns a `boolean`: `true` if the table updates or enters a [failure state](../metadata/isFailed.md) before the timeout, or `false` if the timeout elapses first.
- Either form can return without an update after a spurious wakeup, when the waiting thread resumes without being notified of an update. In that case, `awaitUpdate(timeout)` returns `true`.

## Examples

This example calls `awaitUpdate` three times on a [time table](../../../how-to-guides/time-table.md) that ticks once per second:

- The first call has a 0-millisecond timeout, so it returns `false` without waiting for an update.
- The second call waits up to 5000 milliseconds. The [time table](../../../how-to-guides/time-table.md) ticks well within that window, so it returns `true`.
- The third call has no timeout. It returns nothing once the next tick arrives, and the example then prints a message.

```groovy ticking-table order=:log
source = timeTable("PT1S")

println(source.awaitUpdate(0))
println(source.awaitUpdate(5000))
source.awaitUpdate()
println("The table updated")
```

Because of spurious wakeups, code that waits for data calls `awaitUpdate` in a loop that rechecks the table. For an example, see [Use `awaitUpdate` to wait for data](../../../how-to-guides/initialization-and-updates.md#use-awaitupdate-to-wait-for-data).

## Related documentation

- [Multithreading: synchronization, locks, and snapshots](../../../conceptual/query-engine/engine-locking.md)
- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Create a time table](../../../how-to-guides/time-table.md)
- [Initialization and updates](../../../how-to-guides/initialization-and-updates.md)
- [Listen to ticking tables](../../../how-to-guides/table-listeners-groovy.md)
- [Application Mode](../../../how-to-guides/application-mode.md)
- [`isRefreshing`](../metadata/isRefreshing.md)
- [`isFailed`](../metadata/isFailed.md)
- [`timeTable`](../create/timeTable.md)
- [`awaitUpdate` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#awaitUpdate())
