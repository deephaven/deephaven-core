---
title: snapshot
slug: ./snapshot
---

`snapshot` produces a [static](../../../conceptual/table-types.md#static-tables), in-memory copy of a source table. The copy holds the rows that the source table has when `snapshot` runs, and it does not change when the source table updates.

## When to use

Use `snapshot` for a one-time copy of a table at a single moment. To take a new snapshot each time another table updates, use [`snapshotWhen`](./snapshot-when.md). That other table is called the trigger table. The trigger table is often a [time table](../../../how-to-guides/time-table.md), which adds a row on a fixed interval.

## Syntax

```groovy syntax
source.snapshot()
```

A [`PartitionedTable.Proxy`](../partitioned-tables/proxy.md) also has a `snapshot` method that takes no arguments.

## Parameters

This method takes no arguments.

## Returns

A [static](../../../conceptual/table-types.md#static-tables) copy of the source table. When called on a [`PartitionedTable.Proxy`](../partitioned-tables/proxy.md), `snapshot` returns a new `PartitionedTable.Proxy`. Each constituent of the result is a static copy of the matching constituent, taken when that constituent first appears. If the underlying partitioned table is refreshing, the result can still gain and lose constituents.

## Examples

In the following example, [`timeTable`](../create/timeTable.md) creates a `source` table that adds a row every second.

```groovy test-set=1 ticking-table order=null
source = timeTable("PT1S")
```

Wait a few seconds, then run the following code separately to take a snapshot. If both blocks run as one, `snapshot` usually runs before `source` adds its first row, so `result` is empty.

```groovy test-set=1 order=null
result = source.snapshot()
```

`result` keeps the rows that `source` had when `snapshot` ran, while `source` continues to add rows:

![A user navigates between the ticking `source` table and the `result` snapshot](../../../assets/reference/table-operations/snapshot.gif)

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Create a time table](../../../how-to-guides/time-table.md)
- [How to capture the history of ticking tables](../../../how-to-guides/capture-table-history.md)
- [How to reduce the update frequency of ticking tables](../../../how-to-guides/performance/reduce-update-frequency.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`snapshotWhen`](./snapshot-when.md)
- [`timeTable`](../create/timeTable.md)
- [`proxy`](../partitioned-tables/proxy.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#snapshot())
