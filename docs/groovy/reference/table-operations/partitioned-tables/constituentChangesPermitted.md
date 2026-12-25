---
title: constituentChangesPermitted
---

`constituentChangesPermitted` returns whether the set of constituent tables in a [partitioned table](../../../how-to-guides/partitioned-tables.md) can change. Constituent tables are the tables that a partitioned table holds. The set changes when the partitioned table's underlying [`table`](./table.md) adds or removes a row, or replaces the table in a row. When this method returns `false`, rows in the underlying table also cannot shift to new positions.

This method does not describe the data inside the constituent tables. When it returns `false`, the data in the constituent tables can still change. If any constituent table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), the underlying [`table`](./table.md) is refreshing too.

## Syntax

```groovy syntax
constituentChangesPermitted()
```

## Parameters

This method takes no parameters.

## Returns

A `boolean`:

- `true` if the set of constituent tables can change. For a partitioned table created with [`partitionBy`](../group-and-aggregate/partitionBy.md), this is the case when the source table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), because new key values add constituents.
- `false` if the set of constituent tables cannot change. This is always the case when the underlying [`table`](./table.md) is static.

## Examples

The following example partitions a static table and a refreshing table. It prints `false` for the static table and `true` for the refreshing table.

```groovy ticking-table order=:log
staticSource = emptyTable(10).update("X = i % 2")
tickingSource = timeTable("PT1s").update("X = ii % 2")

println staticSource.partitionBy("X").constituentChangesPermitted()
println tickingSource.partitionBy("X").constituentChangesPermitted()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`emptyTable`](../create/emptyTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`table`](./table.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#constituentChangesPermitted())
