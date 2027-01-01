---
title: merge
---

`merge` combines the constituent tables of a [partitioned table](../../../how-to-guides/partitioned-tables.md) into one table. Constituent tables are the tables that a partitioned table holds.

The constituents are stacked vertically, in their order in the partitioned table. The rows of each constituent stay together and keep their order. This is the same result as passing the constituents to the [`merge`](../merge/merge.md) method for multiple tables.

## Syntax

```groovy syntax
merge()
```

## Parameters

This method takes no parameters.

## Returns

A new [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) that contains the rows of every constituent table. If the partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), the result updates as the constituents change.

## Examples

The following example partitions `source` by `X`, which has three unique values, so `partitionedTable` has three constituent tables. `result` has the same rows as `source`, grouped by constituent: first the `A` rows, then the `B` rows, then the `C` rows.

```groovy order=result,source
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

result = partitionedTable.merge()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`intCol`](../create/intCol.md)
- [`merge`](../merge/merge.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#merge())
