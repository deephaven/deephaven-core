---
title: uniqueKeys
---

`uniqueKeys` returns whether each combination of key values in a [partitioned table](../../../how-to-guides/partitioned-tables.md) is guaranteed to identify only one constituent table. Constituent tables are the tables that a partitioned table holds.

The value is set when the partitioned table is created. It is not computed from the data, so it can be `false` even when no keys are repeated.

## Syntax

```groovy syntax
uniqueKeys()
```

## Parameters

This method takes no parameters.

## Returns

A `boolean`:

- `true` if the keys are guaranteed to be unique. This is always the case for a partitioned table created with [`partitionBy`](../group-and-aggregate/partitionBy.md).
- `false` if there is no such guarantee. If a key is repeated, [`constituentFor`](./constituentFor.md) throws an exception for that key.

## Examples

The following example creates two partitioned tables with the same constituents, and prints `true` for the first and `false` for the second. [`partitionBy`](../group-and-aggregate/partitionBy.md) guarantees unique keys. [`PartitionedTableFactory.of`](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html#of(io.deephaven.engine.table.Table)) creates a partitioned table from an ordinary [`table`](./table.md) of tables, and does not assume that the keys are unique.

```groovy order=:log
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")
fromTable = PartitionedTableFactory.of(partitionedTable.table())

println partitionedTable.uniqueKeys()
println fromTable.uniqueKeys()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentFor`](./constituentFor.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`table`](./table.md)
- [`PartitionedTableFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#uniqueKeys())
