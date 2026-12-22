---
title: constituentColumnName
---

`constituentColumnName` returns the name of the constituent column of a [partitioned table](../../../how-to-guides/partitioned-tables.md). The constituent column is the column of the underlying [`table`](./table.md) that holds the constituent tables. To get the names of the columns that identify each constituent, use [`keyColumnNames`](./keyColumnNames.md).

## Syntax

```groovy syntax
constituentColumnName()
```

## Parameters

This method takes no parameters.

## Returns

The name of the constituent column, as a `String`. It is `__CONSTITUENT__` for partitioned tables created with [`partitionBy`](../group-and-aggregate/partitionBy.md) or [`PartitionedTableFactory.ofTables`](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html#ofTables(io.deephaven.engine.table.Table...)). Partitioned tables created another way can use a different name.

## Examples

The following example partitions a table with [`partitionBy`](../group-and-aggregate/partitionBy.md) and prints the name of the constituent column, `__CONSTITUENT__`.

```groovy order=:log
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

println partitionedTable.constituentColumnName()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`intCol`](../create/intCol.md)
- [`keyColumnNames`](./keyColumnNames.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`table`](./table.md)
- [`PartitionedTableFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#constituentColumnName())
