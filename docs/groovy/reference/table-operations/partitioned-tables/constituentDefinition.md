---
title: constituentDefinition
---

`constituentDefinition` returns the table definition of the constituent tables in a [partitioned table](../../../how-to-guides/partitioned-tables.md). Constituent tables are the tables that a partitioned table holds. Every constituent has the same number of columns as this definition, with the same names and data types. The column order can differ between constituents.

## Syntax

```groovy syntax
constituentDefinition()
```

## Parameters

This method takes no parameters.

## Returns

The [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) of the constituent tables.

## Examples

The following example partitions a table with [`partitionBy`](../group-and-aggregate/partitionBy.md) and prints the name and data type of each column in the constituent tables. The key column, `X`, is included.

```groovy order=:log
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

partitionedTable.constituentDefinition().getColumns().each { col ->
    println "${col.getName()}: ${col.getDataType().getSimpleName()}"
}
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`TableDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#constituentDefinition())
