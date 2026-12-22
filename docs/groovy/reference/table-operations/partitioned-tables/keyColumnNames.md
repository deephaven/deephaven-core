---
title: keyColumnNames
---

`keyColumnNames` returns the names of the key columns of a [partitioned table](../../../how-to-guides/partitioned-tables.md). The values in the key columns identify each constituent table, which is one of the tables that the partitioned table holds. For a partitioned table created with [`partitionBy`](../group-and-aggregate/partitionBy.md), the key columns are the columns passed to [`partitionBy`](../group-and-aggregate/partitionBy.md).

## Syntax

```groovy syntax
keyColumnNames()
```

## Parameters

This method takes no parameters.

## Returns

The key column names, as a `Set<String>`. The set keeps the names in key column order, which is the order that [`constituentFor`](./constituentFor.md) expects key values in. If the partitioned table has no key columns, the set is empty.

## Examples

The following example partitions a table by two columns and prints the key column names, `[X, Y]`.

```groovy order=:log
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X", "Y")

println partitionedTable.keyColumnNames()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentFor`](./constituentFor.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#keyColumnNames())
