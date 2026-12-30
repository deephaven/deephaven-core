---
title: table
---

`table` returns the table that underlies a [partitioned table](../../../how-to-guides/partitioned-tables.md). The underlying table is an ordinary table with one row for each constituent table. It has the key columns, if there are any, and a constituent column that holds the constituent tables. It can also have other columns if the partitioned table was created from a table that has them.

To convert the underlying table back into a partitioned table, use one of the [`PartitionedTableFactory.of`](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html#of(io.deephaven.engine.table.Table)) methods:

- `PartitionedTableFactory.of(table)` infers the key columns and the constituent column from the column types. The table must have exactly one column that holds tables, and at least one row.
- `PartitionedTableFactory.of(table, keyColumnNames, uniqueKeys, constituentColumnName, constituentDefinition, constituentChangesPermitted)` sets each property explicitly.

## Syntax

```groovy syntax
table()
```

## Parameters

This method takes no parameters.

## Returns

A `Table` with one row for each constituent table.

## Examples

The following example partitions `source` by the `X` column with [`partitionBy`](../group-and-aggregate/partitionBy.md) and gets the underlying table. It then converts the underlying table back into a partitioned table.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

result = partitionedTable.table()

roundTrip = PartitionedTableFactory.of(result)
```

`result` has three rows, one for each unique value of `X`. The `__CONSTITUENT__` column holds the constituent tables.

`PartitionedTableFactory.of(result)` treats every column that does not hold tables as a key column, and does not record that the keys are unique. As a result, [`uniqueKeys`](./uniqueKeys.md) returns `true` for `partitionedTable` and `false` for `roundTrip`.

## Related documentation

- [How to use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`uniqueKeys`](./uniqueKeys.md)
- [`PartitionedTableFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#table())
