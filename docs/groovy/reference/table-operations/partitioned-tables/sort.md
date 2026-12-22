---
title: sort
---

`sort` returns a new [partitioned table](../../../how-to-guides/partitioned-tables.md) with its constituent tables in a different order. A constituent table is one of the tables that a partitioned table holds.

It works like the table operation [`sort`](../sort/sort.md) applied to the partitioned table's underlying [`table`](./table.md), which has one row for each constituent. The rows inside each constituent are not sorted. To sort those rows, use [`sort`](../sort/sort.md) with a [`proxy`](./proxy.md) or in a [`transform`](./transform.md).

The order of the constituents determines the order of the rows that [`merge`](./merge.md) returns.

## Syntax

```groovy syntax
sort(sortColumns)
```

## Parameters

<ParamTable>
<Param name="sortColumns" type="Collection<SortColumn>">

The columns of the underlying [`table`](./table.md) to sort by, such as the key columns, as [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects. Each [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) sets a column and a sort direction.

Sorting by the constituent column, which [`constituentColumnName`](./constituentColumnName.md) names, throws an `IllegalArgumentException`.

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html) with its constituent tables in sorted order.

## Examples

The following example partitions `source` by `X`, then sorts the partitioned table by that key column in descending order. `resultUnsorted` and `resultSorted` are the underlying tables before and after the sort.

```groovy order=resultSorted,resultUnsorted,source
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

sortColumns = [
    SortColumn.desc(ColumnName.of("X"))
]

resultUnsorted = partitionedTable.table()
resultSorted = partitionedTable.sort(sortColumns).table()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentColumnName`](./constituentColumnName.md)
- [`intCol`](../create/intCol.md)
- [`merge`](./merge.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`proxy`](./proxy.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`table`](./table.md)
- [`transform`](./transform.md)
- [`SortColumn` Javadoc](/core/javadoc/io/deephaven/api/SortColumn.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#sort(java.util.Collection))
