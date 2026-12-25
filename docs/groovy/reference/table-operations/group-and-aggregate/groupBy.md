---
title: groupBy
---

`groupBy` groups the rows of a table by its key columns (sometimes called grouping columns or group-by columns), which are the columns named in `groupByColumns`, and collects the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md), one row per group.

## Syntax

```groovy syntax
table.groupBy()
table.groupBy(groupByColumns...)
table.groupBy(groupByColumns)
```

## Parameters

<ParamTable>
<Param name="groupByColumns" type="String..." optional>

The column(s) by which to group data.

- No columns (`groupBy()`): groups the whole table, with the content of each column grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).
- `"X"`: outputs one row per unique value in column `X`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).
- `"X", "Y"`: outputs one row per unique combination of values in columns `X` and `Y`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).

</Param>
<Param name="groupByColumns" type="Collection<? extends ColumnName>" optional>

The column(s) by which to group data, as a collection of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- An empty collection (`[]`): groups the whole table, with the content of each column grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).
- [`[ColumnName.of("X")]`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)): outputs one row per unique value in column `X`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).
- [`[ColumnName.of("X"), ColumnName.of("Y")]`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)): outputs one row per unique combination of values in columns `X` and `Y`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).

</Param>
</ParamTable>

## Returns

A new table with one row per unique combination of values in the key columns:

- The key columns come first.
- Every non-key column contains a [vector](../../../conceptual/arrays-vs-vectors.md) of the group's values, in the order they appear in the source table.
- With no key columns, the result has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified.

## When to use `groupBy`

`groupBy` groups every non-key column into [vectors](../../../conceptual/arrays-vs-vectors.md). To group only some columns into [vectors](../../../conceptual/arrays-vs-vectors.md), or to combine grouping with other [aggregations](../../../conceptual/aggregations.md) in a single operation, use [`aggBy`](./aggBy.md) with [`AggGroup`](./AggGroup.md).

To compute a statistic per group, such as a sum or average, use a [single aggregation](../../../how-to-guides/dedicated-aggregations.md) or [`aggBy`](./aggBy.md) instead of grouping first and calculating over the vectors.

`groupBy` throws an error on a [blink table](../../../conceptual/table-types.md#unsupported-operations). To group every row a blink table has delivered, convert it with [`blinkToAppendOnly`](../create/blink-to-append-only.md) first.

## Examples

With no arguments, `groupBy` collapses the table to a single row, with each column grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.groupBy()
```

Grouping by `X` produces one row per unique `X` value, with the `Y` and `Number` values for that `X` grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.groupBy("X")
```

Grouping by `X` and `Y` produces one row per unique `X`/`Y` pair, with the `Number` values for that pair grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.groupBy("X", "Y")
```

Key columns built as a list of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects give the same result as passing the names as strings.

```groovy order=result
import io.deephaven.api.ColumnName

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.groupBy([ColumnName.of("X"), ColumnName.of("Y")])
```

## Related documentation

- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [`aggBy`](./aggBy.md)
- [`AggGroup`](./AggGroup.md)
- [`blinkToAppendOnly`](../create/blink-to-append-only.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](./partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`ungroup`](./ungroup.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`groupBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#groupBy(java.lang.String...))
