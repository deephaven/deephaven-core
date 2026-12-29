---
title: countBy
---

`countBy` groups the table by its key columns. The key columns are the columns named in `groupByColumns`, and they are sometimes called grouping columns or group-by columns. It returns the number of rows in each group in an output column named by `countColumnName`. With no key columns, it counts every row in the table.

## Syntax

```groovy syntax
table.countBy(String countColumnName)
table.countBy(String countColumnName, String... groupByColumns)
table.countBy(String countColumnName, ColumnName... groupByColumns)
table.countBy(String countColumnName, Collection<String> groupByColumns)
```

## Parameters

<ParamTable>
<Param name="countColumnName" type="String">

The name of the output column containing the count.

</Param>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- Omitting `groupByColumns` outputs the total count of rows in the table.
- `"X"` outputs the count of each group in column `X`.
- `"X", "Y"` outputs the count of each unique combination of values in the `X` and `Y` columns.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects. For example, [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) or [`ColumnName.of("X"), ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)).

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a collection of column names. For example, `["X"]` or `["X", "Y"]`.

</Param>
</ParamTable>

## Returns

A new table with one row for each group. It contains the key columns and a `long` count column. When no key columns are given, the table has a single row that contains only the count column, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), each count covers every row received since the operation started.

## When to use `countBy`

Use `countBy` when a row count is the only [aggregation](../../../conceptual/aggregations.md) you need. To compute a count alongside other aggregations in one operation, pass [`AggCount`](./AggCount.md) to [`aggBy`](./aggBy.md).

## Examples

The following example counts all rows in the table and stores the result in a new column, `Count`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.countBy("Count")
```

The following example counts the rows in each group of `X` and stores the result in a new column, `Count`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.countBy("Count", "X")
```

The following example counts the rows in each unique combination of `X` and `Y` and stores the result in a new column, `Count`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.countBy("Count", "X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggCount`](./AggCount.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`countBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#countBy(java.lang.String))
