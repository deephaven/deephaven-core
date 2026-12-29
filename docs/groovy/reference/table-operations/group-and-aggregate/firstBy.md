---
title: firstBy
---

`firstBy` returns the first row for each group.

A group is each unique value, or unique combination of values, in the key columns. The key columns are the columns named in `groupByColumns`, and they are sometimes called grouping columns or group-by columns.

The first row of a group is the one closest to the top of the source table:

- Which row is first depends on row order, not on values in the data such as timestamps.
- On a refreshing table, the first row is not necessarily the row that arrived first.
- On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result keeps each group's first row from the first update that included that group, even after that row leaves the table.

To get the row with the smallest value in a column instead:

- To keep every column of that row, [sort](../sort/sort.md) by the value column first, or use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.sortedFirst`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.lang.String...)).
- To keep only some columns of that row, use [`AggSortedFirst`](./AggSortedFirst.md) with [`aggBy`](./aggBy.md).
- On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), use [`AggSortedFirst`](./AggSortedFirst.md), which compares all rows received since the operation started. [Sort](../sort/sort.md) orders only the rows of the current update cycle, so sorting first does not find the smallest value across updates.

Null values sort first, so a group with a null in the value column returns the row with the null.

For more on how row order decides the result, see [Find the last row for each key](../../../how-to-guides/dedicated-aggregations.md#find-the-last-row-for-each-key-with-lastby), which applies the same rules to `firstBy`.

## Syntax

```
table.firstBy()
table.firstBy(String... groupByColumns)
table.firstBy(ColumnName... groupByColumns)
table.firstBy(Collection<String> groupByColumns)
```

## Parameters

Calling `firstBy` with no arguments returns only the first row in the table.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the first row for each unique value in column `X`.
- `"X", "Y"` returns the first row for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the first row for each unique value in column `X`.
- [`ColumnName.of("X"), ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the first row for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

A collection of the names of the column(s) by which to group data.

- `["X"]` returns the first row for each unique value in column `X`.
- `["X", "Y"]` returns the first row for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the first row for each group. The key columns come first, followed by the non-key columns in source order. With no key columns, the result has a single row, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified.

## Examples

In this example, `firstBy` returns the first row of the table.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.firstBy()
```

In this example, `firstBy` returns the first row for each unique value in column `X`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.firstBy("X")
```

For group `A`, the result keeps the `Number` value 55 from the first `A` row, not the smaller value 20 from a later row.

In this example, `firstBy` returns the first row for each unique combination of values in columns `X` and `Y`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.firstBy("X", "Y")
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggFirst`](./AggFirst.md)
- [`AggSortedFirst`](./AggSortedFirst.md)
- [`intCol`](../create/intCol.md)
- [`lastBy`](./lastBy.md)
- [`newTable`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`firstBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#firstBy(java.lang.String...))
