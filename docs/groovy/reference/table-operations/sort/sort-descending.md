---
title: sortDescending
---

`sortDescending` sorts the rows of a table in descending (largest to smallest) order by the column(s) in the `columnsToSortBy` argument.

Every column in `columnsToSortBy` is sorted in descending order. To sort some columns in ascending order and others in descending order, pass [`sort`](./sort.md) a collection of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects.

For how Deephaven orders [nulls, `NaN`](../../../how-to-guides/null-inf-nan.md), ties, and arrays, see [Sort order rules](../../../how-to-guides/sort.md#sort-order-rules).

## Syntax

```groovy syntax
table.sortDescending(String... columnsToSortBy)
```

## Parameters

<ParamTable>
<Param name="columnsToSortBy" type="String...">

The column(s) used for sorting. The first column sets the primary order, and each later column orders only the rows whose values are equal in all earlier columns.

</Param>
</ParamTable>

## Returns

A new table with rows sorted in descending order by the `columnsToSortBy` column(s). If the source table is refreshing, the result updates as the source changes and stays sorted.

If the table was created with [`restrictSortTo`](./restrict-sort.md), sorting by a column outside the allowed set throws an error.

## Examples

In the following example, `sortDescending` sorts the rows of `source` by the `Letter` column in descending order.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D"),
    intCol("Number", 6, 2, 1, 3, 4, 5)
)

result = source.sortDescending("Letter")
```

In the following example, `sortDescending` sorts the table by `Letter` in descending order, _then_ sorts rows with the same `Letter` by `Number` in descending order.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "B", "A"),
    intCol("Number", 6, 2, 1, 3, 4, 5),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink")
)

result = source.sortDescending("Letter", "Number")
```

In `result`, the `B` rows come first, ordered by `Number` as 4, 3, 2, followed by the `A` rows as 6, 5, 1.

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Sort table data](../../../how-to-guides/sort.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`intCol`](../create/intCol.md)
- [`sort`](./sort.md)
- [`reverse`](./reverse.md)
- [`restrictSortTo`](./restrict-sort.md)
- [`sortDescending` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sortDescending(java.lang.String...))
- [`SortColumn` Javadoc](/core/javadoc/io/deephaven/api/SortColumn.html)
