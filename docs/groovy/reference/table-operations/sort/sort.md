---
title: sort
slug: ./sort
---

`sort` sorts the rows of a table based on the column(s) listed in the `columnsToSortBy` argument. Given column names, `sort` sorts each column in ascending (smallest to largest) order.

`sort` also accepts a collection of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects, so one call can sort some columns in ascending order and others in descending order.

For how Deephaven orders [nulls, `NaN`](../../../how-to-guides/null-inf-nan.md), ties, and arrays, see [Sort order rules](../../../how-to-guides/sort.md#sort-order-rules).

## Syntax

```groovy syntax
table.sort(String... columnsToSortBy)
table.sort(Collection<SortColumn> columnsToSortBy)
```

## Parameters

<ParamTable>
<Param name="columnsToSortBy" type="String...">

The column(s) to sort in ascending order. The first column sets the primary order, and each later column orders only the rows whose values are equal in all earlier columns.

</Param>
<Param name="columnsToSortBy" type="Collection<SortColumn>">

A collection of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects, each created with [`SortColumn.asc`](/core/javadoc/io/deephaven/api/SortColumn.html#asc(io.deephaven.api.ColumnName)) or [`SortColumn.desc`](/core/javadoc/io/deephaven/api/SortColumn.html#desc(io.deephaven.api.ColumnName)), that give the columns and directions to sort by. The first `SortColumn` sets the primary order, and each later one orders only the rows whose values are equal in all earlier columns.

</Param>

</ParamTable>

## Returns

A new table with the rows sorted by the given columns: in ascending order for column names, or in each `SortColumn`'s direction for a collection of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects. If the source table is refreshing, the result updates as the source changes and stays sorted.

If the table was created with [`restrictSortTo`](./restrict-sort.md), sorting by a column outside the allowed set throws an error.

## Examples

In the following example, `sort` sorts the rows of `source` by the `Letter` column in ascending order.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "B", "A"),
    intCol("Number", 6, 6, 1, 3, 4, 4),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink")
)

result = source.sort("Letter")
```

In the following example, `sort` orders the rows by the `Number` column in ascending order and breaks ties by the `Letter` column in ascending order.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "B", "A"),
    intCol("Number", 6, 6, 1, 3, 4, 4),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink")
)

result = source.sort("Number", "Letter")
```

In the following example, `sort` orders the rows by the `Number` column in ascending order and breaks ties by the `Letter` column in descending order.

The example passes `sort` a list of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects. [`SortColumn.asc`](/core/javadoc/io/deephaven/api/SortColumn.html#asc(io.deephaven.api.ColumnName)) and [`SortColumn.desc`](/core/javadoc/io/deephaven/api/SortColumn.html#desc(io.deephaven.api.ColumnName)) create them. Each takes a [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html), and [`ColumnName.of`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) creates one from a column name string.

```groovy order=source,result
import io.deephaven.api.SortColumn
import io.deephaven.api.ColumnName

source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "B", "A"),
    intCol("Number", 6, 6, 1, 3, 4, 4),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink")
)

sortColumns = [
    SortColumn.asc(ColumnName.of("Number")),
    SortColumn.desc(ColumnName.of("Letter"))
]

result = source.sort(sortColumns)
```

The following example gets the same result as the previous one by chaining [`sortDescending`](./sort-descending.md) and `sort`. Passing a collection of [`SortColumn`](/core/javadoc/io/deephaven/api/SortColumn.html) objects to one `sort` call is simpler.

In a chain, the last sort becomes the primary sort key. Deephaven's sort is [stable](../../../how-to-guides/sort.md#sort-order-rules), so rows that tie on the last sort's column keep the order the earlier sort gave them. Write the lowest-priority sort first. Here, [`sortDescending`](./sort-descending.md) on `Letter` comes first and `sort` on `Number` comes last.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "B", "A"),
    intCol("Number", 6, 6, 1, 3, 4, 4),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink")
)

result = source.sortDescending("Letter").sort("Number")
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Sort table data](../../../how-to-guides/sort.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [`sortDescending`](./sort-descending.md)
- [`restrictSortTo`](./restrict-sort.md)
- [`reverse`](./reverse.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`intCol`](../create/intCol.md)
- [`sort` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sort(java.lang.String...))
- [`sort(Collection<SortColumn>)` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sort(java.util.Collection))
- [`SortColumn` Javadoc](/core/javadoc/io/deephaven/api/SortColumn.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
