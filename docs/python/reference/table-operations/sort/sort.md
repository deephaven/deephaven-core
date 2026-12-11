---
title: sort
slug: ./sort
---

`sort` sorts the rows of a table based on the column(s) listed in the `order_by` argument. By default, it sorts each column in ascending (smallest to largest) order.

The optional `order` argument assigns a [`SortDirection`](/core/pydoc/code/deephaven.html#deephaven.SortDirection) to each column in `order_by`, so one call can sort some columns in ascending order and others in descending order.

For how Deephaven orders [nulls, `NaN`](../../../how-to-guides/null-inf-nan.md), ties, and arrays, see [Sort order rules](../../../how-to-guides/sort.md#sort-order-rules).

## Syntax

```python syntax
table.sort(
    order_by: str | Sequence[str],
    order: SortDirection | Sequence[SortDirection] | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="order_by" type="str | Sequence[str]">

The column(s) to sort by. The first column sets the primary order, and each later column orders only the rows whose values are equal in all earlier columns.

</Param>
<Param name="order" type="SortDirection | Sequence[SortDirection] | None" optional>

The sort direction for each column in `order_by`, as [`SortDirection.ASCENDING`](/core/pydoc/code/deephaven.html#deephaven.SortDirection) or [`SortDirection.DESCENDING`](/core/pydoc/code/deephaven.html#deephaven.SortDirection). The number of directions must match the number of columns. The default is `None`, which sorts every column in ascending order.

</Param>
</ParamTable>

## Returns

A new table with the rows sorted by the `order_by` columns, in the directions given by `order`. If the source table is refreshing, the result updates as the source changes and stays sorted.

If the table was created with [`restrict_sort_to`](./restrict-sort.md), sorting by a column outside the allowed set raises an error.

## Examples

In the following example, `sort` sorts the rows of `source` by the `Letter` column in ascending order.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "A", "B", "B", "A"]),
        int_col("Number", [6, 6, 1, 3, 4, 4]),
        string_col("Color", ["red", "blue", "orange", "purple", "yellow", "pink"]),
    ]
)

result = source.sort(order_by=["Letter"])
```

In the following example, `sort` orders the rows by the `Number` column in ascending order and breaks ties by the `Letter` column in ascending order.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "A", "B", "B", "A"]),
        int_col("Number", [6, 6, 1, 3, 4, 4]),
        string_col("Color", ["red", "blue", "orange", "purple", "yellow", "pink"]),
    ]
)

result = source.sort(order_by=["Number", "Letter"])
```

In the following example, the `order` argument sets a direction for each column. `sort` orders the rows by the `Number` column in ascending order and breaks ties by the `Letter` column in descending order.

```python order=source,result
from deephaven import new_table, SortDirection
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "A", "B", "B", "A"]),
        int_col("Number", [6, 6, 1, 3, 4, 4]),
        string_col("Color", ["red", "blue", "orange", "purple", "yellow", "pink"]),
    ]
)

sort_directions = [SortDirection.ASCENDING, SortDirection.DESCENDING]

result = source.sort(order_by=["Number", "Letter"], order=sort_directions)
```

The following example gets the same result as the previous one by chaining [`sort_descending`](./sort-descending.md) and `sort`. Passing `order` to one `sort` call is simpler.

In a chain, the last sort becomes the primary sort key. Deephaven's sort is [stable](../../../how-to-guides/sort.md#sort-order-rules), so rows that tie on the last sort's column keep the order the earlier sort gave them. Write the lowest-priority sort first. Here, [`sort_descending`](./sort-descending.md) on `Letter` comes first and `sort` on `Number` comes last.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "A", "B", "B", "A"]),
        int_col("Number", [6, 6, 1, 3, 4, 4]),
        string_col("Color", ["red", "blue", "orange", "purple", "yellow", "pink"]),
    ]
)

result = source.sort_descending(order_by=["Letter"]).sort(order_by=["Number"])
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Sort table data](../../../how-to-guides/sort.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [`sort_descending`](./sort-descending.md)
- [`restrict_sort_to`](./restrict-sort.md)
- [`reverse`](./reverse.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`int_col`](../create/intCol.md)
- [`sort` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.sort)
- [`sort` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sort(java.lang.String...))
- [`SortDirection` Pydoc](/core/pydoc/code/deephaven.html#deephaven.SortDirection)
