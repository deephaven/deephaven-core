---
title: sort_descending
---

`sort_descending` sorts the rows of a table in descending (largest to smallest) order by the column(s) in the `order_by` argument.

Every column in `order_by` is sorted in descending order. To sort some columns in ascending order and others in descending order, pass [`sort`](./sort.md) a list of [`SortDirection`](/core/pydoc/code/deephaven.html#deephaven.SortDirection) values in its `order` argument.

For how Deephaven orders [nulls, `NaN`](../../../how-to-guides/null-inf-nan.md), ties, and arrays, see [Sort order rules](../../../how-to-guides/sort.md#sort-order-rules).

## Syntax

```python syntax
table.sort_descending(order_by: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="order_by" type="str | Sequence[str]">

The column(s) used for sorting. The first column sets the primary order, and each later column orders only the rows whose values are equal in all earlier columns.

</Param>
</ParamTable>

## Returns

A new table with rows sorted in descending order by the `order_by` column(s). If the source table is refreshing, the result updates as the source changes and stays sorted.

If the table was created with [`restrict_sort_to`](./restrict-sort.md), sorting by a column outside the allowed set raises an error.

## Examples

In the following example, `sort_descending` sorts the rows of `source` by the `Letter` column in descending order.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D"]),
        int_col("Number", [6, 2, 1, 3, 4, 5]),
    ]
)

result = source.sort_descending(order_by=["Letter"])
```

In the following example, `sort_descending` sorts the table by `Letter` in descending order, _then_ sorts rows with the same `Letter` by `Number` in descending order.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "A", "B", "B", "A"]),
        int_col("Number", [6, 2, 1, 3, 4, 5]),
        string_col("Color", ["red", "blue", "orange", "purple", "yellow", "pink"]),
    ]
)

result = source.sort_descending(order_by=["Letter", "Number"])
```

In `result`, the `B` rows come first, ordered by `Number` as 4, 3, 2, followed by the `A` rows as 6, 5, 1.

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Sort table data](../../../how-to-guides/sort.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`int_col`](../create/intCol.md)
- [`sort`](./sort.md)
- [`reverse`](./reverse.md)
- [`restrict_sort_to`](./restrict-sort.md)
- [`sort_descending` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.sort_descending)
- [`sortDescending` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sortDescending(java.lang.String...))
- [`SortDirection` Pydoc](/core/pydoc/code/deephaven.html#deephaven.SortDirection)
