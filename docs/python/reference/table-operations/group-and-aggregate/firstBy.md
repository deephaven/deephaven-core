---
title: first_by
---

`first_by` returns the first row for each group.

A group is each unique value, or unique combination of values, in the key columns. The key columns are the columns named in `by`, and they are sometimes called grouping columns or group-by columns.

The first row of a group is the one closest to the top of the source table:

- Which row is first depends on row order, not on values in the data such as timestamps.
- On a refreshing table, the first row is not necessarily the row that arrived first.
- On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result keeps each group's first row from the first update that included that group, even after that row leaves the table.

To get the row with the smallest value in a column instead:

- To keep every column of that row, [sort](../sort/sort.md) by the value column first, or use [`agg.sorted_first`](./AggSortedFirst.md) with [`agg_all_by`](./AggAllBy.md).
- To keep only some columns of that row, use [`agg.sorted_first`](./AggSortedFirst.md) with [`agg_by`](./aggBy.md).
- On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), use [`agg.sorted_first`](./AggSortedFirst.md), which compares all rows received since the operation started. [Sort](../sort/sort.md) orders only the rows of the current update cycle, so sorting first does not find the smallest value across updates.

Null values sort first, so a group with a null in the value column returns the row with the null.

For more on how row order decides the result, see [Find the last row for each key](../../../how-to-guides/dedicated-aggregations.md#find-the-last-row-for-each-key-with-last_by), which applies the same rules to `first_by`.

## Syntax

```
table.first_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns only the first row in the table.
- `"X"` or `["X"]` returns the first row for each unique value in column `X`.
- `["X", "Y"]` returns the first row for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the first row for each group. The key columns come first, followed by the non-key columns in source order. With no key columns, the result has a single row, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified.

## Examples

In this example, `first_by` returns the first row of the table.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.first_by()
```

In this example, `first_by` returns the first row for each unique value in column `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.first_by(by=["X"])
```

For group `A`, the result keeps the `Number` value 55 from the first `A` row, not the smaller value 20 from a later row.

In this example, `first_by` returns the first row for each unique combination of values in columns `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.first_by(by=["X", "Y"])
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.first`](./AggFirst.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`int_col`](../create/intCol.md)
- [`last_by`](./lastBy.md)
- [`new_table`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.first_by)
