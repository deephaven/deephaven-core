---
title: group_by
---

`group_by` groups the rows of a table by its key columns (sometimes called grouping columns or group-by columns), which are the columns named in `by`, and collects the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md), one row per group.

## Syntax

```python syntax
table.group_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]`: groups the whole table, with the content of each column grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).
- `"X"` or `["X"]`: outputs one row per unique value in column `X`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).
- `["X", "Y"]`: outputs one row per unique combination of values in columns `X` and `Y`, with the non-key columns grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).

</Param>
</ParamTable>

## Returns

A new table with one row per unique combination of values in the key columns:

- The key columns come first.
- Every non-key column contains a [vector](../../../conceptual/arrays-vs-vectors.md) of the group's values, in the order they appear in the source table.
- With no key columns, the result has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified.

## When to use `group_by`

`group_by` groups every non-key column into [vectors](../../../conceptual/arrays-vs-vectors.md). To group only some columns into [vectors](../../../conceptual/arrays-vs-vectors.md), or to combine grouping with other [aggregations](../../../conceptual/aggregations.md) in a single operation, use [`agg_by`](./aggBy.md) with [`agg.group`](./AggGroup.md).

To compute a statistic per group, such as a sum or average, use a [single aggregation](../../../how-to-guides/dedicated-aggregations.md) or [`agg_by`](./aggBy.md) instead of grouping first and calculating over the vectors.

`group_by` raises an error on a [blink table](../../../conceptual/table-types.md#unsupported-operations). To group every row a blink table has delivered, convert it with [`blink_to_append_only`](../create/blink-to-append-only.md) first.

## Examples

With no arguments, `group_by` collapses the table to a single row, with each column grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).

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

result = source.group_by()
```

Grouping by `X` produces one row per unique `X` value, with the `Y` and `Number` values for that `X` grouped into [vectors](../../../conceptual/arrays-vs-vectors.md).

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

result = source.group_by(by=["X"])
```

Grouping by `X` and `Y` produces one row per unique `X`/`Y` pair, with the `Number` values for that pair grouped into a [vector](../../../conceptual/arrays-vs-vectors.md).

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

result = source.group_by(by=["X", "Y"])
```

## Related documentation

- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [`agg_by`](./aggBy.md)
- [`agg.group`](./AggGroup.md)
- [`blink_to_append_only`](../create/blink-to-append-only.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`partition_by`](./partitionBy.md)
- [`string_col`](../create/stringCol.md)
- [`ungroup`](./ungroup.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.group_by)
