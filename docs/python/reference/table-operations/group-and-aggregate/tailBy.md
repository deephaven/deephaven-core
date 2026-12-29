---
title: tail_by
---

`tail_by` returns the last `num_rows` rows for each group.

A group is each unique value, or unique combination of values, in the key columns. The key columns are the columns named in `by`, and they are sometimes called grouping columns or group-by columns.

## Syntax

```python syntax
table.tail_by(num_rows: int, by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="num_rows" type="int">

The number of rows to return for each group. Must be greater than zero.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` treats the entire table as a single group and returns its last `num_rows` rows.
- `"X"` or `["X"]` returns the last `num_rows` rows for each unique value in column `X`.
- `["X", "Y"]` returns the last `num_rows` rows for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the last `num_rows` rows of each group:

- A group with fewer than `num_rows` rows contributes all of its rows.
- Rows of the same group are adjacent. Groups appear in the order their first row appears in the source table; on a refreshing table, a group that first appears in a later update is placed after the existing groups.
- Within each group, rows keep their source order.
- The key columns come first, followed by the non-key columns in source order.
- If the source table is empty, the result has no rows.

When the source table is refreshing, the result updates as rows are added, removed, or modified, so each group always shows its current last `num_rows` rows.

Calling `tail_by` on a [blink table](../../../conceptual/table-types.md#unsupported-operations) raises an error. To keep the last rows of each group across update cycles, convert the table with [`blink_to_append_only`](../create/blink-to-append-only.md) first.

## When to use `tail_by`

Use `tail_by` to keep more than one trailing row per group. To keep exactly one row per group, use [`last_by`](./lastBy.md). To keep the last rows of the whole table without grouping, use [`tail`](../filter/tail.md).

## Examples

In this example, `tail_by` returns the last two rows for each unique value in column `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "A", "B", "A", "B", "B", "B"]),
        string_col("Y", ["M", "M", "M", "N", "M", "M", "M", "M", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.tail_by(2, by=["X"])
```

The result lists the last two `A` rows, then the last two `B` rows, rather than following the interleaved order of the source table.

In this example, `tail_by` returns the last two rows for each unique combination of values in columns `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "A", "B", "A", "B", "B", "B"]),
        string_col("Y", ["M", "M", "M", "N", "M", "M", "M", "M", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.tail_by(2, by=["X", "Y"])
```

The group where `X` is `A` and `Y` is `N` has only one row, so the result contains that one row rather than two. That group comes last because its key first appears in the fourth source row, after the first `B` row.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`blink_to_append_only`](../create/blink-to-append-only.md)
- [`head_by`](./headBy.md)
- [`int_col`](../create/intCol.md)
- [`last_by`](./lastBy.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`tail`](../filter/tail.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.tail_by)

<!-- TODO: https://github.com/deephaven/deephaven-core/issues/778 (AggHead and AggTail) -->
