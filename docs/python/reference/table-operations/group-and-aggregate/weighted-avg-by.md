---
title: weighted_avg_by
---

`weighted_avg_by` groups a table by the key columns (sometimes called grouping columns or group-by columns), which are the columns named in `by`, and returns one row per group. `wcol` names the weight column. Each row holds the weighted average of every column except the key columns and the weight column. The weighted average of a column is the sum of each value multiplied by its weight, divided by the sum of the weights.

- Each weighted-average column in the result is a `double`.
- For each column, `weighted_avg_by` skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's weighted average for the group is null.
- If a value or its weight in a group is NaN or infinite, that column's weighted average for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> The weight column and every column being averaged must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, raises an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.weighted_avg_by(wcol: str, by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="wcol" type="str">

The name of the weight column.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the weighted average of every column except the weight column as a single row, or no rows if the source table is empty.
- `"X"` or `["X"]` returns the weighted average of each non-key column except the weight column for each unique value in column `X`.
- `["X", "Y"]` returns the weighted average of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the weighted average of every column except the key columns and the weight column. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `weighted_avg_by`

Use `weighted_avg_by` when you need the weighted average of every column except the key columns and the weight column. To average only some columns, rename the outputs, or combine a weighted average with [other aggregations](../../../how-to-guides/combined-aggregations.md), use [`agg.weighted_avg`](./AggWAvg.md) with [`agg_by`](./aggBy.md).

## Examples

In this example, `weighted_avg_by` returns the weighted averages of the `Numbers` and `Numbers2` columns, weighted by the `Weight` column, with no key columns. `weighted_avg_by` raises an error on a string column, so the example first removes the `Letter` column with [`drop_columns`](../select/drop-columns.md).

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Letter", ["A", "B", "C", "D"]),
        int_col("Weight", [2, 4, 6, 8]),
        int_col("Numbers", [5, 10, 20, 9]),
        int_col("Numbers2", [1, 2, 3, 4]),
    ]
)

result = source.drop_columns("Letter").weighted_avg_by("Weight")
```

The result has one row. `Numbers` is 12.1: the weighted sum 242 divided by the sum of the weights, 20. `Numbers2` is 3.0: the weighted sum 60 divided by 20.

In this example, `weighted_avg_by` returns the weighted average of the `Numbers` column, weighted by the `Weight` column and grouped by the `X` column.

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col

source = new_table(
    [
        int_col("Weight", [2, 4, 6, 8]),
        int_col("Numbers", [5, 10, 20, 9]),
        int_col("X", [1, 1, 2, 2]),
    ]
)

result = source.weighted_avg_by(wcol="Weight", by="X")
```

The result has one row per value of `X`. `Numbers` is about 8.33 for `X` = 1 (50 divided by 6) and about 13.71 for `X` = 2 (192 divided by 14).

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`weighted_sum_by`](./weighted-sum-by.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.weighted_avg_by)
