---
title: weighted_sum_by
---

`weighted_sum_by` groups a table by the key columns — the columns named in `by`, sometimes called grouping columns or group-by columns — and returns one row per group. `wcol` names the weight column. Each row holds the weighted sum of every column except the key columns and the weight column. The weighted sum of a column is the sum of each value multiplied by its weight.

- For each column, `weighted_sum_by` skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's result for the group is null.
- There is an exception to skipping nulls: when the weight column and a summed column are both integral, a null in a `byte`, `short`, `int`, or `char` column is not skipped and produces a wrong sum. To skip those nulls, convert the columns to `long` or `double` first with [`update`](../select/update.md), for example `update(["W = (long) W", "V = (long) V"])`.
- If a value or its weight in a group is NaN or infinite, that column's result for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> The weight column and every column being summed must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, raises an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.weighted_sum_by(wcol: str, by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="wcol" type="str">

The name of the weight column.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the weighted sum of every column except the weight column as a single row, or no rows if the source table is empty.
- `"X"` or `["X"]` returns the weighted sum of each non-key column except the weight column for each unique value in column `X`.
- `["X", "Y"]` returns the weighted sum of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the weighted sum of every column except the key columns and the weight column. The result column types depend on the types of the weight column and the summed column:

- If the weight column is a floating-point type, all result columns are `double`.
- If the weight column is an integral type (including `char`), integral and `char` input columns produce `long` results and floating-point input columns produce `double` results.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `weighted_sum_by`

Use `weighted_sum_by` when you need the weighted sum of every column except the key columns and the weight column. To sum only some columns, rename the outputs, or combine a weighted sum with [other aggregations](../../../how-to-guides/combined-aggregations.md), use [`agg.weighted_sum`](./AggWSum.md) with [`agg_by`](./aggBy.md).

## Examples

In this example, `weighted_sum_by` returns the weighted sums of the `Numbers` and `Numbers2` columns, weighted by the `Weight` column, with no key columns. `weighted_sum_by` raises an error on a string column, so the example first removes the `Letter` column with [`drop_columns`](../select/drop-columns.md).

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

result = source.drop_columns("Letter").weighted_sum_by("Weight")
```

The result has one row with the columns `Numbers` and `Numbers2`. The result does not include the weight column `Weight`. The weighted sum of `Numbers` is 2 × 5 + 4 × 10 + 6 × 20 + 8 × 9 = 242, and the weighted sum of `Numbers2` is 2 × 1 + 4 × 2 + 6 × 3 + 8 × 4 = 60. Both result columns are `long`, because the weight and the inputs are `int` columns.

In this example, `weighted_sum_by` returns the weighted sum of the `Numbers` column, weighted by the `Weight` column and grouped by the `X` column.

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

result = source.weighted_sum_by(wcol="Weight", by="X")
```

The result has one row per value of `X`. The weighted sum of `Numbers` is 2 × 5 + 4 × 10 = 50 for `X` = 1 and 6 × 20 + 8 × 9 = 192 for `X` = 2.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.weighted_sum`](./AggWSum.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`weighted_avg_by`](./weighted-avg-by.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.weighted_sum_by)
