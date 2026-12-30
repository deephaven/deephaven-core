---
title: weighted_avg
---

`agg.weighted_avg` returns an aggregation that computes the weighted average of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one weighted average for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. The weighted average of a column is the sum of each value multiplied by its weight, divided by the sum of the weights. A value's weight is the value of the weight column `wcol` in the same row.

The weight column and every input column must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, raises an error.

## Syntax

```python syntax
weighted_avg(wcol: str, cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="wcol" type="str">

The weight column for the calculation.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column except the key columns and the weight column `wcol`, so each of those columns must also be numeric or `char`.

- `["X"]` outputs the weighted average of values in the `X` column for each group.
- `["Y = X"]` outputs the weighted average of values in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the weighted average of values in the `X` column for each group and the weighted average of values in the `B` column for each group, renamed to `A`.

</Param>

</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.weighted_avg(wcol="W", cols=["X"]), agg.avg(cols=["X"])])` raises an error, because both `agg.weighted_avg` and the [average](./AggAvg.md) aggregation write column `X`. The example under [Examples](#examples) that computes both the weighted and the unweighted average renames both outputs to avoid this.

## Returns

An aggregation that computes the weighted average of each input column for each group.

- Each weighted-average column in the result is a `double`.
- If a value or its weight in a group is NaN or infinite, that column's weighted average for the group is NaN, even when the other one in that row is null.
- Otherwise, rows where that column's value or the weight is null are skipped. If that skips every row in a group, that column's weighted average for the group is null.
- If the weights of the remaining rows in a group add up to zero, that column's weighted average for the group is NaN or infinite.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.weighted_avg`

Use `agg.weighted_avg` in [`agg_by`](./aggBy.md) to compute weighted averages of selected columns, rename the output, or compute weighted averages alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) for the same groups. When the weighted average is the only aggregation you need and you want it for every column except the key columns and the weight column, use [`weighted_avg_by`](./weighted-avg-by.md), which needs no aggregation object. `agg.weighted_avg` also works as one of the aggregations passed to [`rollup`](../create/rollup.md). In a rollup, a parent row shows `NaN` for a column if, in one of its child groups, the positive and negative weights of the rows that are not skipped for that column add up to zero, even when the total weight of the parent row is not zero.

## Examples

In this example, `agg.weighted_avg` computes the weighted average of `Number`, weighted by `Weight` and grouped by `X`. The next two examples reuse this `source` table.

```python test-set=wavg order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
        int_col("Weight", [1, 2, 1, 3, 2, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.weighted_avg(wcol="Weight", cols=["Number"])], by=["X"])
```

In this example, `agg.weighted_avg` computes the weighted average of `Number`, weighted by `Weight`, and names the result `WAvgNumber`. `result_x` groups by `X`, and `result_x_y` groups by `X` and `Y`.

```python test-set=wavg order=result_x,result_x_y
result_x = source.agg_by(
    [agg.weighted_avg(wcol="Weight", cols=["WAvgNumber = Number"])], by=["X"]
)

result_x_y = source.agg_by(
    [agg.weighted_avg(wcol="Weight", cols=["WAvgNumber = Number"])], by=["X", "Y"]
)
```

In this example, `agg.weighted_avg` computes the weighted average of `Number`, using `Weight` as the weight column, and names the result `WAvgNumber`. [`agg.avg`](./AggAvg.md) computes the unweighted average of `Number` and names the result `Avg`. Both aggregations group by `X`.

```python test-set=wavg order=result_wavg_avg
result_wavg_avg = source.agg_by(
    [
        agg.weighted_avg(wcol="Weight", cols=["WAvgNumber = Number"]),
        agg.avg(cols=["Avg = Number"]),
    ],
    by=["X"],
)
```

Every row in group `A` has weight 1, so its weighted and unweighted averages are equal. In groups `B` and `C`, the heavier weights pull the weighted average away from the unweighted one.

In this example, `agg.weighted_avg` computes the weighted averages of `Number1` and `Number2`, using `Weight` as the weight column and grouping by `X`. The results are named `WAvgNumber1` and `WAvgNumber2`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        int_col("Weight", [1, 2, 1, 3, 2, 1, 4, 1, 2]),
        int_col("Number1", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
        int_col("Number2", [25, 14, 51, 23, 12, 15, 17, 72, 21]),
    ]
)

result = source.agg_by(
    [
        agg.weighted_avg(
            wcol="Weight", cols=["WAvgNumber1 = Number1", "WAvgNumber2 = Number2"]
        )
    ],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`avg`](./AggAvg.md)
- [`avg_by`](./avgBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`weighted_avg_by`](./weighted-avg-by.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.weighted_avg)
