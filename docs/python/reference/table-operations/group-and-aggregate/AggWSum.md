---
title: weighted_sum
---

`agg.weighted_sum` returns an aggregation that computes the weighted sum of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one weighted sum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. The weighted sum of a column is the sum of each value multiplied by its weight, which is the value of the weight column `wcol` in the same row.

## Syntax

```python syntax
weighted_sum(wcol: str, cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="wcol" type="str">

The weight column for the calculation. It must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, raises an error.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. The source columns must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type raises an error. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column except the key columns and the weight column `wcol`.

- `["X"]` outputs the weighted sum of values in the `X` column for each group.
- `["Y = X"]` outputs the weighted sum of values in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the weighted sum of values in the `X` column for each group and the weighted sum of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.weighted_sum(wcol="W", cols=["X"]), agg.sum_(cols=["X"])])` raises an error, because both `agg.weighted_sum` and the [sum](./AggSum.md) aggregation write column `X`. The example under [Examples](#examples) that computes both the weighted and the plain sum renames both outputs to avoid this.

## Returns

An aggregation that computes the weighted sum of each input column for each group. The result column types depend on the types of the weight column and the input column:

- If the weight column is a floating-point type, all result columns are `double`.
- If the weight column is an integral type (including `char`), integral and `char` input columns produce `long` results and floating-point input columns produce `double` results.

The aggregation handles nulls and special values separately for each input column:

- It skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's result for the group is null.
- If a value or its weight in a group is NaN or infinite, that column's result for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> If the weight column and an input column are both integral, the aggregation does not skip a null in a `byte`, `short`, `int`, or `char` column, and the weighted sum for that group is wrong. To skip those nulls, convert the columns to `long` or `double` first with [`update`](../select/update.md), for example `update(["Weight = (long) Weight", "Number = (long) Number"])`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.weighted_sum`

Use `agg.weighted_sum` in [`agg_by`](./aggBy.md) to compute weighted sums of selected columns, rename the output, or compute weighted sums alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) for the same groups. When the weighted sum is the only aggregation you need and you want it for every column except the key columns and the weight column, use [`weighted_sum_by`](./weighted-sum-by.md), which needs no aggregation object. `agg.weighted_sum` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.weighted_sum` computes the weighted sum of `Number`, weighted by `Weight`, for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
        int_col("Weight", [1, 2, 1, 3, 2, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.weighted_sum(wcol="Weight", cols=["Number"])], by=["X"])
```

The result has one row per value of `X`. For `A`, the weighted sum of `Number` is 55 × 1 + 20 × 1 + 50 × 1 = 125. `Number` is a `long` column in the result, because the weight and the input are `int` columns.

In this example, `agg.weighted_sum` computes the weighted sum of `Number`, weighted by `Weight`, for each group of `X`, and renames the result to `WSumNumber`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
        int_col("Weight", [1, 2, 1, 3, 2, 1, 4, 1, 2]),
    ]
)

result = source.agg_by(
    [agg.weighted_sum(wcol="Weight", cols=["WSumNumber = Number"])], by=["X"]
)
```

The result is the same as in the first example, except that the weighted-sum column is named `WSumNumber` instead of `Number`.

In this example, a single [`agg_by`](./aggBy.md) call combines `agg.weighted_sum` with [`agg.sum_`](./AggSum.md) to compute both the weighted sum (`WSumNumber`) and the plain sum (`Sum`) of `Number` for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
        int_col("Weight", [1, 2, 1, 3, 2, 1, 4, 1, 2]),
    ]
)

result = source.agg_by(
    [
        agg.weighted_sum(wcol="Weight", cols=["WSumNumber = Number"]),
        agg.sum_(cols=["Sum = Number"]),
    ],
    by=["X"],
)
```

For `A`, `WSumNumber` is 125, the same as in the first example. `Sum` is 55 + 20 + 50 = 125. The two values match because every weight in group `A` is 1. For `B`, `WSumNumber` is 76 × 2 + 230 × 2 + 73 × 4 + 137 × 1 = 1041, and `Sum` is 76 + 230 + 73 + 137 = 516.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.sum_`](./AggSum.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`sum_by`](./sumBy.md)
- [`update`](../select/update.md)
- [`weighted_sum_by`](./weighted-sum-by.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.weighted_sum)
