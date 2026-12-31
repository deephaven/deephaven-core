---
title: abs_sum
---

`agg.abs_sum` returns an aggregation that computes the sum of absolute values of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one result for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
abs_sum(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs the sum of absolute values in the `X` column for each group.
- `["Y = X"]` outputs the sum of absolute values in the `X` column for each group, in an output column named `Y`.
- `["X", "A = B"]` outputs the sum of absolute values in the `X` column for each group and the sum of absolute values in the `B` column, renamed to `A`.

A single string, such as `"X"`, works the same as a one-item list.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.abs_sum(cols=["X"]), agg.sum_(cols=["X"])])` raises an error, because both `agg.abs_sum` and the [sum](./AggSum.md) write column `X`.

## Returns

An aggregation that computes the sum of absolute values of each input column, once for each group.

The output column type depends on the input column type:

- `byte`, `short`, `int`, `long`, and `char` input columns produce a `long` output column.
- `float` and `Float` input columns produce a `float` output column, and `double` and `Double` input columns produce a `double` output column.
- `BigInteger` and `BigDecimal` input columns produce an output column of the same type.
- `Boolean` input columns produce a `long` output column that counts the `true` values.
- An input column of any other type raises an error.

The sum excludes null values. A group that contains only null values produces a null result. For `float` and `double` input columns, a group that contains a NaN value produces NaN, and a group that contains an infinite value but no NaN produces positive infinity.

## When to use `agg.abs_sum`

Use `agg.abs_sum` to compute the sum of absolute values alongside [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`agg_by`](./aggBy.md) call. When the sum of absolute values is the only aggregation you need and you want it for every column that is not a key column, use [`abs_sum_by`](./AbsSumBy.md), which needs no aggregation object.

`agg.abs_sum` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.abs_sum` returns the sum of absolute values of the `X` column (renamed to `AbsSumX`), grouped by `Letter`.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(["X = i - 12", "Letter = (X % 2 == 0) ? `A` : `B`"])

result = source.agg_by([agg.abs_sum(cols=["AbsSumX = X"])], by=["Letter"])
```

To group by more than one column, pass several key columns in the `by` argument of [`agg_by`](./aggBy.md). In this example, `agg.abs_sum` returns the sum of absolute values of the `Number` column (renamed to `AbsSumNumber`) for each combination of the `X` and `Y` key columns.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "P", "O", "N", "P", "M", "O", "P", "N"]),
        int_col("Number", [-55, -76, 20, -130, -230, 50, -73, -137, 214]),
    ]
)

result = source.agg_by([agg.abs_sum(cols=["AbsSumNumber = Number"])], by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`abs_sum_by`](./AbsSumBy.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`avg`](./AggAvg.md)
- [`empty_table`](../create/emptyTable.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`sum_`](./AggSum.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.abs_sum)
