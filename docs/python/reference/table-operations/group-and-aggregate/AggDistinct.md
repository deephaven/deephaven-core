---
title: distinct
---

`agg.distinct` returns an aggregation that collects the distinct values of each input column into [vectors](../../../conceptual/arrays-vs-vectors.md). Pass the aggregation to [`agg_by`](./aggBy.md), which produces one vector per input column for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
distinct(cols: str | Sequence[str] | None = None, include_nulls: bool = False) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs the distinct values in the `X` column for each group.
- `["Y = X"]` outputs the distinct values in the `X` column for each group to an output column named `Y`.
- `["X", "A = B"]` outputs the distinct values in the `X` column for each group, and the distinct values in the `B` column, renamed to `A`.

</Param>
<Param name="include_nulls" type="bool" optional>

If `True`, [null values](../../query-language/types/nulls.md) appear in the output vectors as one distinct value, and so do [NaN](../../query-language/types/NaNs.md) values in floating-point columns. If `False`, the aggregation ignores null and NaN values. Default is `False`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.distinct(cols=["X"]), agg.count_distinct(cols=["X"])])` raises an error, because both `agg.distinct` and the [distinct count](./AggCountDistinct.md) write column `X`.

## Returns

An aggregation that collects the distinct values of each input column into a vector for each group. Each vector holds its group's distinct values in ascending order.

## Examples

In this example, `agg.distinct` collects the distinct values of `Number` for each group in `X`:

- `result_no_nulls` uses the default `include_nulls=False`, so the output [vectors](../../../conceptual/arrays-vs-vectors.md) omit the [null values](../../query-language/types/nulls.md) in `Number`.
- `result_with_nulls` sets `include_nulls=True`, so the [null values](../../query-language/types/nulls.md) in `Number` appear in the output [vectors](../../../conceptual/arrays-vs-vectors.md).
- `result_renamed` renames the output column to `DistinctNumbers`. It uses the default `include_nulls=False`, so its vectors omit [null values](../../query-language/types/nulls.md).

```python order=source,result_no_nulls,result_with_nulls,result_renamed
from deephaven import agg, new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "A"]),
        int_col("Number", [55, 76, 55, NULL_INT, 230, 50, 76, NULL_INT, 333]),
    ]
)

result_no_nulls = source.agg_by([agg.distinct(cols=["Number"])], by=["X"])
result_with_nulls = source.agg_by(
    [agg.distinct(cols=["Number"], include_nulls=True)], by=["X"]
)
result_renamed = source.agg_by(
    [agg.distinct(cols=["DistinctNumbers = Number"])], by=["X"]
)
```

Group `C` contains only a null value, so in `result_no_nulls` and `result_renamed` its cell is null rather than an empty vector. In `result_with_nulls`, the vector holds that null value.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs. vectors](../../../conceptual/arrays-vs-vectors.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Nulls](../../query-language/types/nulls.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`avg`](./AggAvg.md)
- [`count_distinct`](./AggCountDistinct.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`sum_`](./AggSum.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.distinct)
