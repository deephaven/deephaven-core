---
title: avg
---

`agg.avg` returns an aggregation that computes the average (mean) of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one average for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. `agg.avg` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Syntax

```python syntax
avg(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations, each optionally renamed with `"NewName = Source"`. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column. Every such column must have a supported type (see [Returns](#returns)), so drop other columns first.

- `["X"]` outputs the average of values in the `X` column for each group.
- `["Y = X"]` outputs the average of values in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the average of values in the `X` column for each group, and the average of values in the `B` column renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.avg(cols=["X"]), agg.sum_(cols=["X"])])` raises an error, because both `agg.avg` and the [sum](./AggSum.md) write column `X`.

## Returns

An aggregation that computes the average (mean) of each input column for each group.

The output column type depends on the input column type:

- `byte`, `short`, `int`, `long`, `char`, `float`, and `double` input columns produce a `double` output column.
- `BigInteger` and `BigDecimal` input columns produce a `BigDecimal` output column, rounded half up to the number of decimal places in the group's sum:
  - A `BigInteger` average is a whole number.
  - A `BigDecimal` average has at least as many decimal places as the group value with the most decimal places.

[`agg_by`](./aggBy.md) raises an error if an input column has any other type, such as a string, `Instant`, or `Boolean` column.

The aggregation skips null values, and a group that contains only null values produces a null result. For `float` and `double` input columns, a group that contains `NaN`, or both positive and negative infinity, produces `NaN`. Otherwise, a group that contains an infinite value produces that infinity.

On a refreshing table, each group's average updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In this example, `agg.avg` computes the average of `Number` for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.avg(cols=["Number"])], by=["X"])
```

In this example, `agg.avg` computes the average of `Number` for each group of `X` and renames the result to `Avg`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.avg(cols=["Avg = Number"])], by=["X"])
```

In this example, `agg.avg` computes the average of `Number`, and [`agg.std`](./AggStd.md) computes the sample standard deviation of `Number`, for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

agg_list = [agg.avg(cols=["AvgNumber = Number"]), agg.std(cols=["StdNumber = Number"])]

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(aggs=agg_list, by=["X"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`agg.std`](./AggStd.md)
- [`agg.sum_`](./AggSum.md)
- [`avg_by`](./avgBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.avg)
