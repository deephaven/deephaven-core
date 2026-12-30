---
title: median
---

`agg.median` returns an aggregation that computes the median value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one median for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. `agg.median` does not work in [rollup tables](../../../how-to-guides/rollup-table.md).

## Syntax

```python syntax
median(cols: str | Sequence[str] | None = None, average_evenly_divided: bool = True, ignore_nan: bool | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `["X"]` outputs the median value in the `X` column for each group.
- `["Y = X"]` outputs the median value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the median value in the `X` column for each group and the median value in the `B` column, renamed to `A`.

</Param>
<Param name="average_evenly_divided" type="bool" optional>

Whether to average the two middle values when a group has an even number of values, not counting ignored null or NaN values. The default is `True`.

- When set to `True`, the aggregation averages the two middle values. `int` and `long` columns produce `double` results, and `float` and `double` columns keep their type.
- When set to `False`, the aggregation uses the higher of the two middle values, and the result keeps the column's type.

The flag affects only `int`, `long`, `float`, and `double` columns. Other column types always use the higher of the two middle values.

</Param>
<Param name="ignore_nan" type="bool | None" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `True`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `False`, a group that contains any NaN value returns NaN.
- When set to `None`, the [`AggregationProcessor.percentileIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it. The default is `None`.

A result that averages negative infinity and positive infinity is NaN even when NaN values are ignored.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.median(cols=["X"]), agg.max_(cols=["X"])])` raises an error, because both `agg.median` and the [maximum](./AggMax.md) aggregation write column `X`. The example under [Examples](#examples) that pairs `agg.median` with `agg.max_` renames both outputs to avoid this.

## Returns

An aggregation that computes the median value of each input column for each group.

- **Null values:** `agg.median` ignores null values. A group whose values are all null has a null median.
- **NaN values:** by default, a `NaN` in a `float` or `double` column makes that group's median `NaN`. To ignore NaN values, set [`ignore_nan`](#parameters) to `True`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.median`

Use `agg.median` in [`agg_by`](./aggBy.md) when the median is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. When the median is the only aggregation you need and you want it for every column that isn't a key column, use [`median_by`](./medianBy.md), which needs no aggregation object.

## Examples

In this example, `agg.median` returns the median `Number` value as grouped by `X`.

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

result = source.agg_by([agg.median(cols=["Number"])], by=["X"])
```

In this example, `agg.median` returns the median `Number` value, renamed to `Z`, as grouped by `X`.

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

result = source.agg_by([agg.median(cols=["Z = Number"])], by=["X"])
```

In this example, `agg.median` returns the median `Number` value as grouped by `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "P", "O", "N", "P", "M", "O", "P", "N"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.median(cols=["Number"])], by=["X", "Y"])
```

In this example, `agg.median` returns the median `Number` value and [`agg.max_`](./AggMax.md) returns the maximum `Number` value as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "P", "O", "N", "P", "M", "O", "P", "N"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(
    [agg.median(cols=["MedNumber = Number"]), agg.max_(cols=["MaxNumber = Number"])],
    by=["X"],
)
```

This example demonstrates the effect of the `average_evenly_divided` parameter. `result` computes the median `Number` with `average_evenly_divided` set to `False`, and `result1` computes it with the default, `True`.

```python order=source,result,result1
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "P", "O", "N", "P", "M", "O", "P", "N"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(
    [agg.median(cols=["MedNumber = Number"], average_evenly_divided=False)], by=["X"]
)
result1 = source.agg_by([agg.median(cols=["MedNumber = Number"])], by=["X"])
```

Groups `B` and `C` have an even number of values, so the two tables differ for them. For group `B` (`73`, `76`, `137`, `230`):

- `result` gives `137`, the higher of the two middle values, and `MedNumber` stays an `int` column.
- `result1` gives `106.5`, the average of `76` and `137`, and `MedNumber` is a `double` column.

Group `A` has three values, so both tables give it the middle value, `50`.

This example demonstrates the effect of the `ignore_nan` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the median `Number` with `ignore_nan` set to `False`, and `IgnoreNaN` holds the median `Number` with `ignore_nan` set to `True`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, double_col
from deephaven.constants import NAN_DOUBLE
from deephaven import agg as agg

source = new_table(
    [
        string_col("X", ["A", "A", "A", "B", "B", "C"]),
        double_col("Number", [1.0, NAN_DOUBLE, 3.0, 4.0, 6.0, NAN_DOUBLE]),
    ]
)

result = source.agg_by(
    [
        agg.median(cols=["KeepNaN = Number"], ignore_nan=False),
        agg.median(cols=["IgnoreNaN = Number"], ignore_nan=True),
    ],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create a rollup table](../../../how-to-guides/rollup-table.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`avg`](./AggAvg.md)
- [`double_col`](../create/doubleCol.md)
- [`int_col`](../create/intCol.md)
- [`max_`](./AggMax.md)
- [`median_by`](./medianBy.md)
- [`new_table`](../create/newTable.md)
- [`pct`](./AggPct.md)
- [`string_col`](../create/stringCol.md)
- [`sum_`](./AggSum.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.median)
