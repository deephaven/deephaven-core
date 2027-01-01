---
title: pct
---

`agg.pct` returns an aggregation that computes the requested percentile of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one percentile for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

- **Null values:** `agg.pct` ignores null values. A group with no non-null values produces null.
- **NaN values:** by default, a `NaN` in a `float` or `double` group makes that group's result `NaN`. To ignore NaN values, set [`ignore_nan`](#parameters) to `True`.

## Syntax

```python syntax
pct(percentile: float, cols: str | Sequence[str] | None = None, average_evenly_divided: bool = False, ignore_nan: bool | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="percentile" type="float">

The percentile to calculate, as a fraction from 0.0 to 1.0, inclusive (for example, 0.68 for the 68th percentile). A value outside that range raises an error.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs the requested percentile of `X` for each group.
- `["Y = X"]` outputs the requested percentile of `X` for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the requested percentile of `X` for each group, and the requested percentile of `B` for each group, renamed to `A`.

</Param>
<Param name="average_evenly_divided" type="bool" optional>

Whether to average the two values on either side of the percentile's position. The percentile's position is `percentile * (n - 1)`, where `n` is the number of values in the group, not counting ignored null or NaN values, and positions count from 0 in ascending order. `agg.pct` does not interpolate: the result is always a value from the group, or the average of two adjacent values when `average_evenly_divided` is `True`.

- When set to `False`, the result is the value nearest the percentile's position in the sorted group, rounding up at the halfway point, with no averaging. This is the default.
- When set to `True`, the percentile's position rounds down instead of to the nearest value, and the result is the value at that position. The exception is when exactly half of the group's values fall at or below that position. Then the result is the average of that value and the next one. For example, for any percentile below 1.0, a group of two values returns their average.

The flag applies only to `int`, `long`, `float`, and `double` columns. Other column types always use the `False` behavior. For those four types, setting the flag to `True` makes the result column a `double`, or a `float` for `float` columns.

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
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.pct(percentile=0.25, cols=["X"]), agg.pct(percentile=0.75, cols=["X"])])` raises an error, because both `agg.pct` aggregations write column `X`. The example under [Examples](#examples) that computes the 68th and 99th percentiles renames both outputs to avoid this.

## Returns

An aggregation that computes the requested percentile of each input column for each group.

Each output column has the input column's type, except that an `int` or `long` column produces a `double` column when `average_evenly_divided` is `True`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.pct`

Use `agg.pct` with [`agg_by`](./aggBy.md) to compute one or more exact percentiles of some columns, or to combine percentiles with [other aggregations](../../../how-to-guides/combined-aggregations.md) in one operation. For the median, use [`agg.median`](./AggMed.md), or [`median_by`](./medianBy.md) to compute the median of every column that is not a key column. `agg.pct` does not work as one of the aggregations passed to [`rollup`](../create/rollup.md), which raises an error.

## Examples

In this example, `agg.pct` returns the 68th percentile of `Number` for each group in `X`.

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

result = source.agg_by(
    [agg.pct(percentile=0.68, cols=["PctNumber = Number"])], by=["X"]
)
```

In this example, `agg.pct` returns the 68th percentile and the 99th percentile of `Number` for each group in `X`.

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

result = source.agg_by(
    [
        agg.pct(percentile=0.68, cols=["Pct68Number = Number"]),
        agg.pct(percentile=0.99, cols=["Pct99Number = Number"]),
    ],
    by=["X"],
)
```

In this example, `agg.pct` returns the 97th percentile of `Number` for each group in `X`, alongside [`agg.median`](./AggMed.md) for comparison. The two result tables differ only in `average_evenly_divided`:

- `result_default` uses the default, `False`.
- `result_averaged` sets it to `True`, which rounds the percentile's position down.

```python order=source,result_default,result_averaged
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

result_default = source.agg_by(
    [
        agg.pct(percentile=0.97, cols=["Pct97Number = Number"]),
        agg.median(cols=["MedNumber = Number"]),
    ],
    by=["X"],
)
result_averaged = source.agg_by(
    [
        agg.pct(
            percentile=0.97, cols=["Pct97Number = Number"], average_evenly_divided=True
        ),
        agg.median(cols=["MedNumber = Number"]),
    ],
    by=["X"],
)
```

In `result_averaged`, each group's position rounds down instead of to the nearest value. Group `A` has three values, so its position is `0.97 * (3 - 1)`, or 1.94: the default rounds it up to 2 and returns 55, while `True` rounds it down to 1 and returns 50. Group `B`'s position, 2.91, gives 230 by default and 137 with `True`. Group `C` has two values, so its rounded-down position leaves exactly one value on each side, and the result is their average, 172.0, instead of 214.

The `MedNumber` column is the same in both tables, because the [`agg.median`](./AggMed.md) call does not change. By default, [`agg.median`](./AggMed.md) averages the two middle values of an even-sized group, which is the same calculation as `agg.pct(percentile=0.5, average_evenly_divided=True)`. At any percentile, `agg.pct` with `average_evenly_divided=True` averages only when the rounded-down position leaves exactly half of the group's values at or below it. At 0.5 that is every even-sized group. At 0.97 in this example, it is only group `C`.

This example demonstrates the effect of the `ignore_nan` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the 50th percentile of `Number` with `ignore_nan` set to `False`, and `IgnoreNaN` holds the 50th percentile of `Number` with `ignore_nan` set to `True`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, double_col
from deephaven.constants import NAN_DOUBLE
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "A", "A", "B", "B", "C"]),
        double_col("Number", [1.0, NAN_DOUBLE, 3.0, 4.0, 6.0, NAN_DOUBLE]),
    ]
)

result = source.agg_by(
    [
        agg.pct(percentile=0.5, cols=["KeepNaN = Number"], ignore_nan=False),
        agg.pct(percentile=0.5, cols=["IgnoreNaN = Number"], ignore_nan=True),
    ],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.median`](./AggMed.md)
- [`agg.sum_`](./AggSum.md)
- [`double_col`](../create/doubleCol.md)
- [`int_col`](../create/intCol.md)
- [`median_by`](./medianBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.pct)
