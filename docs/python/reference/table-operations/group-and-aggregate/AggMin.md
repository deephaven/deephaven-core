---
title: "min_"
---

`agg.min_` returns an aggregation that computes the minimum value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one minimum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

- **Column types:** each input column must be numeric or hold values with a natural order (a Java `Comparable` type), such as a string or timestamp column.
- **String order:** strings compare character by character by Unicode value, the same order [`sort`](../sort/sort.md) uses, so ASCII uppercase letters come before lowercase letters.
- **Null values:** `agg.min_` ignores null values. A group whose values are all null has a null minimum.
- **NaN values:** by default, a `NaN` in a `float` or `double` column makes that group's minimum `NaN`. To ignore NaN values, set [`ignore_nan`](#parameters) to `True`.

> [!NOTE]
> The trailing underscore keeps `min_` from shadowing the Python built-in function `min`.

## Syntax

```python syntax
min_(cols: str | Sequence[str] | None = None, ignore_nan: bool | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The input column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `"X"` or `["X"]` outputs the minimum value in the `X` column for each group.
- `["Y = X"]` outputs the minimum value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs, for each group, the minimum value in the `X` column and the minimum value in the `B` column renamed to `A`.

</Param>
<Param name="ignore_nan" type="bool | None" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `True`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `False`, a group that contains any NaN value returns NaN.
- When set to `None`, the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it. The default is `None`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.min_(cols=["X"]), agg.max_(cols=["X"])])` raises an error, because both `agg.min_` and the [maximum](./AggMax.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the minimum value of each input column for each group.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.min_`

Use `agg.min_` in [`agg_by`](./aggBy.md) when the minimum is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. When the minimum is the only aggregation you need and you want it for every column that isn't a key column, use [`min_by`](./minBy.md), which needs no aggregation object. `agg.min_` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.min_` returns the minimum `Y` value as grouped by `X`.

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

result = source.agg_by([agg.min_(cols=["Y"])], by=["X"])
```

In this example, `agg.min_` returns the minimum `Y` value as grouped by `X` and renames it to `Z`.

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

result = source.agg_by([agg.min_(cols=["Z = Y"])], by=["X"])
```

In this example, `agg.min_` returns the minimum `Y` string and minimum `Number` integer as grouped by `X`.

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

result = source.agg_by([agg.min_(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.min_` returns the minimum `Number` as grouped by `X` and `Y`.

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

result = source.agg_by([agg.min_(cols=["Number"])], by=["X", "Y"])
```

In this example, `agg.min_` returns the minimum `Name` and `Price` values as grouped by `X`. `Name` mixes uppercase and lowercase strings, and `Price` contains a null and a `NaN`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, double_col
from deephaven.constants import NULL_DOUBLE
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "A", "B", "B", "C", "C"]),
        string_col("Name", ["apple", "Banana", "cherry", "Date", "egg", "Fig"]),
        double_col("Price", [1.5, NULL_DOUBLE, 2.0, float("nan"), 3.0, 0.5]),
    ]
)

result = source.agg_by([agg.min_(cols=["Name", "Price"])], by=["X"])
```

Uppercase `Banana` sorts before lowercase `apple`, so it is the minimum `Name` for `A`. The null `Price` is skipped, so the minimum `Price` for `A` is `1.5`. By default, a `NaN` makes the minimum `NaN`, so the minimum `Price` for `B` is `NaN`.

This example demonstrates the effect of the `ignore_nan` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the minimum `Number` with `ignore_nan` set to `False`, and `IgnoreNaN` holds the minimum `Number` with `ignore_nan` set to `True`.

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
        agg.min_(cols=["KeepNaN = Number"], ignore_nan=False),
        agg.min_(cols=["IgnoreNaN = Number"], ignore_nan=True),
    ],
    by=["X"],
)
```

In this example, `agg.min_` returns the minimum `Number`, and [`agg.max_`](./AggMax.md) returns the maximum `Number`, as grouped by `X`.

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
    [agg.min_(cols=["MinNumber = Number"]), agg.max_(cols=["MaxNumber = Number"])],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.max_`](./AggMax.md)
- [`agg.sum_`](./AggSum.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`double_col`](../create/doubleCol.md)
- [`int_col`](../create/intCol.md)
- [`min_by`](./minBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.min_)
