---
title: "max_"
---

`agg.max_` returns an aggregation that computes the maximum value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one maximum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

- **Column types:** each input column must be numeric or hold values with a natural order (a Java `Comparable` type), such as a string or timestamp column.
- **String order:** strings compare character by character by Unicode value, the same order [`sort`](../sort/sort.md) uses, so ASCII uppercase letters come before lowercase letters.
- **Null values:** `agg.max_` ignores null values. A group whose values are all null has a null maximum.
- **NaN values:** by default, a `NaN` in a `float` or `double` column makes that group's maximum `NaN`. To ignore NaN values, set [`ignore_nan`](#parameters) to `True`.

> [!NOTE]
> The trailing underscore keeps `max_` from shadowing the Python built-in function `max`.

## Syntax

```python syntax
max_(cols: str | Sequence[str] | None = None, ignore_nan: bool | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `"X"` or `["X"]` outputs the maximum value in the `X` column for each group.
- `["Y = X"]` outputs the maximum value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the maximum value in the `X` column for each group and the maximum value in the `B` column, renamed to `A`.

</Param>
<Param name="ignore_nan" type="bool | None" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `True`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `False`, a group that contains any NaN value returns NaN.
- When set to `None`, the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it. The default is `None`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.max_(cols=["X"]), agg.last(cols=["X"])])` raises an error, because both `agg.max_` and the [last](./AggLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the maximum value of each input column for each group.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.max_`

Use `agg.max_` in [`agg_by`](./aggBy.md) when the maximum is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. When the maximum is the only aggregation you need and you want it for every column that isn't a key column, use [`max_by`](./maxBy.md), which needs no aggregation object. `agg.max_` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.max_` returns the maximum `Y` value as grouped by `X`.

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

result = source.agg_by([agg.max_(cols=["Y"])], by=["X"])
```

For a string column, the maximum is the value that sorts last, so group `A` returns `O`.

In this example, `agg.max_` returns the maximum `Y` value, renamed to `Z`, as grouped by `X`.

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

result = source.agg_by([agg.max_(cols=["Z = Y"])], by=["X"])
```

In this example, `agg.max_` returns the maximum `Y` string and maximum `Number` integer as grouped by `X`.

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

result = source.agg_by([agg.max_(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.max_` returns the maximum `Number` integer as grouped by `X` and `Y`.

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

result = source.agg_by([agg.max_(cols=["Number"])], by=["X", "Y"])
```

In this example, `agg.max_` returns the maximum `Name` and `Price` values as grouped by `X`. `Name` mixes uppercase and lowercase strings, and `Price` contains a null and a `NaN`.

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

result = source.agg_by([agg.max_(cols=["Name", "Price"])], by=["X"])
```

Lowercase `apple` sorts after uppercase `Banana`, so it is the maximum `Name` for `A`. The null `Price` is skipped, so the maximum `Price` for `A` is `1.5`. By default, a `NaN` makes the maximum `NaN`, so the maximum `Price` for `B` is `NaN`.

This example demonstrates the effect of the `ignore_nan` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the maximum `Number` with `ignore_nan` set to `False`, and `IgnoreNaN` holds the maximum `Number` with `ignore_nan` set to `True`.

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
        agg.max_(cols=["KeepNaN = Number"], ignore_nan=False),
        agg.max_(cols=["IgnoreNaN = Number"], ignore_nan=True),
    ],
    by=["X"],
)
```

In this example, `agg.max_` returns the maximum `Number` integer, and [`agg.last`](./AggLast.md) returns the last `Number` integer, as grouped by `X`.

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
    [agg.max_(cols=["MaxNumber = Number"]), agg.last(cols=["LastNumber = Number"])],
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
- [`agg.last`](./AggLast.md)
- [`agg.min_`](./AggMin.md)
- [`agg.sum_`](./AggSum.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`double_col`](../create/doubleCol.md)
- [`int_col`](../create/intCol.md)
- [`max_by`](./maxBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.max_)
