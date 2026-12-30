---
title: "min_"
---

`agg.min_` returns an aggregator that computes the minimum value, within an aggregation group, for each input column.

> [!NOTE]
> `min` is a reserved Python keyword, so an underscore is used to maintain Python conventions.

## Syntax

```
min_(cols: str | list[str] | None = None, ignore_nan: bool | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | list[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every non-key column.

- `["X"]` will output the minimum value in the `X` column for each group.
- `["Y = X"]` will output the minimum value in the `X` column for each group and rename it to `Y`.
- `["X, A = B"]` will output the minimum value in the `X` column for each group and the minimum value in the `B` column while renaming it to `A`.

</Param>
<Param name="ignore_nan" type="bool | None" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `True`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `False`, a group that contains any NaN value returns NaN.
- When set to `None`, the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it. The default is `None`.

</Param>
</ParamTable>

> [!CAUTION]
> If an aggregation does not rename the resulting column, the aggregation column will appear in the output table, not the input column. If multiple aggregations on the same column do not rename the resulting columns, an error will result, because the aggregations are trying to create multiple columns with the same name. For example, in `table.agg_by([agg.sum_(cols=[“X”]), agg.avg(cols=["X"])`, both the sum and the average aggregators produce column `X`, which results in an error.

## Returns

An aggregator that computes the minimum value, within an aggregation group, for each input column.

## Examples

In this example, `agg.min_` returns the minimum `Y` value as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col, double_col
from deephaven import agg as agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.min_(cols=["Y"])], by=["X"])
```

In this example, `agg.min_` returns the minimum `Y` value (renamed to `Z`), as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col, double_col
from deephaven import agg as agg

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
from deephaven.column import string_col, int_col, double_col
from deephaven import agg as agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.min_(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.min_` returns the minimum `Number`, as grouped by `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col, double_col
from deephaven import agg as agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "P", "O", "N", "P", "M", "O", "P", "N"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.min_(cols=["Number"])], by=["X", "Y"])
```

In this example, `agg.min_` returns the minimum `Number`, and `agg.max_` returns the maximum `Number`, as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col, double_col
from deephaven import agg as agg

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

## Related documentation

- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg_by`](./aggBy.md)
- [`min_by`](./minBy.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMin(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.min_)
