---
title: std
---

`agg.std` returns an aggregation that computes the sample standard deviation of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one sample standard deviation for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

Sample standard deviation is the square root of the [Bessel-corrected sample variance](https://en.wikipedia.org/wiki/Bessel%27s_correction). When the values are independent samples from one distribution, that variance is an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance, but its square root is a biased estimator of the population standard deviation. [`std_by`](./stdBy.md#sample-standard-deviation-formula) gives the formula.

`agg.std` ignores null values:

- A group with two or more non-null values produces the sample standard deviation, unless the `float` or `double` rule below applies.
- A group with exactly one non-null value produces `NaN`, or null in a `BigInteger` or `BigDecimal` column.
- A group with no non-null values produces null.
- In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds the variance to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample standard deviation of the `BigInteger` values 1 and 2 is 0, not about 0.71. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

`agg.std` accepts input columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. An input column of any other type, such as a string, Boolean, or `Instant` column, raises an error.

## Syntax

```python syntax
std(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `"X"` or `["X"]` outputs the sample standard deviation of values in the `X` column for each group.
- `["Y = X"]` outputs the sample standard deviation of values in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the sample standard deviation of values in the `X` column and of values in the `B` column, renamed to `A`, for each group.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.std(cols=["X"]), agg.median(cols=["X"])])` raises an error, because both `agg.std` and the [median](./AggMed.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sample standard deviation of each input column for each group. Each output column is a `double`, except that a `BigInteger` or `BigDecimal` input column produces a `BigDecimal` column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.std`

Use `agg.std` with [`agg_by`](./aggBy.md) to compute the sample standard deviation of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation. To compute the sample standard deviation of every column that isn't a key column, use [`std_by`](./stdBy.md), or pass `agg.std` with no columns to [`agg_all_by`](./AggAllBy.md). `agg.std` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.std` computes the sample standard deviation of values of `Number` as grouped by `X`.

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

result = source.agg_by([agg.std(cols=["Number"])], by=["X"])
```

In this example, `agg.std` computes the sample standard deviation of values of `Number` (renamed to `Std`) as grouped by `X`.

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

result = source.agg_by([agg.std(cols=["Std = Number"])], by=["X"])
```

In this example, `agg.std` computes the sample standard deviation of values of `Number` (renamed to `Std`) as grouped by `X` and `Y`.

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

result = source.agg_by([agg.std(cols=["Std = Number"])], by=["X", "Y"])
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample standard deviation is `NaN`.

In this example, `agg.std` computes the sample standard deviation of values of `Number`, and [`agg.median`](./AggMed.md) computes the median value of `Number`, as grouped by `X`.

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
    [agg.std(cols=["Std = Number"]), agg.median(cols=["Median = Number"])], by=["X"]
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.median`](./AggMed.md)
- [`agg.sum_`](./AggSum.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`std_by`](./stdBy.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.std)
