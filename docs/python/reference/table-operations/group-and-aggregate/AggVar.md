---
title: var
---

`agg.var` returns an aggregation that computes the sample variance of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one sample variance for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

`agg.var` applies [Bessel's correction](https://en.wikipedia.org/wiki/Bessel%27s_correction) when it calculates the sample variance. When the values are independent samples from the same distribution, the Bessel-corrected sample variance is an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance. See [`var_by`](./varBy.md#sample-variance-formula) for the formula.

`agg.var` ignores null values:

- A group with two or more non-null values produces the sample variance, unless the `float` or `double` rule below applies.
- A group with exactly one non-null value produces `NaN`, or null in a `BigInteger` or `BigDecimal` column.
- A group with no non-null values produces null.
- In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds the variance to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample variance of the `BigInteger` values 1 and 2 is 0, not 0.5. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

`agg.var` accepts input columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. An input column of any other type, such as a string, Boolean, or `Instant` column, raises an error.

## Syntax

```python syntax
var(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `"X"` or `["X"]` outputs the sample variance of values in the `X` column for each group.
- `["Y = X"]` outputs the sample variance of values in the `X` column for each group, renamed to `Y`.
- `["X", "A = B"]` outputs the sample variance of values in the `X` column for each group and the sample variance of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.var(cols=["X"]), agg.median(cols=["X"])])` raises an error, because both `agg.var` and the [median](./AggMed.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sample variance of each input column for each group. Each output column is a `double`, except that a `BigInteger` or `BigDecimal` input column produces a `BigDecimal` column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.var`

Use `agg.var` with [`agg_by`](./aggBy.md) to compute the sample variance of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation. To compute the sample variance of every column that isn't a key column, use [`var_by`](./varBy.md), or pass `agg.var` with no columns to [`agg_all_by`](./AggAllBy.md). `agg.var` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.var` computes the sample variance of `Number` for each value of `X`.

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

result = source.agg_by([agg.var(cols=["Number"])], by=["X"])
```

In this example, `agg.var` computes the sample variance of `Number` for each value of `X` and names the result `VarNumber`.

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

result = source.agg_by([agg.var(cols=["VarNumber = Number"])], by=["X"])
```

In this example, `agg.var` computes the sample variance of `Number` for each combination of `X` and `Y` and names the result `VarNumber`.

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

result = source.agg_by([agg.var(cols=["VarNumber = Number"])], by=["X", "Y"])
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample variance is `NaN`.

In this example, `agg.var` computes the sample variance of `Number` and names the result `VarNumber`. [`agg.median`](./AggMed.md) computes the median of `Number` and names the result `MedNumber`. [`agg_by`](./aggBy.md) applies both aggregations to the groups formed by `X`.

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
    [agg.var(cols=["VarNumber = Number"]), agg.median(cols=["MedNumber = Number"])],
    by=["X"],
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
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`var_by`](./varBy.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.var)
