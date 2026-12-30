---
title: AggStd
---

`AggStd` returns an aggregation that computes the sample standard deviation of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one sample standard deviation for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

Sample standard deviation is the square root of the [Bessel-corrected sample variance](https://en.wikipedia.org/wiki/Bessel%27s_correction). When the values are independent samples from one distribution, that variance is an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance, but its square root is a biased estimator of the population standard deviation. [`stdBy`](./stdBy.md#sample-standard-deviation-formula) gives the formula.

`AggStd` ignores null values:

- A group with two or more non-null values produces the sample standard deviation, unless the `float` or `double` rule below applies.
- A group with exactly one non-null value produces `NaN`, or null in a `BigInteger` or `BigDecimal` column.
- A group with no non-null values produces null.
- In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds the variance to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample standard deviation of the `BigInteger` values 1 and 2 is 0, not about 0.71. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

`AggStd` accepts input columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. An input column of any other type, such as a string, Boolean, or `Instant` column, throws an error.

## Syntax

```groovy syntax
AggStd(String... pairs)
```

## Parameters

<ParamTable>

<Param name="pairs" type="String...">

The input/output column name pairs. Pass at least one pair. To compute the sample standard deviation of every column that isn't a key column, pass [`AggSpec.std`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#std()) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the sample standard deviation of values in the `X` column for each group.
- `"Y = X"` outputs the sample standard deviation of values in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the sample standard deviation of values in the `X` column and of values in the `B` column, renamed to `A`, for each group.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggStd("X"), AggMed("X")])` throws an error, because both `AggStd` and the [median](./AggMed.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sample standard deviation of each input column for each group. Each output column is a `double`, except that a `BigInteger` or `BigDecimal` input column produces a `BigDecimal` column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggStd`

Use `AggStd` with [`aggBy`](./aggBy.md) to compute the sample standard deviation of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation. To compute the sample standard deviation of every column that isn't a key column, use [`stdBy`](./stdBy.md), or pass [`AggSpec.std`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#std()) to [`aggAllBy`](./AggAllBy.md). `AggStd` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggStd` computes the sample standard deviation of values of `Number` as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggStd

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggStd("Number")], "X")
```

In this example, `AggStd` computes the sample standard deviation of values of `Number` (renamed to `Std`) as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggStd

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggStd("Std = Number")], "X")
```

In this example, `AggStd` computes the sample standard deviation of values of `Number` (renamed to `Std`) as grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggStd

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggStd("Std = Number")], "X", "Y")
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample standard deviation is `NaN`.

In this example, `AggStd` computes the sample standard deviation of values of `Number`, and [`AggMed`](./AggMed.md) computes the median value of `Number`, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggStd
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggStd("Std = Number"), AggMed("Median = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggMed`](./AggMed.md)
- [`AggSum`](./AggSum.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stdBy`](./stdBy.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`AggStd` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggStd(java.lang.String...))
