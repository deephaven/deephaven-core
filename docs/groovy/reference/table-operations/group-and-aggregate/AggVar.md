---
title: AggVar
---

`AggVar` returns an aggregation that computes the sample variance of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one sample variance for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

`AggVar` applies [Bessel's correction](https://en.wikipedia.org/wiki/Bessel%27s_correction) when it calculates the sample variance. When the values are independent samples from the same distribution, the Bessel-corrected sample variance is an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance. See [`varBy`](./varBy.md#sample-variance-formula) for the formula.

`AggVar` ignores null values:

- A group with two or more non-null values produces the sample variance, unless the `float` or `double` rule below applies.
- A group with exactly one non-null value produces `NaN`, or null in a `BigInteger` or `BigDecimal` column.
- A group with no non-null values produces null.
- In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds the variance to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample variance of the `BigInteger` values 1 and 2 is 0, not 0.5. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

`AggVar` accepts input columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. An input column of any other type, such as a string, Boolean, or `Instant` column, throws an error.

## Syntax

```groovy syntax
AggVar(String... pairs)
```

## Parameters

<ParamTable>

<Param name="pairs" type="String...">

The input/output names of the columns for the calculations.

- `"X"` outputs the sample variance of values in the `X` column for each group.
- `"Y = X"` outputs the sample variance of values in the `X` column for each group, renamed to `Y`.
- `"X", "A = B"` outputs the sample variance of values in the `X` column for each group and the sample variance of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggVar("X"), AggMed("X")])` throws an error, because both `AggVar` and the [median](./AggMed.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sample variance of each input column for each group. Each output column is a `double`, except that a `BigInteger` or `BigDecimal` input column produces a `BigDecimal` column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggVar`

Use `AggVar` with [`aggBy`](./aggBy.md) to compute the sample variance of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation. To compute the sample variance of every column that isn't a key column, use [`varBy`](./varBy.md), or pass [`AggSpec.var`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#var()) to [`aggAllBy`](./AggAllBy.md). `AggVar` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggVar` computes the sample variance of `Number` for each value of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggVar

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggVar("Number")], "X")
```

In this example, `AggVar` computes the sample variance of `Number` for each value of `X` and names the result `VarNumber`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggVar

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggVar("VarNumber = Number")], "X")
```

In this example, `AggVar` computes the sample variance of `Number` for each combination of `X` and `Y` and names the result `VarNumber`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggVar

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggVar("VarNumber = Number")], "X", "Y")
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample variance is `NaN`.

In this example, `AggVar` computes the sample variance of `Number` and names the result `VarNumber`. [`AggMed`](./AggMed.md) computes the median of `Number` and names the result `MedNumber`. [`aggBy`](./aggBy.md) applies both aggregations to the groups formed by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggVar
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggVar("VarNumber = Number"), AggMed("MedNumber = Number")], "X")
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
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`varBy`](./varBy.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`AggVar` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggVar(java.lang.String...))
