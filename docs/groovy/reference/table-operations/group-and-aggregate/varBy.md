---
title: varBy
---

`varBy` groups a table by the key columns — the columns named in `groupByColumns`, sometimes called grouping columns or group-by columns — and returns the [sample variance](#sample-variance-formula) of each non-key column for each group. It ignores null values.

The sample variance needs at least two non-null values. A group with fewer than two has no defined sample variance:

- A group with exactly one non-null value produces `NaN`.
- A group with no non-null values produces null.
- In a `BigInteger` or `BigDecimal` column, a group with exactly one non-null value produces null instead of `NaN`.

In a `float` or `double` column, a group that contains a `NaN` or infinite value produces `NaN`.

In a `BigInteger` or `BigDecimal` column, the calculation rounds to a limited number of decimal places (none for `BigInteger`), so the result can be inexact. For example, the sample variance of the `BigInteger` values 1 and 2 is 0, not 0.5. For a more precise result, convert the column to `double` first with [`update`](../select/update.md), as long as a `double` can hold its values without losing digits.

> [!CAUTION]
> `varBy` accepts non-key columns of type `byte`, `short`, `int`, `long`, `float`, `double`, `char`, `BigInteger`, and `BigDecimal`. A non-key column of any other type, such as a string, Boolean, or `Instant` column, throws an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.varBy()
table.varBy(String... groupByColumns)
table.varBy(ColumnName... groupByColumns)
table.varBy(Collection<String> groupByColumns)
```

## Parameters

Calling `varBy` with no arguments returns the sample variance of every column in the table as a single row, or no rows if the source table is empty.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the sample variance of each non-key column for each unique value in column `X`.
- `"X", "Y"` returns the sample variance of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the sample variance of each non-key column for each unique value in column `X`.
- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)), [`ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the sample variance of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data.

- `["X"]` returns the sample variance of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the sample variance of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the sample variance of each non-key column. Each result column is a `double`, except that a `BigInteger` or `BigDecimal` column produces a `BigDecimal` column. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `varBy`

Use `varBy` when you need the sample variance of every non-key column. To compute the sample variance of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation, use [`aggBy`](./aggBy.md) with [`AggVar`](./AggVar.md).

## Sample variance formula

Sample variance measures how widely data values spread around their mean. It is the sum of the squared deviations from the mean, divided by one less than the number of non-null values. Unlike the [sample standard deviation](./stdBy.md), sample variance is in squared units of the data, so it is not directly comparable to the data values.

The formula for sample variance is:

$$
s^2 = \frac{\sum_{i=1}^{n}{(x_i - \bar{x})^2}}{n-1}
$$

where:

- $x_i$ is the $i$-th non-null value in the group.
- $\bar{x}$ is the mean of the non-null values in the group.
- $n$ is the number of non-null values in the group.

Dividing by $n-1$ instead of $n$ is called [Bessel's correction](https://en.wikipedia.org/wiki/Bessel%27s_correction). When the values are independent samples from the same distribution, it makes the sample variance an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of the population variance.

## Examples

In this example, `varBy` returns the sample variance of the whole table. `varBy` throws an error on string non-key columns, so the example drops `X` and `Y` with [`dropColumns`](../select/drop-columns.md) first.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("X", "Y").varBy()
```

In this example, `varBy` returns the sample variance of `Number` for each unique value in `X`. `varBy` throws an error on string non-key columns, so the example drops `Y` with [`dropColumns`](../select/drop-columns.md) first. `X` can stay because it is the key column.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("Y").varBy("X")
```

In this example, `varBy` returns the sample variance of `Number` for each unique combination of values in `X` and `Y`. This example does not call [`dropColumns`](../select/drop-columns.md), because `X` and `Y` are key columns and `varBy` aggregates only non-key columns.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.varBy("X", "Y")
```

Only two groups contain more than one row: the group where `X` is `A` and `Y` is `M`, and the group where `X` is `B` and `Y` is `P`. The other five groups contain one row each, so their sample variance is `NaN`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggVar`](./AggVar.md)
- [`dropColumns`](../select/drop-columns.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stdBy`](./stdBy.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`varBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#varBy(java.lang.String...))
