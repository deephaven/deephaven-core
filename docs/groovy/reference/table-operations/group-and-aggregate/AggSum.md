---
title: AggSum
---

`AggSum` returns an aggregation that computes the sum of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one sum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

- **Column types:** each input column must be numeric (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, or `BigDecimal`), `char`, or Boolean. Any other type, such as a `String` column, results in an error.
- **Null values:** `AggSum` ignores null values. A group whose values are all null has a null sum.
- **NaN values:** in a `float` or `double` column, a `NaN` value makes the group's sum `NaN`. Positive and negative infinity in the same group also give `NaN`, and either one alone gives that infinity.
- **Boolean columns:** the sum is the number of `true` values in each group.

## Syntax

```groovy syntax
AggSum(String... pairs)
```

## Parameters

<ParamTable>

<Param name="pairs" type="String...">

One or more input/output column name pairs. To sum every column that isn't a key column, pass [`AggSpec.sum()`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sum()) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the total sum of values in the `X` column for each group.
- `"Y = X"` outputs the total sum of values in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the total sum of values in the `X` column for each group, and the total sum of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggSum("X"), AggAvg("X")])` throws an error, because both `AggSum` and the [average](./AggAvg.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sum of each input column for each group. Sums of `byte`, `short`, `int`, `long`, `char`, and Boolean columns are `long`. Sums of `float`, `double`, `BigInteger`, and `BigDecimal` columns keep the input type.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggSum`

Use `AggSum` to sum selected columns, rename the output, or compute the sum alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) in one [`aggBy`](./aggBy.md) call. To sum every column that isn't a key column and compute nothing else, [`sumBy`](./sumBy.md) is shorter. `sumBy` gives the same result as passing [`AggSpec.sum()`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sum()) to [`aggAllBy`](./AggAllBy.md). `AggSum` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggSum` sums `Number` for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggSum("Number")], "X")
```

In this example, `AggSum` sums `Number` for each group of `X` and names the output column `Z`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggSum("Z = Number")], "X")
```

This example is the same as the previous one, but groups by both `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggSum("Z = Number")], "X", "Y")
```

In this example, `AggSum` skips the null values in `Number`, so group `A` sums to 5, and group `C`, whose only value is null, has a null sum. The sum of the Boolean `Flag` column counts the `true` values in each group.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSum

source = newTable(
    stringCol("X", "A", "A", "B", "B", "C"),
    intCol("Number", 5, NULL_INT, 7, 3, NULL_INT),
    booleanCol("Flag", true, false, true, true, null),
)

result = source.aggBy([AggSum("Number", "Flag")], "X")
```

In this example, `AggSum` sums `Number` and [`AggMax`](./AggMax.md) finds the maximum `Number` for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSum
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggSum("SumNumber = Number"), AggMax("MaxNumber = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`AggAvg`](./AggAvg.md)
- [`AggMax`](./AggMax.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`booleanCol`](../create/booleanCol.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`sumBy`](./sumBy.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`AggSum` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggSum(java.lang.String...))
