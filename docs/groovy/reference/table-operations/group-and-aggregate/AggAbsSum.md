---
title: AggAbsSum
---

`AggAbsSum` returns an aggregation that computes the sum of absolute values of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one result for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggAbsSum(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The source column(s) for the calculations. To sum the absolute values of every column that isn't a key column, pass [`AggSpec.absSum()`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#absSum()) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the sum of absolute values in the `X` column for each group.
- `"Y = X"` outputs the sum of absolute values in the `X` column for each group, in an output column named `Y`.
- `"X", "A = B"` (two arguments) outputs the sum of absolute values in the `X` column for each group and the sum of absolute values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggAbsSum("X"), AggSum("X")])` throws an error, because both `AggAbsSum` and the [sum](./AggSum.md) write column `X`.

## Returns

An aggregation that computes the sum of absolute values of each input column, once for each group.

The output column type depends on the input column type:

- `byte`, `short`, `int`, `long`, and `char` input columns produce a `long` output column.
- `float` and `Float` input columns produce a `float` output column, and `double` and `Double` input columns produce a `double` output column.
- `BigInteger` and `BigDecimal` input columns produce an output column of the same type.
- `Boolean` input columns produce a `long` output column that counts the `true` values.
- An input column of any other type throws an error.

The sum excludes null values. A group that contains only null values produces a null result. For `float` and `double` input columns, a group that contains a NaN value produces NaN, and a group that contains an infinite value but no NaN produces positive infinity.

## When to use `AggAbsSum`

Use `AggAbsSum` to compute the sum of absolute values alongside [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`aggBy`](./aggBy.md) call. When the sum of absolute values is the only aggregation you need and you want it for every column that isn't a key column, use [`absSumBy`](./absSumBy.md), which needs no aggregation object.

`AggAbsSum` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggAbsSum` returns the sum of absolute values of the `X` column (renamed to `AbsSumX`), grouped by `Letter`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggAbsSum

source = emptyTable(20).update("X = i - 12", "Letter = (X % 2 == 0) ? `A` : `B`")

result = source.aggBy([AggAbsSum("AbsSumX = X")], "Letter")
```

To group by more than one column, pass several key columns to [`aggBy`](./aggBy.md). In this example, `AggAbsSum` returns the sum of absolute values of the `Number` column (renamed to `AbsSumNumber`) for each combination of the `X` and `Y` key columns.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggAbsSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", -55, -76, 20, -130, -230, 50, -73, -137, 214),
)

result = source.aggBy([AggAbsSum("AbsSumNumber = Number")], "X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`absSumBy`](./absSumBy.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggSum`](./AggSum.md)
- [`emptyTable`](../create/emptyTable.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggAbsSum(java.lang.String...))
