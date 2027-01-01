---
title: AggAvg
---

`AggAvg` returns an aggregation that computes the average (mean) of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one average for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. `AggAvg` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Syntax

```groovy syntax
AggAvg(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The input/output column name pairs: the source column(s) for the calculations, each optionally renamed. To average every column that is not a key column, use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.avg`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#avg()) instead, for example `source.aggAllBy(AggSpec.avg(), "X")` after `import io.deephaven.api.agg.spec.AggSpec`. Every such column must have a supported type (see [Returns](#returns)), so drop other columns first.

- `"X"` outputs the average of values in the `X` column for each group.
- `"Y = X"` outputs the average of values in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the average of values in the `X` column for each group, and the average of values in the `B` column renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggAvg("X"), AggSum("X")])` throws an error, because both `AggAvg` and the [sum](./AggSum.md) write column `X`.

## Returns

An aggregation that computes the average (mean) of each input column for each group.

The output column type depends on the input column type:

- `byte`, `short`, `int`, `long`, `char`, `float`, and `double` input columns produce a `double` output column.
- `BigInteger` and `BigDecimal` input columns produce a `BigDecimal` output column, rounded half up to the number of decimal places in the group's sum:
  - A `BigInteger` average is a whole number.
  - A `BigDecimal` average has at least as many decimal places as the group value with the most decimal places.

[`aggBy`](./aggBy.md) throws an error if an input column has any other type, such as a `String`, `Instant`, or `Boolean` column.

The aggregation skips null values, and a group that contains only null values produces a null result. For `float` and `double` input columns, a group that contains `NaN`, or both positive and negative infinity, produces `NaN`. Otherwise, a group that contains an infinite value produces that infinity.

On a refreshing table, each group's average updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In this example, `AggAvg` computes the average of `Number` for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggAvg

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggAvg("Number")], "X")
```

In this example, `AggAvg` computes the average of `Number` for each group of `X` and renames the result to `Avg`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggAvg

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggAvg("Avg = Number")], "X")
```

In this example, `AggAvg` computes the average of `Number`, and [`AggStd`](./AggStd.md) computes the sample standard deviation of `Number`, for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggAvg
import static io.deephaven.api.agg.Aggregation.AggStd

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggAvg("AvgNumber = Number"), AggStd("StdNumber = Number")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggStd`](./AggStd.md)
- [`AggSum`](./AggSum.md)
- [`AggWAvg`](./AggWAvg.md)
- [`avgBy`](./avgBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`AggAvg` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggAvg(java.lang.String...))
- [`AggSpec.avg` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#avg())
