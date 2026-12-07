---
title: AggDistinct
---

`AggDistinct` returns an aggregation that collects the distinct values of each input column into [vectors](../../../conceptual/arrays-vs-vectors.md). Pass the aggregation to [`aggBy`](./aggBy.md), which produces one vector per input column for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggDistinct(includeNulls, pairs...)
AggDistinct(pairs...)
```

## Parameters

<ParamTable>
<Param name="includeNulls" type="boolean" optional>

If `true`, [null values](../../query-language/types/nulls.md) appear in the output vectors as one distinct value, and so do [NaN](../../query-language/types/NaNs.md) values in floating-point columns. If `false`, the aggregation ignores null and NaN values. The `AggDistinct(pairs...)` overload, which omits this argument, ignores null and NaN values.

</Param>
<Param name="pairs" type="String...">

The source column(s) for the calculations. To collect the distinct values of every column that isn't a key column, pass [`AggSpec.distinct()`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#distinct()) or [`AggSpec.distinct(includeNulls)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#distinct(boolean)) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the distinct values in the `X` column for each group.
- `"Y = X"` outputs the distinct values in the `X` column for each group to an output column named `Y`.
- `"X", "A = B"` outputs the distinct values in the `X` column for each group, and the distinct values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggDistinct("X"), AggCountDistinct("X")])` throws an error, because both `AggDistinct` and the [distinct count](./AggCountDistinct.md) write column `X`.

## Returns

An aggregation that collects the distinct values of each input column into a vector for each group. Each vector holds its group's distinct values in ascending order.

## Examples

In this example, `AggDistinct` collects the distinct values of `Y` for each group in `X`:

- `resultWithNulls` sets `includeNulls` to `true`, so the [null values](../../query-language/types/nulls.md) in `Y` appear in the output [vectors](../../../conceptual/arrays-vs-vectors.md).
- `resultNoNulls` sets `includeNulls` to `false`, so the output [vectors](../../../conceptual/arrays-vs-vectors.md) omit the [null values](../../query-language/types/nulls.md) in `Y`.
- `resultRenamed` renames the output column to `Z`. It uses the overload without `includeNulls`, so its vectors omit [null values](../../query-language/types/nulls.md), the same as `resultNoNulls`.

The [null value](../../query-language/types/nulls.md) in `X` forms its own group in every result. The `includeNulls` setting affects only the values in `Y`.

```groovy order=source,resultWithNulls,resultNoNulls,resultRenamed
import static io.deephaven.api.agg.Aggregation.AggDistinct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", null),
    stringCol("Y", "M", "N", null, "N", "P", "M", null, "P", "M")
)

resultWithNulls = source.aggBy([AggDistinct(true, "Y")], "X")
resultNoNulls = source.aggBy([AggDistinct(false, "Y")], "X")
resultRenamed = source.aggBy([AggDistinct("Z = Y")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs. vectors](../../../conceptual/arrays-vs-vectors.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Nulls](../../query-language/types/nulls.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggCountDistinct`](./AggCountDistinct.md)
- [`AggSum`](./AggSum.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`AggDistinct(String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggDistinct(java.lang.String...))
- [`AggDistinct(boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggDistinct(boolean,java.lang.String...))
