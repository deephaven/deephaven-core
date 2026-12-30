---
title: AggMed
---

`AggMed` returns an aggregation that computes the median value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one median for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. `AggMed` does not work in [rollup tables](../../../how-to-guides/rollup-table.md).

## Syntax

```groovy syntax
AggMed(average, pairs...)
AggMed(pairs...)
AggMed(average, ignoreNaN, pairs...)
```

## Parameters

<ParamTable>
<Param name="average" type="boolean" optional>

Whether to average the two middle values when a group has an even number of values, not counting ignored null or NaN values. The default is `true`.

- When `true`, the aggregation averages the two middle values. `int` and `long` columns produce `double` results, and `float` and `double` columns keep their type.
- When `false`, the aggregation uses the higher of the two middle values, and the result keeps the column's type.

The flag affects only `int`, `long`, `float`, and `double` columns. Other column types always use the higher of the two middle values.

</Param>
<Param name="pairs" type="String...">

The source column(s) for the calculations. To compute the median of every column that isn't a key column, pass [`AggSpec.median`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#median()) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the median value in the `X` column for each group.
- `"Y = X"` outputs the median value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the median value in the `X` column for each group and the median value in the `B` column, renamed to `A`.

</Param>
<Param name="ignoreNaN" type="boolean" optional>

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `true`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `false`, a group that contains any NaN value returns NaN.
- When no value is given, the [`AggregationProcessor.percentileIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it.

To set `ignoreNaN`, also give a value for `average`. A single `boolean` argument always sets `average`.

A result that averages negative infinity and positive infinity is NaN even when NaN values are ignored.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggMed("X"), AggMax("X")])` throws an error, because both `AggMed` and the [maximum](./AggMax.md) aggregation write column `X`. The example under [Examples](#examples) that pairs `AggMed` with `AggMax` renames both outputs to avoid this.

## Returns

An aggregation that computes the median value of each input column for each group.

- **Null values:** `AggMed` ignores null values. A group whose values are all null has a null median.
- **NaN values:** by default, a `NaN` in a `float` or `double` column makes that group's median `NaN`. To ignore NaN values, set [`ignoreNaN`](#parameters) to `true`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggMed`

Use `AggMed` in [`aggBy`](./aggBy.md) when the median is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. When the median is the only aggregation you need and you want it for every column that isn't a key column, use [`medianBy`](./medianBy.md), which needs no aggregation object. When an estimate is acceptable, memory matters, and the source table never removes or modifies rows, use [`AggApproxPct`](./AggApproxPct.md) with a percentile of `0.5` instead. It does not accept `Instant` columns.

## Examples

In this example, `AggMed` returns the median `Number` value as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMed("Number")], "X")
```

In this example, `AggMed` returns the median `Number` value, renamed to `Z`, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMed("Z = Number")], "X")
```

In this example, `AggMed` returns the median `Number` value as grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMed("Number")], "X", "Y")
```

In this example, `AggMed` returns the median `Number` value and [`AggMax`](./AggMax.md) returns the maximum `Number` value as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMed
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMed("MedNumber = Number"), AggMax("MaxNumber = Number")], "X")
```

This example demonstrates the effect of the `average` parameter. `result` computes the median `Number` with `average` set to `false`, and `result1` computes it with the default, `true`.

```groovy order=source,result,result1
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggMed(false, "MedNumber = Number")], "X")
result1 = source.aggBy([AggMed("MedNumber = Number")], "X")
```

Groups `B` and `C` have an even number of values, so the two tables differ for them. For group `B` (`73`, `76`, `137`, `230`):

- `result` gives `137`, the higher of the two middle values, and `MedNumber` stays an `int` column.
- `result1` gives `106.5`, the average of `76` and `137`, and `MedNumber` is a `double` column.

Group `A` has three values, so both tables give it the middle value, `50`.

This example demonstrates the effect of the `ignoreNaN` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the median `Number` with `ignoreNaN` set to `false`, and `IgnoreNaN` holds the median `Number` with `ignoreNaN` set to `true`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "A", "A", "B", "B", "C"),
    doubleCol("Number", 1.0, NAN_DOUBLE, 3.0, 4.0, 6.0, NAN_DOUBLE),
)

result = source.aggBy([
    // average = true, ignoreNaN = false
    AggMed(true, false, "KeepNaN = Number"),
    // average = true, ignoreNaN = true
    AggMed(true, true, "IgnoreNaN = Number"),
], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create a rollup table](../../../how-to-guides/rollup-table.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggApproxPct`](./AggApproxPct.md)
- [`AggAvg`](./AggAvg.md)
- [`AggMax`](./AggMax.md)
- [`AggPct`](./AggPct.md)
- [`AggSum`](./AggSum.md)
- [`doubleCol`](../create/doubleCol.md)
- [`intCol`](../create/intCol.md)
- [`medianBy`](./medianBy.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`AggMed(String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMed(java.lang.String...))
- [`AggMed(boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMed(boolean,java.lang.String...))
- [`AggMed(boolean, boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggMed(boolean,boolean,java.lang.String...))
- [`AggSpecMedian` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpecMedian.html)
