---
title: AggPct
---

`AggPct` returns an aggregation that computes the requested percentile of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one percentile for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

- **Null values:** `AggPct` ignores null values. A group with no non-null values produces null.
- **NaN values:** by default, a `NaN` in a `float` or `double` group makes that group's result `NaN`. To ignore NaN values, set [`ignoreNaN`](#parameters) to `true`.

## Syntax

```groovy syntax
AggPct(percentile, average, pairs...)
AggPct(percentile, pairs...)
AggPct(percentile, average, ignoreNaN, pairs...)
AggPct(inputColumn, average, percentileOutputs...)
AggPct(inputColumn, percentileOutputs...)
AggPct(inputColumn, average, ignoreNaN, percentileOutputs...)
```

## Parameters

<ParamTable>

<Param name="percentile" type="double">

The percentile to compute, as a fraction from 0.0 to 1.0, inclusive (for example, 0.68 for the 68th percentile). It applies to every input/output column pair passed in `pairs`. A value outside that range throws an `IllegalArgumentException`.

</Param>
<Param name="average" type="boolean" optional>

Whether to average the two values on either side of the percentile's position. The percentile's position is `percentile * (n - 1)`, where `n` is the number of values in the group, not counting ignored null or NaN values, and positions count from 0 in ascending order. `AggPct` does not interpolate: the result is always a value from the group, or the average of two adjacent values when `average` is `true`. See [`AggSpecPercentile.averageEvenlyDivided`](/core/javadoc/io/deephaven/api/agg/spec/AggSpecPercentile.html#averageEvenlyDivided()).

- When set to `false`, the result is the value nearest the percentile's position in the sorted group, rounding up at the halfway point, with no averaging. The overloads without `average` use this behavior.
- When set to `true`, the percentile's position rounds down instead of to the nearest value, and the result is the value at that position. The exception is when exactly half of the group's values fall at or below that position. Then the result is the average of that value and the next one. For example, for any percentile below 1.0, a group of two values returns their average.

The flag applies only to `int`, `long`, `float`, and `double` columns. Other column types always use the `false` behavior. For those four types, setting the flag to `true` makes the result column a `double`, or a `float` for `float` columns.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs. Used with `percentile`. Pass at least one column. To compute a percentile of every column that is not a key column, use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.percentile`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double)) instead, for example `source.aggAllBy(AggSpec.percentile(0.68), "X")` after `import io.deephaven.api.agg.spec.AggSpec`.

- `"X"` outputs the requested percentile of `X` for each group.
- `"Y = X"` outputs the requested percentile of `X` for each group and renames it to `Y`.
- `"X", "A = B"` outputs the requested percentile of `X` for each group, and the requested percentile of `B` for each group, renamed to `A`.

</Param>
<Param name="inputColumn" type="String">

The input column name. Used with `percentileOutputs` to compute several percentiles of one column.

</Param>
<Param name="percentileOutputs" type="PercentileOutput...">

The percentile and output column name for each percentile to compute from `inputColumn`. Create each one with [`PctOut(double, String)`](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String)). Each percentile must be from 0.0 to 1.0, inclusive. [`PctOut`](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String)) throws an `IllegalArgumentException` otherwise.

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
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggPct(0.25, "X"), AggPct(0.75, "X")])` throws an error, because both `AggPct` aggregations write column `X`. The examples under [Examples](#examples) that compute two percentiles of `Number` give each output its own name to avoid this.

## Returns

An aggregation that computes the requested percentile of each input column for each group.

Each output column has the input column's type, except that an `int` or `long` column produces a `double` column when `average` is `true`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggPct`

Use `AggPct` with [`aggBy`](./aggBy.md) to compute one or more exact percentiles of some columns, or to combine percentiles with [other aggregations](../../../how-to-guides/combined-aggregations.md) in one operation. For the median, use [`AggMed`](./AggMed.md), or [`medianBy`](./medianBy.md) to compute the median of every column that is not a key column. For an approximate percentile, see [`AggApproxPct`](./AggApproxPct.md). `AggPct` does not work as one of the aggregations passed to [`rollup`](../create/rollup.md), which throws an error.

## Examples

In this example, `AggPct` returns the 68th percentile of `Number` for each group in `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct(0.68, "PctNumber = Number")], "X")
```

In this example, `AggPct` returns the 68th percentile and the 99th percentile of `Number` for each group in `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct(0.68, "Pct68Number = Number"), AggPct(0.99, "Pct99Number = Number")], "X")
```

In this example, `AggPct` takes one input column and several [`PctOut`](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String)) values to compute the 25th and 75th percentiles of `Number` for each group in `X`. This produces the same columns as one `AggPct(percentile, pairs...)` call per percentile, as in the previous example, but names the input column only once.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct
import static io.deephaven.api.agg.Aggregation.PctOut

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct("Number", PctOut(0.25, "P25Number"), PctOut(0.75, "P75Number"))], "X")
```

In this example, `AggPct` returns the 97th percentile of `Number` for each group in `X`, alongside [`AggMed`](./AggMed.md) for comparison. The two result tables differ only in `average`:

- `resultDefault` calls the overload without `average`, which uses `false`.
- `resultAveraged` sets `average` to `true`, which rounds the percentile's position down.

```groovy order=source,resultDefault,resultAveraged
import static io.deephaven.api.agg.Aggregation.AggPct
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

resultDefault = source.aggBy([AggPct(0.97, "Pct97Number = Number"), AggMed("MedNumber = Number")], "X")
resultAveraged = source.aggBy([AggPct(0.97, true, "Pct97Number = Number"), AggMed("MedNumber = Number")], "X")
```

In `resultAveraged`, each group's position rounds down instead of to the nearest value. Group `A` has three values, so its position is `0.97 * (3 - 1)`, or 1.94: the default rounds it up to 2 and returns 55, while `true` rounds it down to 1 and returns 50. Group `B`'s position, 2.91, gives 230 by default and 137 with `true`. Group `C` has two values, so its rounded-down position leaves exactly one value on each side, and the result is their average, 172.0, instead of 214.

The `MedNumber` column is the same in both tables, because the [`AggMed`](./AggMed.md) call does not change. By default, [`AggMed`](./AggMed.md) averages the two middle values of an even-sized group, which is the same calculation as `AggPct(0.5, true, ...)`. At any percentile, `AggPct` with `average` set to `true` averages only when the rounded-down position leaves exactly half of the group's values at or below it. At 0.5 that is every even-sized group. At 0.97 in this example, it is only group `C`.

This example demonstrates the effect of the `ignoreNaN` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the 50th percentile of `Number` with `ignoreNaN` set to `false`, and `IgnoreNaN` holds the 50th percentile of `Number` with `ignoreNaN` set to `true`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct

source = newTable(
    stringCol("X", "A", "A", "A", "B", "B", "C"),
    doubleCol("Number", 1.0, NAN_DOUBLE, 3.0, 4.0, 6.0, NAN_DOUBLE),
)

result = source.aggBy([
    // average = false, ignoreNaN = false
    AggPct(0.5, false, false, "KeepNaN = Number"),
    // average = false, ignoreNaN = true
    AggPct(0.5, false, true, "IgnoreNaN = Number"),
], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggApproxPct`](./AggApproxPct.md)
- [`AggAvg`](./AggAvg.md)
- [`AggMed`](./AggMed.md)
- [`AggSum`](./AggSum.md)
- [`doubleCol`](../create/doubleCol.md)
- [`intCol`](../create/intCol.md)
- [`medianBy`](./medianBy.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`AggPct(double, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(double,java.lang.String...))
- [`AggPct(double, boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(double,boolean,java.lang.String...))
- [`AggPct(String, PercentileOutput...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(java.lang.String,io.deephaven.api.agg.util.PercentileOutput...))
- [`AggPct(String, boolean, PercentileOutput...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(java.lang.String,boolean,io.deephaven.api.agg.util.PercentileOutput...))
- [`AggPct(double, boolean, boolean, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(double,boolean,boolean,java.lang.String...))
- [`AggPct(String, boolean, boolean, PercentileOutput...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(java.lang.String,boolean,boolean,io.deephaven.api.agg.util.PercentileOutput...))
- [`PctOut` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String))
- [`AggSpec.percentile` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double))
- [`AggSpecPercentile` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpecPercentile.html)
