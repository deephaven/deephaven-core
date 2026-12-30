---
title: AggPct
---

`AggPct` returns an aggregator that computes the designated percentile of values, within an aggregation group, for each input column.

## Syntax

```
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

The percentile to use for all component aggregations.

</Param>

<Param name="pairs" type="String...">

The input/output column name pairs.

- `"X"` will output the designated percentile value in the `X` column for each group.
- `"Y = X"` will output the designated percentile value in the `X` column for each group and rename it to `Y`.
- `"X, A = B"` will output the designated percentile value in the `X` column for each group and the designated percentile value in the `B` value column renaming it to `A`.

</Param>
<Param name="average" type="boolean">

Whether to average the two middle values for even-sized result sets of numeric types. If no value is given, the default behavior is not to average the two middle values.
See [AggSpecPercentile](https://deephaven.io/core/javadoc/io/deephaven/api/agg/spec/AggSpecPercentile.html#averageEvenlyDivided()).

</Param>
<Param name="percentileOutputs" type="PercentileOutput...">

The percentile/output column name pairs for the component aggregations. See [PctOut(double, String)](https://deephaven.io/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String))

</Param>
<Param name="ignoreNaN" type="boolean">

Whether to ignore NaN values. Only applies to floating-point columns.

- When set to `true`, NaN values are treated like null values. NaN values are left out of the group, and a group with only null and NaN values returns null.
- When set to `false`, a group that contains any NaN value returns NaN.
- When no value is given, the [`AggregationProcessor.percentileIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property decides. The property is `false` unless the server configuration changes it.

To set `ignoreNaN`, also give a value for `average`. A single `boolean` argument always sets `average`.

A result that averages negative infinity and positive infinity is NaN even when NaN values are ignored.

</Param>
</ParamTable>

> [!CAUTION]
> If an aggregation does not rename the resulting column, the aggregation column will appear in the output table, not the input column. If multiple aggregations on the same column do not rename the resulting columns, an error will result, because the aggregations are trying to create multiple columns with the same name. For example, in `table.aggBy([agg.AggSum(“X”), agg.AggAvg(“X”)])`, both the sum and the average aggregators produce column `X`, which results in an error.

## Returns

An aggregator that computes the designated percentile value, within an aggregation group, for each input column.

## Examples

In this example, `AggPct` returns the 68th percentile value `Number` as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct(0.68, "PctNumber = Number")], "X")
```

In this example, `AggPct` returns the 68th percentile value `Number` and the 99th percentile value `Number` as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct
import static io.deephaven.api.agg.Aggregation.AggPct

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct(0.68, "Pct68Number = Number"),AggPct(0.99, "Pct99Number = Number")], "X")
```

In this example, `AggPct` returns the 97th percentile value `Number`, and `AggMed` returns the median `Number`, as grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggPct
import static io.deephaven.api.agg.Aggregation.AggMed

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "P", "O", "N", "P", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggPct(0.97, "Pct97Number = Number"),AggMed("MedNumber = Number")], "X")
```

This example demonstrates the effect of the `ignoreNaN` parameter. Group `A` mixes NaN with other values, group `B` has no NaN values, and group `C` has only NaN values. `KeepNaN` holds the 50th percentile `Number` with `ignoreNaN` set to `false`, and `IgnoreNaN` holds the 50th percentile `Number` with `ignoreNaN` set to `true`.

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

<!--TODO: https://github.com/deephaven/deephaven.io/issues/2460 add code examples -->

## Related documentation

- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`aggBy`](./aggBy.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPct(double,java.lang.String...))
