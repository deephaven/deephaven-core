---
title: AggApproxPct
---

`AggApproxPct` returns an aggregation that estimates a percentile for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation). Pass the aggregation to [`aggBy`](./aggBy.md), which groups the rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. Instead of computing each percentile exactly, `AggApproxPct` builds a [T-Digest](/core/javadoc/io/deephaven/api/agg/spec/AggSpecApproximatePercentile.html) for each group: a compact summary of the group's value distribution.

`AggApproxPct` has two forms:

- One percentile for one or more input columns.
- One or more percentiles of a single input column, each in its own output column.

Either form can take a T-Digest compression factor.

## Syntax

```groovy syntax
AggApproxPct(percentile, pairs...)
AggApproxPct(percentile, compression, pairs...)
AggApproxPct(inputColumn, percentileOutputs...)
AggApproxPct(inputColumn, compression, percentileOutputs...)
```

## Parameters

<ParamTable>
<Param name="percentile" type="double">

The percentile to compute for every input column, as a value between 0.0 and 1.0 (for example, `0.5` for the [median](./AggMed.md)).

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs.

- `"X"` outputs the approximate percentile of the `X` column for each group in a column named `X`.
- `"Y = X"` outputs the approximate percentile of the `X` column for each group in a column named `Y`.

To aggregate more than one column, pass each pair as a separate argument, such as `"X", "B = A"`.

</Param>
<Param name="inputColumn" type="String">

The name of the input column to compute approximate percentiles for. Pair it with `percentileOutputs`, which names one output column for each percentile.

</Param>
<Param name="percentileOutputs" type="PercentileOutput...">

One or more percentile and output column pairs, one for each percentile to compute. Create each pair with [`PctOut`](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String)).

</Param>
<Param name="compression" type="double">

[T-Digest compression](/core/javadoc/io/deephaven/api/agg/spec/AggSpecApproximatePercentile.html#compression()) factor. This value must be greater than or equal to 1. Values above 1,000 are rarely needed. When omitted, the engine uses 100. Higher values produce more accurate estimates and use more memory.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggApproxPct(0.5, "X"), AggMed("X")])` throws an error, because both `AggApproxPct` and the [median](./AggMed.md) write column `X`.

## Returns

An aggregation that computes the [approximate percentile](/core/javadoc/io/deephaven/api/agg/spec/AggSpecApproximatePercentile.html) of each input column for each group. Each output column is of type `double`. Null and `NaN` input values are ignored. A group with no other values gets `NaN`.

## Restrictions

`AggApproxPct` has these restrictions:

- It supports static, add-only (including append-only), and blink tables, and any other table whose updates only add rows. On a [blink table](../../../conceptual/table-types.md#specialization-3-blink), the result covers every row received since the operation started, because aggregations ignore the rows a blink table removes each cycle. On other tables, an update that removes rows, or that modifies the input column or a key column, raises an error. For tables that have such updates, use [`AggPct`](./AggPct.md).
- It accepts only primitive numeric and `char` input columns (`byte`, `short`, `int`, `long`, `float`, `double`, and `char`). It does not accept `Instant`, `boolean`, or object columns such as `BigDecimal`.
- It cannot be used in a [rollup table](../../../how-to-guides/rollup-table.md).

## When to use `AggApproxPct`

Use `AggApproxPct` instead of [`AggPct`](./AggPct.md) when an estimate is acceptable and memory matters. On a refreshing table, `AggPct` keeps every distinct value of each group, so its memory grows with the data. The T-Digest for each group stays a fixed size set by the compression factor. That makes `AggApproxPct` a good fit for percentiles over the full history of a [blink table](../../../conceptual/table-types.md#specialization-3-blink). `AggApproxPct` is especially efficient when it computes several percentiles of the same input column with the same compression in one [`aggBy`](./aggBy.md) call, because those percentiles share a single T-Digest.

## Examples

In this example, `AggApproxPct` returns the approximate 50th percentile of `Number` for each group in `X`, in the `ApproxMedian` column. The `ExactMedian` column holds the exact [median](./AggMed.md) of the same values, for comparison. Each group has 30 values, so there are two middle values. [`AggMed`](./AggMed.md) averages them, while `AggApproxPct` returns the higher one. In larger groups, the two columns can also differ because `AggApproxPct` estimates the percentile from each group's T-Digest instead of sorting every value.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggApproxPct
import static io.deephaven.api.agg.Aggregation.AggMed

source = emptyTable(90).update("X = ii % 3 == 0 ? `A` : ii % 3 == 1 ? `B` : `C`", "Number = (ii * 7919) % 1000")

result = source.aggBy([AggApproxPct(0.50, "ApproxMedian = Number"), AggMed("ExactMedian = Number")], "X")
```

In this example, `AggApproxPct` returns the approximate 25th and 75th percentiles of `Number` for each group in `X`. It uses a compression factor of 200, double the default. Each [`PctOut`](/core/javadoc/io/deephaven/api/agg/Aggregation.html#PctOut(double,java.lang.String)) names the output column for one percentile.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggApproxPct
import static io.deephaven.api.agg.Aggregation.PctOut

source = emptyTable(90).update("X = ii % 3 == 0 ? `A` : ii % 3 == 1 ? `B` : `C`", "Number = (ii * 7919) % 1000")

result = source.aggBy([AggApproxPct("Number", 200.0, PctOut(0.25, "P25"), PctOut(0.75, "P75"))], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create a rollup table](../../../how-to-guides/rollup-table.md)
- [`aggBy`](./aggBy.md)
- [`AggPct`](./AggPct.md)
- [`AggMed`](./AggMed.md)
- [`emptyTable`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggApproxPct(double,java.lang.String...))
