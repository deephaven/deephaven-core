---
title: Ema
---

`Ema` creates an exponential moving average (EMA) for an [`updateBy`](./updateBy.md) table operation. The EMA decays by ticks (rows) or by time. The formula for the EMA of a column $X$ is:

$\bar{x}_0 = x_0$

$\bar{x}_i = a*\bar{x}_{i-1} + (1-a)*x_i$

The decay factor $a$ depends on the decay unit:

- Tick-based: $a = e^{\frac{-1}{\tau}}$
- Time-based: $a = e^{\frac{-dt}{\tau}}$

Where:

- $\tau$ is the decay rate, set by the `tickDecay`, `timeDecay`, or `durationDecay` [input parameter](#parameters).
- $dt$ (time-based decay only) is the time in nanoseconds since the previous row in the same group that has a valid value and a non-null timestamp.
- $\bar{x}_i$ is the EMA of $X$ at row $i$.
- $\bar{x}_0$, the first EMA value, is the first value in the column, or in the group when grouping columns are given, that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) ($x_0$). With time-based decay, that row must also have a non-null timestamp. This and the skip rule below describe the default [`OperationControl`](./OperationControl.md) settings.
- $x_i$ is the current value.
- $i$ denotes the row. $i - 1$ is the previous row in the same group that has a valid value (and, with time-based decay, a non-null timestamp).

By default, rows with [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) values are skipped and do not count as a tick. A skipped row repeats the previous EMA value, or is null when no earlier row in the group has a valid value. To change this, pass an [`OperationControl`](./OperationControl.md). With time-based decay, a row with a valid value and a null timestamp is always skipped in the same way, regardless of [`OperationControl`](./OperationControl.md). The [`OperationControl` examples](./OperationControl.md#examples) use `Ema`.

## Syntax

```groovy syntax
Ema(tickDecay, pairs...)
Ema(control, tickDecay, pairs...)
Ema(control, timestampColumn, timeDecay, pairs...)
Ema(control, timestampColumn, durationDecay, pairs...)
Ema(timestampColumn, timeDecay, pairs...)
Ema(timestampColumn, durationDecay, pairs...)
```

## Parameters

<ParamTable>
<Param name="control" type="OperationControl">

Defines how special cases should behave. If omitted, `Ema` uses default [`OperationControl`](./OperationControl.md) settings.

</Param>
<Param name="timestampColumn" type="String">

The column in the source table to use for timestamps. Used only for time-based decay. The column must be an `Instant`, `ZonedDateTime`, or `long` column. Within each group, a timestamp that is earlier than the previous valid row's timestamp causes the operation to fail.

</Param>
<Param name="tickDecay" type="double">

Tick-based decay only. The decay rate in ticks (rows). Larger values give earlier rows more weight, so the EMA changes more slowly.

</Param>
<Param name="timeDecay" type="long">

The time-based decay rate in nanoseconds. Larger values give earlier rows more weight, so the EMA changes more slowly.

</Param>
<Param name="durationDecay" type="Duration">

The time-based decay rate as a `Duration` object. Larger values give earlier rows more weight, so the EMA changes more slowly.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs, each in the form `"Output = Input"`, such as `"EmaX = X"`. A bare column name, such as `"X"`, replaces that column with its EMA. If no pairs are given, `Ema` calculates the EMA for every numeric and `char` column in the table except the grouping columns and, with time-based decay, the timestamp column. Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

### Tick-based and time-based EMA, no groups

The following example calculates the tick-based and time-based EMA of the `X` column over all rows, writing the results to `EmaTickX` and `EmaTimeX`. The tick decay rate is 5 rows. The time decay rate is `5 * SECOND`, which is 5 seconds; [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy([Ema(5, "EmaTickX = X"), Ema("Timestamp", 5 * SECOND, "EmaTimeX = X")])
```

Because consecutive rows are exactly one second apart, the 5-row decay and the 5-second decay produce the same decay factor, so `EmaTickX` and `EmaTimeX` are identical. In the next example, rows in each `Letter` group are two seconds apart, and the two columns differ.

### Tick-based and time-based EMA, one grouping column

The following example extends [Tick-based and time-based EMA, no groups](#tick-based-and-time-based-ema-no-groups), which computes the tick- and time-based EMA of `X`. It passes `Letter` as the grouping column in the `byColumns` argument, so `Ema` calculates the EMA separately for each letter.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy([Ema(5, "EmaTickX = X"), Ema("Timestamp", 5 * SECOND, "EmaTimeX = X")], "Letter")
```

### Multiple EMA columns, multiple grouping columns

The following example extends [Tick-based and time-based EMA, one grouping column](#tick-based-and-time-based-ema-one-grouping-column). Each [`UpdateByOperation`](./updateBy.md#parameters) calculates the EMA of both `X` and `Y`. The tick-based operation uses a decay rate of 2 rows, and the time-based operation uses a decay rate of 3 seconds. The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = i", "Y = randomInt(5, 10)")

result = source.updateBy([Ema(2, "EmaTickX = X", "EmaTickY = Y"), Ema("Timestamp", 3 * SECOND, "EmaTimeX = X", "EmaTimeY = Y")], "Letter", "Truth")
```

### Multiple EMA operations, multiple grouping columns

The following example uses the same table and groups as [Multiple EMA columns, multiple grouping columns](#multiple-ema-columns-multiple-grouping-columns), but gives each column and decay unit its own `Ema` [`UpdateByOperation`](./updateBy.md#parameters). This allows each EMA to have its own decay rate. The output column names reflect the decay rates.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = i", "Y = randomInt(5, 10)")

emaTickX = Ema(1, "EmaTickX_1row = X")
emaTickY = Ema(5, "EmaTickY_5rows = Y")
emaTimeX = Ema("Timestamp", 3 * SECOND, "EmaTimeX_3sec = X")
emaTimeY = Ema("Timestamp", 4 * SECOND, "EmaTimeY_4sec = Y")

result = source.updateBy([emaTickX, emaTickY, emaTimeX, emaTimeY], "Letter", "Truth")
```

## Related documentation

- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to calculate an EMA](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#Ema(double,java.lang.String...))
