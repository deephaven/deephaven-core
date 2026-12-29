---
title: Ems
---

`Ems` creates an exponential moving sum (EMS) for an [`updateBy`](./updateBy.md) table operation. The EMS decays by ticks (rows) or by time: the contribution of each value shrinks as later rows move further from it.

An EMS reflects both the size and the number of recent values. For a smoothed value on the same scale as the data, use an exponential moving average with [`Ema`](./ema.md).

The formula for the EMS of a column $X$ is:

$\mathcal{S}_0 = x_0$

$\mathcal{S}_i = a_i*\mathcal{S}_{i-1} + x_i$

The decay factor $a_i$ depends on the decay unit:

- Tick-based: $a_i = e^{\frac{-1}{\tau}}$
- Time-based: $a_i = e^{\frac{-dt_i}{\tau}}$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). With time-based decay, a usable row also has a non-null timestamp. When the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $\tau$ is an [input parameter](#parameters) to the method. For tick-based decay, it is the decay rate in rows, set by `tickDecay`. For time-based decay, it is the time constant in nanoseconds, set by `timeDecay` or `durationDecay`.
- $dt_i$ (time-based decay only) is the time in nanoseconds between row $i - 1$ and row $i$.
- $\mathcal{S}_i$ is the EMS of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

## Syntax

```groovy syntax
Ems(tickDecay, pairs...)
Ems(control, tickDecay, pairs...)
Ems(control, timestampColumn, timeDecay, pairs...)
Ems(control, timestampColumn, durationDecay, pairs...)
Ems(timestampColumn, timeDecay, pairs...)
Ems(timestampColumn, durationDecay, pairs...)
```

## Parameters

<ParamTable>
<Param name="control" type="OperationControl">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. If omitted, `Ems` uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
<Param name="timestampColumn" type="String">

The column in the source table to use for timestamps. Used only for time-based decay. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../time/datetime/toInstant.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="tickDecay" type="double">

The decay rate for tick-based decay, in ticks (rows). Use a positive value. Larger values make the contributions of earlier rows decay more slowly.

</Param>
<Param name="timeDecay" type="long">

The time constant for time-based decay, in nanoseconds. Use a positive value. Larger values make the contributions of earlier rows decay more slowly.

</Param>
<Param name="durationDecay" type="Duration">

The time constant for time-based decay, as a [`Duration`](../../query-language/types/durations.md) object, such as the result of [`parseDuration("PT5S")`](../../time/datetime/parseDuration.md). Use a positive value. Larger values make the contributions of earlier rows decay more slowly.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs:

- `"EmsX = X"` writes the EMS of `X` to a new column, `EmsX`.
- `"X"` replaces `X` with its EMS.
- Omitting the pairs calculates the EMS for every numeric and `char` column in the table except the grouping columns.

With time-based decay and a `long` timestamp column, list the other columns explicitly. Omitting the pairs, or using the timestamp column as an input in a pair, causes the operation to fail.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Null, NaN, and timestamp handling

By default, a row that is not usable is skipped. A skipped row repeats the previous EMS value. When no usable row precedes it, the result is null. With tick-based decay, skipped rows do not count as ticks.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with tick-based [`Ema`](./ema.md).

With time-based decay, timestamps affect the EMS as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the EMS does not decay. The effect of the row's value depends on the type of the input column:
  - `byte`, `short`, `int`, `long`, `char`, and `BigInteger`: The value is added to the EMS.
  - `float`, `double`, and `BigDecimal`: The value is not added, and the row repeats the previous EMS value.
- **First usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors)**: `RESET` clears the EMS at a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value. The next usable row starts a new EMS at its own value, even if its timestamp repeats an earlier one.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#bad-data-behaviors) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

Time-based decay can fail when `onNanValue` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors). Tick-based decay does not have this restriction.

## Examples

### Tick-based and time-based EMS, no groups

The following example calculates the tick-based and time-based EMS of the `X` column over all rows, writing the results to `EmsTickX` and `EmsTimeX`. The tick-based decay rate is 5 rows. The time constant is `5 * SECOND`, which is 5 seconds. [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy([Ems(5, "EmsTickX = X"), Ems("Timestamp", 5 * SECOND, "EmsTimeX = X")])
```

Because consecutive rows are exactly one second apart, the 5-row decay and the 5-second decay produce the same decay factor, so `EmsTickX` and `EmsTimeX` are identical.

### Tick-based and time-based EMS, one grouping column

The following example extends [Tick-based and time-based EMS, no groups](#tick-based-and-time-based-ems-no-groups), which computes the tick- and time-based EMS of `X`. It passes `Letter` as the grouping column in the `byColumns` argument, so `Ems` calculates the EMS separately for each letter.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

result = source.updateBy([Ems(5, "EmsTickX = X"), Ems("Timestamp", 5 * SECOND, "EmsTimeX = X")], "Letter")
```

Rows in each `Letter` group are two seconds apart, so the time-based EMS decays by two seconds per row while the tick-based EMS decays by one row. `EmsTickX` and `EmsTimeX` therefore differ once a group has an earlier nonzero value to decay, starting at the fourth row of `result`.

### Multiple EMS columns, multiple grouping columns

The following example extends [Tick-based and time-based EMS, one grouping column](#tick-based-and-time-based-ems-one-grouping-column). Each [`UpdateByOperation`](./updateBy.md#parameters) calculates the EMS of both `X` and `Y`. The tick-based operation uses a decay rate of 2 rows, and the time-based operation uses a time constant of 3 seconds. The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = i", "Y = randomInt(5, 10)")

result = source.updateBy([Ems(2, "EmsTickX = X", "EmsTickY = Y"), Ems("Timestamp", 3 * SECOND, "EmsTimeX = X", "EmsTimeY = Y")], "Letter", "Truth")
```

### Multiple EMS operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMS columns, multiple grouping columns](#multiple-ems-columns-multiple-grouping-columns), but gives each column and decay unit its own `Ems` [`UpdateByOperation`](./updateBy.md#parameters). This allows each EMS to have its own decay rate or time constant. Each output column name includes that value.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = i", "Y = randomInt(5, 10)")

emsTickX = Ems(1, "EmsTickX_1row = X")
emsTickY = Ems(5, "EmsTickY_5rows = Y")
emsTimeX = Ems("Timestamp", 2 * SECOND, "EmsTimeX_2sec = X")
emsTimeY = Ems("Timestamp", 4 * SECOND, "EmsTimeY_4sec = Y")

result = source.updateBy([emsTickX, emsTickY, emsTimeX, emsTimeY], "Letter", "Truth")
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to use exponential moving aggregations](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [Durations](../../query-language/types/durations.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`Ema`](./ema.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#Ems(double,java.lang.String...))
