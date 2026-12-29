---
title: EmStd
---

`EmStd` creates an exponential moving standard deviation (EMSTD) for an [`updateBy`](./updateBy.md) table operation. The EMSTD decays by ticks (rows) or by time.

An EMSTD uses all preceding rows and gives recent rows more weight. For a standard deviation over a fixed window of rows or time, use [`RollingStd`](./rolling-std.md).

The formula for the EMSTD of a column $X$ is:

$\bar{x}_0 = x_0$

$\bar{x}_i = a_i*\bar{x}_{i-1} + (1-a_i)*x_i$

$s^2_0 = 0$

$s^2_i = a_i*(s^2_{i-1} + (1-a_i)*(x_i - \bar{x}_{i-1})^2)$

$s_i = \sqrt{s^2_i}$

The decay factor $a_i$ depends on the decay unit:

- Tick-based: $a_i = e^{\frac{-1}{\tau}}$
- Time-based: $a_i = e^{\frac{-dt_i}{\tau}}$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). With time-based decay, a usable row also has a non-null timestamp. When the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $\tau$ is an [input parameter](#parameters) to the method. For tick-based decay, it is the decay rate in rows, set by `tickDecay`. For time-based decay, it is the time constant in nanoseconds, set by `timeDecay` or `durationDecay`.
- $dt_i$ (time-based decay only) is the time in nanoseconds between row $i - 1$ and row $i$.
- $\bar{x}_i$ is the [exponential moving average](./ema.md) of $X$ at row $i$.
- $s^2_i$ is the exponential moving variance of $X$ at row $i$.
- $s_i$ is the EMSTD of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

> [!NOTE]
> In the formula above, $s^2_0 = 0$ yields the correct results for subsequent calculations. However, sample variance for fewer than two data points is undefined, so the first usable row in each group produces `NaN`, or null when the output column is `BigDecimal`.

## Syntax

```groovy syntax
EmStd(tickDecay, pairs...)
EmStd(control, tickDecay, pairs...)
EmStd(control, timestampColumn, timeDecay, pairs...)
EmStd(control, timestampColumn, durationDecay, pairs...)
EmStd(timestampColumn, timeDecay, pairs...)
EmStd(timestampColumn, durationDecay, pairs...)
```

## Parameters

<ParamTable>
<Param name="control" type="OperationControl">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. If omitted, `EmStd` uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
<Param name="timestampColumn" type="String">

The column in the source table to use for timestamps. Used only for time-based decay. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../time/datetime/toInstant.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="tickDecay" type="double">

The decay rate for tick-based decay, in ticks (rows). Use a positive value. Larger values give earlier rows more weight, so the EMSTD changes more slowly.

</Param>
<Param name="timeDecay" type="long">

The time constant for time-based decay, in nanoseconds. Use a positive value. Larger values give earlier rows more weight, so the EMSTD changes more slowly.

</Param>
<Param name="durationDecay" type="Duration">

The time constant for time-based decay, as a [`Duration`](../../query-language/types/durations.md) object, such as the result of [`parseDuration("PT5S")`](../../time/datetime/parseDuration.md). Use a positive value. Larger values give earlier rows more weight, so the EMSTD changes more slowly.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs:

- `"EmStdX = X"` writes the EMSTD of `X` to a new column, `EmStdX`.
- `"X"` replaces `X` with its EMSTD.
- Omitting the pairs calculates the EMSTD for every numeric and `char` column in the table except the grouping columns.

With time-based decay and a `long` timestamp column, list the other columns explicitly. Omitting the pairs, or using the timestamp column as an input in a pair, causes the operation to fail.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Null, NaN, and timestamp handling

By default, a row that is not usable is skipped. A skipped row repeats the previous EMSTD value. When no usable row precedes it, the result is `NaN`, or null when the output column is `BigDecimal`. With tick-based decay, skipped rows do not count as ticks.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with tick-based [`Ema`](./ema.md). With `RESET`, the result is `NaN` for the [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) row and for the next usable row, which starts a new EMSTD. Both results are null when the output column is `BigDecimal`.

With time-based decay, timestamps affect the EMSTD as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the row repeats the previous EMSTD value and has no effect on later rows. The exception is the second usable row of an EMSTD when the output column is `double`. Its result is 0 instead of a repeated `NaN`.
- **First usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors)**: `RESET` clears the EMSTD at a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value. The next usable row starts a new EMSTD, even if its timestamp repeats an earlier one. The result for that row is `NaN`, or null when the output column is `BigDecimal`.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#bad-data-behaviors) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

Time-based decay can fail when `onNanValue` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors). Tick-based decay does not have this restriction.

## Examples

### Tick-based and time-based EMSTD, no groups

The following example calculates the tick-based and time-based EMSTD of the `X` column over all rows, writing the results to `EmStd_Tick_X` and `EmStd_Time_X`. The tick-based decay rate is 5 rows. The time constant is `5 * SECOND`, which is 5 seconds. [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy([EmStd(5, "EmStd_Tick_X = X"), EmStd("Timestamp", 5 * SECOND, "EmStd_Time_X = X")])
```

Because consecutive rows are exactly one second apart, the 5-row decay and the 5-second decay produce the same decay factor, so `EmStd_Tick_X` and `EmStd_Time_X` are identical. The first row is `NaN` in both columns because a standard deviation needs at least two values.

### Tick-based and time-based EMSTD, one grouping column

The following example extends [Tick-based and time-based EMSTD, no groups](#tick-based-and-time-based-emstd-no-groups), which computes the tick- and time-based EMSTD of `X`. It passes `Letter` as the grouping column in the `byColumns` argument, so `EmStd` calculates the EMSTD separately for each letter.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)")

result = source.updateBy([EmStd(5, "EmStd_Tick_X = X"), EmStd("Timestamp", 5 * SECOND, "EmStd_Time_X = X")], "Letter")
```

Rows in each `Letter` group are two seconds apart, so the 5-row decay and the 5-second decay produce different decay factors. The first row in each group is `NaN` in both columns. After that, `EmStd_Tick_X` and `EmStd_Time_X` can differ.

### Multiple EMSTD columns, multiple grouping columns

The following example extends [Tick-based and time-based EMSTD, one grouping column](#tick-based-and-time-based-emstd-one-grouping-column). Each [`UpdateByOperation`](./updateBy.md#parameters) calculates the EMSTD of both `X` and `Y`. The tick-based operation uses a decay rate of 2 rows, and the time-based operation uses a time constant of 3 seconds. The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(0, 25)", "Y = randomInt(0, 25)")

result = source.updateBy([EmStd(2, "EmStd_Tick_X = X", "EmStd_Tick_Y = Y"), EmStd("Timestamp", 3 * SECOND, "EmStd_Time_X = X", "EmStd_Time_Y = Y")], "Letter", "Truth")
```

### Multiple EMSTD operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMSTD columns, multiple grouping columns](#multiple-emstd-columns-multiple-grouping-columns), but gives each column and decay unit its own `EmStd` [`UpdateByOperation`](./updateBy.md#parameters). This allows each EMSTD to have its own decay rate or time constant. Each output column name includes that value.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(0, 25)", "Y = randomInt(0, 25)")

emstdTickX = EmStd(1, "EmStd_Tick_X_1row = X")
emstdTickY = EmStd(5, "EmStd_Tick_Y_5rows = Y")
emstdTimeX = EmStd("Timestamp", 2 * SECOND, "EmStd_Time_X_2sec = X")
emstdTimeY = EmStd("Timestamp", 4 * SECOND, "EmStd_Time_Y_4sec = Y")

result = source.updateBy([emstdTickX, emstdTickY, emstdTimeX, emstdTimeY], "Letter", "Truth")
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to calculate exponential moving aggregations](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`Ema`](./ema.md)
- [`RollingStd`](./rolling-std.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#EmStd(double,java.lang.String...))
