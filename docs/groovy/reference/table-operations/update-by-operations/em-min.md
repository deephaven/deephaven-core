---
title: EmMin
---

`EmMin` creates an exponential moving minimum (EM Min) for an [`updateBy`](./updateBy.md) table operation. The EM Min decays by ticks (rows) or by time. The formula for the EM Min of a column $X$ is:

$\min_0(X) = x_0$

$\min_i(X) = \min(a_i*\min_{i-1}(X), \; x_i)$

The decay factor $a_i$ depends on the decay unit:

- Tick-based: $a_i = e^{\frac{-1}{\tau}}$
- Time-based: $a_i = e^{\frac{-dt_i}{\tau}}$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). With time-based decay, a usable row also has a non-null timestamp. When the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $\tau$ is an [input parameter](#parameters) to the method. For tick-based decay, it is the decay rate in rows, set by `tickDecay`. For time-based decay, it is the time constant in nanoseconds, set by `timeDecay` or `durationDecay`.
- $dt_i$ (time-based decay only) is the time in nanoseconds between row $i - 1$ and row $i$.
- $\min_i(X)$ is the EM Min of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

Multiplying by $a_i$ moves the previous EM Min toward zero. In a column with only positive values, the EM Min therefore never increases under the default settings, and it approaches zero over successive rows or as time passes. When the EM Min is negative, the decay raises it, so a later value can become the new EM Min even when it is higher than an earlier minimum.

## Syntax

```groovy syntax
EmMin(tickDecay, pairs...)
EmMin(control, tickDecay, pairs...)
EmMin(control, timestampColumn, timeDecay, pairs...)
EmMin(control, timestampColumn, durationDecay, pairs...)
EmMin(timestampColumn, timeDecay, pairs...)
EmMin(timestampColumn, durationDecay, pairs...)
```

## Parameters

<ParamTable>
<Param name="control" type="OperationControl">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. If omitted, `EmMin` uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
<Param name="timestampColumn" type="String">

The column in the source table to use for timestamps. Used only for time-based decay. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../time/datetime/toInstant.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="tickDecay" type="double">

The decay rate for tick-based decay, in ticks (rows). Use a positive value. Larger values make the previous EM Min decay toward zero more slowly.

</Param>
<Param name="timeDecay" type="long">

The time constant for time-based decay, in nanoseconds. Use a positive value. Larger values make the previous EM Min decay toward zero more slowly.

</Param>
<Param name="durationDecay" type="Duration">

The time constant for time-based decay, as a [`Duration`](../../query-language/types/durations.md) object, such as the result of [`parseDuration("PT5S")`](../../time/datetime/parseDuration.md). Use a positive value. Larger values make the previous EM Min decay toward zero more slowly.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs:

- `"EmMinX = X"` writes the EM Min of `X` to a new column, `EmMinX`.
- `"X"` replaces `X` with its EM Min.
- Omitting the pairs calculates the EM Min for every numeric and `char` column in the table except the grouping columns.

With time-based decay and a `long` timestamp column, list the other columns explicitly. Omitting the pairs, or using the timestamp column as an input in a pair, causes the operation to fail.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Null, NaN, and timestamp handling

By default, a row that is not usable is skipped. A skipped row repeats the previous EM Min value. When no usable row precedes it, the result is null. With tick-based decay, skipped rows do not count as ticks.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with tick-based [`Ema`](./ema.md).

With time-based decay, timestamps affect the EM Min as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the EM Min does not decay. The effect of the row's value depends on the type of the input column:
  - `byte`, `short`, `int`, `long`, `char`, and `BigInteger`: A lower value becomes the new EM Min.
  - `float`, `double`, and `BigDecimal`: The value has no effect, and the row repeats the previous EM Min value.
- **First usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors)**: `RESET` clears the EM Min at a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value. The next usable row starts a new EM Min at its own value, even if its timestamp repeats an earlier one.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#bad-data-behaviors) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

Time-based decay can fail when `onNanValue` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors). Tick-based decay does not have this restriction.

## Examples

### Tick-based and time-based EM Min, no groups

The following example calculates the tick-based and time-based EM Min of the `X` column over all rows, writing the results to `EmMin_Tick_X` and `EmMin_Time_X`. The tick-based decay rate is 5 rows. The time constant is `5 * SECOND`, which is 5 seconds. [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(-25, 25)")

result = source.updateBy([EmMin(5, "EmMin_Tick_X = X"), EmMin("Timestamp", 5 * SECOND, "EmMin_Time_X = X")])
```

When an `X` value is lower than the decayed previous EM Min, it becomes the new EM Min. Otherwise, the previous EM Min decays toward zero.

Because consecutive rows are exactly one second apart, the 5-row decay and the 5-second decay produce the same decay factor, so `EmMin_Tick_X` and `EmMin_Time_X` are identical.

### Tick-based and time-based EM Min, one grouping column

The following example extends [Tick-based and time-based EM Min, no groups](#tick-based-and-time-based-em-min-no-groups), which computes the tick-based and time-based EM Min of `X`. It passes `Letter` as the grouping column in the `byColumns` argument, so `EmMin` calculates the EM Min separately for each letter.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(10).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(-25, 25)")

result = source.updateBy([EmMin(5, "EmMin_Tick_X = X"), EmMin("Timestamp", 5 * SECOND, "EmMin_Time_X = X")], "Letter")
```

Consecutive rows in each `Letter` group are two seconds apart, so the 5-second decay moves the previous EM Min closer to zero per row than the 5-row decay does. `EmMin_Time_X` therefore decays toward zero faster than `EmMin_Tick_X`.

### Multiple EM Min columns, multiple grouping columns

The following example extends [Tick-based and time-based EM Min, one grouping column](#tick-based-and-time-based-em-min-one-grouping-column). Each [`UpdateByOperation`](./updateBy.md#parameters) calculates the EM Min of both `X` and `Y`. The tick-based operation uses a decay rate of 2 rows, and the time-based operation uses a time constant of 3 seconds. The groups are unique combinations of the `Letter` and `Truth` columns.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(-25, 25)", "Y = randomInt(-25, 25)")

result = source.updateBy([EmMin(2, "EmMin_Tick_X = X", "EmMin_Tick_Y = Y"), EmMin("Timestamp", 3 * SECOND, "EmMin_Time_X = X", "EmMin_Time_Y = Y")], "Letter", "Truth")
```

Rows with the same `Letter` and `Truth` values form one group, so the time between consecutive rows in a group varies. The tick-based EM Min applies the same decay to each of those rows, and the time-based EM Min does not.

### Multiple EM Min operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EM Min columns, multiple grouping columns](#multiple-em-min-columns-multiple-grouping-columns), but gives each column and decay unit its own `EmMin` [`UpdateByOperation`](./updateBy.md#parameters). This allows each EM Min to have its own decay rate or time constant. Each output column name includes that value.

```groovy order=source,result
baseTime = parseInstant("2023-01-01T00:00:00 ET")

source = emptyTable(20).update("Timestamp = baseTime + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "Truth = randomBool()", "X = randomInt(-25, 25)", "Y = randomInt(-25, 25)")

emminTickX = EmMin(1, "EmMin_Tick_X_1row = X")
emminTickY = EmMin(5, "EmMin_Tick_Y_5rows = Y")
emminTimeX = EmMin("Timestamp", 2 * SECOND, "EmMin_Time_X_2sec = X")
emminTimeY = EmMin("Timestamp", 4 * SECOND, "EmMin_Time_Y_4sec = Y")

result = source.updateBy([emminTickX, emminTickY, emminTimeX, emminTimeY], "Letter", "Truth")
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
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`Ema`](./ema.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#EmMin(double,java.lang.String...))
