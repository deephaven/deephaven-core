---
title: RollingFormula
---

`RollingFormula` creates a rolling calculation from a user-defined [formula](../../../how-to-guides/formulas.md) for an [`updateBy`](./updateBy.md) table operation. For each row, it applies a formula to the values in a window of rows. The window is measured in ticks, which are rows, or in time.

For common calculations, Deephaven has dedicated operations, such as [`RollingSum`](./rolling-sum.md) and [`RollingAvg`](./rolling-avg.md). To keep the values in each window as an array, use [`RollingGroup`](./rolling-group.md).

There are two ways to call it:

- **Named columns**: The formula names its output column and its input columns, as in `RollingFormula(3, "Total = sum(Price * Size)")`. A formula can use several input columns. This is the preferred form.
- **Placeholder**: The formula uses the placeholder in `paramToken` for its input, and `pairs` lists the columns to apply it to, as in `RollingFormula(3, "sum(x * x)", "x", "Out = Price")`. This form applies the same formula to one or more columns, one column at a time. This form is deprecated.

## Syntax

```groovy syntax
RollingFormula(revTicks, formula)
RollingFormula(revTicks, fwdTicks, formula)
RollingFormula(timestampCol, revTime, formula)
RollingFormula(timestampCol, revTime, fwdTime, formula)
RollingFormula(timestampCol, revDuration, formula)
RollingFormula(timestampCol, revDuration, fwdDuration, formula)
RollingFormula(revTicks, formula, paramToken, pairs...)
RollingFormula(revTicks, fwdTicks, formula, paramToken, pairs...)
RollingFormula(timestampCol, revTime, formula, paramToken, pairs...)
RollingFormula(timestampCol, revTime, fwdTime, formula, paramToken, pairs...)
RollingFormula(timestampCol, revDuration, formula, paramToken, pairs...)
RollingFormula(timestampCol, revDuration, fwdDuration, formula, paramToken, pairs...)
```

## Parameters

<ParamTable>
<Param name="revTicks" type="long">

The look-behind window size, in ticks (rows). The current row is included, so `3` covers the current row and the two rows before it. A negative value starts the window after the current row. See [Window bounds](#window-bounds).

</Param>
<Param name="fwdTicks" type="long">

The look-ahead window size, in ticks (rows). The current row is not included, so `3` covers the three rows after it. A negative value ends the window before the current row. If omitted, the window ends at the current row. See [Window bounds](#window-bounds).

</Param>
<Param name="timestampCol" type="String">

The name of the column containing timestamps. Used only for time-based windows. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../time/datetime/toInstant.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="revTime" type="long">

The look-behind window size, in nanoseconds. A negative value starts the window after the current row's timestamp. See [Window bounds](#window-bounds).

</Param>
<Param name="fwdTime" type="long">

The look-ahead window size, in nanoseconds. A negative value ends the window before the current row's timestamp. If omitted, the window ends at the current row's timestamp. See [Window bounds](#window-bounds).

</Param>
<Param name="revDuration" type="Duration">

The look-behind window size, as a [`Duration`](../../query-language/types/durations.md) object, such as the result of [`parseDuration("PT5S")`](../../time/datetime/parseDuration.md). A negative value starts the window after the current row's timestamp. See [Window bounds](#window-bounds).

</Param>
<Param name="fwdDuration" type="Duration">

The look-ahead window size, as a [`Duration`](../../query-language/types/durations.md) object. A negative value ends the window before the current row's timestamp. If omitted, the window ends at the current row's timestamp. See [Window bounds](#window-bounds).

</Param>
<Param name="formula" type="String">

The formula to apply to each window. When `paramToken` is not given, the formula must name its output column, as in `"Total = sum(Price * Size)"`.

A formula can use:

- Input columns. Each one is an [array](../../query-language/types/arrays.md) of the values in the window. `Instant` input columns are not supported. Boolean input columns are supported only when `paramToken` is given.
- Grouping columns, when `paramToken` is not given. A grouping column is a column that the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names. Every row in a group has the same value, so the formula receives a single value, not an array.
- [Built-in functions](../../query-language/query-library/auto-imported/index.md) such as `sum`, `avg`, `min`, and `max`.
- Arithmetic operators such as `+`, `-`, `*`, and `/`.
- User-defined [Groovy closures](../../../how-to-guides/groovy-closures.md).

A formula cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`, or [column arrays](../../query-language/types/arrays.md#columns-as-arrays) such as `Price_`.

</Param>
<Param name="paramToken" type="String">

The name that stands for the input column in `formula`. For example, if `formula` is `"sum(x * x)"`, then `paramToken` is `"x"`. Use of this parameter is deprecated.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs. Used only with `paramToken`:

- `"Out = X"` applies the formula to `X` and writes the result to a new column, `Out`.
- `"X"` replaces `X` with the result.
- Omitting the pairs applies the formula to every column in the table except the grouping columns and, for time-based windows, the timestamp column. If one of those columns is an `Instant` column, or has a type that the formula does not support, list the other columns explicitly.

With a time-based window, a pair that uses the timestamp column as its input is ignored, and its output column is not created. If it is the only pair, the operation fails.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Window bounds

### Tick-based bounds

The current row counts toward `revTicks` and not toward `fwdTicks`. A negative value moves that end of the window to the other side of the current row. The following table shows the rows that some windows cover:

| `revTicks` | `fwdTicks` | Rows in the window                                                           |
| ---------- | ---------- | ---------------------------------------------------------------------------- |
| `1`        | `0`        | The current row only                                                         |
| `10`       | `0`        | The 9 rows before the current row, and the current row                       |
| `0`        | `10`       | The 10 rows after the current row                                            |
| `10`       | `10`       | The 9 rows before the current row, the current row, and the 10 rows after it |
| `10`       | `-5`       | 5 rows: from 9 rows before the current row through 5 rows before it          |
| `11`       | `-1`       | 10 rows: from 10 rows before the current row through 1 row before it         |
| `-5`       | `10`       | 5 rows: from 6 rows after the current row through 10 rows after it           |

The sum of `revTicks` and `fwdTicks` is the window size in rows. It must be at least 1.

When the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names grouping columns, a window holds only rows from the current row's group, and ticks count rows within that group. Near the start or end of the table or group, a window holds only the rows that exist.

### Time-based bounds

A window starts `revTime` or `revDuration` before the current row's timestamp and ends `fwdTime` or `fwdDuration` after it. Both ends are inclusive. A negative value moves that end of the window to the other side of the current row's timestamp. The following table shows the time ranges that some windows cover:

| `revDuration`            | `fwdDuration`            | Timestamps in the window                                                       |
| ------------------------ | ------------------------ | ------------------------------------------------------------------------------ |
| `parseDuration("PT0S")`  | `parseDuration("PT0S")`  | The current row's timestamp only                                               |
| `parseDuration("PT10M")` | `parseDuration("PT0S")`  | From 10 minutes before the current row's timestamp through that timestamp      |
| `parseDuration("PT0S")`  | `parseDuration("PT10M")` | From the current row's timestamp through 10 minutes after it                   |
| `parseDuration("PT10M")` | `parseDuration("PT10M")` | From 10 minutes before the current row's timestamp through 10 minutes after it |
| `parseDuration("PT10M")` | `parseDuration("-PT5M")` | From 10 minutes before the current row's timestamp through 5 minutes before it |
| `parseDuration("-PT5M")` | `parseDuration("PT10M")` | From 5 minutes after the current row's timestamp through 10 minutes after it   |

A window includes every row whose timestamp is in its range, including other rows with the same timestamp as the current row. The sum of the two values cannot be negative.

When the `byColumns` argument of [`updateBy`](./updateBy.md#parameters) names grouping columns, a window holds only rows from the current row's group.

## Null, NaN, and timestamp handling

Values and windows are handled as follows:

- **Null and NaN values**: [Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are passed to the formula, and the functions in the formula decide how to handle them. For example, `sum` skips null values.
- **Windows with no rows**: The formula receives empty arrays. For example, `count(X)` returns 0 and `sum(X)` returns null.
- **Null timestamps (time-based windows only)**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Formula with one input column

The following example calculates the sum of squared prices for each ticker. It uses a tick-based window of three rows: the current row and the two rows before it with the same ticker.

```groovy order=result,source
source = emptyTable(10).update("Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`", "Price = 100.0 + (i * 37) % 50", "Size = i % 3 + 1")

formulaTick = RollingFormula(3, "SumPriceSquared = sum(Price * Price)")

result = source.updateBy([formulaTick], "Ticker")
```

In the fifth row of `result`, the window holds the prices 100.0, 124.0, and 148.0, so `SumPriceSquared` is `47280.0`.

### Formula with multiple input columns, tick-based and time-based windows

The following example uses both `Price` and `Size` to calculate a rolling volume-weighted average price (VWAP) for each ticker, over three windows:

- `formulaTick`: the current row and the two rows before it with the same ticker.
- `formulaTime`: from 2 seconds before the current row's timestamp through that timestamp. The size is given in nanoseconds, with the built-in constant [`SECOND`](../../query-language/query-library/auto-imported/time.md).
- `formulaDuration`: from 2 seconds before the current row's timestamp through 2 seconds after it. The sizes are given as `Duration` objects from [`parseDuration`](../../time/datetime/parseDuration.md).

Rows with the same ticker are two seconds apart.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T09:30:00 ET' + i * SECOND", "Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`", "Price = 100.0 + (i * 37) % 50", "Size = i % 3 + 1")

formulaTick = RollingFormula(3, "VwapTick = sum(Price * Size) / sum(Size)")
formulaTime = RollingFormula("Timestamp", 2 * SECOND, "VwapTime = sum(Price * Size) / sum(Size)")
formulaDuration = RollingFormula("Timestamp", parseDuration("PT2S"), parseDuration("PT2S"), "VwapDuration = sum(Price * Size) / sum(Size)")

result = source.updateBy([formulaTick, formulaTime, formulaDuration], "Ticker")
```

In the fifth row of `result`:

- `VwapTick` is `128.0`. The window holds the prices 100.0, 124.0, and 148.0 with sizes 1, 3, and 2.
- `VwapTime` is `133.6`. The window holds the prices 124.0 and 148.0 with sizes 3 and 2.
- `VwapDuration` is approximately `131.67`. The window holds the prices 124.0, 148.0, and 122.0 with sizes 3, 2, and 1.

### Formula with a grouping column

The following example uses the same source table and window as [Formula with one input column](#formula-with-one-input-column). Its formula uses `Ticker`, which is the grouping column in the `byColumns` argument. `Ticker` is a single string in the formula, and `Price` is an array.

```groovy order=result,source
source = emptyTable(10).update("Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`", "Price = 100.0 + (i * 37) % 50", "Size = i % 3 + 1")

formulaTick = RollingFormula(3, "Summary = Ticker + `: ` + max(Price)")

result = source.updateBy([formulaTick], "Ticker")
```

In the fifth row of `result`, `Summary` is `NVDA: 148.0`.

### Formula with a placeholder

The following example uses the deprecated placeholder form to apply one formula to two columns. The `paramToken` argument, `"x"`, names the placeholder `x`, which stands for `Price` in one calculation and for `Size` in the other. The source table and window are the same as in [Formula with one input column](#formula-with-one-input-column).

```groovy order=result,source
source = emptyTable(10).update("Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`", "Price = 100.0 + (i * 37) % 50", "Size = i % 3 + 1")

formulaTick = RollingFormula(3, "sum(x * x)", "x", "SumPriceSquared = Price", "SumSizeSquared = Size")

result = source.updateBy([formulaTick], "Ticker")
```

`SumPriceSquared` has the same values as in [Formula with one input column](#formula-with-one-input-column).

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to use formulas](../../../how-to-guides/formulas.md)
- [How to work with arrays](../../../how-to-guides/work-with-arrays.md)
- [How to use Groovy closures in query strings](../../../how-to-guides/groovy-closures.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Built-in functions](../../query-language/query-library/auto-imported/index.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`RollingSum`](./rolling-sum.md)
- [`RollingAvg`](./rolling-avg.md)
- [`RollingGroup`](./rolling-group.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#RollingFormula(long,long,java.lang.String))
