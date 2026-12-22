---
title: RollingProduct
---

`RollingProduct` creates a rolling product for an [`updateBy`](./updateBy.md) table operation. For each row, it multiplies the values in a window of rows. The window is measured in ticks, which are rows, or in time.

To multiply all rows so far instead of a fixed window, use [`CumProd`](./cum-prod.md).

## Syntax

```groovy syntax
RollingProduct(revTicks, fwdTicks, pairs...)
RollingProduct(timestampCol, revTime, pairs...)
RollingProduct(timestampCol, revTime, fwdTime, pairs...)
RollingProduct(timestampCol, revDuration, pairs...)
RollingProduct(timestampCol, revDuration, fwdDuration, pairs...)
```

## Parameters

<ParamTable>
<Param name="revTicks" type="long">

The look-behind window size, in ticks (rows). The current row is included, so `3` covers the current row and the two rows before it. A negative value starts the window after the current row. See [Window bounds](#window-bounds).

</Param>
<Param name="fwdTicks" type="long">

The look-ahead window size, in ticks (rows). The current row is not included, so `3` covers the three rows after it. A negative value ends the window before the current row. Required for tick-based windows. See [Window bounds](#window-bounds).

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
<Param name="pairs" type="String...">

The input/output column name pairs:

- `"ProdX = X"` writes the rolling product of `X` to a new column, `ProdX`.
- `"X"` replaces `X` with its rolling product.
- Omitting the pairs calculates the rolling product for every numeric and `char` column in the table except the grouping columns.

Boolean columns are not supported. If the table has a Boolean column, list the other columns explicitly.

With a time-based window and a `long` timestamp column, list the other columns explicitly. Omitting the pairs, or using the timestamp column as an input in a pair, causes the operation to fail.

Output columns are `double`. `BigInteger` and `BigDecimal` inputs keep their type.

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

[Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values affect the rolling product as follows:

- **Null values**: Null values are skipped. The result is null when the window has no rows, or only null values.
- **NaN values**: The result is NaN for every row whose window contains a NaN value.
- **Null timestamps (time-based windows only)**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Tick-based windows

The following example calculates the rolling product of `X` over four tick-based windows:

- `opBehind`: the current row and the two rows before it.
- `opBefore`: the two rows before the current row.
- `opAfter`: the three rows after the current row.
- `opMiddle`: the previous row, the current row, and the next row.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

opBehind = RollingProduct(3, 0, "ProdBehind = X")
opBefore = RollingProduct(3, -1, "ProdBefore = X")
opAfter = RollingProduct(0, 3, "ProdAfter = X")
opMiddle = RollingProduct(2, 1, "ProdMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle])
```

In the fifth row of `result`, where `X` is 5:

- `ProdBehind` is `60.0`, the product of 3, 4, and 5.
- `ProdBefore` is `12.0`, the product of 3 and 4.
- `ProdAfter` is `336.0`, the product of 6, 7, and 8.
- `ProdMiddle` is `120.0`, the product of 4, 5, and 6.

The first row has no rows before it, so `ProdBefore` is null there. The last row has no rows after it, so `ProdAfter` is null there.

### Tick-based windows within groups

The following example extends [Tick-based windows](#tick-based-windows), which uses windows behind, before, after, and around the current row. It passes `Letter` as the grouping column in the `byColumns` argument, so each window holds only rows with the same letter as the current row. Ticks count rows within each group. For example, the previous row in the same group is two rows earlier in the table.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

opBehind = RollingProduct(3, 0, "ProdBehind = X")
opBefore = RollingProduct(3, -1, "ProdBefore = X")
opAfter = RollingProduct(0, 3, "ProdAfter = X")
opMiddle = RollingProduct(2, 1, "ProdMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle], "Letter")
```

In the fifth row of `result`, where `X` is 5:

- `ProdBehind` is `15.0`, the product of 1, 3, and 5.
- `ProdBefore` is `3.0`, the product of 1 and 3.
- `ProdAfter` is `63.0`, the product of 7 and 9.
- `ProdMiddle` is `105.0`, the product of 3, 5, and 7.

### Time-based windows

The following example calculates the rolling product of `X` over four time-based windows. The rows are one second apart. [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds. The windows are:

- `opBehind`: from 2 seconds before the current row's timestamp through that timestamp. `fwdTime` is not given, so the window ends at the current row's timestamp.
- `opBefore`: from 4 seconds before the current row's timestamp through 1 second before it.
- `opAfter`: from 1 second after the current row's timestamp through 4 seconds after it.
- `opMiddle`: from 2 seconds before the current row's timestamp through 2 seconds after it.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

opBehind = RollingProduct("Timestamp", 2 * SECOND, "ProdBehind = X")
opBefore = RollingProduct("Timestamp", 4 * SECOND, -1 * SECOND, "ProdBefore = X")
opAfter = RollingProduct("Timestamp", -1 * SECOND, 4 * SECOND, "ProdAfter = X")
opMiddle = RollingProduct("Timestamp", 2 * SECOND, 2 * SECOND, "ProdMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle])
```

In the fifth row of `result`, where `X` is 5:

- `ProdBehind` is `60.0`, the product of 3, 4, and 5.
- `ProdBefore` is `24.0`, the product of 1, 2, 3, and 4.
- `ProdAfter` is `3024.0`, the product of 6, 7, 8, and 9.
- `ProdMiddle` is `2520.0`, the product of 3, 4, 5, 6, and 7.

### Time-based windows within groups

The following example uses the same source table and windows as [Time-based windows](#time-based-windows), but gives the window sizes as `Duration` objects from [`parseDuration`](../../time/datetime/parseDuration.md). It also passes `Letter` as the grouping column. Rows in each group are two seconds apart, so each window holds fewer rows than in the previous example.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

opBehind = RollingProduct("Timestamp", parseDuration("PT2S"), "ProdBehind = X")
opBefore = RollingProduct("Timestamp", parseDuration("PT4S"), parseDuration("-PT1S"), "ProdBefore = X")
opAfter = RollingProduct("Timestamp", parseDuration("-PT1S"), parseDuration("PT4S"), "ProdAfter = X")
opMiddle = RollingProduct("Timestamp", parseDuration("PT2S"), parseDuration("PT2S"), "ProdMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle], "Letter")
```

In the fifth row of `result`, where `X` is 5:

- `ProdBehind` is `15.0`, the product of 3 and 5.
- `ProdBefore` is `3.0`, the product of 1 and 3.
- `ProdAfter` is `63.0`, the product of 7 and 9.
- `ProdMiddle` is `105.0`, the product of 3, 5, and 7.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`CumProd`](./cum-prod.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#RollingProduct(long,long,java.lang.String...))
