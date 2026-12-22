---
title: RollingGroup
---

`RollingGroup` creates a rolling group for an [`updateBy`](./updateBy.md) table operation. For each row, it collects the values in a window of rows into an [array](../../query-language/types/arrays.md). The window is measured in ticks, which are rows, or in time.

To calculate a value from each window without storing the array, use [`RollingFormula`](./rolling-formula.md).

## Syntax

```groovy syntax
RollingGroup(revTicks, pairs...)
RollingGroup(revTicks, fwdTicks, pairs...)
RollingGroup(timestampCol, revTime, pairs...)
RollingGroup(timestampCol, revTime, fwdTime, pairs...)
RollingGroup(timestampCol, revDuration, pairs...)
RollingGroup(timestampCol, revDuration, fwdDuration, pairs...)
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
<Param name="pairs" type="String...">

The input/output column name pairs:

- `"GroupX = X"` writes the rolling group of `X` to a new column, `GroupX`.
- `"X"` replaces `X` with its rolling group.
- Omitting the pairs calculates the rolling group for every column in the table except the grouping columns. With a time-based window, this includes the timestamp column.

Each output cell is an [array](../../query-language/types/arrays.md) of the input column's values, in row order.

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

- **Null and NaN values**: [Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are kept in the array.
- **Windows with no rows**: The result is an empty array.
- **Null timestamps (time-based windows only)**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Tick-based windows

The following example calculates the rolling group of `X` over four tick-based windows:

- `opBehind`: the current row and the two rows before it. `fwdTicks` is not given, so the window ends at the current row.
- `opBefore`: the two rows before the current row.
- `opAfter`: the three rows after the current row.
- `opMiddle`: the previous row, the current row, and the next row.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

opBehind = RollingGroup(3, "GroupBehind = X")
opBefore = RollingGroup(3, -1, "GroupBefore = X")
opAfter = RollingGroup(0, 3, "GroupAfter = X")
opMiddle = RollingGroup(2, 1, "GroupMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle])
```

In the fifth row of `result`, where `X` is 4:

- `GroupBehind` is `[2, 3, 4]`.
- `GroupBefore` is `[2, 3]`.
- `GroupAfter` is `[5, 6, 7]`.
- `GroupMiddle` is `[3, 4, 5]`.

The first row has no rows before it, so `GroupBefore` is an empty array there. The last row has no rows after it, so `GroupAfter` is an empty array there.

### Tick-based windows within groups

The following example extends [Tick-based windows](#tick-based-windows), which uses windows behind, before, after, and around the current row. It passes `Letter` as the grouping column in the `byColumns` argument, so each window holds only rows with the same letter as the current row. Ticks count rows within each group. For example, the previous row in the same group is two rows earlier in the table.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

opBehind = RollingGroup(3, "GroupBehind = X")
opBefore = RollingGroup(3, -1, "GroupBefore = X")
opAfter = RollingGroup(0, 3, "GroupAfter = X")
opMiddle = RollingGroup(2, 1, "GroupMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle], "Letter")
```

In the fifth row of `result`, where `X` is 4:

- `GroupBehind` is `[0, 2, 4]`.
- `GroupBefore` is `[0, 2]`.
- `GroupAfter` is `[6, 8]`.
- `GroupMiddle` is `[2, 4, 6]`.

### Time-based windows

The following example calculates the rolling group of `X` over four time-based windows. The rows are one second apart. [`SECOND`](../../query-language/query-library/auto-imported/time.md) is the built-in constant for one second in nanoseconds. The windows are:

- `opBehind`: from 2 seconds before the current row's timestamp through that timestamp. `fwdTime` is not given, so the window ends at the current row's timestamp.
- `opBefore`: from 4 seconds before the current row's timestamp through 1 second before it.
- `opAfter`: from 1 second after the current row's timestamp through 4 seconds after it.
- `opMiddle`: from 2 seconds before the current row's timestamp through 2 seconds after it.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

opBehind = RollingGroup("Timestamp", 2 * SECOND, "GroupBehind = X")
opBefore = RollingGroup("Timestamp", 4 * SECOND, -1 * SECOND, "GroupBefore = X")
opAfter = RollingGroup("Timestamp", -1 * SECOND, 4 * SECOND, "GroupAfter = X")
opMiddle = RollingGroup("Timestamp", 2 * SECOND, 2 * SECOND, "GroupMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle])
```

In the fifth row of `result`, where `X` is 4:

- `GroupBehind` is `[2, 3, 4]`.
- `GroupBefore` is `[0, 1, 2, 3]`.
- `GroupAfter` is `[5, 6, 7, 8]`.
- `GroupMiddle` is `[2, 3, 4, 5, 6]`.

### Time-based windows within groups

The following example uses the same source table and windows as [Time-based windows](#time-based-windows), but gives the window sizes as `Duration` objects from [`parseDuration`](../../time/datetime/parseDuration.md). It also passes `Letter` as the grouping column. Rows in each group are two seconds apart, so each window holds fewer rows than in the previous example.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i")

opBehind = RollingGroup("Timestamp", parseDuration("PT2S"), "GroupBehind = X")
opBefore = RollingGroup("Timestamp", parseDuration("PT4S"), parseDuration("-PT1S"), "GroupBefore = X")
opAfter = RollingGroup("Timestamp", parseDuration("-PT1S"), parseDuration("PT4S"), "GroupAfter = X")
opMiddle = RollingGroup("Timestamp", parseDuration("PT2S"), parseDuration("PT2S"), "GroupMiddle = X")

result = source.updateBy([opBehind, opBefore, opAfter, opMiddle], "Letter")
```

In the fifth row of `result`, where `X` is 4:

- `GroupBehind` is `[2, 4]`.
- `GroupBefore` is `[0, 2]`.
- `GroupAfter` is `[6, 8]`.
- `GroupMiddle` is `[2, 4, 6]`.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to work with arrays](../../../how-to-guides/work-with-arrays.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`RollingFormula`](./rolling-formula.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#RollingGroup(long,long,java.lang.String...))
