---
title: RollingCountWhere
---

`RollingCountWhere` creates a rolling count of the rows that pass a set of filters for an [`updateBy`](./updateBy.md) table operation. For each row, it counts the matching rows in a window of rows. The window is measured in ticks, which are rows, or in time.

To count the non-null values in a column, use [`RollingCount`](./rolling-count.md). To count matching rows over all rows so far instead of a fixed window, use [`CumCountWhere`](./cum-count-where.md).

## Syntax

```groovy syntax
RollingCountWhere(revTicks, resultColumn, filters...)
RollingCountWhere(revTicks, fwdTicks, resultColumn, filters...)
RollingCountWhere(timestampCol, revTime, resultColumn, filters...)
RollingCountWhere(timestampCol, revTime, fwdTime, resultColumn, filters...)
RollingCountWhere(timestampCol, revDuration, resultColumn, filters...)
RollingCountWhere(timestampCol, revDuration, fwdDuration, resultColumn, filters...)
RollingCountWhere(revTicks, resultColumn, filter)
RollingCountWhere(revTicks, fwdTicks, resultColumn, filter)
RollingCountWhere(timestampCol, revTime, resultColumn, filter)
RollingCountWhere(timestampCol, revTime, fwdTime, resultColumn, filter)
RollingCountWhere(timestampCol, revDuration, resultColumn, filter)
RollingCountWhere(timestampCol, revDuration, fwdDuration, resultColumn, filter)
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
<Param name="resultColumn" type="String">

The name of the output column. The column has type `long` and holds the number of rows in the window that pass the filters.

</Param>
<Param name="filters" type="String...">

The [filter](../../../how-to-guides/filters.md) condition expressions, as one or more strings. A row is counted only if it passes every filter.

Filters have these restrictions:

- A filter cannot be refreshing, such as a [`TimeSeriesFilter`](../../time/time-series-filter.md). A refreshing filter can change which rows it matches between update cycles even when a row's data does not change.
- A filter cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`.
- A filter cannot use [column arrays](../../query-language/types/arrays.md#columns-as-arrays) such as `X_[i-1]`.

[`updateBy`](./updateBy.md) throws an exception if a filter breaks any of these rules.

</Param>
<Param name="filter" type="Filter">

A [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) object to apply. The same restrictions as for `filters` apply.

</Param>
</ParamTable>

> [!TIP]
> Several filters count the same rows as one filter that joins the conditions with `&&`. For example, the two filters `"Number % 3 == 0", "Number % 5 == 0"` and the single filter `"Number % 3 == 0 && Number % 5 == 0"` both count rows where `Number` is evenly divisible by both `3` and `5`.
>
> To count rows that match any of several conditions, combine the conditions with `||` in a single filter string. For example, `"Y < 20 || Y >= 80"` matches rows where `Y` is less than `20` or at least `80`.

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

Rows and windows are handled as follows:

- **Null and NaN values**: The filters decide whether a row with a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value is counted. For example, `isNull(X)` counts rows where `X` is null.
- **Windows with no rows**: The result is 0.
- **Null timestamps (time-based windows only)**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Rows that pass every filter, tick-based windows

The following example counts the rows where `Y` is at least `20` and less than `90`. It gives the two conditions as separate filters, and counts over three tick-based windows:

- `opBefore`: the two rows before the current row.
- `opAfter`: the three rows after the current row.
- `opMiddle`: the previous row, the current row, and the next row.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100")

opBefore = RollingCountWhere(3, -1, "CountBefore", "Y >= 20", "Y < 90")
opAfter = RollingCountWhere(0, 3, "CountAfter", "Y >= 20", "Y < 90")
opMiddle = RollingCountWhere(2, 1, "CountMiddle", "Y >= 20", "Y < 90")

result = source.updateBy([opBefore, opAfter, opMiddle])
```

In the fifth row of `result`, where `Y` is 48:

- `CountBefore` is `1`. The window holds the `Y` values 74 and 11, and 74 passes the filters.
- `CountAfter` is `3`. The window holds the `Y` values 85, 22, and 59, and all of them pass the filters.
- `CountMiddle` is `2`. The window holds the `Y` values 11, 48, and 85, and 48 and 85 pass the filters.

The first row has no rows before it, so `CountBefore` is 0 there. The last row has no rows after it, so `CountAfter` is 0 there.

### Rows that pass either condition, time-based windows

The following example counts the rows where `Y` is less than `20` or at least `80`. It counts over two time-based windows, and passes `Letter` as the grouping column in the `byColumns` argument:

- `opNanos`: from 4 seconds before the current row's timestamp through that timestamp. The size is given in nanoseconds, with the built-in constant [`SECOND`](../../query-language/query-library/auto-imported/time.md). `fwdTime` is not given, so the window ends at the current row's timestamp.
- `opDuration`: from 2 seconds before the current row's timestamp through 2 seconds after it. The sizes are given as `Duration` objects from [`parseDuration`](../../time/datetime/parseDuration.md).

Rows in each group are two seconds apart, so a full window holds three rows.

```groovy order=result,source
source = emptyTable(10).update("Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND", "Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100")

opNanos = RollingCountWhere("Timestamp", 4 * SECOND, "CountBehind", "Y < 20 || Y >= 80")
opDuration = RollingCountWhere("Timestamp", parseDuration("PT2S"), parseDuration("PT2S"), "CountMiddle", "Y < 20 || Y >= 80")

result = source.updateBy([opNanos, opDuration], "Letter")
```

In the fifth row of `result`, where `Y` is 48:

- `CountBehind` is `1`. The window holds the `Y` values 0, 74, and 48, and 0 passes the filter.
- `CountMiddle` is `0`. The window holds the `Y` values 74, 48, and 22, and none of them passes the filter.

### Conditions on multiple columns, one grouping column

The following example uses a filter on both `X` and `Y`. A row is counted when `X` is at least `3` and `Y` is less than `20`, at least `80`, or a multiple of `11`. It passes `Letter` as the grouping column and uses a window of three rows: the current row and the two rows before it in the same group.

```groovy order=result,source
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100")

opCount = RollingCountWhere(3, "CountXY", "(Y < 20 || Y >= 80 || Y % 11 == 0) && X >= 3")

result = source.updateBy([opCount], "Letter")
```

In the ninth row of `result`, `CountXY` is `2`. The window holds the `Y` values 48, 22, and 96. All three rows have an `X` value of at least 3, and 22 and 96 meet the conditions on `Y`.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to use filters](../../../how-to-guides/filters.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`toInstant`](../../time/datetime/toInstant.md)
- [`TimeSeriesFilter`](../../time/time-series-filter.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`RollingCount`](./rolling-count.md)
- [`CumCountWhere`](./cum-count-where.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#RollingCountWhere(long,long,java.lang.String,java.lang.String...))
