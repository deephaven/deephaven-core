---
title: upperBin
---

`upperBin` returns the end (upper bound) of the time window that contains a [date-time](../../query-language/types/date-time.md). The interval sets the size of the window. For example, an interval of `5 * MINUTE` returns the end of the five-minute window that contains the input. If the input is exactly on a window boundary, it is returned unchanged.

Windows are counted from the Unix epoch, `1970-01-01T00:00:00Z`. As a result, a one-day window ends at midnight UTC, not at midnight in a local time zone. Use `offset` to shift the windows.

To get the start of the window instead, use [`lowerBin`](./lowerBin.md).

> [!NOTE]
> In a Groovy script, call `upperBin` through its class, as in `DateTimeUtils.upperBin(...)`. The name alone refers to the numeric version of `upperBin`, which does not accept date-times. In a [query string](../../../how-to-guides/query-string-overview.md), call it by name.

## Syntax

```groovy syntax
upperBin(instant, intervalNanos)
upperBin(instant, interval)
upperBin(dateTime, intervalNanos)
upperBin(dateTime, interval)
upperBin(instant, intervalNanos, offset)
upperBin(instant, interval, offset)
upperBin(dateTime, intervalNanos, offset)
upperBin(dateTime, interval, offset)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the end of the containing window.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the end of the containing window.

</Param>
<Param name="intervalNanos" type="long">

The size of the window in nanoseconds. If this parameter is used, `offset` must also be a number of nanoseconds.

</Param>
<Param name="interval" type="Duration">

The size of the window as a [`Duration`](../../query-language/types/durations.md). If this parameter is used, `offset` must also be a [`Duration`](../../query-language/types/durations.md).

</Param>
<Param name="offset" type="long">

The amount, in nanoseconds, by which to shift the windows. For example, a value of [`MINUTE`](../../../how-to-guides/built-in-constants.md#date-time-constants) shifts all windows one minute later. A negative value shifts them earlier.

</Param>
<Param name="offset" type="Duration">

The amount, as a [`Duration`](../../query-language/types/durations.md), by which to shift the windows. For example, a value of `PT1M` shifts all windows one minute later. A negative value shifts them earlier.

</Param>
</ParamTable>

## Returns

The end of the window that contains the input, with the same type as `instant` or `dateTime`. The result is `null` if any input is `null` or [`NULL_LONG`](../../query-language/types/nulls.md).

Throws an `IllegalArgumentException` if the interval is zero or negative.

The input and the result must be between the years 1678 and 2261. Outside these limits, the method can throw a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) or return an incorrect value.

## Examples

The following example finds the end of the 15-minute window that contains an [`Instant`](../../query-language/types/date-time.md#instant). It first uses no offset, and then uses an offset of two minutes. The last call repeats the second with [`Duration`](../../query-language/types/durations.md) values. An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of ET on this date.

```groovy order=:log
instant = parseInstant("2020-01-01T00:35:00 ET")

// No offset
println DateTimeUtils.upperBin(instant, 15 * MINUTE)

// Offset of two minutes
println DateTimeUtils.upperBin(instant, 15 * MINUTE, 2 * MINUTE)

// Offset of two minutes, with durations
println DateTimeUtils.upperBin(instant, parseDuration("PT15M"), parseDuration("PT2M"))
```

The following example uses `upperBin` in a [query string](../../../how-to-guides/query-string-overview.md) to add the end of each five-minute window to a table. The first row is on a window boundary, so its timestamp is unchanged.

```groovy order=source
source = emptyTable(5).update(
    "Timestamp = '2024-02-28T12:00:00 ET' + ii * 2 * MINUTE",
    "WindowEnd = upperBin(Timestamp, 5 * MINUTE)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Downsampling](../../../how-to-guides/downsampling.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [Nulls](../../query-language/types/nulls.md)
- [`lowerBin`](./lowerBin.md)
- [`parseDuration`](./parseDuration.md)
- [`parseInstant`](./parseInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#upperBin(java.time.Instant,long))
