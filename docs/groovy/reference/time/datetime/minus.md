---
title: minus
---

`minus` subtracts a length of time from a [date-time](../../query-language/types/date-time.md), or subtracts one date-time from another and returns the difference in nanoseconds. It can also subtract one [`Duration`](../../query-language/types/durations.md) or [`Period`](../../query-language/types/periods.md) from another.

## Syntax

```groovy syntax
minus(instant, nanos)
minus(instant, duration)
minus(instant, period)
minus(instant1, instant2)
minus(dateTime, nanos)
minus(dateTime, duration)
minus(dateTime, period)
minus(dateTime1, dateTime2)
minus(localDateTime, period)
minus(localDate, period)
minus(duration1, duration2)
minus(period1, period2)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The starting instant.

</Param>
<Param name="nanos" type="long">

The number of nanoseconds to subtract.

</Param>
<Param name="duration" type="Duration">

The [`Duration`](../../query-language/types/durations.md) to subtract. A duration is an exact length of time, such as `PT5H30M`.

</Param>
<Param name="period" type="Period">

The [`Period`](../../query-language/types/periods.md) to subtract. A period is a length of calendar time, such as `P1M`.

With an `instant`, the period can contain only days and weeks, and each day is exactly 24 hours. To subtract months or years, or days that follow daylight saving time changes, use a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

</Param>
<Param name="instant1" type="Instant">

The instant to subtract from.

</Param>
<Param name="instant2" type="Instant">

The instant to subtract from `instant1`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The starting zoned date-time.

</Param>
<Param name="dateTime1" type="ZonedDateTime">

The zoned date-time to subtract from.

</Param>
<Param name="dateTime2" type="ZonedDateTime">

The zoned date-time to subtract from `dateTime1`.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The starting local date-time.

</Param>
<Param name="localDate" type="LocalDate">

The starting local date.

</Param>
<Param name="duration1" type="Duration">

The duration to subtract from.

</Param>
<Param name="duration2" type="Duration">

The duration to subtract from `duration1`.

</Param>
<Param name="period1" type="Period">

The period to subtract from.

</Param>
<Param name="period2" type="Period">

The period to subtract from `period1`.

</Param>
</ParamTable>

## Returns

The return type depends on the inputs:

- For two instants or two zoned date-times, the difference in nanoseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if either input is `null`. The result is negative if the first value is earlier than the second. [`diffNanos`](./diffNanos.md) returns the same value with the inputs in the opposite order.
- For all other inputs, the first value minus the second value, with the same type as the first value. The result is `null` if either input is `null` or `nanos` is [`NULL_LONG`](../../query-language/types/nulls.md).

To subtract one instant or zoned date-time from another, both inputs must be between the years 1678 and 2261, and the difference must be less than about 292 years. Outside these limits, the method can throw a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) or return an incorrect value.

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the result is too large to represent, or if subtracting a length of time gives a result that is too small to represent. Subtracting a period that contains months or years from an [`Instant`](../../query-language/types/date-time.md#instant) throws the same exception.

## Examples

The following example subtracts a [`Duration`](../../query-language/types/durations.md), a [`Period`](../../query-language/types/periods.md), and a number of nanoseconds from an [`Instant`](../../query-language/types/date-time.md#instant). An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of ET on this date.

```groovy order=:log
instant = parseInstant("2020-01-02T00:00:00 ET")

println minus(instant, parseDuration("PT5H3M35S"))
println minus(instant, parsePeriod("P1D"))
println minus(instant, 5 * SECOND)
```

The following example subtracts one [`Instant`](../../query-language/types/date-time.md#instant) from another. The result is the number of nanoseconds in one day.

```groovy order=:log
instant1 = parseInstant("2020-01-02T00:00:00 ET")
instant2 = parseInstant("2020-01-01T00:00:00 ET")

println minus(instant1, instant2)
```

The following example subtracts one day from a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) across the start of daylight saving time on March 10, 2024. The [`Period`](../../query-language/types/periods.md) keeps the local clock time at noon. The [`Duration`](../../query-language/types/durations.md) moves by exactly 24 hours, so the local clock time changes to 11 AM.

```groovy order=:log
dateTime = parseZonedDateTime("2024-03-10T12:00:00 ET")

println minus(dateTime, parsePeriod("P1D"))
println minus(dateTime, parseDuration("PT24H"))
```

The following example uses `minus` in a [query string](../../../how-to-guides/query-string-overview.md) to subtract one hour from each timestamp in a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-02-28T12:00:00 ET' + ii * MINUTE",
    "OneHourEarlier = minus(Timestamp, 'PT1H')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [Nulls](../../query-language/types/nulls.md)
- [Periods](../../query-language/types/periods.md)
- [`plus`](./plus.md)
- [`diffNanos`](./diffNanos.md)
- [`parseDuration`](./parseDuration.md)
- [`parseInstant`](./parseInstant.md)
- [`parsePeriod`](./parsePeriod.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#minus(java.time.Instant,java.time.Duration))
