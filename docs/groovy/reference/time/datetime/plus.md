---
title: plus
---

`plus` adds a length of time to a [date-time](../../query-language/types/date-time.md). It can also add two [`Duration`](../../query-language/types/durations.md) values or two [`Period`](../../query-language/types/periods.md) values.

## Syntax

```groovy syntax
plus(instant, nanos)
plus(instant, duration)
plus(instant, period)
plus(dateTime, nanos)
plus(dateTime, duration)
plus(dateTime, period)
plus(localDateTime, period)
plus(localDate, period)
plus(duration1, duration2)
plus(period1, period2)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The starting instant.

</Param>
<Param name="nanos" type="long">

The number of nanoseconds to add.

</Param>
<Param name="duration" type="Duration">

The [`Duration`](../../query-language/types/durations.md) to add. A duration is an exact length of time, such as `PT5H30M`.

</Param>
<Param name="period" type="Period">

The [`Period`](../../query-language/types/periods.md) to add. A period is a length of calendar time, such as `P1M`.

With an `instant`, the period can contain only days and weeks, and each day is exactly 24 hours. To add months or years, or days that follow daylight saving time changes, use a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

</Param>
<Param name="dateTime" type="ZonedDateTime">

The starting zoned date-time.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The starting local date-time.

</Param>
<Param name="localDate" type="LocalDate">

The starting local date.

</Param>
<Param name="duration1" type="Duration">

The first duration.

</Param>
<Param name="duration2" type="Duration">

The duration to add to `duration1`.

</Param>
<Param name="period1" type="Period">

The first period.

</Param>
<Param name="period2" type="Period">

The period to add to `period1`.

</Param>
</ParamTable>

## Returns

The sum of the two inputs, with the same type as the first input. The result is `null` if either input is `null` or `nanos` is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the result is too large or too small to represent. Adding a period that contains months or years to an [`Instant`](../../query-language/types/date-time.md#instant) throws the same exception.

## Examples

The following example adds a [`Duration`](../../query-language/types/durations.md), a [`Period`](../../query-language/types/periods.md), and a number of nanoseconds to an [`Instant`](../../query-language/types/date-time.md#instant). An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of ET on this date.

```groovy order=:log
instant = parseInstant("2020-01-02T00:00:00 ET")

println plus(instant, parseDuration("PT5H3M35S"))
println plus(instant, parsePeriod("P1D"))
println plus(instant, 5 * SECOND)
```

The following example adds one day to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) across the start of daylight saving time on March 10, 2024. The [`Period`](../../query-language/types/periods.md) keeps the local clock time at noon. The [`Duration`](../../query-language/types/durations.md) moves by exactly 24 hours, so the local clock time changes to 1 PM.

```groovy order=:log
dateTime = parseZonedDateTime("2024-03-09T12:00:00 ET")

println plus(dateTime, parsePeriod("P1D"))
println plus(dateTime, parseDuration("PT24H"))
```

The following example uses `plus` in a [query string](../../../how-to-guides/query-string-overview.md) to add one hour to each timestamp in a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-02-28T12:00:00 ET' + ii * MINUTE",
    "OneHourLater = plus(Timestamp, 'PT1H')"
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
- [`minus`](./minus.md)
- [`parseDuration`](./parseDuration.md)
- [`parseInstant`](./parseInstant.md)
- [`parsePeriod`](./parsePeriod.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#plus(java.time.Instant,java.time.Duration))
