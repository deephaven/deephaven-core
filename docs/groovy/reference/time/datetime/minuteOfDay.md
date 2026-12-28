---
title: minuteOfDay
---

`minuteOfDay` returns the number of minutes since the start of the day (midnight) for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalTime` has no time zone and is used as is.

## Syntax

```groovy syntax
minuteOfDay(instant, timeZone, asLocalTime)
minuteOfDay(dateTime, asLocalTime)
minuteOfDay(localDateTime)
minuteOfDay(localTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the number of minutes since the start of the day. Used with `timeZone` and `asLocalTime`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the number of minutes since the start of the day, in its own time zone. Used with `asLocalTime`.

</Param>
<Param name="asLocalTime" type="boolean">

Whether to use the local clock time or the actual time elapsed since midnight.

- If `true`, returns the number of whole minutes from midnight to the local clock time. In this case, 9:30 AM always returns `570`.
- If `false`, returns the number of whole minutes that have actually elapsed since midnight. On a day when daylight saving time starts or ends, times after the change return a different value than they do on other days. For example, for 9:30 AM, the result is `510` on the day that clocks move forward from 2 AM to 3 AM, and `630` on the day that clocks move back from 2 AM to 1 AM. On other days, it is `570`.

On days without a daylight saving time change, `true` and `false` return the same value.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the number of minutes since the start of the day.

</Param>
<Param name="localTime" type="LocalTime">

The local time for which to find the number of minutes since the start of the day.

</Param>
</ParamTable>

## Returns

The number of minutes since the start of the day as an `int`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. A partial minute is dropped, not rounded.

## Examples

The following example gets the number of minutes since the start of the day for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) in the `ET` time zone and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `MT` time zone. The results differ because 01:23:45 ET is 23:23:45 on the previous day in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2024-02-29T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println minuteOfDay(instant, timeZone("ET"), true)
println minuteOfDay(dateTime, true)
```

The following example uses `minuteOfDay` in a [query string](../../../how-to-guides/query-string-overview.md) on March 10, 2024, when daylight saving time started in the `ET` time zone. Clocks moved from 2 AM to 3 AM, so from the third row on, `Elapsed` is one hour behind `LocalClock`.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-03-10T00:30:00 ET' + ii * HOUR",
    "LocalClock = minuteOfDay(Timestamp, 'ET', true)",
    "Elapsed = minuteOfDay(Timestamp, 'ET', false)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`hourOfDay`](./hourOfDay.md)
- [`secondOfDay`](./secondOfDay.md)
- [`millisOfDay`](./millisOfDay.md)
- [`nanosOfDay`](./nanosOfDay.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#minuteOfDay(java.time.Instant,java.time.ZoneId,boolean))
