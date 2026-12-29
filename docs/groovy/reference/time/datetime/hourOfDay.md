---
title: hourOfDay
---

`hourOfDay` returns the hour of the day for a [date-time](../../query-language/types/date-time.md). Times between midnight and 1 AM return `0`. An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalTime` has no time zone and is used as is.

## Syntax

```groovy syntax
hourOfDay(instant, timeZone, asLocalTime)
hourOfDay(dateTime, asLocalTime)
hourOfDay(localDateTime)
hourOfDay(localTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the hour of the day. Used with `timeZone` and `asLocalTime`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the hour of the day, in its own time zone. Used with `asLocalTime`.

</Param>
<Param name="asLocalTime" type="boolean">

Whether to use the local clock time or the actual time elapsed since midnight.

- If `true`, returns the number of whole hours from midnight to the local clock time. In this case, 9:30 AM always returns `9`.
- If `false`, returns the number of whole hours that have actually elapsed since midnight. On a day when daylight saving time starts or ends, times after the change return a different value than they do on other days. For example, for 9:30 AM, the result is `8` on the day that clocks move forward from 2 AM to 3 AM, and `10` on the day that clocks move back from 2 AM to 1 AM. On other days, it is `9`.

On days without a daylight saving time change, `true` and `false` return the same value.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the hour of the day.

</Param>
<Param name="localTime" type="LocalTime">

The local time for which to find the hour of the day.

</Param>
</ParamTable>

## Returns

The hour of the day as an `int`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. The value ranges from `0` to `23`, except when `asLocalTime` is `false` on a day with a daylight saving time change. The highest value is `24` on a day that lasts 25 hours, and `22` on a day that lasts 23 hours.

## Examples

The following example gets the hour of the day for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) in the `ET` time zone and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `MT` time zone. The results differ because 01:23:45 ET is 23:23:45 on the previous day in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2024-02-29T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println hourOfDay(instant, timeZone("ET"), true)
println hourOfDay(dateTime, true)
```

The following example uses `hourOfDay` in a [query string](../../../how-to-guides/query-string-overview.md) on March 10, 2024, when daylight saving time started in the `ET` time zone. Clocks moved from 2 AM to 3 AM, so from the third row on, `Elapsed` is one hour behind `LocalClock`.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-03-10T00:30:00 ET' + ii * HOUR",
    "LocalClock = hourOfDay(Timestamp, 'ET', true)",
    "Elapsed = hourOfDay(Timestamp, 'ET', false)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`minuteOfDay`](./minuteOfDay.md)
- [`secondOfDay`](./secondOfDay.md)
- [`millisOfDay`](./millisOfDay.md)
- [`nanosOfDay`](./nanosOfDay.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#hourOfDay(java.time.Instant,java.time.ZoneId,boolean))
