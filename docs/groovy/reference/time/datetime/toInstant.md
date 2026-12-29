---
title: toInstant
---

`toInstant` converts a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), a `LocalDateTime`, or a `LocalDate` and `LocalTime` pair to an [`Instant`](../../query-language/types/date-time.md#instant).

A `LocalDateTime`, `LocalDate`, or `LocalTime` has no time zone, so it is read as the local time in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) uses its own time zone.

## Syntax

```groovy syntax
toInstant(dateTime)
toInstant(localDateTime, timeZone)
toInstant(date, time, timeZone)
```

## Parameters

<ParamTable>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to convert. Used alone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time to convert. Used with `timeZone`.

</Param>
<Param name="date" type="LocalDate">

The local date to convert. Used with `time` and `timeZone`.

</Param>
<Param name="time" type="LocalTime">

The local time to convert. Used with `date` and `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone in which to read the local date and time. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

An [`Instant`](../../query-language/types/date-time.md#instant), or `null` if any input is `null`.

When daylight saving time starts or ends, some local times do not exist and others occur twice. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) stores its own offset from UTC, so its conversion is always exact. For the other inputs:

- If the local time is skipped, the result is later by the length of the gap. For example, 2:30 AM becomes 3:30 AM when clocks move forward from 2 AM to 3 AM.
- If the local time occurs twice, the result is the first of the two.

## Examples

The following example creates the same [`Instant`](../../query-language/types/date-time.md#instant) from a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), from a `LocalDateTime`, and from a `LocalDate` and `LocalTime`. An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of `ET` on this date.

```groovy order=:log
et = timeZone("ET")

dateTime = parseZonedDateTime("2024-01-01T11:11:11 ET")
localDateTime = parseLocalDateTime("2024-01-01T11:11:11")
date = parseLocalDate("2024-01-01")
time = parseLocalTime("11:11:11")

println toInstant(dateTime)
println toInstant(localDateTime, et)
println toInstant(date, time, et)
```

The following example uses `toInstant` in a [query string](../../../how-to-guides/query-string-overview.md) to combine a date column and a time column into one timestamp column.

```groovy order=source
source = emptyTable(4).update(
    "Date = parseLocalDate(`2024-01-01`).plusDays(ii)",
    "Time = parseLocalTime(`11:11:11`)",
    "Timestamp = toInstant(Date, Time, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`toLocalDate`](./toLocalDate.md)
- [`toLocalTime`](./toLocalTime.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`parseLocalTime`](./parseLocalTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`parseLocalDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalDateTime(java.lang.String))
- [`toInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toInstant(java.time.ZonedDateTime))
