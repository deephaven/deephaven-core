---
title: toZonedDateTime
---

`toZonedDateTime` converts an [`Instant`](../../query-language/types/date-time.md#instant), a `LocalDateTime`, or a `LocalDate` and `LocalTime` pair to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone.

An [`Instant`](../../query-language/types/date-time.md#instant) keeps the same point in time, and the time zone sets how it is shown. A `LocalDateTime`, or a `LocalDate` and `LocalTime`, keeps the same date and clock time, and the time zone sets which point in time it is.

## Syntax

```groovy syntax
toZonedDateTime(instant, timeZone)
toZonedDateTime(localDateTime, timeZone)
toZonedDateTime(date, time, timeZone)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant to convert. Used with `timeZone`.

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

The time zone of the result.

</Param>
</ParamTable>

## Returns

A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone, or `null` if any input is `null`.

When daylight saving time starts or ends, some local times do not exist and others occur twice:

- If the local time is skipped, the result is later by the length of the gap. For example, 2:30 AM becomes 3:30 AM when clocks move forward from 2 AM to 3 AM.
- If the local time occurs twice, the result is the first of the two.

## Examples

The following example creates a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) from an [`Instant`](../../query-language/types/date-time.md#instant), from a `LocalDateTime`, and from a `LocalDate` and `LocalTime`. The first input is parsed from a UTC time, so its clock time is different in ET. The other two keep the same clock time.

```groovy order=:log
et = timeZone("ET")

instant = parseInstant("2024-01-01T11:11:11 UTC")
localDateTime = parseLocalDateTime("2024-01-01T11:11:11")
date = parseLocalDate("2024-01-01")
time = parseLocalTime("11:11:11")

println toZonedDateTime(instant, et)
println toZonedDateTime(localDateTime, et)
println toZonedDateTime(date, time, et)
```

The following example uses `toZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of timestamps. Both columns represent the same points in time, so the table displays them the same way.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-01-01T11:11:11 UTC' + ii * HOUR",
    "DateTime = toZonedDateTime(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`toInstant`](./toInstant.md)
- [`toLocalDate`](./toLocalDate.md)
- [`toLocalTime`](./toLocalTime.md)
- [`parseInstant`](./parseInstant.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`parseLocalTime`](./parseLocalTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toZonedDateTime(java.time.Instant,java.time.ZoneId))
