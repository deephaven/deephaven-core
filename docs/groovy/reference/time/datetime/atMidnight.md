---
title: atMidnight
---

`atMidnight` returns the start of the day (midnight) for a [date-time](../../query-language/types/date-time.md). If the input is already at midnight, the result is the same time. If a clock change makes midnight occur twice, the result is the first midnight, even if the input is the second.

An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so its day is found in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) uses its own time zone. For a `LocalDateTime` or `LocalDate`, `timeZone` is the time zone of the result.

## Syntax

```groovy syntax
atMidnight(instant, timeZone)
atMidnight(dateTime)
atMidnight(localDateTime, timeZone)
atMidnight(localDate, timeZone)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the start of the day. Used with `timeZone`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the start of the day, in its own time zone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the start of the day. Used with `timeZone`.

</Param>
<Param name="localDate" type="LocalDate">

The local date for which to find the start of the day. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone in which to find midnight.

</Param>
</ParamTable>

## Returns

The start of the day, or `null` if any input is `null`. The return type depends on the input:

- For an [`Instant`](../../query-language/types/date-time.md#instant), the result is an [`Instant`](../../query-language/types/date-time.md#instant).
- For a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), `LocalDateTime`, or `LocalDate`, the result is a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

In a few time zones, daylight saving time starts at midnight, so midnight does not exist on that day. In that case, the result is the first valid time of the day, such as 1 AM.

## Examples

The following example gets midnight in the `MT` time zone for the same time, first as an [`Instant`](../../query-language/types/date-time.md#instant) and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime). Five minutes after midnight ET on January 1 is still December 31 in the `MT` time zone, so both results are midnight on December 31. The [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is seven hours ahead of `MT` on this date.

```groovy order=:log
instant = parseInstant("2023-01-01T00:05:00 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println atMidnight(instant, timeZone("MT"))
println atMidnight(dateTime)
```

The following example gets midnight for a `LocalDateTime` and a `LocalDate` in the `ET` time zone.

```groovy order=:log
localDateTime = parseLocalDateTime("2024-02-29T12:34:56")
localDate = parseLocalDate("2024-02-29")

println atMidnight(localDateTime, timeZone("ET"))
println atMidnight(localDate, timeZone("ET"))
```

The following example uses `atMidnight` in a [query string](../../../how-to-guides/query-string-overview.md) to add the start of the day to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-02-28T18:00:00 ET' + ii * 3 * HOUR",
    "Midnight = atMidnight(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`lowerBin`](./lowerBin.md)
- [`parseInstant`](./parseInstant.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#atMidnight(java.time.Instant,java.time.ZoneId))
