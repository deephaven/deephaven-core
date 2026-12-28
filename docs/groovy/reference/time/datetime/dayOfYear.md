---
title: dayOfYear
---

`dayOfYear` returns the day of the year for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalDate` has no time zone and is used as is.

## Syntax

```groovy syntax
dayOfYear(instant, timeZone)
dayOfYear(dateTime)
dayOfYear(localDateTime)
dayOfYear(localDate)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the day of the year. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the day of the year, in its own time zone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the day of the year.

</Param>
<Param name="localDate" type="LocalDate">

The local date for which to find the day of the year.

</Param>
</ParamTable>

## Returns

The 1-based day of the year as an `int`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. January 1 is `1`.

## Examples

The following example gets the day of the year for the same instant in two time zones. The two results differ because 01:23:45 ET on February 29 is still February 28 in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2024-02-29T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println dayOfYear(instant, timeZone("ET"))
println dayOfYear(dateTime)
```

The following example uses `dayOfYear` in a [query string](../../../how-to-guides/query-string-overview.md) to add the day of the year to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2023-12-30T12:00:00 ET' + ii * DAY",
    "DayOfYear = dayOfYear(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`dayOfMonth`](./dayOfMonth.md)
- [`dayOfWeek`](./dayOfWeek.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#dayOfYear(java.time.Instant,java.time.ZoneId))
