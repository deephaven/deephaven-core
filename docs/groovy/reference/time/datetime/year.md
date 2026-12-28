---
title: year
---

`year` returns the year of a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalDate` has no time zone and is used as is.

## Syntax

```groovy syntax
year(instant, timeZone)
year(dateTime)
year(localDateTime)
year(localDate)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the year. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the year, in its own time zone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the year.

</Param>
<Param name="localDate" type="LocalDate">

The local date for which to find the year.

</Param>
</ParamTable>

## Returns

The year as an `int`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`.

## Examples

The following example gets the year of the same instant in two time zones. The two results differ because 01:23:45 ET on January 1 is still December 31 of the previous year in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2022-01-01T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println year(instant, timeZone("ET"))
println year(dateTime)
```

The following example uses `year` in a [query string](../../../how-to-guides/query-string-overview.md) to add the year to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2021-12-30T12:00:00 ET' + ii * DAY",
    "Year = year(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`yearOfCentury`](./yearOfCentury.md)
- [`monthOfYear`](./monthOfYear.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#year(java.time.Instant,java.time.ZoneId))
