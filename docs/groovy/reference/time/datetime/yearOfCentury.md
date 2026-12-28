---
title: yearOfCentury
---

`yearOfCentury` returns the year of the century, which is the last two digits of the year, for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalDate` has no time zone and is used as is.

## Syntax

```groovy syntax
yearOfCentury(instant, timeZone)
yearOfCentury(dateTime)
yearOfCentury(localDateTime)
yearOfCentury(localDate)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the year of the century. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the year of the century, in its own time zone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the year of the century.

</Param>
<Param name="localDate" type="LocalDate">

The local date for which to find the year of the century.

</Param>
</ParamTable>

## Returns

The year of the century as an `int` from `0` to `99`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. The value is a number, so it has no leading zero. For example, the result for 2005 is `5`.

## Examples

The following example gets the year of the century for the same instant in two time zones. The two results differ because 01:23:45 ET on January 1 is still December 31 of the previous year in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2005-01-01T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println yearOfCentury(instant, timeZone("ET"))
println yearOfCentury(dateTime)
```

The following example uses `yearOfCentury` in a [query string](../../../how-to-guides/query-string-overview.md) to add the year of the century to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '1999-12-30T12:00:00 ET' + ii * DAY",
    "YearOfCentury = yearOfCentury(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`year`](./year.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#yearOfCentury(java.time.Instant,java.time.ZoneId))
