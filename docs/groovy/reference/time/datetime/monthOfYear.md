---
title: monthOfYear
---

`monthOfYear` returns the month of the year for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone. A `LocalDateTime` or `LocalDate` has no time zone and is used as is.

## Syntax

```groovy syntax
monthOfYear(instant, timeZone)
monthOfYear(dateTime)
monthOfYear(localDateTime)
monthOfYear(localDate)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the month of the year. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the month of the year, in its own time zone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time for which to find the month of the year.

</Param>
<Param name="localDate" type="LocalDate">

The local date for which to find the month of the year.

</Param>
</ParamTable>

## Returns

The 1-based month of the year as an `int`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. January is `1`, and December is `12`.

## Examples

The following example gets the month of the year for the same instant in two time zones. The two results differ because 01:23:45 ET on March 1 is still February 28 in the `MT` time zone.

```groovy order=:log
instant = parseInstant("2022-03-01T01:23:45 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println monthOfYear(instant, timeZone("ET"))
println monthOfYear(dateTime)
```

The following example uses `monthOfYear` in a [query string](../../../how-to-guides/query-string-overview.md) to add the month to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2022-03-15T12:00:00 ET' + ii * 30 * DAY",
    "Month = monthOfYear(Timestamp, 'ET')"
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
- [`year`](./year.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#monthOfYear(java.time.Instant,java.time.ZoneId))
