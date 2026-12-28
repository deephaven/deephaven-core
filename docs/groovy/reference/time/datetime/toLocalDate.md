---
title: toLocalDate
---

`toLocalDate` returns the date from a [date-time](../../query-language/types/date-time.md) as a `LocalDate`.

A `LocalDate` is a Java object that represents a date with no time of day or time zone, such as `1995-05-23`. Because an [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone.

## Syntax

```groovy syntax
toLocalDate(instant, timeZone)
toLocalDate(dateTime)
toLocalDate(localDateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The [`Instant`](../../query-language/types/date-time.md#instant) to convert. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to convert.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time to convert.

</Param>
</ParamTable>

## Returns

The date as a `LocalDate`, or `null` if any input is `null`.

## Examples

The following example gets the date for the same time in two time zones, first from an [`Instant`](../../query-language/types/date-time.md#instant) and then from a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime). One hour after midnight ET on January 1 is still December 31 in the `MT` time zone. The last line gets the date from a `LocalDateTime`.

```groovy order=:log
instant = parseInstant("2024-01-01T01:00:00 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))
localDateTime = parseLocalDateTime("2024-01-01T01:00:00")

println toLocalDate(instant, timeZone("ET"))
println toLocalDate(dateTime)
println toLocalDate(localDateTime)
```

The following example uses `toLocalDate` in a [query string](../../../how-to-guides/query-string-overview.md) to add the date to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-01-01T18:00:00 ET' + ii * 3 * HOUR",
    "Date = toLocalDate(Timestamp, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`toLocalTime`](./toLocalTime.md)
- [`toInstant`](./toInstant.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`parseLocalDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalDateTime(java.lang.String))
- [`toLocalDate` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toLocalDate(java.time.Instant,java.time.ZoneId))
