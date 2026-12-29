---
title: formatDate
---

`formatDate` returns the date from a [date-time](../../query-language/types/date-time.md) as a [string](../../query-language/types/strings.md) in the format `yyyy-MM-dd`.

An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so its date is found in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) uses its own time zone. A `LocalDateTime` or a `LocalDate`, the Java objects for a date-time and a date with no time zone, is formatted as it is.

## Syntax

```groovy syntax
formatDate(instant, timeZone)
formatDate(dateTime)
formatDate(localDateTime)
formatDate(localDate)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The [`Instant`](../../query-language/types/date-time.md#instant) to format. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone in which to find the date. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to format. Used alone.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time to format. Used alone.

</Param>
<Param name="localDate" type="LocalDate">

The local date to format. Used alone.

</Param>
</ParamTable>

## Returns

The date as a [string](../../query-language/types/strings.md) in the format `yyyy-MM-dd`, or `null` if any input is `null`.

## Examples

The following example formats the same time in two time zones. When it is 2:30 PM in New York, it is already the next day in Tokyo.

```groovy order=:log
instant = parseInstant("2024-01-15T14:30:00 ET")

println formatDate(instant, timeZone("ET"))
println formatDate(instant, timeZone("JP"))
```

The following example formats a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) and a `LocalDate`.

```groovy order=:log
println formatDate(parseZonedDateTime("2024-01-15T14:30:00 ET"))
println formatDate(parseLocalDate("2024-01-15"))
```

The following example uses `formatDate` in a [query string](../../../how-to-guides/query-string-overview.md) to add the date to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-01-15T00:00:00 ET' + ii * 12 * HOUR",
    "Date = formatDate(Timestamp, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Strings](../../query-language/types/strings.md)
- [`formatDateTime`](./formatDateTime.md)
- [`toLocalDate`](./toLocalDate.md)
- [`timeZone`](./timeZone.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`formatDate(Instant, ZoneId)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDate(java.time.Instant,java.time.ZoneId))
- [`formatDate(ZonedDateTime)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDate(java.time.ZonedDateTime))
- [`formatDate(LocalDateTime)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDate(java.time.LocalDateTime))
- [`formatDate(LocalDate)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDate(java.time.LocalDate))
