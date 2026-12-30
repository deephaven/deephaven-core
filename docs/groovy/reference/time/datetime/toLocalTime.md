---
title: toLocalTime
---

`toLocalTime` returns the time of day from a [date-time](../../query-language/types/date-time.md) as a `LocalTime`.

A `LocalTime` is a Java object that represents a time of day, with no date or time zone. It has up to nanosecond precision, as in `10:15:30.123456789`. Because an [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone.

## Syntax

```groovy syntax
toLocalTime(instant, timeZone)
toLocalTime(dateTime)
toLocalTime(localDateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant to convert. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time to convert.

</Param>
<Param name="localDateTime" type="LocalDateTime">

The local date-time to convert.

</Param>
</ParamTable>

## Returns

The time of day as a `LocalTime`, or `null` if any input is `null`.

## Examples

The following example gets the time of day for the same time in two time zones, first from an [`Instant`](../../query-language/types/date-time.md#instant) and then from a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
instant = parseInstant("2024-06-01T10:15:30.123456789 ET")
dateTime = toZonedDateTime(instant, timeZone("MT"))

println toLocalTime(instant, timeZone("ET"))
println toLocalTime(dateTime)
```

The following example uses `toLocalTime` in a [query string](../../../how-to-guides/query-string-overview.md) to add the time of day to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-06-01T10:15:30 ET' + ii * HOUR",
    "TimeOfDay = toLocalTime(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`toLocalDate`](./toLocalDate.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`parseInstant`](./parseInstant.md)
- [`parseLocalTime`](./parseLocalTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toLocalTime(java.time.Instant,java.time.ZoneId))
