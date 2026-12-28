---
title: secondOfMinute
---

`secondOfMinute` returns the number of seconds that have elapsed since the start of the minute for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone.

## Syntax

```groovy syntax
secondOfMinute(instant, timeZone)
secondOfMinute(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the number of seconds since the start of the minute. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the number of seconds since the start of the minute, in its own time zone.

</Param>
</ParamTable>

## Returns

The number of seconds as an `int` from `0` to `59`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`.

## Examples

The following example calls `secondOfMinute` for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
instant = parseInstant("2023-09-09T12:34:56.123456789 ET")
dateTime = toZonedDateTime(instant, timeZone("ET"))

println secondOfMinute(instant, timeZone("ET"))
println secondOfMinute(dateTime)
```

The following example uses `secondOfMinute` in a [query string](../../../how-to-guides/query-string-overview.md) to add the number of seconds to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2023-09-09T12:34:56 ET' + ii * 20 * SECOND",
    "Second = secondOfMinute(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`secondOfDay`](./secondOfDay.md)
- [`minuteOfHour`](./minuteOfHour.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`secondOfMinute(Instant, ZoneId)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#secondOfMinute(java.time.Instant,java.time.ZoneId))
- [`secondOfMinute(ZonedDateTime)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#secondOfMinute(java.time.ZonedDateTime))
