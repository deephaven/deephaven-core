---
title: nanosOfSecond
---

`nanosOfSecond` returns the number of nanoseconds that have elapsed since the start of the second for a [date-time](../../query-language/types/date-time.md). An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is read in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is read in its own time zone.

## Syntax

```groovy syntax
nanosOfSecond(instant, timeZone)
nanosOfSecond(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the number of nanoseconds since the start of the second. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`. It is required, but it does not change the result.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the number of nanoseconds since the start of the second, in its own time zone.

</Param>
</ParamTable>

## Returns

The number of nanoseconds as a `long` from `0` to `999999999`, or [`NULL_LONG`](../../query-language/types/nulls.md) if any input is `null`.

## Examples

The following example calls `nanosOfSecond` for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
instant = parseInstant("2023-09-09T12:34:56.123456789 ET")
dateTime = toZonedDateTime(instant, timeZone("ET"))

println nanosOfSecond(instant, timeZone("ET"))
println nanosOfSecond(dateTime)
```

The following example uses `nanosOfSecond` in a [query string](../../../how-to-guides/query-string-overview.md) to add the number of nanoseconds to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2023-09-09T12:34:56.123456789 ET' + ii * 400 * MILLI",
    "Nanos = nanosOfSecond(Timestamp, 'ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`nanosOfDay`](./nanosOfDay.md)
- [`nanosOfMilli`](./nanosOfMilli.md)
- [`microsOfSecond`](./microsOfSecond.md)
- [`millisOfSecond`](./millisOfSecond.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nanosOfSecond(java.time.Instant,java.time.ZoneId))
