---
title: diffDays
---

`diffDays` returns the difference in days between two [date-time](../../query-language/types/date-time.md) values, as a `double`.

A day is exactly 24 hours, not a calendar day.

## Syntax

```groovy syntax
diffDays(start, end)
```

## Parameters

<ParamTable>
<Param name="start" type="Instant">

The start of the time range. Used with an [`Instant`](../../query-language/types/date-time.md#instant) value for `end`.

</Param>
<Param name="start" type="ZonedDateTime">

The start of the time range. Used with a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) value for `end`.

</Param>
<Param name="end" type="Instant">

The end of the time range. Used with an [`Instant`](../../query-language/types/date-time.md#instant) value for `start`.

</Param>
<Param name="end" type="ZonedDateTime">

The end of the time range. Used with a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) value for `start`.

</Param>
</ParamTable>

## Returns

The value of `end` minus `start` in days, as a `double`, or [`NULL_DOUBLE`](../../query-language/types/nulls.md) if either input is `null`. The result is negative if `end` is before `start`.

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if either input is outside the range that nanoseconds since the Epoch can represent (1677-09-21 to 2262-04-11), or if the difference is more than about 292 years in either direction.

## Examples

The following example gets the difference in days between two [`Instant`](../../query-language/types/date-time.md#instant) values, first from start to end and then in reverse.

```groovy order=:log
start = parseInstant("2022-01-01T00:00:00 ET")
end = parseInstant("2022-01-02T12:00:00 ET")

println diffDays(start, end)
println diffDays(end, start)
```

The following example gets the difference between noon on two consecutive days, across the start of daylight saving time on March 10, 2024. Only 23 hours pass between the two [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) values, so the result is less than one day.

```groovy order=:log
start = parseZonedDateTime("2024-03-09T12:00:00 ET")
end = parseZonedDateTime("2024-03-10T12:00:00 ET")

println diffDays(start, end)
```

The following example uses `diffDays` in a [query string](../../../how-to-guides/query-string-overview.md) to add the difference in days between two columns to a table.

```groovy order=source
source = emptyTable(4).update(
    "Start = '2024-01-01T00:00:00 ET'",
    "End = Start + ii * 6 * HOUR",
    "Days = diffDays(Start, End)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`diffNanos`](./diffNanos.md)
- [`diffMicros`](./diffMicros.md)
- [`diffMillis`](./diffMillis.md)
- [`diffSeconds`](./diffSeconds.md)
- [`diffMinutes`](./diffMinutes.md)
- [`diffYears365`](./diffYears365.md)
- [`diffYearsAvg`](./diffYearsAvg.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#diffDays(java.time.Instant,java.time.Instant))
