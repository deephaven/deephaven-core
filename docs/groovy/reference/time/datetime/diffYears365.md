---
title: diffYears365
---

`diffYears365` returns the difference in 365-day years between two [date-time](../../query-language/types/date-time.md) values, as a `double`.

To use an average year of 365.2425 days, which accounts for leap years, use [`diffYearsAvg`](./diffYearsAvg.md) instead.

## Syntax

```groovy syntax
diffYears365(start, end)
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

The value of `end` minus `start` in 365-day years, as a `double`, or [`NULL_DOUBLE`](../../query-language/types/nulls.md) if either input is `null`. The result is negative if `end` is before `start`.

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if either input is outside the range that nanoseconds since the Epoch can represent (1677-09-21 to 2262-04-11), or if the difference is more than about 292 years in either direction.

## Examples

The following example gets the difference in years between two [`Instant`](../../query-language/types/date-time.md#instant) values, first from start to end and then in reverse. The four calendar years include a leap day, so the range is 1,461 days long and the result is slightly more than 4.

```groovy order=:log
start = parseInstant("2020-01-01T00:00:00 ET")
end = parseInstant("2024-01-01T00:00:00 ET")

println diffYears365(start, end)
println diffYears365(end, start)
```

The following example uses `diffYears365` in a [query string](../../../how-to-guides/query-string-overview.md) to add the difference in 365-day years between two columns to a table.

```groovy order=source
source = emptyTable(4).update(
    "Start = '2024-01-01T00:00:00 ET'",
    "End = Start + ii * 365 * DAY",
    "Years = diffYears365(Start, End)"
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
- [`diffDays`](./diffDays.md)
- [`diffYearsAvg`](./diffYearsAvg.md)
- [`parseInstant`](./parseInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#diffYears365(java.time.Instant,java.time.Instant))
