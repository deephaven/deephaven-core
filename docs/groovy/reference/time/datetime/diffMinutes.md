---
title: diffMinutes
---

`diffMinutes` returns the difference in minutes between two [date-time](../../query-language/types/date-time.md) values, as a `double`.

## Syntax

```groovy syntax
diffMinutes(start, end)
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

The value of `end` minus `start` in minutes, as a `double`, or [`NULL_DOUBLE`](../../query-language/types/nulls.md) if either input is `null`. The result is negative if `end` is before `start`.

Both inputs must be between the years 1678 and 2261, and the difference must be less than about 292 years. Outside these limits, the method can throw a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) or return an incorrect value.

## Examples

The following example gets the difference in minutes between two [`Instant`](../../query-language/types/date-time.md#instant) values, first from start to end and then in reverse.

```groovy order=:log
start = parseInstant("2022-01-01T00:00:00 ET")
end = parseInstant("2022-01-01T01:30:15 ET")

println diffMinutes(start, end)
println diffMinutes(end, start)
```

The following example uses `diffMinutes` in a [query string](../../../how-to-guides/query-string-overview.md) to add the difference in minutes between two columns to a table.

```groovy order=source
source = emptyTable(4).update(
    "Start = '2024-01-01T00:00:00 ET'",
    "End = Start + ii * 90 * SECOND",
    "Minutes = diffMinutes(Start, End)"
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
- [`diffDays`](./diffDays.md)
- [`diffYears365`](./diffYears365.md)
- [`diffYearsAvg`](./diffYearsAvg.md)
- [`parseInstant`](./parseInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#diffMinutes(java.time.Instant,java.time.Instant))
