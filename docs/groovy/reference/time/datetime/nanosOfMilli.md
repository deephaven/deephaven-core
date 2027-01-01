---
title: nanosOfMilli
---

`nanosOfMilli` returns the number of nanoseconds that have elapsed since the start of the millisecond for a [date-time](../../query-language/types/date-time.md).

## Syntax

```groovy syntax
nanosOfMilli(instant)
nanosOfMilli(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the number of nanoseconds since the start of the millisecond.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the number of nanoseconds since the start of the millisecond.

</Param>
</ParamTable>

## Returns

The number of nanoseconds as an `int` from `0` to `999999`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`.

## Examples

The following example calls `nanosOfMilli` for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
instant = parseInstant("2023-09-09T12:34:56.123456789 ET")
dateTime = toZonedDateTime(instant, timeZone("ET"))

println nanosOfMilli(instant)
println nanosOfMilli(dateTime)
```

The following example uses `nanosOfMilli` in a [query string](../../../how-to-guides/query-string-overview.md) to add the number of nanoseconds to a table. Each timestamp is 400 microseconds later than the one before it, but the table displays timestamps only to the millisecond.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2023-09-09T12:34:56.123456789 ET' + ii * 400 * MICRO",
    "Nanos = nanosOfMilli(Timestamp)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`nanosOfSecond`](./nanosOfSecond.md)
- [`nanosOfDay`](./nanosOfDay.md)
- [`microsOfMilli`](./microsOfMilli.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nanosOfMilli(java.time.Instant))
