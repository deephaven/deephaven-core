---
title: microsOfMilli
---

`microsOfMilli` returns the number of microseconds that have elapsed since the start of the millisecond for a [date-time](../../query-language/types/date-time.md).

## Syntax

```groovy syntax
microsOfMilli(instant)
microsOfMilli(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The instant for which to find the number of microseconds since the start of the millisecond.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The zoned date-time for which to find the number of microseconds since the start of the millisecond.

</Param>
</ParamTable>

## Returns

The number of microseconds as an `int` from `0` to `1000`, or [`NULL_INT`](../../query-language/types/nulls.md) if any input is `null`. Any remaining nanoseconds are rounded to the nearest microsecond, not dropped. For example, `12:34:56.123456789` returns `457`, not `456`. The result is `1000` when the time is within half a microsecond of the next millisecond. In contrast, [`microsOfSecond`](./microsOfSecond.md) drops the remaining nanoseconds.

## Examples

The following example calls `microsOfMilli` for the same instant, first as an [`Instant`](../../query-language/types/date-time.md#instant) and then as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
instant = parseInstant("2023-09-09T12:34:56.123456789 ET")
dateTime = toZonedDateTime(instant, timeZone("ET"))

println microsOfMilli(instant)
println microsOfMilli(dateTime)
```

The following example uses `microsOfMilli` in a [query string](../../../how-to-guides/query-string-overview.md) to add the number of microseconds to a table. Each timestamp is 400 microseconds later than the one before it, but the table displays timestamps only to the millisecond.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2023-09-09T12:34:56.123456789 ET' + ii * 400 * MICRO",
    "Micros = microsOfMilli(Timestamp)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`microsOfSecond`](./microsOfSecond.md)
- [`nanosOfMilli`](./nanosOfMilli.md)
- [`parseInstant`](./parseInstant.md)
- [`timeZone`](./timeZone.md)
- [`toZonedDateTime`](./toZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#microsOfMilli(java.time.Instant))
