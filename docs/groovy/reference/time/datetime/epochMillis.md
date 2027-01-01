---
title: epochMillis
---

`epochMillis` returns the number of milliseconds between the Unix epoch, `1970-01-01T00:00:00Z`, and a [date-time](../../query-language/types/date-time.md).

## Syntax

```groovy syntax
epochMillis(instant)
epochMillis(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The [`Instant`](../../query-language/types/date-time.md#instant) to convert.

</Param>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to convert.

</Param>
</ParamTable>

## Returns

The number of whole milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is `null`. The result is negative for dates before 1970.

A partial millisecond is dropped for dates from 1970 onward. For earlier dates, an [`Instant`](../../query-language/types/date-time.md#instant) is rounded down to the earlier millisecond, and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is rounded up to the later one.

A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) must be between September 22, 1677, and April 11, 2262. A value at or after `2262-04-11T23:47:16Z` throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html). A value before September 21, 1677, returns an incorrect result. An [`Instant`](../../query-language/types/date-time.md#instant) does not have this limit.

## Examples

The following example converts an [`Instant`](../../query-language/types/date-time.md#instant) and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that represent the same time, so both results are the same. The remaining 456,789 nanoseconds are dropped.

```groovy order=:log
instant = parseInstant("2022-01-01T05:04:02.123456789 ET")
dateTime = parseZonedDateTime("2022-01-01T05:04:02.123456789 ET")

println epochMillis(instant)
println epochMillis(dateTime)
```

The following example uses `epochMillis` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of timestamps.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2022-01-01T00:00:00 ET' + ii * HOUR",
    "Milliseconds = epochMillis(Timestamp)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochMillisToInstant`](./epochMillisToInstant.md)
- [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md)
- [`epochNanos`](./epochNanos.md)
- [`epochMicros`](./epochMicros.md)
- [`epochSeconds`](./epochSeconds.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeOverflowException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html)
- [`epochMillis` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochMillis(java.time.Instant))
