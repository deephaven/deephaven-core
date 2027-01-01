---
title: epochNanos
---

`epochNanos` returns the number of nanoseconds between the Unix epoch, `1970-01-01T00:00:00Z`, and a [date-time](../../query-language/types/date-time.md).

## Syntax

```groovy syntax
epochNanos(instant)
epochNanos(dateTime)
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

The number of nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is `null`. The result is negative for dates before 1970.

The input must be between September 22, 1677, and April 11, 2262. An input at or after `2262-04-11T23:47:16Z` throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html). An input before September 21, 1677, returns an incorrect value.

## Examples

The following example converts an [`Instant`](../../query-language/types/date-time.md#instant) and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that represent the same time, so both results are the same.

```groovy order=:log
instant = parseInstant("2022-01-01T05:04:02 ET")
dateTime = parseZonedDateTime("2022-01-01T05:04:02 ET")

println epochNanos(instant)
println epochNanos(dateTime)
```

The following example uses `epochNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of timestamps.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2022-01-01T00:00:00 ET' + ii * HOUR",
    "Nanoseconds = epochNanos(Timestamp)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochNanosToInstant`](./epochNanosToInstant.md)
- [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md)
- [`epochMicros`](./epochMicros.md)
- [`epochMillis`](./epochMillis.md)
- [`epochSeconds`](./epochSeconds.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeOverflowException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html)
- [`epochNanos` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochNanos(java.time.Instant))
