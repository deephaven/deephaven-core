---
title: epochSeconds
---

`epochSeconds` returns the number of seconds between the Unix epoch, `1970-01-01T00:00:00Z`, and a [date-time](../../query-language/types/date-time.md).

## Syntax

```groovy syntax
epochSeconds(instant)
epochSeconds(dateTime)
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

The number of whole seconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is `null`. The result is negative for dates before 1970. A partial second is always rounded down to the earlier second.

## Examples

The following example converts an [`Instant`](../../query-language/types/date-time.md#instant) and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that represent the same time, so both results are the same. The fraction of a second is dropped.

```groovy order=:log
instant = parseInstant("2022-01-01T05:04:02.987654321 ET")
dateTime = parseZonedDateTime("2022-01-01T05:04:02.987654321 ET")

println epochSeconds(instant)
println epochSeconds(dateTime)
```

The following example uses `epochSeconds` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of timestamps.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2022-01-01T00:00:00 ET' + ii * HOUR",
    "Seconds = epochSeconds(Timestamp)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochSecondsToInstant`](./epochSecondsToInstant.md)
- [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md)
- [`epochNanos`](./epochNanos.md)
- [`epochMicros`](./epochMicros.md)
- [`epochMillis`](./epochMillis.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochSeconds` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochSeconds(java.time.Instant))
