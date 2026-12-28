---
title: epochSecondsToInstant
---

`epochSecondsToInstant` converts a number of seconds since the Unix epoch, `1970-01-01T00:00:00Z`, to an [`Instant`](../../query-language/types/date-time.md#instant). To convert a number in unknown units, use [`epochAutoToInstant`](./epochAutoToInstant.md).

## Syntax

```groovy syntax
epochSecondsToInstant(seconds)
```

## Parameters

<ParamTable>
<Param name="seconds" type="long">

The number of seconds since the Unix epoch. Use a negative number for dates before 1970.

</Param>
</ParamTable>

## Returns

The [`Instant`](../../query-language/types/date-time.md#instant) that is `seconds` seconds after the Unix epoch, or `null` if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a `DateTimeException` if the result is outside the range of dates that an [`Instant`](../../query-language/types/date-time.md#instant) supports.

## Examples

The following example converts a number of seconds to an [`Instant`](../../query-language/types/date-time.md#instant). The result is midnight ET on January 1, 2022, and an [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC.

```groovy order=:log
instant = epochSecondsToInstant(1641013200)

println instant
```

The following example uses `epochSecondsToInstant` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of seconds. Each row is one hour after the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Seconds = 1641013200L + ii * 3600",
    "Timestamp = epochSecondsToInstant(Seconds)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochSeconds`](./epochSeconds.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md)
- [`epochNanosToInstant`](./epochNanosToInstant.md)
- [`epochMicrosToInstant`](./epochMicrosToInstant.md)
- [`epochMillisToInstant`](./epochMillisToInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochSecondsToInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochSecondsToInstant(long))
