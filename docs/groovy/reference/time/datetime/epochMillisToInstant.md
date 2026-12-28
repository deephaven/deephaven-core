---
title: epochMillisToInstant
---

`epochMillisToInstant` converts a number of milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`, to an [`Instant`](../../query-language/types/date-time.md#instant). To convert a number in unknown units, use [`epochAutoToInstant`](./epochAutoToInstant.md).

## Syntax

```groovy syntax
epochMillisToInstant(millis)
```

## Parameters

<ParamTable>
<Param name="millis" type="long">

The number of milliseconds since the Unix epoch. Use a negative number for dates before 1970.

</Param>
</ParamTable>

## Returns

The [`Instant`](../../query-language/types/date-time.md#instant) that is `millis` milliseconds after the Unix epoch, or `null` if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

## Examples

The following example converts a number of milliseconds to an [`Instant`](../../query-language/types/date-time.md#instant). The result is midnight ET on January 1, 2022, and an [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC.

```groovy order=:log
instant = epochMillisToInstant(1641013200000)

println instant
```

The following example uses `epochMillisToInstant` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of milliseconds. Each row is one hour after the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Milliseconds = 1641013200000L + ii * 3600000",
    "Timestamp = epochMillisToInstant(Milliseconds)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochMillis`](./epochMillis.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md)
- [`epochNanosToInstant`](./epochNanosToInstant.md)
- [`epochMicrosToInstant`](./epochMicrosToInstant.md)
- [`epochSecondsToInstant`](./epochSecondsToInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochMillisToInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochMillisToInstant(long))
