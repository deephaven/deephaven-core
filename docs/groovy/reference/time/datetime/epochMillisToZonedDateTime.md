---
title: epochMillisToZonedDateTime
---

`epochMillisToZonedDateTime` converts a number of milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`, to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone. To convert a number in unknown units, use [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md).

## Syntax

```groovy syntax
epochMillisToZonedDateTime(millis, timeZone)
```

## Parameters

<ParamTable>
<Param name="millis" type="long">

The number of milliseconds since the Unix epoch. Use a negative number for dates before 1970.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone of the result. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that is `millis` milliseconds after the Unix epoch, in the given time zone, or `null` if `millis` is [`NULL_LONG`](../../query-language/types/nulls.md) or `timeZone` is `null`.

## Examples

The following example converts a number of milliseconds to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `ET` time zone. The result is midnight on January 1, 2022.

```groovy order=:log
dateTime = epochMillisToZonedDateTime(1641013200000, timeZone("ET"))

println dateTime
```

The following example uses `epochMillisToZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of milliseconds. Each row is one hour after the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Milliseconds = 1641013200000L + ii * 3600000",
    "DateTime = epochMillisToZonedDateTime(Milliseconds, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochMillis`](./epochMillis.md)
- [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md)
- [`epochMillisToInstant`](./epochMillisToInstant.md)
- [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md)
- [`epochMicrosToZonedDateTime`](./epochMicrosToZonedDateTime.md)
- [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochMillisToZonedDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochMillisToZonedDateTime(long,java.time.ZoneId))
