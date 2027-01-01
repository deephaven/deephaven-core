---
title: epochMicrosToZonedDateTime
---

`epochMicrosToZonedDateTime` converts a number of microseconds since the Unix epoch, `1970-01-01T00:00:00Z`, to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone. To convert a number in unknown units, use [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md).

## Syntax

```groovy syntax
epochMicrosToZonedDateTime(micros, timeZone)
```

## Parameters

<ParamTable>
<Param name="micros" type="long">

The number of microseconds since the Unix epoch. Use a negative number for dates before 1970.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone of the result. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that is `micros` microseconds after the Unix epoch, in the given time zone, or `null` if `micros` is [`NULL_LONG`](../../query-language/types/nulls.md) or `timeZone` is `null`.

## Examples

The following example converts a number of microseconds to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `ET` time zone. The result is midnight on January 1, 2022.

```groovy order=:log
dateTime = epochMicrosToZonedDateTime(1641013200000000, timeZone("ET"))

println dateTime
```

The following example uses `epochMicrosToZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of microseconds. Each row is one hour after the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Microseconds = 1641013200000000L + ii * 3600000000L",
    "DateTime = epochMicrosToZonedDateTime(Microseconds, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochMicros`](./epochMicros.md)
- [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md)
- [`epochMicrosToInstant`](./epochMicrosToInstant.md)
- [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md)
- [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md)
- [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochMicrosToZonedDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochMicrosToZonedDateTime(long,java.time.ZoneId))
