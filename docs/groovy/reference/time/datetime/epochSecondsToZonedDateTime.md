---
title: epochSecondsToZonedDateTime
---

`epochSecondsToZonedDateTime` converts a number of seconds since the Unix epoch, `1970-01-01T00:00:00Z`, to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone. To convert a number in unknown units, use [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md).

## Syntax

```groovy syntax
epochSecondsToZonedDateTime(seconds, timeZone)
```

## Parameters

<ParamTable>
<Param name="seconds" type="long">

The number of seconds since the Unix epoch. Use a negative number for dates before 1970.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone of the result. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) that is `seconds` seconds after the Unix epoch, in the given time zone, or `null` if `seconds` is [`NULL_LONG`](../../query-language/types/nulls.md) or `timeZone` is `null`.

Throws a `DateTimeException` if the result is outside the range of dates that a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) supports.

## Examples

The following example converts a number of seconds to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `ET` time zone. The result is midnight on January 1, 2022.

```groovy order=:log
dateTime = epochSecondsToZonedDateTime(1641013200, timeZone("ET"))

println dateTime
```

The following example uses `epochSecondsToZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of seconds. Each row is one hour after the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Seconds = 1641013200L + ii * 3600",
    "DateTime = epochSecondsToZonedDateTime(Seconds, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochSeconds`](./epochSeconds.md)
- [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md)
- [`epochSecondsToInstant`](./epochSecondsToInstant.md)
- [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md)
- [`epochMicrosToZonedDateTime`](./epochMicrosToZonedDateTime.md)
- [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochSecondsToZonedDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochSecondsToZonedDateTime(long,java.time.ZoneId))
