---
title: epochAutoToZonedDateTime
---

`epochAutoToZonedDateTime` converts an offset from the Unix epoch, `1970-01-01T00:00:00Z`, to a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone. The offset can be in seconds, milliseconds, microseconds, or nanoseconds. The method infers the unit from the size of the offset.

If the unit is known, use the method for that unit instead: [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md), [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md), [`epochMicrosToZonedDateTime`](./epochMicrosToZonedDateTime.md), or [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md).

## Syntax

```groovy syntax
epochAutoToZonedDateTime(epochOffset, timeZone)
```

## Parameters

<ParamTable>
<Param name="epochOffset" type="long">

The offset from the Unix epoch, in seconds, milliseconds, microseconds, or nanoseconds. The unit depends on the absolute value of the offset:

| Absolute value                  | Unit         |
| ------------------------------- | ------------ |
| Up to 9,309,341,000             | Seconds      |
| Up to 9,309,341,000,000         | Milliseconds |
| Up to 9,309,341,000,000,000     | Microseconds |
| More than 9,309,341,000,000,000 | Nanoseconds  |

</Param>
<Param name="timeZone" type="ZoneId">

The time zone of the result. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the given time zone, or `null` if `epochOffset` is [`NULL_LONG`](../../query-language/types/nulls.md) or `timeZone` is `null`.

The result is incorrect in these cases:

- The offset is in milliseconds, microseconds, or nanoseconds, and the date is within about 108 days of January 1, 1970. The offset is small enough to be read as a larger unit.
- The offset is in seconds, milliseconds, or microseconds, and the date is before September 21, 1677, or after April 11, 2262. The time does not fit in a `long` number of nanoseconds.

## Examples

The following example converts the same time in four different units. The method infers seconds, milliseconds, microseconds, and nanoseconds, in that order, so all four results are the same.

```groovy order=:log
utc = timeZone("UTC")

println epochAutoToZonedDateTime(1672594496, utc)
println epochAutoToZonedDateTime(1672594496000, utc)
println epochAutoToZonedDateTime(1672594496000000, utc)
println epochAutoToZonedDateTime(1672594496000000000, utc)
```

The following example uses `epochAutoToZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column that contains both seconds and milliseconds.

```groovy order=source
source = emptyTable(4).update(
    "Offset = ii % 2 == 0 ? 1672594496L : 1672594496000L",
    "DateTime = epochAutoToZonedDateTime(Offset, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`epochSecondsToZonedDateTime`](./epochSecondsToZonedDateTime.md)
- [`epochMillisToZonedDateTime`](./epochMillisToZonedDateTime.md)
- [`epochMicrosToZonedDateTime`](./epochMicrosToZonedDateTime.md)
- [`epochNanosToZonedDateTime`](./epochNanosToZonedDateTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochAutoToZonedDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochAutoToZonedDateTime(long,java.time.ZoneId))
