---
title: epochAutoToEpochNanos
---

`epochAutoToEpochNanos` converts an offset from the Unix epoch, `1970-01-01T00:00:00Z`, to a number of nanoseconds since the epoch. The offset can be in seconds, milliseconds, microseconds, or nanoseconds. The method infers the unit from the size of the offset.

If the unit is known, use the method for that unit instead: [`secondsToNanos`](./secondsToNanos.md), [`millisToNanos`](./millisToNanos.md), or [`microsToNanos`](./microsToNanos.md).

## Syntax

```groovy syntax
epochAutoToEpochNanos(epochOffset)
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
</ParamTable>

## Returns

The number of nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

The result is incorrect in these cases:

- The offset is in milliseconds, microseconds, or nanoseconds, and the date is within about 108 days of January 1, 1970. The offset is small enough to be read as a larger unit.
- The offset is in seconds, milliseconds, or microseconds, and the date is before September 21, 1677, or after April 11, 2262. The time does not fit in a `long` number of nanoseconds.

## Examples

The following example converts the same time in four different units. The method infers seconds, milliseconds, microseconds, and nanoseconds, in that order, so all four results are the same.

```groovy order=:log
println epochAutoToEpochNanos(1672594496)
println epochAutoToEpochNanos(1672594496000)
println epochAutoToEpochNanos(1672594496000000)
println epochAutoToEpochNanos(1672594496000000000)
```

The following example uses `epochAutoToEpochNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column that contains both seconds and milliseconds.

```groovy order=source
source = emptyTable(4).update(
    "Offset = ii % 2 == 0 ? 1672594496L : 1672594496000L",
    "Nanos = epochAutoToEpochNanos(Offset)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Nulls](../../query-language/types/nulls.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`epochAutoToZonedDateTime`](./epochAutoToZonedDateTime.md)
- [`secondsToNanos`](./secondsToNanos.md)
- [`millisToNanos`](./millisToNanos.md)
- [`microsToNanos`](./microsToNanos.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`epochAutoToEpochNanos` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#epochAutoToEpochNanos(long))
