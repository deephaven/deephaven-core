---
title: nanosToMillis
---

`nanosToMillis` converts a number of nanoseconds to whole milliseconds.

To keep the fractional part, divide by `1000000` instead. In both Groovy and a [query string](../../../how-to-guides/query-string-overview.md), the `/` operator returns a fractional result.

## Syntax

```groovy syntax
nanosToMillis(nanos)
```

## Parameters

<ParamTable>
<Param name="nanos" type="long">

The number of nanoseconds to convert to milliseconds.

</Param>
</ParamTable>

## Returns

The number of whole milliseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md). A partial millisecond is dropped, not rounded, so the result moves toward zero for both positive and negative values.

## Examples

The following example converts a positive and a negative number of nanoseconds to milliseconds. Each input is equal to five and a half milliseconds, so the half is dropped.

```groovy order=:log
println nanosToMillis(5500000)
println nanosToMillis(-5500000)
```

The following example uses `nanosToMillis` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of nanoseconds to milliseconds. Each row adds three quarters of a millisecond, and the partial millisecond is dropped.

```groovy order=source
source = emptyTable(4).update(
    "Nanos = ii * 750000",
    "Millis = nanosToMillis(Nanos)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`millisToNanos`](./millisToNanos.md)
- [`nanosToMicros`](./nanosToMicros.md)
- [`nanosToSeconds`](./nanosToSeconds.md)
- [`microsToMillis`](./microsToMillis.md)
- [`secondsToMillis`](./secondsToMillis.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nanosToMillis(long))
