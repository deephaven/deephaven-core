---
title: nanosToSeconds
---

`nanosToSeconds` converts a number of nanoseconds to whole seconds.

To keep the fractional part, divide by `1000000000` instead. In both Groovy and a [query string](../../../how-to-guides/query-string-overview.md), the `/` operator returns a fractional result.

## Syntax

```groovy syntax
nanosToSeconds(nanos)
```

## Parameters

<ParamTable>
<Param name="nanos" type="long">

The number of nanoseconds to convert to seconds.

</Param>
</ParamTable>

## Returns

The number of whole seconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md). A partial second is dropped, not rounded, so the result moves toward zero for both positive and negative values.

## Examples

The following example converts a positive and a negative number of nanoseconds to seconds. Each input is equal to five and a half seconds, so the half is dropped.

```groovy order=:log
println nanosToSeconds(5500000000L)
println nanosToSeconds(-5500000000L)
```

The following example uses `nanosToSeconds` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of nanoseconds to seconds. Each row adds three quarters of a second, and the partial second is dropped.

```groovy order=source
source = emptyTable(4).update(
    "Nanos = ii * 750000000",
    "Seconds = nanosToSeconds(Nanos)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`secondsToNanos`](./secondsToNanos.md)
- [`nanosToMicros`](./nanosToMicros.md)
- [`nanosToMillis`](./nanosToMillis.md)
- [`microsToSeconds`](./microsToSeconds.md)
- [`millisToSeconds`](./millisToSeconds.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nanosToSeconds(long))
