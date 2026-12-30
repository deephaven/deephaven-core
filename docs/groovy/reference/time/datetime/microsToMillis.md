---
title: microsToMillis
---

`microsToMillis` converts a number of microseconds to whole milliseconds.

To keep the fractional part, divide by `1000` instead. In both Groovy and a [query string](../../../how-to-guides/query-string-overview.md), the `/` operator returns a fractional result.

## Syntax

```groovy syntax
microsToMillis(micros)
```

## Parameters

<ParamTable>
<Param name="micros" type="long">

The number of microseconds to convert to milliseconds.

</Param>
</ParamTable>

## Returns

The number of whole milliseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md). A partial millisecond is dropped, not rounded, so the result moves toward zero for both positive and negative values.

## Examples

The following example converts a positive and a negative number of microseconds to milliseconds. Each input is equal to five and a half milliseconds, so the half is dropped.

```groovy order=:log
println microsToMillis(5500)
println microsToMillis(-5500)
```

The following example uses `microsToMillis` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of microseconds to milliseconds. Each row adds three quarters of a millisecond, and the partial millisecond is dropped.

```groovy order=source
source = emptyTable(4).update(
    "Micros = ii * 750",
    "Millis = microsToMillis(Micros)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`millisToMicros`](./millisToMicros.md)
- [`microsToNanos`](./microsToNanos.md)
- [`microsToSeconds`](./microsToSeconds.md)
- [`nanosToMillis`](./nanosToMillis.md)
- [`secondsToMillis`](./secondsToMillis.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#microsToMillis(long))
