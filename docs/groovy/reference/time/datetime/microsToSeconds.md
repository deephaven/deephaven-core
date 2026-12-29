---
title: microsToSeconds
---

`microsToSeconds` converts a number of microseconds to whole seconds.

To keep the fractional part, divide by `1000000` instead. In both Groovy and a [query string](../../../how-to-guides/query-string-overview.md), the `/` operator returns a fractional result.

## Syntax

```groovy syntax
microsToSeconds(micros)
```

## Parameters

<ParamTable>
<Param name="micros" type="long">

The number of microseconds to convert to seconds.

</Param>
</ParamTable>

## Returns

The number of whole seconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md). A partial second is dropped, not rounded, so the result moves toward zero for both positive and negative values.

## Examples

The following example converts a positive and a negative number of microseconds to seconds. Each input is equal to five and a half seconds, so the half is dropped.

```groovy order=:log
println microsToSeconds(5500000)
println microsToSeconds(-5500000)
```

The following example uses `microsToSeconds` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of microseconds to seconds. Each row adds three quarters of a second, and the partial second is dropped.

```groovy order=source
source = emptyTable(4).update(
    "Micros = ii * 750000",
    "Seconds = microsToSeconds(Micros)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`secondsToMicros`](./secondsToMicros.md)
- [`microsToNanos`](./microsToNanos.md)
- [`microsToMillis`](./microsToMillis.md)
- [`nanosToSeconds`](./nanosToSeconds.md)
- [`millisToSeconds`](./millisToSeconds.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#microsToSeconds(long))
