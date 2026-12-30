---
title: nanosToMicros
---

`nanosToMicros` converts a number of nanoseconds to whole microseconds.

To keep the fractional part, divide by `1000` instead. In both Groovy and a [query string](../../../how-to-guides/query-string-overview.md), the `/` operator returns a fractional result.

## Syntax

```groovy syntax
nanosToMicros(nanos)
```

## Parameters

<ParamTable>
<Param name="nanos" type="long">

The number of nanoseconds to convert to microseconds.

</Param>
</ParamTable>

## Returns

The number of whole microseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md). A partial microsecond is dropped, not rounded, so the result moves toward zero for both positive and negative values.

## Examples

The following example converts a positive and a negative number of nanoseconds to microseconds. Each input is equal to five and a half microseconds, so the half is dropped.

```groovy order=:log
println nanosToMicros(5500)
println nanosToMicros(-5500)
```

The following example uses `nanosToMicros` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of nanoseconds to microseconds. Each row adds three quarters of a microsecond, and the partial microsecond is dropped.

```groovy order=source
source = emptyTable(4).update(
    "Nanos = ii * 750",
    "Micros = nanosToMicros(Nanos)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`microsToNanos`](./microsToNanos.md)
- [`nanosToMillis`](./nanosToMillis.md)
- [`nanosToSeconds`](./nanosToSeconds.md)
- [`millisToMicros`](./millisToMicros.md)
- [`secondsToMicros`](./secondsToMicros.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nanosToMicros(long))
