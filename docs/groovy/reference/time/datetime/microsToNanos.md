---
title: microsToNanos
---

`microsToNanos` converts a number of microseconds to nanoseconds.

## Syntax

```groovy syntax
microsToNanos(micros)
```

## Parameters

<ParamTable>
<Param name="micros" type="long">

The number of microseconds to convert to nanoseconds.

</Param>
</ParamTable>

## Returns

The number of nanoseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the input is more than about 292 years in either direction, because the result does not fit in a `long`.

## Examples

The following example converts a number of microseconds to nanoseconds.

```groovy order=:log
println microsToNanos(5000)
```

The following example uses `microsToNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of microseconds to nanoseconds.

```groovy order=source
source = emptyTable(4).update(
    "Micros = ii * 5",
    "Nanos = microsToNanos(Micros)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`nanosToMicros`](./nanosToMicros.md)
- [`microsToMillis`](./microsToMillis.md)
- [`microsToSeconds`](./microsToSeconds.md)
- [`millisToNanos`](./millisToNanos.md)
- [`secondsToNanos`](./secondsToNanos.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#microsToNanos(long))
