---
title: secondsToMicros
---

`secondsToMicros` converts a number of seconds to microseconds.

## Syntax

```groovy syntax
secondsToMicros(seconds)
```

## Parameters

<ParamTable>
<Param name="seconds" type="long">

The number of seconds to convert to microseconds.

</Param>
</ParamTable>

## Returns

The number of microseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the input is more than about 292,000 years in either direction, because the result does not fit in a `long`.

## Examples

The following example converts a number of seconds to microseconds.

```groovy order=:log
println secondsToMicros(132)
```

The following example uses `secondsToMicros` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of seconds to microseconds.

```groovy order=source
source = emptyTable(4).update(
    "Seconds = ii * 5",
    "Micros = secondsToMicros(Seconds)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`microsToSeconds`](./microsToSeconds.md)
- [`secondsToNanos`](./secondsToNanos.md)
- [`secondsToMillis`](./secondsToMillis.md)
- [`nanosToMicros`](./nanosToMicros.md)
- [`millisToMicros`](./millisToMicros.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#secondsToMicros(long))
