---
title: secondsToMillis
---

`secondsToMillis` converts a number of seconds to milliseconds.

## Syntax

```groovy syntax
secondsToMillis(seconds)
```

## Parameters

<ParamTable>
<Param name="seconds" type="long">

The number of seconds to convert to milliseconds.

</Param>
</ParamTable>

## Returns

The number of milliseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the input is more than about 292 million years in either direction, because the result does not fit in a `long`.

## Examples

The following example converts a number of seconds to milliseconds.

```groovy order=:log
println secondsToMillis(132)
```

The following example uses `secondsToMillis` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of seconds to milliseconds.

```groovy order=source
source = emptyTable(4).update(
    "Seconds = ii * 5",
    "Millis = secondsToMillis(Seconds)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`millisToSeconds`](./millisToSeconds.md)
- [`secondsToNanos`](./secondsToNanos.md)
- [`secondsToMicros`](./secondsToMicros.md)
- [`nanosToMillis`](./nanosToMillis.md)
- [`microsToMillis`](./microsToMillis.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#secondsToMillis(long))
