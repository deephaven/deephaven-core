---
title: millisToMicros
---

`millisToMicros` converts a number of milliseconds to microseconds.

## Syntax

```groovy syntax
millisToMicros(millis)
```

## Parameters

<ParamTable>
<Param name="millis" type="long">

The number of milliseconds to convert to microseconds.

</Param>
</ParamTable>

## Returns

The number of microseconds as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

Throws a [`DateTimeOverflowException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeOverflowException.html) if the input is more than about 292,000 years in either direction, because the result does not fit in a `long`.

## Examples

The following example converts a number of milliseconds to microseconds. The input is 2022-01-01T00:00:00 ET as the number of milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`.

```groovy order=:log
println millisToMicros(1641013200000)
```

The following example uses `millisToMicros` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of milliseconds to microseconds.

```groovy order=source
source = emptyTable(4).update(
    "Millis = ii * 5",
    "Micros = millisToMicros(Millis)"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`microsToMillis`](./microsToMillis.md)
- [`millisToNanos`](./millisToNanos.md)
- [`millisToSeconds`](./millisToSeconds.md)
- [`nanosToMicros`](./nanosToMicros.md)
- [`secondsToMicros`](./secondsToMicros.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#millisToMicros(long))
