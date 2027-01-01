---
title: formatDurationNanos
---

`formatDurationNanos` formats a number of nanoseconds as a duration [string](../../query-language/types/strings.md), such as `PT1:30:00`. To convert the result back to nanoseconds, use [`parseDurationNanos`](./parseDurationNanos.md).

## Syntax

```groovy syntax
formatDurationNanos(nanos)
```

## Parameters

<ParamTable>
<Param name="nanos" type="long">

The number of nanoseconds to format.

</Param>
</ParamTable>

## Returns

A [string](../../query-language/types/strings.md) in the format `[-]PTh:mm:ss[.nnnnnnnnn]`, or `null` if the input is [`NULL_LONG`](../../query-language/types/nulls.md).

The number of hours has no leading zeros and can be larger than 24. The nine-digit fraction appears only if the duration is not a whole number of seconds.

## Examples

The following example formats a fraction of a second, a whole number of seconds, a negative duration, and a duration longer than a day.

```groovy order=:log
println formatDurationNanos(3456000)
println formatDurationNanos(5 * SECOND)
println formatDurationNanos(-90 * MINUTE)
println formatDurationNanos(25 * HOUR)
```

The following example uses `formatDurationNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to format a column of nanoseconds.

```groovy order=source
source = emptyTable(4).update(
    "Nanos = ii * 45 * MINUTE",
    "Text = formatDurationNanos(Nanos)"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Nulls](../../query-language/types/nulls.md)
- [Strings](../../query-language/types/strings.md)
- [`parseDurationNanos`](./parseDurationNanos.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`formatDurationNanos` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDurationNanos(long))
