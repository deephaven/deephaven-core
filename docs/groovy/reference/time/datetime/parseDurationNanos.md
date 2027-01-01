---
title: parseDurationNanos
---

`parseDurationNanos` parses a string as a [`Duration`](../../query-language/types/durations.md) and returns its length in nanoseconds.

If the string cannot be parsed, `parseDurationNanos` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return [`NULL_LONG`](../../query-language/types/nulls.md) instead, use [`parseDurationNanosQuiet`](./parseDurationNanosQuiet.md).

The string can use either of these formats:

- `[-]PnDTnHnMn.nS`, the ISO-8601 duration format. Each `n` can be positive or negative, and any part that is zero can be omitted. For example, `P2DT3H4M` is 2 days, 3 hours, and 4 minutes.
- `[-]PT[-]hh:mm[:ss][.nnnnnnnnn]`, a time format. For example, `PT1:30` is 1 hour and 30 minutes.

In both formats, a minus sign before the `P` reverses the sign of the whole duration.

Years, months, and weeks are not accepted, because they are parts of a [`Period`](../../query-language/types/periods.md). To get a [`Duration`](../../query-language/types/durations.md) instead of a number, use [`parseDuration`](./parseDuration.md).

## Syntax

```groovy syntax
parseDurationNanos(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

The number of nanoseconds in the duration, as a `long`.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

The longest duration that fits in a `long` is about 292 years (2,562,047 hours). For a longer duration, the ISO-8601 format throws the same exception, but the time format returns an incorrect number.

## Examples

The following example parses one duration in the ISO-8601 format, one in the time format, and one negative duration.

```groovy order=:log
println parseDurationNanos("PT1H")
println parseDurationNanos("PT1:30")
println parseDurationNanos("-PT0.5S")
```

The following example uses `parseDurationNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings.

```groovy order=source,result
source = newTable(stringCol("Text", "PT1H", "PT1:30"))

result = source.update("Nanos = parseDurationNanos(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](../../query-language/types/durations.md)
- [Periods](../../query-language/types/periods.md)
- [Nulls](../../query-language/types/nulls.md)
- [`parseDurationNanosQuiet`](./parseDurationNanosQuiet.md)
- [`parseDuration`](./parseDuration.md)
- [`formatDurationNanos`](./formatDurationNanos.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseDurationNanos` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseDurationNanos(java.lang.String))
