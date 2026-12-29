---
title: parseDurationNanosQuiet
---

`parseDurationNanosQuiet` parses a string as a [`Duration`](../../query-language/types/durations.md) and returns its length in nanoseconds.

This method is the quiet version of [`parseDurationNanos`](./parseDurationNanos.md). It returns [`NULL_LONG`](../../query-language/types/nulls.md) instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string can use either of these formats:

- `[-]PnDTnHnMn.nS`, the ISO-8601 duration format. Each `n` can be positive or negative, and any part that is zero can be omitted. For example, `P2DT3H4M` is 2 days, 3 hours, and 4 minutes.
- `[-]PT[-]hh:mm[:ss][.nnnnnnnnn]`, a time format. For example, `PT1:30` is 1 hour and 30 minutes.

In both formats, a minus sign before the `P` reverses the sign of the whole duration.

Years, months, and weeks are not accepted, because they are parts of a [`Period`](../../query-language/types/periods.md). To get a [`Duration`](../../query-language/types/durations.md) instead of a number, use [`parseDurationQuiet`](./parseDurationQuiet.md).

## Syntax

```groovy syntax
parseDurationNanosQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

The number of nanoseconds in the duration, as a `long`, or [`NULL_LONG`](../../query-language/types/nulls.md) if the string is `null`, has fewer than two characters, or cannot be parsed.

The longest duration that fits in a `long` is about 292 years (2,562,047 hours). For a longer duration, the ISO-8601 format returns [`NULL_LONG`](../../query-language/types/nulls.md), but the time format returns an incorrect number.

## Examples

The following example parses two valid durations and one string that is not a duration. The last result is [`NULL_LONG`](../../query-language/types/nulls.md), which prints as `-9223372036854775808`.

```groovy order=:log
println parseDurationNanosQuiet("PT1H")
println parseDurationNanosQuiet("PT1:30")
println parseDurationNanosQuiet("not valid")
```

The following example uses `parseDurationNanosQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "PT1H", "PT1:30", "not valid", null))

result = source.update("Nanos = parseDurationNanosQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](../../query-language/types/durations.md)
- [Periods](../../query-language/types/periods.md)
- [Nulls](../../query-language/types/nulls.md)
- [`parseDurationNanos`](./parseDurationNanos.md)
- [`parseDurationQuiet`](./parseDurationQuiet.md)
- [`formatDurationNanos`](./formatDurationNanos.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseDurationNanosQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseDurationNanosQuiet(java.lang.String))
