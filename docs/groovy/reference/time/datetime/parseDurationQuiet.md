---
title: parseDurationQuiet
---

`parseDurationQuiet` parses a string as a [`Duration`](../../query-language/types/durations.md), which is a length of time measured in 24-hour days, hours, minutes, seconds, and nanoseconds.

This method is the quiet version of [`parseDuration`](./parseDuration.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string can use either of these formats:

- `[-]PnDTnHnMn.nS`, the ISO-8601 duration format. Each `n` can be positive or negative, and any part that is zero can be omitted. For example, `P2DT3H4M` is 2 days, 3 hours, and 4 minutes.
- `[-]PT[-]hh:mm[:ss][.nnnnnnnnn]`, a time format. For example, `PT1:30` is 1 hour and 30 minutes.

In both formats, a minus sign before the `P` reverses the sign of the whole duration.

For lengths of time in years, months, weeks, and calendar days, use [`parsePeriodQuiet`](./parsePeriodQuiet.md).

## Syntax

```groovy syntax
parseDurationQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A [`Duration`](../../query-language/types/durations.md), or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

The time format does not check for overflow. If the duration is longer than about 292 years (2,562,047 hours), the result is incorrect. The ISO-8601 format does not have this limit.

## Examples

The following example parses two valid durations and one string that is not a duration. A [`Duration`](../../query-language/types/durations.md) prints in hours, minutes, and seconds, so one day prints as 24 hours.

```groovy order=:log
println parseDurationQuiet("P1D")
println parseDurationQuiet("PT1:30")
println parseDurationQuiet("not valid")
```

The following example uses `parseDurationQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to durations. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "PT1H", "PT1:30", "not valid", null))

result = source.update("Length = parseDurationQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](../../query-language/types/durations.md)
- [`parseDuration`](./parseDuration.md)
- [`parseDurationNanosQuiet`](./parseDurationNanosQuiet.md)
- [`parsePeriodQuiet`](./parsePeriodQuiet.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseDurationQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseDurationQuiet(java.lang.String))
