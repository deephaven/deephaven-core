---
title: parseTimePrecisionQuiet
---

`parseTimePrecisionQuiet` finds the smallest unit of time in a string and returns it as a `ChronoField`, which is a Java enum of date and time units.

This method is the quiet version of [`parseTimePrecision`](./parseTimePrecision.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string can use either of these formats:

- A date, a time, or both. For example, `2024-01-15`, `09:30`, or `2024-01-15T09:30:00`. The hour can have one or two digits, and the month, day, minute, and second must have two. The string can end with a space and a time zone alias, such as `ET`. A string that ends in `Z` directly after the time, a UTC offset, or a time zone ID that contains a slash is not accepted.
- `PThh:mm[:ss][.nnnnnnnnn]`, a duration in the time format. For example, `PT1:30`. The hour can have one or two digits. `PT` must be uppercase, because a lowercase `pt` causes a stack overflow that can shut down the server. Negative durations and ISO-8601 durations, such as `PT1H30M`, are not accepted.

## Syntax

```groovy syntax
parseTimePrecisionQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to evaluate.

</Param>
</ParamTable>

## Returns

A `ChronoField` for the smallest unit in the string, or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

The method checks only the format of the string, not its values. For example, `99:99` returns `MINUTE_OF_HOUR`.

The result is one of these values:

| Smallest unit in the string                     | Result             | Prints as        |
| ----------------------------------------------- | ------------------ | ---------------- |
| Day                                             | `DAY_OF_MONTH`     | `DayOfMonth`     |
| Hour                                            | `HOUR_OF_DAY`      | `HourOfDay`      |
| Minute                                          | `MINUTE_OF_HOUR`   | `MinuteOfHour`   |
| Second                                          | `SECOND_OF_MINUTE` | `SecondOfMinute` |
| Fraction of a second, with any number of digits | `MILLI_OF_SECOND`  | `MilliOfSecond`  |

Because of the two-character minimum, `parseTimePrecisionQuiet` returns `null` for a one-digit hour, such as `9`. [`parseTimePrecision`](./parseTimePrecision.md) returns `HOUR_OF_DAY` for the same string.

## Examples

The following example finds the precision of two valid strings and one string that is not a time.

```groovy order=:log
println parseTimePrecisionQuiet("2024-01-15")
println parseTimePrecisionQuiet("10:00:00")
println parseTimePrecisionQuiet("not valid")
```

The following example uses `parseTimePrecisionQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to find the precision of each string in a column. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15", "10:00:00", "not valid", null))

result = source.update("Precision = parseTimePrecisionQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseTimePrecision`](./parseTimePrecision.md)
- [`parseInstantQuiet`](./parseInstantQuiet.md)
- [`parseDurationQuiet`](./parseDurationQuiet.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseTimePrecisionQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseTimePrecisionQuiet(java.lang.String))
