---
title: parseTimePrecision
---

`parseTimePrecision` finds the smallest unit of time in a string and returns it as a `ChronoField`, which is a Java enum of date and time units.

If the string cannot be parsed, `parseTimePrecision` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseTimePrecisionQuiet`](./parseTimePrecisionQuiet.md).

The string can use either of these formats:

- A date, a time, or both. For example, `2024-01-15`, `09:30`, or `2024-01-15T09:30:00`. The hour can have one or two digits, and the month, day, minute, and second must have two. The string can end with a space and a time zone alias, such as `ET`. A string that ends in `Z` directly after the time, a UTC offset, or a time zone ID that contains a slash is not accepted.
- `PThh:mm[:ss][.nnnnnnnnn]`, a duration in the time format. For example, `PT1:30`. The hour can have one or two digits. `PT` must be uppercase, because a lowercase `pt` causes a stack overflow that can shut down the server. Negative durations and ISO-8601 durations, such as `PT1H30M`, are not accepted.

## Syntax

```groovy syntax
parseTimePrecision(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to evaluate.

</Param>
</ParamTable>

## Returns

A `ChronoField` for the smallest unit in the string.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

The method checks only the format of the string, not its values. For example, `99:99` returns `MINUTE_OF_HOUR`.

The result is one of these values:

| Smallest unit in the string                     | Result             | Prints as        |
| ----------------------------------------------- | ------------------ | ---------------- |
| Day                                             | `DAY_OF_MONTH`     | `DayOfMonth`     |
| Hour                                            | `HOUR_OF_DAY`      | `HourOfDay`      |
| Minute                                          | `MINUTE_OF_HOUR`   | `MinuteOfHour`   |
| Second                                          | `SECOND_OF_MINUTE` | `SecondOfMinute` |
| Fraction of a second, with any number of digits | `MILLI_OF_SECOND`  | `MilliOfSecond`  |

## Examples

The following example finds the precision of a date, a time, a time with fractional seconds, and a duration.

```groovy order=:log
println parseTimePrecision("2024-01-15")
println parseTimePrecision("10:00:00")
println parseTimePrecision("10:00:00.00")
println parseTimePrecision("PT1:30")
```

The following example uses `parseTimePrecision` in a [query string](../../../how-to-guides/query-string-overview.md) to find the precision of each string in a column.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15", "10:00:00"))

result = source.update("Precision = parseTimePrecision(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseTimePrecisionQuiet`](./parseTimePrecisionQuiet.md)
- [`parseInstant`](./parseInstant.md)
- [`parseDuration`](./parseDuration.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseTimePrecision` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseTimePrecision(java.lang.String))
