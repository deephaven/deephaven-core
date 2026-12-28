---
title: parseDuration
---

`parseDuration` parses a string as a [`Duration`](../../query-language/types/durations.md), which is a length of time measured in 24-hour days, hours, minutes, seconds, and nanoseconds.

The string can use either of these formats:

- `[-]PnDTnHnMn.nS`, the ISO-8601 duration format. Each `n` can be positive or negative, and any part that is zero can be omitted. For example, `P2DT3H4M` is 2 days, 3 hours, and 4 minutes.
- `[-]PT[-]hh:mm[:ss][.nnnnnnnnn]`, a time format. For example, `PT1:30` is 1 hour and 30 minutes.

In both formats, a minus sign before the `P` reverses the sign of the whole duration.

If the string cannot be parsed, `parseDuration` throws an exception. To return `null` instead, use [`parseDurationQuiet`](./parseDurationQuiet.md). For lengths of time in years, months, weeks, and calendar days, use [`parsePeriod`](./parsePeriod.md).

## Syntax

```groovy syntax
parseDuration(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A [`Duration`](../../query-language/types/durations.md).

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

The time format does not check for overflow. If the duration is longer than about 292 years (2,562,047 hours), the result is incorrect. The ISO-8601 format does not have this limit.

## Examples

The following example parses durations in the ISO-8601 format. A [`Duration`](../../query-language/types/durations.md) prints in hours, minutes, and seconds, so one day prints as 24 hours.

```groovy order=:log
oneDay = parseDuration("P1D")
oneHour = parseDuration("PT1H")
fractionalSeconds = parseDuration("PT20.345S")

println oneDay
println oneHour
println fractionalSeconds
```

The following example parses durations in the time format.

```groovy order=:log
ninetyMinutes = parseDuration("PT1:30")
withSeconds = parseDuration("PT1:30:15.5")

println ninetyMinutes
println withSeconds
```

The following example parses negative durations. In the last string, the minus sign before the `P` reverses both signs, so the result is 6 hours minus 3 minutes.

```groovy order=:log
negative = parseDuration("-PT6H3M")
mixedSigns = parseDuration("-PT-6H+3M")

println negative
println mixedSigns
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Durations](../../query-language/types/durations.md)
- [`parseDurationQuiet`](./parseDurationQuiet.md)
- [`parsePeriod`](./parsePeriod.md)
- [`plus`](./plus.md)
- [`minus`](./minus.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseDuration` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseDuration(java.lang.String))
