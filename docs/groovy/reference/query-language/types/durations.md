---
title: Durations
---

A duration is a `java.time.Duration` object that represents a length of clock time in days, hours, minutes, seconds, and fractions of a second. In a [query string](../../../how-to-guides/query-string-overview.md), a duration string in single quotes becomes a duration.

## Syntax

```syntax
'[-]PnDTnHnMn.nS'
'[-]PT[-]hh:mm[:ss][.nnnnnnnnn]'
```

- `-` - an optional sign that negates the whole duration.
- `P` - the prefix that starts every duration string.
- `nD` - the number of days, each exactly 24 hours.
- `T` - the separator before the hours, minutes, and seconds.
- `nH` - the number of hours.
- `nM` - the number of minutes.
- `n.nS` - the number of seconds, with an optional fraction of up to nine digits.
- `n` - a whole number, which can have its own sign.

In the first format, parts with a value of zero can be omitted, but the remaining parts must be in the order shown. For example, `PT1M1S` (1 minute and 1 second), `PT2H3M` (2 hours and 3 minutes), and `-PT24H30M2.4S` (negative 24 hours, 30 minutes, and 2.4 seconds) are all valid duration strings. The second format uses clock notation, such as `PT00:01:15` for 1 minute and 15 seconds.

> [!NOTE]
> In a query string, a literal that contains only days, such as `'P2D'`, becomes a [period](./periods.md) instead of a duration. To write two days as a duration, use `'PT48H'`.

For a length of time in days, weeks, months, or years, use a [period](./periods.md).

## Examples

The following example adds durations to an [`Instant`](./date-time.md#instant) column in a query string:

```groovy order=source,result
source = emptyTable(1).update("Timestamp = '2020-01-01T00:00:00 ET'")

result = source.update(
    "PlusOneHour = Timestamp + 'PT1H'",
    "PlusClockFormat = Timestamp + 'PT00:01:15'",
    "MinusOneMinuteOneSecond = Timestamp + '-PT1M1S'",
)
```

The following example uses [`parseDuration`](../../time/datetime/parseDuration.md) to convert duration strings to duration objects in Groovy code:

```groovy order=:log
fiveHours = parseDuration("PT5H")
oneMinuteFifteenSeconds = parseDuration("PT00:01:15")
negativeOneHour = parseDuration("PT-1H")
twoDaysTwoHours = parseDuration("P2DT2H")

println fiveHours
println oneMinuteFifteenSeconds
println negativeOneHour
println twoDaysTwoHours
```

A duration object can also be used in a query string as a variable:

```groovy order=result
fiveHours = parseDuration("PT5H")

result = emptyTable(1).update("Timestamp = '2020-01-01T00:00:00 ET'", "PlusFiveHours = Timestamp + fiveHours")
```

The following example uses [`plus`](../../time/datetime/plus.md) to add durations to an [`Instant`](./date-time.md#instant):

```groovy order=:log
dateTime = parseInstant("2020-01-01T00:00:00 ET")
durationPositive = parseDuration("PT1H")
durationNegative = parseDuration("-PT1M1S")

println plus(dateTime, durationPositive)
println plus(dateTime, durationNegative)
```

## Related documentation

- [Work with time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [date-time](./date-time.md)
- [Periods](./periods.md)
- [Time functions](../query-library/auto-imported/time.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`parseDuration`](../../time/datetime/parseDuration.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`plus`](../../time/datetime/plus.md)
- [`update`](../../table-operations/select/update.md)
