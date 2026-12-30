---
title: Periods
---

A period is a `java.time.Period` object that represents a length of calendar time in years, months, weeks, and days. In a [query string](../../../how-to-guides/query-string-overview.md), a period string in single quotes becomes a period.

## Syntax

```syntax
'[-]PnYnMnWnD'
```

- `-` - an optional sign that negates the whole period.
- `P` - the prefix that starts every period string.
- `nY` - the number of years.
- `nM` - the number of months.
- `nW` - the number of weeks, each stored as seven days.
- `nD` - the number of days.
- `n` - a whole number, which can have its own sign.

Parts with a value of zero can be omitted, but the remaining parts must be in the order shown. For example, `P1M1D` (1 month and 1 day), `P1Y3M` (1 year and 3 months), and `P3W2D` (3 weeks and 2 days) are all valid period strings.

A period has no hour, minute, or second parts. For a length of time measured in hours, minutes, or seconds, use a [duration](./durations.md).

## Examples

The following example adds periods to an [`Instant`](./date-time.md#instant) column in a query string:

```groovy order=source,result
source = emptyTable(1).update("Timestamp = '2020-01-01T00:00:00 ET'")

result = source.update("PlusOneDay = Timestamp + 'P1D'", "MinusTwoWeeks = Timestamp + '-P2W'")
```

A period added to an [`Instant`](./date-time.md#instant) can contain only days and weeks. To add months or years, add the period to a [`ZonedDateTime`](./date-time.md#zoneddatetime):

```groovy order=source,result
source = emptyTable(1).update("Timestamp = toZonedDateTime('2020-01-01T00:00:00 ET', 'ET')")

result = source.update("PlusOneYearFiveMonths = Timestamp + 'P1Y5M'")
```

The following example uses [`parsePeriod`](../../time/datetime/parsePeriod.md) to convert period strings to period objects in Groovy code:

```groovy order=:log
oneYear = parsePeriod("P1Y")
oneYearFiveMonths = parsePeriod("P1Y5M")
threeWeeksTwoDays = parsePeriod("P3W2D")

println oneYear
println oneYearFiveMonths
println threeWeeksTwoDays
```

The last line of the output is `P23D`, because a period stores weeks as days.

The following example uses [`plus`](../../time/datetime/plus.md) to add periods to an [`Instant`](./date-time.md#instant):

```groovy order=:log
dateTime = parseInstant("2020-01-01T00:00:00 ET")
periodPositive = parsePeriod("P4D")
periodNegative = parsePeriod("P-5D")

println plus(dateTime, periodPositive)
println plus(dateTime, periodNegative)
```

## Related documentation

- [Work with time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [date-time](./date-time.md)
- [Durations](./durations.md)
- [Time functions](../query-library/auto-imported/time.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`parsePeriod`](../../time/datetime/parsePeriod.md)
- [`plus`](../../time/datetime/plus.md)
- [`toZonedDateTime`](../../time/datetime/toZonedDateTime.md)
- [`update`](../../table-operations/select/update.md)
