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

```python order=source,result
from deephaven import empty_table

source = empty_table(1).update("Timestamp = '2020-01-01T00:00:00 ET'")

result = source.update(
    ["PlusOneDay = Timestamp + 'P1D'", "MinusTwoWeeks = Timestamp + '-P2W'"]
)
```

A period added to an [`Instant`](./date-time.md#instant) can contain only days and weeks. To add months or years, add the period to a [`ZonedDateTime`](./date-time.md#zoneddatetime):

```python order=source,result
from deephaven import empty_table

source = empty_table(1).update(
    "Timestamp = toZonedDateTime('2020-01-01T00:00:00 ET', 'ET')"
)

result = source.update("PlusOneYearFiveMonths = Timestamp + 'P1Y5M'")
```

The following example uses [`to_j_period`](../../time/datetime/to_j_period.md) to convert period strings to period objects in Python code:

```python order=:log
from deephaven.time import to_j_period

one_year = to_j_period("P1Y")
one_year_five_months = to_j_period("P1Y5M")
three_weeks_two_days = to_j_period("P3W2D")

print(one_year)
print(one_year_five_months)
print(three_weeks_two_days)
```

The last line of the output is `P23D`, because a period stores weeks as days.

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
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`to_j_period`](../../time/datetime/to_j_period.md)
- [`update`](../../table-operations/select/update.md)
- [`dtypes.Period` Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.Period)
