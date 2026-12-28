---
title: calendar
---

`calendar` returns the [business calendar](../../../how-to-guides/business-calendar.md) with the given name. If no name is given, it returns the default calendar, which is `UTC` unless [`set_calendar`](./set-calendar.md) or the `Calendar.default` [configuration property](../../../how-to-guides/configuration/configuration-properties.md) changes it.

## Syntax

```python syntax
calendar(name: str | None = None) -> BusinessCalendar
```

## Parameters

<ParamTable>
<Param name="name" type="str | None" optional>

The name of the calendar, which is not case-sensitive. The default is `None`, which returns the default calendar. To list the available names, use [`calendar_names`](./calendar-names.md). If no calendar has the name, a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) is raised.

</Param>
</ParamTable>

## Returns

A [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html), which is a Java object that can be used in Python and in query strings.

In Python, the methods of a `BusinessCalendar` take strings or Java date-time objects, not Python date-time objects. To convert a Python date-time object, use a function such as [`to_j_instant`](../datetime/to_j_instant.md) or [`to_j_local_date`](../datetime/to_j_local_date.md).

## Examples

The following example gets the default calendar and prints its name.

```python order=:log
from deephaven.calendar import calendar

cal = calendar()

print(cal.name())
```

The following example gets the `USBANK_EXAMPLE` calendar, and then checks whether a Python date is a business day.

```python order=:log
from deephaven.calendar import calendar
from deephaven.time import to_j_local_date
from datetime import date

usbank_cal = calendar("USBANK_EXAMPLE")

print(usbank_cal.isBusinessDay(to_j_local_date(date(2024, 7, 4))))
```

The following example uses the `USNYSE_EXAMPLE` calendar in a query string to show whether each date is a business day.

```python order=result,source
from deephaven.calendar import calendar
from deephaven import empty_table

nyse_cal = calendar("USNYSE_EXAMPLE")

source = empty_table(10).update(["Timestamp = '2024-01-05T00:00:00 ET' + i * DAY"])
result = source.update(["IsBizDay = nyse_cal.isBusinessDay(Timestamp)"])
```

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [`add_calendar`](./add-calendar.md)
- [`calendar_name`](./calendar-name.md)
- [`calendar_names`](./calendar-names.md)
- [`remove_calendar`](./remove-calendar.md)
- [`set_calendar`](./set-calendar.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`to_j_instant`](../datetime/to_j_instant.md)
- [`to_j_local_date`](../datetime/to_j_local_date.md)
- [`update`](../../table-operations/select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.calendar)
