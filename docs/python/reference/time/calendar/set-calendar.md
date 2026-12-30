---
title: set_calendar
---

The `set_calendar` method sets the default [business calendar](../../../how-to-guides/business-calendar.md) — the calendar that Deephaven uses when code does not name one. The following use the default calendar:

- [`calendar`](./calendar.md), when called with no name.
- The [calendar functions built into the query language](../../query-language/query-library/auto-imported/time.md), such as [`businessDates`](../../query-language/query-library/auto-imported/time.md).
- The [`axis`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.axis), [`x_axis`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.x_axis), and [`y_axis`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.y_axis) methods of the [built-in plotting API](../../../how-to-guides/plotting/api-plotting.md), when called with `business_time=True` and no `calendar` argument.

The change applies to every session on the server and lasts until the server restarts or code calls `set_calendar` again. Formulas that call the query language's calendar functions use the new calendar the next time they are evaluated. A plot axis uses the calendar that was the default when `business_time=True` was applied to it.

When the server starts, the default calendar comes from the `Calendar.default` [configuration property](../../../how-to-guides/configuration/configuration-properties.md#calendar-and-time-zone), which is `UTC` unless you change it. To change the startup default, see [Set the default calendar at startup](#set-the-default-calendar-at-startup).

## Syntax

```python syntax
set_calendar(name: str) -> None
```

## Parameters

<ParamTable>
<Param name="name" type="str">

The name of the calendar. Use one of the names returned by [`calendar_names`](./calendar-names.md). The name is not case-sensitive: `set_calendar("usnyse_example")` selects `USNYSE_EXAMPLE` when the default calendar is used. [`calendar_name`](./calendar-name.md) returns the name exactly as you passed it.

`set_calendar` does not check that the calendar exists. An unknown name raises an error only when code later uses the default calendar. For example, calling [`calendar`](./calendar.md) with no name raises the error.

</Param>
</ParamTable>

## Returns

None.

## Examples

The following example sets the default calendar to `USNYSE_EXAMPLE` — an example New York Stock Exchange calendar that ships with Deephaven — and prints the name of the new default calendar with [`calendar_name`](./calendar-name.md).

```python order=:log reset
from deephaven.calendar import set_calendar, calendar_name

set_calendar("USNYSE_EXAMPLE")
print(calendar_name())
```

The query language's [built-in calendar functions](../../query-language/query-library/auto-imported/time.md) use the new default calendar. In the following example, [`isBusinessDay`](../../query-language/query-library/auto-imported/time.md) uses `USNYSE_EXAMPLE`. July 4, 2024, is an NYSE holiday, and July 6 and 7 fall on a weekend, so those three rows are not business days.

```python order=result reset
from deephaven import empty_table
from deephaven.calendar import set_calendar

set_calendar("USNYSE_EXAMPLE")

result = empty_table(7).update(
    [
        "Timestamp = '2024-07-01T12:00:00 ET' + i * DAY",
        "IsBizDay = isBusinessDay(Timestamp)",
    ]
)
```

## Set the default calendar at startup

To make a calendar the default from the moment the server starts, set the `Calendar.default` [configuration property](../../../how-to-guides/configuration/configuration-properties.md#calendar-and-time-zone). The calendar is then the default before any code runs and after every restart, so code does not need to call `set_calendar`. Set the property in either of these places:

- A configuration file: `Calendar.default=USNYSE_EXAMPLE`
- A JVM argument: `-DCalendar.default=USNYSE_EXAMPLE`

[How to set properties](../../../how-to-guides/configuration/configuration-properties.md#how-to-set-properties) shows where the file goes and how to pass JVM arguments for the [Docker application](../../../how-to-guides/configuration/docker-application.md), the [production application](../../../how-to-guides/configuration/configure-production-application.md), and a [pip-installed server](../../../getting-started/pip-install.md).

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [Configure the Deephaven Docker application](../../../how-to-guides/configuration/docker-application.md)
- [Configure the Deephaven production application](../../../how-to-guides/configuration/configure-production-application.md)
- [Install and run Deephaven with pip](../../../getting-started/pip-install.md)
- [Built-in plotting API](../../../how-to-guides/plotting/api-plotting.md)
- [`add_calendar`](./add-calendar.md)
- [`calendar`](./calendar.md)
- [`calendar_name`](./calendar-name.md)
- [`calendar_names`](./calendar-names.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`remove_calendar`](./remove-calendar.md)
- [`update`](../../table-operations/select/update.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`axis` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.axis)
- [`set_calendar` Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.set_calendar)
- [`x_axis` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.x_axis)
- [`y_axis` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.y_axis)
