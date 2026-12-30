---
title: calendar_names
---

`calendar_names` returns the names of all available [business calendars](../../../how-to-guides/business-calendar.md). Pass one of these names to [`calendar`](./calendar.md) to get that calendar.

## Syntax

```python syntax
calendar_names() -> list[str]
```

## Parameters

This function takes no parameters.

## Returns

A list of calendar names in alphabetical order. The names are in uppercase.

## Examples

The following example prints the names of all available calendars.

```python order=:log
from deephaven.calendar import calendar_names

print(calendar_names())
```

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [`add_calendar`](./add-calendar.md)
- [`calendar`](./calendar.md)
- [`calendar_name`](./calendar-name.md)
- [`remove_calendar`](./remove-calendar.md)
- [`set_calendar`](./set-calendar.md)
- [Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.calendar_names)
