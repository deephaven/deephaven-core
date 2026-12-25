---
title: calendar_name
---

`calendar_name` returns the name of the default [business calendar](../../../how-to-guides/business-calendar.md). The default calendar is `UTC` unless it is changed with [`set_calendar`](./set-calendar.md) or the `Calendar.default` [configuration property](../../../how-to-guides/configuration/configuration-properties.md).

## Syntax

```python syntax
calendar_name() -> str
```

## Parameters

This function takes no parameters.

## Returns

The name of the default business calendar.

## Examples

The following example prints the name of the default calendar.

```python order=:log
from deephaven.calendar import calendar_name

print(calendar_name())
```

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [`add_calendar`](./add-calendar.md)
- [`calendar`](./calendar.md)
- [`calendar_names`](./calendar-names.md)
- [`remove_calendar`](./remove-calendar.md)
- [`set_calendar`](./set-calendar.md)
- [Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.calendar_name)
