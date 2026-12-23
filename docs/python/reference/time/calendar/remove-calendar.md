---
title: remove_calendar
---

`remove_calendar` removes a [business calendar](../../../how-to-guides/business-calendar.md) from the set of available calendars.

## Syntax

```python syntax
remove_calendar(name: str) -> None
```

## Parameters

<ParamTable>
<Param name="name" type="str">

The name of the calendar to remove, which is not case-sensitive. If no calendar has the name, nothing happens.

If the default calendar is removed, [`calendar`](./calendar.md) raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when it is called without a name. To choose a different default calendar, use [`set_calendar`](./set-calendar.md).

</Param>
</ParamTable>

## Returns

`None`.

## Examples

The following example removes the `USBANK_EXAMPLE` calendar. [`calendar_names`](./calendar-names.md) shows the available calendars before and after.

```python order=:log reset
from deephaven.calendar import calendar_names, remove_calendar

print(calendar_names())

remove_calendar("USBANK_EXAMPLE")

print(calendar_names())
```

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [`add_calendar`](./add-calendar.md)
- [`calendar`](./calendar.md)
- [`calendar_name`](./calendar-name.md)
- [`calendar_names`](./calendar-names.md)
- [`set_calendar`](./set-calendar.md)
- [Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.remove_calendar)
