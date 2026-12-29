---
title: to_np_busdaycalendar
---

The `to_np_busdaycalendar` function creates a [`numpy.busdaycalendar`](https://numpy.org/doc/stable/reference/generated/numpy.busdaycalendar.html) from a Java [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html). Use the result with NumPy's business-day functions, such as [`numpy.is_busday`](https://numpy.org/doc/stable/reference/generated/numpy.is_busday.html), [`numpy.busday_count`](https://numpy.org/doc/stable/reference/generated/numpy.busday_count.html), and [`numpy.busday_offset`](https://numpy.org/doc/stable/reference/generated/numpy.busday_offset.html).

## Syntax

```python syntax
to_np_busdaycalendar(
  cal: BusinessCalendar,
  include_partial: bool = True
) -> numpy.busdaycalendar
```

## Parameters

<ParamTable>
<Param name="cal" type="BusinessCalendar">

The Java [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html) to convert to a [`numpy.busdaycalendar`](https://numpy.org/doc/stable/reference/generated/numpy.busdaycalendar.html).

</Param>
<Param name="include_partial" type="bool" optional>

Whether to include partial holidays in the NumPy business day calendar. A partial holiday is a day in the [business calendar's](../../how-to-guides/business-calendar.md) holiday list that still has some business hours, such as an early market close (a half-day).

NumPy business day calendars have no partial business days. If `True`, the function converts partial holidays to full holidays. If `False`, the function treats partial holidays as regular business days. Default is `True`.

</Param>
</ParamTable>

## Returns

A [`numpy.busdaycalendar`](https://numpy.org/doc/stable/reference/generated/numpy.busdaycalendar.html) whose weekmask — the seven true-or-false values that say which days from Monday to Sunday are business days — marks the calendar's weekend days as non-business days. Its holidays are the calendar's holidays, including partial holidays only when `include_partial` is `True`. NumPy leaves out any holiday that falls on a weekend day, because the weekmask already marks that day as a non-business day. As a result, `holidays` can have fewer dates than the business calendar's holiday list.

The NumPy calendar does not keep the business calendar's valid date range. NumPy accepts dates outside that range and uses the weekmask and the holiday list to decide whether they are business days. The holiday list may not cover those dates.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if `cal` is `None` or is not a Java [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html), or if the conversion fails.

## Examples

The following example gets Deephaven's `USNYSE_EXAMPLE` [business calendar](../../how-to-guides/business-calendar.md) with [`calendar`](../time/calendar/calendar.md) and converts it to a [`numpy.busdaycalendar`](https://numpy.org/doc/stable/reference/generated/numpy.busdaycalendar.html). It then prints the type of `result`, its weekmask, and its first five holidays. The weekmask marks Monday through Friday as business days:

```python order=:log
from deephaven.calendar import calendar
from deephaven.numpy import to_np_busdaycalendar

cal = calendar("USNYSE_EXAMPLE")

result = to_np_busdaycalendar(cal)

print(type(result))
print(result.weekmask)
print(result.holidays[:5])
```

The following example shows the effect of `include_partial` on July 5, 2002, a partial holiday in the `USNYSE_EXAMPLE` calendar because the market closed early that day. It converts the calendar twice, once with the default `include_partial=True` and once with `include_partial=False`, and passes each result to [`numpy.is_busday`](https://numpy.org/doc/stable/reference/generated/numpy.is_busday.html) through its `busdaycal` argument:

```python order=:log
import numpy as np
from deephaven.calendar import calendar
from deephaven.numpy import to_np_busdaycalendar

cal = calendar("USNYSE_EXAMPLE")

with_partial = to_np_busdaycalendar(cal)
without_partial = to_np_busdaycalendar(cal, include_partial=False)

early_close = np.datetime64("2002-07-05")

print(np.is_busday(early_close, busdaycal=with_partial))
print(np.is_busday(early_close, busdaycal=without_partial))
print(len(with_partial.holidays), len(without_partial.holidays))
```

`with_partial` treats July 5, 2002, as a holiday, so `is_busday` returns `False`. `without_partial` treats it as a business day, so `is_busday` returns `True`. `without_partial` also has fewer holidays, because it leaves out every partial holiday.

## Related documentation

- [Use NumPy in Deephaven queries](../../how-to-guides/use-numpy.md)
- [Work with calendars](../../how-to-guides/business-calendar.md)
- [`calendar`](../time/calendar/calendar.md)
- [`to_np_busdaycalendar` Pydoc](/core/pydoc/code/deephaven.numpy.html#deephaven.numpy.to_np_busdaycalendar)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`BusinessCalendar` Javadoc](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html)
