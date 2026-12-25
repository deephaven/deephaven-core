---
title: add_calendar
---

`add_calendar` adds a [business calendar](../../../how-to-guides/business-calendar.md) to the set of available calendars. A business calendar defines the business hours, weekends, and holidays for a time zone. After a calendar is added, get it by name with [`calendar`](./calendar.md).

## Syntax

```python syntax
add_calendar(cal: BusinessCalendar | str) -> None
```

## Parameters

<ParamTable>
<Param name="cal" type="BusinessCalendar | str">

The calendar to add:

- A [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html).
- The path to a calendar file on the server. The file must use the [calendar file format](#calendar-file-format) and have the extension `.calendar`.

Calendar names are not case-sensitive, and [`calendar_names`](./calendar-names.md) lists them in uppercase. A name that contains a space or a hyphen raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

If a different calendar with the same name is already available, a `DHError` is raised. This includes a second copy loaded from the same file. To replace a calendar, remove the old one first with [`remove_calendar`](./remove-calendar.md).

</Param>
</ParamTable>

## Returns

`None`.

## Calendar file format

A calendar file is an XML file in the following format:

```xml
<calendar>
    <name>CalendarName</name>
    <!-- Optional description -->
    <description>Example calendar</description>
    <timeZone>America/Chicago</timeZone>
    <default>
        <businessTime>
            <open>08:30</open>
            <close>16:30</close>
            <!-- Optional. Whether business time includes the closing time. Defaults to false. -->
            <includeClose>true</includeClose>
        </businessTime>
        <weekend>Saturday</weekend>
        <weekend>Sunday</weekend>
    </default>
    <!-- Defaults to the earliest holiday. Required if there are no holidays. -->
    <firstValidDate>1999-01-01</firstValidDate>
    <!-- Defaults to the latest holiday. Required if there are no holidays. -->
    <lastValidDate>2003-12-31</lastValidDate>
    <!-- A holiday with no business time -->
    <holiday>
        <date>1999-01-01</date>
    </holiday>
    <!-- A holiday with shorter business hours -->
    <holiday>
        <date>2002-07-05</date>
        <businessTime>
            <open>09:30</open>
            <close>13:00</close>
        </businessTime>
    </holiday>
</calendar>
```

For a day with more than one business period, such as a day with a lunch break, add a `<businessTime>` element for each period. For a complete example, see [The calendar file](../../../how-to-guides/business-calendar.md#the-calendar-file).

Files in an older format are also supported. For details, see the [`BusinessCalendarXMLParser` Javadoc](/core/javadoc/io/deephaven/time/calendar/BusinessCalendarXMLParser.html).

## Examples

The following example adds the calendar in the file `TestCalendar_2024.calendar`, and then gets it. The name passed to [`calendar`](./calendar.md) comes from the `<name>` element in the file, not from the file name. To create the file, copy the listing in [The calendar file](../../../how-to-guides/business-calendar.md#the-calendar-file).

```python skip-test
from deephaven.calendar import add_calendar, calendar

add_calendar("/data/examples/Calendar/TestCalendar_2024.calendar")

test_2024_cal = calendar("TestCalendar_2024")
```

The following example removes the `USBANK_EXAMPLE` calendar, and then adds it back as a [`BusinessCalendar`](/core/javadoc/io/deephaven/time/calendar/BusinessCalendar.html). [`calendar_names`](./calendar-names.md) shows the available calendars after each step.

```python order=:log reset
from deephaven.calendar import add_calendar, calendar, calendar_names, remove_calendar

usbank_cal = calendar("USBANK_EXAMPLE")

remove_calendar("USBANK_EXAMPLE")
print(calendar_names())

add_calendar(usbank_cal)
print(calendar_names())
```

## Related documentation

- [Work with calendars](../../../how-to-guides/business-calendar.md)
- [`calendar`](./calendar.md)
- [`calendar_name`](./calendar-name.md)
- [`calendar_names`](./calendar-names.md)
- [`remove_calendar`](./remove-calendar.md)
- [`set_calendar`](./set-calendar.md)
- [Pydoc](/core/pydoc/code/deephaven.calendar.html#deephaven.calendar.add_calendar)
