---
title: formatDateTime
---

`formatDateTime` returns a [date-time](../../query-language/types/date-time.md) as a [string](../../query-language/types/strings.md) in the format `yyyy-MM-ddTHH:mm:ss.SSSSSSSSS TZ`, such as `2024-01-15T14:30:00.000000000 ET`.

An [`Instant`](../../query-language/types/date-time.md#instant) has no time zone, so it is formatted in the time zone passed as `timeZone`. A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) uses its own time zone.

## Syntax

```groovy syntax
formatDateTime(instant, timeZone)
formatDateTime(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The [`Instant`](../../query-language/types/date-time.md#instant) to format. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone in which to format the [`Instant`](../../query-language/types/date-time.md#instant). To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to format. Used alone.

</Param>
</ParamTable>

## Returns

The date-time as a [string](../../query-language/types/strings.md), or `null` if any input is `null`.

The hour uses a 24-hour clock, and the fraction always has nine digits. `TZ` is the alias for the time zone, such as `ET`, if it has one. Otherwise, it is the time zone ID, such as `Asia/Kolkata`. For the default aliases, see [`timeZone`](./timeZone.md).

## Examples

The following example formats the same time in two time zones. The `America/New_York` time zone has the alias `ET`, and the `Asia/Kolkata` time zone has no alias.

```groovy order=:log
instant = parseInstant("2024-01-15T14:30:00 ET")

println formatDateTime(instant, timeZone("America/New_York"))
println formatDateTime(instant, timeZone("Asia/Kolkata"))
```

The following example formats a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```groovy order=:log
println formatDateTime(parseZonedDateTime("2024-01-15T14:30:00.12 CT"))
```

The following example uses `formatDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to add a formatted time to a table.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2024-01-15T09:30:00 ET' + ii * HOUR",
    "Text = formatDateTime(Timestamp, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Strings](../../query-language/types/strings.md)
- [`formatDate`](./formatDate.md)
- [`timeZone`](./timeZone.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`formatDateTime(Instant, ZoneId)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDateTime(java.time.Instant,java.time.ZoneId))
- [`formatDateTime(ZonedDateTime)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#formatDateTime(java.time.ZonedDateTime))
