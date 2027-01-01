---
title: parseZonedDateTime
---

`parseZonedDateTime` parses a string as a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), which is a date and time with a time zone.

If the string cannot be parsed, `parseZonedDateTime` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseZonedDateTimeQuiet`](./parseZonedDateTimeQuiet.md).

The string can use any of these formats:

- `yyyy-MM-ddTHH:mm[:ss[.SSSSSSSSS]] TZ`: a date, a 24-hour time, and a time zone. For example, `2024-01-15T09:30:00 ET`. The month, day, hour, minute, and second can each have one or two digits, and the fraction can have up to nine.
- `yyyy-MM-dd TZ`: a date and a time zone, which gives midnight on that date. For example, `2024-01-15 ET`. The month and day must have two digits, and the time zone can contain only letters, underscores, and slashes.
- An ISO-8601 date-time that ends in `Z` or a UTC offset, with no space before it. A time zone ID in square brackets can follow the offset. For example, `2024-01-15T14:30:00Z`, `2024-01-15T09:30:00-05:00`, or `2024-01-15T09:30:00-05:00[America/New_York]`.

`TZ` is a time zone alias, such as `ET`, or a time zone ID, such as `America/New_York`. `Z` on its own is not a valid `TZ`. Use `UTC` instead, or write the `Z` with no space before it. For the default aliases, see [`timeZone`](./timeZone.md).

## Syntax

```groovy syntax
parseZonedDateTime(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

In the formats that end in `TZ`, a day from 29 to 31 that does not exist in the month becomes the last day of the month. For example, February 30, 2024, becomes February 29.

In the formats that end in `TZ`, a local time that is skipped when daylight saving time starts becomes later by the length of the gap. A local time that occurs twice when daylight saving time ends is read as the first of the two. In an ISO-8601 string, the offset determines the time in both cases.

## Examples

The following example parses a date-time with a time zone alias, a date with no time, and an ISO-8601 date-time with a UTC offset.

```groovy order=:log
println parseZonedDateTime("2024-01-15T09:30:00 ET")
println parseZonedDateTime("2024-01-15 ET")
println parseZonedDateTime("2024-01-15T09:30:00-05:00")
```

The following example uses `parseZonedDateTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15T09:30:00 ET", "2024-01-15T09:30:00 LON"))

result = source.update("DateTime = parseZonedDateTime(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`parseZonedDateTimeQuiet`](./parseZonedDateTimeQuiet.md)
- [`parseInstant`](./parseInstant.md)
- [`parseTimeZone`](./parseTimeZone.md)
- [`timeZone`](./timeZone.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseZonedDateTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseZonedDateTime(java.lang.String))
