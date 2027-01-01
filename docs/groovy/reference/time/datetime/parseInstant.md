---
title: parseInstant
---

`parseInstant` parses a string as an [`Instant`](../../query-language/types/date-time.md#instant), which is a point in time with nanosecond resolution.

If the string cannot be parsed, `parseInstant` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseInstantQuiet`](./parseInstantQuiet.md).

The string can use any of these formats:

- `yyyy-MM-ddTHH:mm[:ss[.SSSSSSSSS]] TZ`: a date, a 24-hour time, and a time zone. For example, `2024-01-15T09:30:00 ET`. The month, day, hour, minute, and second can each have one or two digits, and the fraction can have up to nine.
- `yyyy-MM-dd TZ`: a date and a time zone, which gives midnight on that date. For example, `2024-01-15 ET`. The month and day must have two digits, and the time zone can contain only letters, underscores, and slashes.
- An ISO-8601 date-time that ends in `Z` or a UTC offset, with no space before it. A time zone ID in square brackets can follow the offset. For example, `2024-01-15T14:30:00Z`, `2024-01-15T09:30:00-05:00`, or `2024-01-15T09:30:00-05:00[America/New_York]`.
- An integer of up to 19 digits: the number of seconds, milliseconds, microseconds, or nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`. For example, `1705329000`. The unit is inferred from the size of the number, as described in [`epochAutoToInstant`](./epochAutoToInstant.md).

`TZ` is a time zone alias, such as `ET`, or a time zone ID, such as `America/New_York`. `Z` on its own is not a valid `TZ`. Use `UTC` instead, or write the `Z` with no space before it. For the default aliases, see [`timeZone`](./timeZone.md).

## Syntax

```groovy syntax
parseInstant(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

An [`Instant`](../../query-language/types/date-time.md#instant).

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

In the formats that end in `TZ`, a day from 29 to 31 that does not exist in the month becomes the last day of the month. For example, February 30, 2024, becomes February 29.

In the formats that end in `TZ`, a local time that is skipped when daylight saving time starts becomes later by the length of the gap. A local time that occurs twice when daylight saving time ends is read as the first of the two. In an ISO-8601 string, the offset determines the time in both cases.

## Examples

The following example parses one string in each format. An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of `ET` on this date.

```groovy order=:log
println parseInstant("2024-01-15T09:30:00.123456789 ET")
println parseInstant("2024-01-15 ET")
println parseInstant("2024-01-15T14:30:00Z")
println parseInstant("1705329000")
```

The following example uses `parseInstant` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to timestamps.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15T09:30:00 ET", "2024-01-15T09:30:00 LON"))

result = source.update("Timestamp = parseInstant(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`parseInstantQuiet`](./parseInstantQuiet.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`parseEpochNanos`](./parseEpochNanos.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`timeZone`](./timeZone.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseInstant(java.lang.String))
