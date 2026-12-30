---
title: parseEpochNanos
---

`parseEpochNanos` parses a string as a [date-time](../../query-language/types/date-time.md) and returns the number of nanoseconds between the Unix epoch, `1970-01-01T00:00:00Z`, and that time.

If the string cannot be parsed, `parseEpochNanos` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return [`NULL_LONG`](../../query-language/types/nulls.md) instead, use [`parseEpochNanosQuiet`](./parseEpochNanosQuiet.md).

The string can use any of these formats:

- `yyyy-MM-ddTHH:mm[:ss[.SSSSSSSSS]] TZ`: a date, a 24-hour time, and a time zone. For example, `2024-01-15T09:30:00 ET`. The month, day, hour, minute, and second can each have one or two digits, and the fraction can have up to nine.
- `yyyy-MM-dd TZ`: a date and a time zone, which gives midnight on that date. For example, `2024-01-15 ET`. The month and day must have two digits, and the time zone can contain only letters, underscores, and slashes.
- An ISO-8601 date-time that ends in `Z` or a UTC offset, with no space before it. A time zone ID in square brackets can follow the offset. For example, `2024-01-15T14:30:00Z`, `2024-01-15T09:30:00-05:00`, or `2024-01-15T09:30:00-05:00[America/New_York]`.
- An integer of up to 19 digits: the number of seconds, milliseconds, microseconds, or nanoseconds since the Unix epoch. For example, `1705329000`. The unit is inferred from the size of the number, as described in [`epochAutoToInstant`](./epochAutoToInstant.md).

`TZ` is a time zone alias, such as `ET`, or a time zone ID, such as `America/New_York`. `Z` on its own is not a valid `TZ`. Use `UTC` instead, or write the `Z` with no space before it. For the default aliases, see [`timeZone`](./timeZone.md).

## Syntax

```groovy syntax
parseEpochNanos(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

The number of nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

A date-time string must be between September 22, 1677, and April 11, 2262. For a date before September 21, 1677, the result is an incorrect number. A time at or after `2262-04-11T23:47:16Z` cannot be parsed.

In the formats that end in `TZ`, a day from 29 to 31 that does not exist in the month becomes the last day of the month. For example, February 30, 2024, becomes February 29.

In the formats that end in `TZ`, a local time that is skipped when daylight saving time starts becomes later by the length of the gap. A local time that occurs twice when daylight saving time ends is read as the first of the two. In an ISO-8601 string, the offset determines the time in both cases.

## Examples

The following example parses the same time in three formats, so all three results are the same. The last string is a number of seconds.

```groovy order=:log
println parseEpochNanos("2024-01-15T09:30:00 ET")
println parseEpochNanos("2024-01-15T14:30:00Z")
println parseEpochNanos("1705329000")
```

The following example uses `parseEpochNanos` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15T09:30:00 ET", "1705329000"))

result = source.update("Nanos = parseEpochNanos(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`parseEpochNanosQuiet`](./parseEpochNanosQuiet.md)
- [`parseInstant`](./parseInstant.md)
- [`epochNanos`](./epochNanos.md)
- [`epochAutoToInstant`](./epochAutoToInstant.md)
- [`timeZone`](./timeZone.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseEpochNanos` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseEpochNanos(java.lang.String))
