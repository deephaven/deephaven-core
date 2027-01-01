---
title: parseLocalTime
---

`parseLocalTime` parses a string as a `LocalTime`, which is a Java object that represents a time of day with no date or time zone.

If the string cannot be parsed, `parseLocalTime` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseLocalTimeQuiet`](./parseLocalTimeQuiet.md).

The string must use the format `HH:mm[:ss[.SSSSSSSSS]]`, with a 24-hour clock. For example, `14:30` and `09:05:01.5` are valid. The hour, minute, and second can each have one or two digits, and the fraction can have up to nine.

## Syntax

```groovy syntax
parseLocalTime(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `LocalTime`.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

The string `24:00` becomes `00:00`.

## Examples

The following example parses a time with fractional seconds, and a time with no seconds. A `LocalTime` prints without seconds if they are zero.

```groovy order=:log
println parseLocalTime("11:29:23.123123")
println parseLocalTime("9:05")
```

The following example uses `parseLocalTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to times.

```groovy order=source,result
source = newTable(stringCol("Text", "09:30:00", "16:00:00"))

result = source.update("Time = parseLocalTime(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseLocalTimeQuiet`](./parseLocalTimeQuiet.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`toLocalTime`](./toLocalTime.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseLocalTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalTime(java.lang.String))
