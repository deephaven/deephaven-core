---
title: parseLocalTimeQuiet
---

`parseLocalTimeQuiet` parses a string as a `LocalTime`, which is a Java object that represents a time of day with no date or time zone.

This method is the quiet version of [`parseLocalTime`](./parseLocalTime.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string must use the format `HH:mm[:ss[.SSSSSSSSS]]`, with a 24-hour clock. For example, `14:30` and `09:05:01.5` are valid. The hour, minute, and second can each have one or two digits, and the fraction can have up to nine.

## Syntax

```groovy syntax
parseLocalTimeQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `LocalTime`, or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

The string `24:00` becomes `00:00`.

## Examples

The following example parses two valid times and one string that is not a time. A `LocalTime` prints without seconds if they are zero.

```groovy order=:log
println parseLocalTimeQuiet("11:29:23.123123")
println parseLocalTimeQuiet("9:05")
println parseLocalTimeQuiet("not valid")
```

The following example uses `parseLocalTimeQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to times. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "09:30:00", "16:00:00", "not valid", null))

result = source.update("Time = parseLocalTimeQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseLocalTime`](./parseLocalTime.md)
- [`parseLocalDateQuiet`](./parseLocalDateQuiet.md)
- [`toLocalTime`](./toLocalTime.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseLocalTimeQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalTimeQuiet(java.lang.String))
