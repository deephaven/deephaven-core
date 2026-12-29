---
title: parseLocalDateQuiet
---

`parseLocalDateQuiet` parses a string as a `LocalDate`, which is a Java object that represents a date with no time of day or time zone.

This method is the quiet version of [`parseLocalDate`](./parseLocalDate.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string must use the format `yyyy-MM-dd`, such as `1995-08-02`. The month and day can each have one or two digits, so `1995-8-2` is the same date.

## Syntax

```groovy syntax
parseLocalDateQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `LocalDate`, or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

A day from 29 to 31 that does not exist in the month becomes the last day of the month. For example, `2023-02-30` becomes February 28, 2023.

## Examples

The following example parses two valid dates and one string that is not a date.

```groovy order=:log
println parseLocalDateQuiet("1995-08-02")
println parseLocalDateQuiet("1995-8-2")
println parseLocalDateQuiet("not valid")
```

The following example uses `parseLocalDateQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to dates. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15", "2024-02-29", "not valid", null))

result = source.update("Date = parseLocalDateQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseLocalDate`](./parseLocalDate.md)
- [`parseLocalTimeQuiet`](./parseLocalTimeQuiet.md)
- [`toLocalDate`](./toLocalDate.md)
- [`formatDate`](./formatDate.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseLocalDateQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalDateQuiet(java.lang.String))
