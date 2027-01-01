---
title: parseLocalDate
---

`parseLocalDate` parses a string as a `LocalDate`, which is a Java object that represents a date with no time of day or time zone.

If the string cannot be parsed, `parseLocalDate` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseLocalDateQuiet`](./parseLocalDateQuiet.md).

The string must use the format `yyyy-MM-dd`, such as `1995-08-02`. The month and day can each have one or two digits, so `1995-8-2` is the same date.

## Syntax

```groovy syntax
parseLocalDate(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `LocalDate`.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

A day from 29 to 31 that does not exist in the month becomes the last day of the month. For example, `2023-02-30` becomes February 28, 2023.

## Examples

The following example parses the same date with and without leading zeros.

```groovy order=:log
println parseLocalDate("1995-08-02")
println parseLocalDate("1995-8-2")
```

The following example uses `parseLocalDate` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to dates.

```groovy order=source,result
source = newTable(stringCol("Text", "2024-01-15", "2024-02-29"))

result = source.update("Date = parseLocalDate(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseLocalDateQuiet`](./parseLocalDateQuiet.md)
- [`parseLocalTime`](./parseLocalTime.md)
- [`toLocalDate`](./toLocalDate.md)
- [`formatDate`](./formatDate.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseLocalDate` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalDate(java.lang.String))
