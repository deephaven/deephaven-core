---
title: parseTimeZone
---

`parseTimeZone` parses a string as a time zone.

If the string cannot be parsed, `parseTimeZone` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md).

The string can be any of these:

- A time zone alias, such as `ET`. For the default aliases, see [`timeZone`](./timeZone.md). To add one, use [`timeZoneAliasAdd`](./timeZoneAliasAdd.md).
- A time zone ID, such as `America/New_York` or `UTC`.
- A UTC offset, such as `+05:30` or `UTC-5`.

Names are case-sensitive.

[`timeZone`](./timeZone.md) reads the same names. It returns `null` for a `null` name, and it throws different exceptions.

## Syntax

```groovy syntax
parseTimeZone(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `ZoneId`, which is the Java object for a time zone.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

## Examples

The following example parses an alias, a time zone ID, and a UTC offset.

```groovy order=:log
println parseTimeZone("ET")
println parseTimeZone("Asia/Tokyo")
println parseTimeZone("+05:30")
```

The following example uses `parseTimeZone` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of names to time zones.

```groovy order=source,result
source = newTable(stringCol("Text", "ET", "LON"))

result = source.update("Zone = parseTimeZone(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md)
- [`timeZone`](./timeZone.md)
- [`timeZoneAliasAdd`](./timeZoneAliasAdd.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parseTimeZone` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseTimeZone(java.lang.String))
