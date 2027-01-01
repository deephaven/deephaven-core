---
title: parseTimeZoneQuiet
---

`parseTimeZoneQuiet` parses a string as a time zone.

This method is the quiet version of [`parseTimeZone`](./parseTimeZone.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

The string can be any of these:

- A time zone alias, such as `ET`. For the default aliases, see [`timeZone`](./timeZone.md). To add one, use [`timeZoneAliasAdd`](./timeZoneAliasAdd.md).
- A time zone ID, such as `America/New_York` or `UTC`.
- A UTC offset, such as `+05:30` or `UTC-5`.

Names are case-sensitive.

## Syntax

```groovy syntax
parseTimeZoneQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A `ZoneId`, or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

Because `Z` has only one character, `parseTimeZoneQuiet` returns `null` for it. Use `UTC` instead.

## Examples

The following example parses an alias, a time zone ID, and a string that is not a time zone.

```groovy order=:log
println parseTimeZoneQuiet("ET")
println parseTimeZoneQuiet("Asia/Tokyo")
println parseTimeZoneQuiet("not valid")
```

The following example uses `parseTimeZoneQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of names to time zones. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "ET", "LON", "not valid", null))

result = source.update("Zone = parseTimeZoneQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseTimeZone`](./parseTimeZone.md)
- [`timeZone`](./timeZone.md)
- [`timeZoneAliasAdd`](./timeZoneAliasAdd.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parseTimeZoneQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseTimeZoneQuiet(java.lang.String))
