---
title: parsePeriod
---

`parsePeriod` parses a string as a [`Period`](../../query-language/types/periods.md), which is a length of time measured in years, months, weeks, and calendar days.

If the string cannot be parsed, `parsePeriod` throws an exception. In a [query string](../../../how-to-guides/query-string-overview.md), one null or invalid string causes an error, not a null result in that row. To return `null` instead, use [`parsePeriodQuiet`](./parsePeriodQuiet.md).

The string must use the ISO-8601 format `[-]PnYnMnWnD`. Each `n` can be positive or negative, and any part can be omitted if at least one remains. A minus sign before the `P` reverses the sign of the whole period.

| String      | Period                    |
| ----------- | ------------------------- |
| `P2Y`       | 2 years                   |
| `P3M`       | 3 months                  |
| `P4W`       | 28 days                   |
| `P1Y2M3D`   | 1 year, 2 months, 3 days  |
| `P1Y2M3W4D` | 1 year, 2 months, 25 days |
| `P-1Y2M`    | -1 year, 2 months         |
| `-P1Y2M`    | -1 year, -2 months        |

A period cannot contain hours, minutes, or seconds. For those, use [`parseDuration`](./parseDuration.md).

## Syntax

```groovy syntax
parsePeriod(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A [`Period`](../../query-language/types/periods.md). Weeks are converted to days.

Throws a [`DateTimeParseException`](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html) if the string is `null` or cannot be parsed.

## Examples

The following example parses two periods. In the second, 3 weeks and 4 days become 25 days.

```groovy order=:log
println parsePeriod("P33Y4M23D")
println parsePeriod("P1Y2M3W4D")
```

The following example uses `parsePeriod` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to periods.

```groovy order=source,result
source = newTable(stringCol("Text", "P1M", "P2W"))

result = source.update("Length = parsePeriod(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Periods](../../query-language/types/periods.md)
- [`parsePeriodQuiet`](./parsePeriodQuiet.md)
- [`parseDuration`](./parseDuration.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`DateTimeParseException` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.DateTimeParseException.html)
- [`parsePeriod` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parsePeriod(java.lang.String))
