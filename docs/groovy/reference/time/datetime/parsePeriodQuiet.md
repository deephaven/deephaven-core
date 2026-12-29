---
title: parsePeriodQuiet
---

`parsePeriodQuiet` parses a string as a [`Period`](../../query-language/types/periods.md), which is a length of time measured in years, months, weeks, and calendar days.

This method is the quiet version of [`parsePeriod`](./parsePeriod.md). It returns `null` instead of throwing an exception if the string cannot be parsed, so it is a good choice for a column that can contain null or invalid strings.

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

A period cannot contain hours, minutes, or seconds. For those, use [`parseDurationQuiet`](./parseDurationQuiet.md).

## Syntax

```groovy syntax
parsePeriodQuiet(s)
```

## Parameters

<ParamTable>
<Param name="s" type="String">

The string to parse.

</Param>
</ParamTable>

## Returns

A [`Period`](../../query-language/types/periods.md), with weeks converted to days, or `null` if the string is `null`, has fewer than two characters, or cannot be parsed.

## Examples

The following example parses two valid periods and one string that is not a period.

```groovy order=:log
println parsePeriodQuiet("P33Y4M23D")
println parsePeriodQuiet("P1Y2M3W4D")
println parsePeriodQuiet("not valid")
```

The following example uses `parsePeriodQuiet` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of strings to periods. The last two rows contain an invalid string and a null, so their results are null.

```groovy order=source,result
source = newTable(stringCol("Text", "P1M", "P2W", "not valid", null))

result = source.update("Length = parsePeriodQuiet(Text)")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Periods](../../query-language/types/periods.md)
- [`parsePeriod`](./parsePeriod.md)
- [`parseDurationQuiet`](./parseDurationQuiet.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`parsePeriodQuiet` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parsePeriodQuiet(java.lang.String))
