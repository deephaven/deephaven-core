---
title: timeZone
---

`timeZone` returns the time zone with a given name. With no argument, it returns the system default time zone, which is the default of the Java virtual machine (JVM) that runs the server.

In a [query string](../../../how-to-guides/query-string-overview.md), a time zone can also be written in single quotes, such as `'ET'`.

## Syntax

```groovy syntax
timeZone()
timeZone(timeZone)
```

## Parameters

<ParamTable>
<Param name="timeZone" type="String" optional>

The name of the time zone. Names are case-sensitive. The name can be any of these:

- A time zone alias, such as `ET`. The default aliases are in the following table. To add or remove aliases, use [`timeZoneAliasAdd`](./timeZoneAliasAdd.md) and [`timeZoneAliasRm`](./timeZoneAliasRm.md).
- A time zone ID, such as `America/New_York` or `UTC`.
- A UTC offset, such as `+05:30` or `UTC-5`.

| Alias | Time zone ID          |
| ----- | --------------------- |
| `ET`  | `America/New_York`    |
| `CT`  | `America/Chicago`     |
| `MT`  | `America/Denver`      |
| `PT`  | `America/Los_Angeles` |
| `HK`  | `Asia/Hong_Kong`      |
| `JP`  | `Asia/Tokyo`          |
| `LON` | `Europe/London`       |

</Param>
</ParamTable>

## Returns

A `ZoneId`, which is the Java object for a time zone, or `null` if the name is `null`.

Throws a `DateTimeException` if the name has an invalid format, or a `ZoneRulesException` if no time zone has that name. To return `null` instead, use [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md).

## Examples

The following example prints the system default time zone, and then the time zones for an alias, a time zone ID, and a UTC offset.

```groovy order=:log
println timeZone()
println timeZone("ET")
println timeZone("Asia/Tokyo")
println timeZone("+05:30")
```

The following example uses `timeZone` in a [query string](../../../how-to-guides/query-string-overview.md) to show the same time in the time zone named in each row.

```groovy order=source,result
source = newTable(stringCol("Zone", "ET", "LON", "JP"))

result = source.update("Local = formatDateTime('2024-01-15T09:30:00 ET', timeZone(Zone))")
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [`parseTimeZone`](./parseTimeZone.md)
- [`parseTimeZoneQuiet`](./parseTimeZoneQuiet.md)
- [`timeZoneAliasAdd`](./timeZoneAliasAdd.md)
- [`timeZoneAliasRm`](./timeZoneAliasRm.md)
- [`formatDateTime`](./formatDateTime.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`timeZone()` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#timeZone())
- [`timeZone(String)` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#timeZone(java.lang.String))
