---
title: excelToInstant
---

`excelToInstant` converts an Excel date-time to an [`Instant`](../../query-language/types/date-time.md#instant).

An Excel date-time is a number of days since December 30, 1899, and its fractional part is the time of day. For example, `44562.5` is noon on January 1, 2022. It has no time zone, so it is read as the local time in `timeZone`.

## Syntax

```groovy syntax
excelToInstant(excel, timeZone)
```

## Parameters

<ParamTable>
<Param name="excel" type="double">

The Excel date-time to convert, in Excel's default 1900 date system.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone in which to read the Excel date-time. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

The [`Instant`](../../query-language/types/date-time.md#instant) for the given Excel date-time, or `null` if `timeZone` is `null`. The result is truncated to a whole number of milliseconds, so it can differ from the exact time by one millisecond.

The method does not check for a null `excel` value. If `excel` is [`NULL_DOUBLE`](../../query-language/types/nulls.md), the result depends on the time zone: it is `null` in `UTC` and an incorrect date in time zones such as `ET`. Check for null before converting, as shown in the query string example below.

For Excel date-times of at least `1` and less than `61` (March 1, 1900), the result is one day earlier than the date that Excel shows. Excel counts February 29, 1900, which did not exist.

When daylight saving time starts or ends, some local times do not exist and others occur twice. For those times, the result can be one hour earlier or later than the result of [`toInstant`](./toInstant.md), depending on the time zone.

## Examples

The following example converts noon on January 1, 2022, in the `ET` time zone. An [`Instant`](../../query-language/types/date-time.md#instant) prints in UTC, which is five hours ahead of `ET` on this date.

```groovy order=:log
instant = excelToInstant(44562.5, timeZone("ET"))

println instant
```

The following example uses `excelToInstant` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of Excel date-times. The second row is null, so the query string checks for null before it converts the value.

```groovy order=source
source = emptyTable(4).update(
    "ExcelTime = ii == 1 ? NULL_DOUBLE : 44562.5 + ii",
    "Timestamp = isNull(ExcelTime) ? null : excelToInstant(ExcelTime, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`excelToZonedDateTime`](./excelToZonedDateTime.md)
- [`toExcelTime`](./toExcelTime.md)
- [`toInstant`](./toInstant.md)
- [`isNull`](../../query-language/query-library/auto-imported/basic.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`excelToInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#excelToInstant(double,java.time.ZoneId))
