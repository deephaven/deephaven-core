---
title: toExcelTime
---

`toExcelTime` converts a [date-time](../../query-language/types/date-time.md) to an Excel date-time.

An Excel date-time is a number of days since December 30, 1899, and its fractional part is the time of day. For example, `44562.5` is noon on January 1, 2022. It has no time zone, so the result is the local time in a time zone. For an [`Instant`](../../query-language/types/date-time.md#instant), that is the time zone passed as `timeZone`. For a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), it is the value's own time zone.

## Syntax

```groovy syntax
toExcelTime(instant, timeZone)
toExcelTime(dateTime)
```

## Parameters

<ParamTable>
<Param name="instant" type="Instant">

The [`Instant`](../../query-language/types/date-time.md#instant) to convert. Used with `timeZone`.

</Param>
<Param name="timeZone" type="ZoneId">

The time zone used to interpret `instant`. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
<Param name="dateTime" type="ZonedDateTime">

The [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to convert, in its own time zone.

</Param>
</ParamTable>

## Returns

The Excel date-time as a `double`, in Excel's default 1900 date system. The input is rounded down to the millisecond. If any input is `null`, the result is `0.0`, not `null`.

For dates from December 31, 1899, through February 28, 1900, Excel shows the result as one day later. Excel counts February 29, 1900, which did not exist.

## Examples

The following example converts the same time from an [`Instant`](../../query-language/types/date-time.md#instant) in two time zones, and then from a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) in the `ET` time zone.

```groovy order=:log
instant = parseInstant("2022-01-01T12:00:00 ET")
dateTime = parseZonedDateTime("2022-01-01T12:00:00 ET")

println toExcelTime(instant, timeZone("ET"))
println toExcelTime(instant, timeZone("UTC"))
println toExcelTime(dateTime)
```

The following example uses `toExcelTime` in a [query string](../../../how-to-guides/query-string-overview.md) to convert a column of timestamps. Six hours is a quarter of a day, so each value is `0.25` greater than the previous one.

```groovy order=source
source = emptyTable(4).update(
    "Timestamp = '2022-01-01T00:00:00 ET' + ii * 6 * HOUR",
    "ExcelTime = toExcelTime(Timestamp, 'ET')"
)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`excelToInstant`](./excelToInstant.md)
- [`excelToZonedDateTime`](./excelToZonedDateTime.md)
- [`parseInstant`](./parseInstant.md)
- [`parseZonedDateTime`](./parseZonedDateTime.md)
- [`timeZone`](./timeZone.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`toExcelTime` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toExcelTime(java.time.Instant,java.time.ZoneId))
