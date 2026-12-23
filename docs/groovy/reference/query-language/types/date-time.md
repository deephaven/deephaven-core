---
title: date-time
---

A date-time value indicates a specific instant in time. In Deephaven, a date-time is typically represented by one of two data types: `java.time.Instant` or `java.time.ZonedDateTime`. Tables use both types to represent moments in time.

## Instant

A `java.time.Instant` represents a single point in time, with nanosecond precision. An `Instant` does not store a time zone. When printed, it is shown in UTC and ends in the letter `Z`, which is shorthand for UTC.

## ZonedDateTime

A `java.time.ZonedDateTime` represents a single point in time together with a time zone. When printed, it ends in its time zone. For instance, a `ZonedDateTime` in the `ET` (US Eastern Time) time zone ends in `[America/New_York]`.

## Syntax

In a [query string](../../../how-to-guides/query-string-overview.md), a date-time literal is enclosed in single quotes:

```syntax
'YYYY-MM-DDThh:mm[:ss[.ddddddddd]] TZ'
```

- `YYYY` - the year.
- `MM` - the month.
- `DD` - the day.
- `T` - the separator between the date and time.
- `hh` - the hour of the day.
- `mm` - the minute of the hour.
- `ss` - the second of the minute (optional).
- `ddddddddd` - the fraction of a second, up to nine digits (optional).
- `TZ` - the time zone, such as `ET` or `America/New_York`. The time zone is required. To use UTC, `Z` can directly follow the time, as in `'2021-07-04T08:00:00Z'`.

A date-time literal always becomes an `Instant`. To create a `ZonedDateTime`, pass the literal to [`toZonedDateTime`](../../time/datetime/toZonedDateTime.md) with a time zone. For the other supported formats, see [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md).

## Examples

The following example creates an `Instant` column from a literal, and then a `ZonedDateTime` column from the `Instant` column. The [`meta`](../../table-operations/metadata/meta.md) table shows the column types:

```groovy order=source,sourceMeta
source = emptyTable(1).update(
    "InstantValue = '2021-07-04T08:00:00 ET'",
    "ZonedValue = toZonedDateTime(InstantValue, 'ET')",
)

sourceMeta = source.meta()
```

The following example creates a table with [`instantCol`](../../table-operations/create/instantCol.md) and [`parseInstant`](../../time/datetime/parseInstant.md), and then uses a date-time literal in a filter:

```groovy order=source,result
firstTime = parseInstant("2021-07-04T08:00:00 ET")
secondTime = parseInstant("2021-09-06T12:30:00 ET")
thirdTime = parseInstant("2021-12-25T21:15:00 ET")

source = newTable(
    instantCol("DateTimes", firstTime, secondTime, thirdTime)
)

result = source.where("DateTimes >= '2021-09-06T12:30:00 ET'")
```

In Groovy code, [`parseInstant`](../../time/datetime/parseInstant.md) and [`parseZonedDateTime`](../../time/datetime/parseZonedDateTime.md) convert date-time strings to `Instant` and `ZonedDateTime` values. The following example prints the results:

```groovy order=:log
println parseInstant("2021-07-04T08:00:00 PT")
println parseZonedDateTime("2021-07-04T08:00:00 PT")
```

## Related documentation

- [Work with time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](./durations.md)
- [Periods](./periods.md)
- [Strings](./strings.md)
- [Time functions](../query-library/auto-imported/time.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`instantCol`](../../table-operations/create/instantCol.md)
- [`meta`](../../table-operations/metadata/meta.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`parseZonedDateTime`](../../time/datetime/parseZonedDateTime.md)
- [`toZonedDateTime`](../../time/datetime/toZonedDateTime.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
