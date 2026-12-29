---
title: TimeSeriesFilter
---

`TimeSeriesFilter` is a filter that keeps only rows whose timestamp falls within a specified period before the current time. Rows with timestamps later than the current time also pass the filter. To keep every row and mark whether each one is in the window instead, use [`addTimeWindow`](./add-time-window.md).

> [!CAUTION]
> Apply `TimeSeriesFilter` to an [`Instant`](../query-language/types/date-time.md) column or a `long` column of nanoseconds since the epoch. Some `ZonedDateTime` columns also work, but not all — for example, a `ZonedDateTime` column created with [`update`](../table-operations/select/update.md) or [`updateView`](../table-operations/select/update-view.md) raises an error. To filter a `ZonedDateTime` column, convert it to an `Instant` first with [`toInstant`](./datetime/toInstant.md). A column that the engine cannot read as epoch nanoseconds, such as a `String` column, raises an error when the filter is applied.

## Syntax

```
result = source.where(new TimeSeriesFilter(columnName, periodNanos))
result = source.where(new TimeSeriesFilter(columnName, period))
result = source.where(
    TimeSeriesFilter.newBuilder()
        .columnName(columnName)
        .period(period)
        .invert(invert)
        .clock(clock)
        .build()
)
```

The constructors create a filter that keeps the rows inside the window. The builder, created by [`TimeSeriesFilter.newBuilder`](/core/javadoc/io/deephaven/engine/table/impl/select/TimeSeriesFilter.html#newBuilder()), can also invert the filter or set a custom clock.

## Parameters

<ParamTable>
<Param name="columnName" type="String">

The name of the timestamp column to filter by. The builder requires this value.

</Param>
<Param name="periodNanos" type="long">

Constructor only. How much time, in nanoseconds, to include in the window.

</Param>
<Param name="period" type="String">

How much time to include in the window, as a [duration string](../query-language/types/durations.md) such as `"PT10S"` or `"PT00:00:10"`. The builder's `period` method also accepts a `java.time.Duration` or a `long` number of nanoseconds.

Without a `period` call, the builder uses a period of 0.

</Param>
<Param name="invert" type="boolean" optional>

Builder only. When `true`, the filter keeps only rows outside the window and rows with null timestamps. The default is `false`.

</Param>
<Param name="clock" type="Clock" optional>

Builder only. The clock that supplies the current time. It is an [`io.deephaven.base.clock.Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html), not a `java.time.Clock`. The default is the clock returned by [`currentClock`](./datetime/currentClock.md).

</Param>
</ParamTable>

## Returns

A `TimeSeriesFilter` to pass to [`where`](../table-operations/filter/where.md).

A row whose timestamp is exactly one period before the current time is outside the window.

- By default, the filtered table contains only the rows within the time window, and excludes rows with null timestamps. As time passes, rows leave the result when their timestamps fall out of the window.
- When the filter is inverted, the filtered table contains only the rows outside the window, including rows with null timestamps. As time passes, rows join the result when their timestamps fall out of the window.

> [!NOTE]
> Each `TimeSeriesFilter` instance can be applied in only one [`where`](../table-operations/filter/where.md) call. To apply the same filter again, build a new one or call its [`copy`](/core/javadoc/io/deephaven/engine/table/impl/select/TimeSeriesFilter.html#copy()) method.

## Examples

The following example creates a [time table](../table-operations/create/timeTable.md) and then applies `TimeSeriesFilter` so that the result contains only rows from the last 10 seconds.

```groovy order=null ticking-table
import io.deephaven.engine.table.impl.select.TimeSeriesFilter

source = timeTable("PT00:00:01")

result = source.where(new TimeSeriesFilter("Timestamp", "PT00:00:10"))
```

<LoopedVideo src='../../assets/reference/TimeSeriesFilterVideo.mp4' />

The following example uses the builder to invert the filter, so that the result contains only rows outside the 10-second window.

```groovy order=null ticking-table
import io.deephaven.engine.table.impl.select.TimeSeriesFilter

source = timeTable("PT00:00:01")

olderThan10Seconds = TimeSeriesFilter.newBuilder()
    .columnName("Timestamp")
    .period("PT10S")
    .invert(true)
    .build()

result = source.where(olderThan10Seconds)
```

## Related documentation

- [How to use filters](../../how-to-guides/filters.md)
- [`addTimeWindow`](./add-time-window.md)
- [`currentClock`](./datetime/currentClock.md)
- [`toInstant`](./datetime/toInstant.md)
- [Create a time table](../table-operations/create/timeTable.md)
- [Date-times](../query-language/types/date-time.md)
- [Durations](../query-language/types/durations.md)
- [`update`](../table-operations/select/update.md)
- [`updateView`](../table-operations/select/update-view.md)
- [`where`](../table-operations/filter/where.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/impl/select/TimeSeriesFilter.html)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
