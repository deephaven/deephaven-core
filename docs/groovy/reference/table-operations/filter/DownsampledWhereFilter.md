---
title: DownsampledWhereFilter
---

`DownsampledWhereFilter` downsamples static time series data by assigning each row to a time bin and keeping one row per bin. By default, it keeps the last row of each bin, like [`lastBy`](../group-and-aggregate/lastBy.md). To keep the first row of each bin instead, like [`firstBy`](../group-and-aggregate/firstBy.md), pass `DownsampledWhereFilter.SampleOrder.LOWERFIRST` as the `order` argument.

> [!CAUTION]
> Before applying the filter, [sort](../sort/sort.md) the table by the timestamp column named in `column`. The filter compares each row only with the row before it. On unsorted data, it can keep more than one row from the same bin without raising an error.
>
> The filter works only on static tables. If a refreshing table already has rows, [`where`](./where.md) fails with an error whose cause is an `UnsupportedOperationException`. If the table is empty, [`where`](./where.md) succeeds, but the result fails when the first rows arrive. Call [`snapshot`](../snapshot/snapshot.md) on a refreshing table first, as the example does.

## Syntax

```groovy syntax
import io.deephaven.engine.table.impl.select.DownsampledWhereFilter

result = source.where(new DownsampledWhereFilter(column, binSize))
result = source.where(new DownsampledWhereFilter(column, binSize, order))
```

## Parameters

<ParamTable>
<Param name="column" type="String">

The [`Instant`](../../query-language/types/date-time.md) column that the filter assigns to time bins. [Sort](../sort/sort.md) the table by this column before applying the filter. The column must not contain null values. A null timestamp can make the filter throw a `NullPointerException`.

</Param>
<Param name="binSize" type="long">

The size of each time bin, in nanoseconds. The value must be positive. Pass a [`DateTimeUtils`](/core/javadoc/io/deephaven/time/DateTimeUtils.html) constant such as `MINUTE`, or a multiple of one such as `SECOND * 30`.

</Param>
<Param name="order" type="DownsampledWhereFilter.SampleOrder" optional>

Three-argument form only. Which row each bin keeps:

- `DownsampledWhereFilter.SampleOrder.UPPERLAST` (default) — bins with [`upperBin`](../../time/datetime/upperBin.md) and keeps the last row of each bin, like [`lastBy`](../group-and-aggregate/lastBy.md).
- `DownsampledWhereFilter.SampleOrder.LOWERFIRST` — bins with [`lowerBin`](../../time/datetime/lowerBin.md) and keeps the first row of each bin, like [`firstBy`](../group-and-aggregate/firstBy.md).

</Param>
</ParamTable>

## Returns

A `DownsampledWhereFilter` to pass to [`where`](./where.md) to downsample time series rows.

## Examples

The following example creates a static table of 100 one-second timestamps with [`timeTable`](../create/timeTable.md) and [`snapshot`](../snapshot/snapshot.md). The `LowerBin` and `UpperBin` columns, added with [`updateView`](../select/update-view.md), show the 30-second bin each row falls in. `result` keeps the first row of each 30-second bin by using `LOWERFIRST`, and `resultDefault` uses the two-argument form to keep the last row of each 30-second bin.

```groovy order=source,result,resultDefault
import io.deephaven.engine.table.impl.select.DownsampledWhereFilter

startTime = minus(now(), parseDuration("PT1H"))

source = timeTable(startTime, "PT1S").head(100).snapshot().updateView(
    "LowerBin = lowerBin(Timestamp, 30 * SECOND)",
    "UpperBin = upperBin(Timestamp, 30 * SECOND)"
)

downsampleFilter = new DownsampledWhereFilter("Timestamp", SECOND * 30, DownsampledWhereFilter.SampleOrder.LOWERFIRST)

result = source.where(downsampleFilter)

resultDefault = source.where(new DownsampledWhereFilter("Timestamp", SECOND * 30))
```

## Related documentation

- [Downsample data](../../../how-to-guides/downsampling.md)
- [Date-time types](../../query-language/types/date-time.md)
- [`firstBy`](../group-and-aggregate/firstBy.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`lowerBin`](../../time/datetime/lowerBin.md)
- [`snapshot`](../snapshot/snapshot.md)
- [`sort`](../sort/sort.md)
- [`timeTable`](../create/timeTable.md)
- [`updateView`](../select/update-view.md)
- [`upperBin`](../../time/datetime/upperBin.md)
- [`where`](./where.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/impl/select/DownsampledWhereFilter.html)
- [`DateTimeUtils` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html)
