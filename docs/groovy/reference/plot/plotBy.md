---
title: plotBy
---

The `plotBy` method creates an [XY series plot](./plot.md) with one series for each unique value, or combination of values, in the `byColumns` columns. All the series share one chart. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
plotBy(seriesName, t, x, y, byColumns...)
plotBy(seriesName, sds, x, y, byColumns...)
```

## Parameters

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that starts each series name on the plot. The group's value follows it, as in `Sept22: BTC/USD`. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. The UI cannot display a plot from this overload because [`show`](/core/javadoc/io/deephaven/plot/Figure.html#show()) raises an error, so use `t` instead.

</Param>
<Param name="x" type="String">

The name of the column in `t` or `sds` that holds the X values.

</Param>
<Param name="y" type="String">

The name of the column in `t` or `sds` that holds the Y values.

</Param>
<Param name="byColumns" type="String...">

The names of one or more columns in `t` or `sds` that hold the grouping data. The plot has one series for each unique value, or combination of values, in these columns.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains one XY series for each group.

## Examples

The following example plots trade prices over time, with one series for each value in the `Instrument` column.

```groovy order=null
import static io.deephaven.csv.CsvTools.readCsv

// sort by time, because large line charts need X values in ascending order
source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv").sort("Timestamp")

result = plotBy("Sept22", source, "Timestamp", "Price", "Instrument").show()
```

![The above `result` plot](../../assets/reference/plotby.png)

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create XY series plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#xy-series)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`catPlotBy`](./catPlotBy.md)
- [`ohlcPlotBy`](./ohlcPlotBy.md)
- [`oneClick`](./oneClick.md)
- [`plot`](./plot.md)
- [Strings](../query-language/types/strings.md)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#plotBy(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String...))
