---
title: ohlcPlotBy
---

The `ohlcPlotBy` method creates an open, high, low, close (OHLC) plot with one series for each unique value, or combination of values, in the `byColumns` columns. All the series share one chart. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

To plot a single series, use [`ohlcPlot`](./ohlcPlot.md).

## Syntax

```groovy syntax
ohlcPlotBy(seriesName, t, time, open, high, low, close, byColumns...)
ohlcPlotBy(seriesName, sds, time, open, high, low, close, byColumns...)
```

## Parameters

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that starts each series name on the plot. The group's value follows it, as in `Stock OHLC data: INTC`. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. The UI cannot display a plot from this overload because [`show`](/core/javadoc/io/deephaven/plot/Figure.html#show()) raises an error, so use `t` instead.

</Param>
<Param name="time" type="String">

The name of the column in `t` or `sds` that holds the time values. The column type must be `Instant` or `Date`.

</Param>
<Param name="open" type="String">

The name of the column in `t` or `sds` that holds the open values.

</Param>
<Param name="high" type="String">

The name of the column in `t` or `sds` that holds the high values.

</Param>
<Param name="low" type="String">

The name of the column in `t` or `sds` that holds the low values.

</Param>
<Param name="close" type="String">

The name of the column in `t` or `sds` that holds the close values.

</Param>
<Param name="byColumns" type="String...">

The names of one or more columns in `t` or `sds` that hold the grouping data. The plot has one series for each unique value, or combination of values, in these columns.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains one OHLC series for each group.

## Examples

The following example plots daily stock prices, with one series for each value in the `Symbol` column.

```groovy order=stockPlot,stockOHLC default=stockPlot
import static io.deephaven.csv.CsvTools.readCsv

stockOHLC = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/TechStockPortfolio/csv/tech_stock_portfolio_slim.csv")
    .update("Date = parseInstant(Date + `T00:00:00 ET`)")

stockPlot = ohlcPlotBy("Stock OHLC data", stockOHLC, "Date", "Open", "High", "Low", "Close", "Symbol").show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create OHLC plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#ohlc)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`catPlotBy`](./catPlotBy.md)
- [`ohlcPlot`](./ohlcPlot.md)
- [`oneClick`](./oneClick.md)
- [`plotBy`](./plotBy.md)
- [Strings](../query-language/types/strings.md)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#ohlcPlotBy(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String...))
