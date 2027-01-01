---
title: ohlcPlot
---

The `ohlcPlot` method creates open, high, low, close (OHLC) plots. An OHLC plot shows four prices for each time slice: the first, highest, lowest, and last. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
ohlcPlot(seriesName, t, time, open, high, low, close)
ohlcPlot(seriesName, sds, time, open, high, low, close)
ohlcPlot(seriesName, time, open, high, low, close)
```

## Parameters

With `t` or `sds`, `time`, `open`, `high`, `low`, and `close` are column names. Otherwise, `time`, `open`, `high`, `low`, and `close` hold the values themselves. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`newTable`](../table-operations/create/newTable.md).

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that identifies the series on the plot. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. Create one with [`oneClick`](./oneClick.md) so that users can filter the plot from the UI.

</Param>
<Param name="time" type="String | Instant[] | Date[] | IndexableNumericData">

The name of the column that holds the time values, or the time values themselves. [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) time values require [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) prices.

</Param>
<Param name="open" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the open values, or the open values themselves. `T` extends `Number`.

</Param>
<Param name="high" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the high values, or the high values themselves. `T` extends `Number`.

</Param>
<Param name="low" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the low values, or the low values themselves. `T` extends `Number`.

</Param>
<Param name="close" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the close values, or the close values themselves. `T` extends `Number`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the OHLC series.

## Examples

The following example groups BTC trades into one-minute bins and uses [`aggBy`](../table-operations/group-and-aggregate/aggBy.md) to compute the open, high, low, and close price of each bin. The trades in the file are not in time order, so the example [sorts](../table-operations/sort/sort.md) them by `Timestamp` first. That way, [`AggFirst`](../table-operations/group-and-aggregate/AggFirst.md) and [`AggLast`](../table-operations/group-and-aggregate/AggLast.md) return the earliest and latest trade in each bin.

```groovy test-set=1 order=btcPlot,btcOHLC default=btcPlot
import static io.deephaven.csv.CsvTools.readCsv

cryptoTrades = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv")
    .update("TimestampBin = lowerBin(Timestamp, MINUTE)")
    .sort("Timestamp")

aggList = [
    AggFirst("Open = Price"),
    AggMax("High = Price"),
    AggMin("Low = Price"),
    AggLast("Close = Price"),
]

btcOHLC = cryptoTrades.where("Instrument = `BTC/USD`").aggBy(aggList, "TimestampBin")

btcPlot = ohlcPlot("BTC", btcOHLC, "TimestampBin", "Open", "High", "Low", "Close")
    .chartTitle("BTC OHLC - Sep 22 2021")
    .show()
```

To plot one series for each value in a grouping column, use [`ohlcPlotBy`](./ohlcPlotBy.md).

## Shared axes

Like [XY series](./plot.md) plots, OHLC plots can show multiple series on the same chart, including on multiple X or Y axes. In the following example, [`twinX`](/core/javadoc/io/deephaven/plot/Axes.html#twinX()) gives ETH its own Y axis, so that its much lower price does not flatten the series. The example reuses the `cryptoTrades`, `aggList`, and `btcOHLC` variables from the [Examples](#examples) section.

```groovy test-set=1 order=btcEthPlot,ethOHLC default=btcEthPlot
ethOHLC = cryptoTrades.where("Instrument = `ETH/USD`").aggBy(aggList, "TimestampBin")

btcEthPlot = ohlcPlot("BTC", btcOHLC, "TimestampBin", "Open", "High", "Low", "Close")
    .chartTitle("BTC and ETH OHLC - Sep 22 2021")
    .twinX()
    .ohlcPlot("ETH", ethOHLC, "TimestampBin", "Open", "High", "Low", "Close")
    .show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create OHLC plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#ohlc)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`aggBy`](../table-operations/group-and-aggregate/aggBy.md)
- [`AggFirst`](../table-operations/group-and-aggregate/AggFirst.md)
- [`AggLast`](../table-operations/group-and-aggregate/AggLast.md)
- [`newTable`](../table-operations/create/newTable.md)
- [`ohlcPlotBy`](./ohlcPlotBy.md)
- [`oneClick`](./oneClick.md)
- [`plot`](./plot.md)
- [`sort`](../table-operations/sort/sort.md)
- [Strings](../query-language/types/strings.md)
- [`IndexableNumericData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [`twinX` Javadoc](/core/javadoc/io/deephaven/plot/Axes.html#twinX())
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#ohlcPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String))
