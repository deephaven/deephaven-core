---
title: SelectableDataSetOneClick
---

A `SelectableDataSetOneClick` is a plot data source that users can filter from the UI. A plot built from one shows only the rows that match the values a user picks, for example with an [Input Filter](../../../how-to-guides/user-interface/filters.md#input-filters) or the [Linker](../../../how-to-guides/user-interface/filters.md#linker). `SelectableDataSetOneClick` implements the [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) interface.

Create a `SelectableDataSetOneClick` with [`oneClick`](../../plot/oneClick.md), then pass it to a plotting method to make a [dynamic plot](../../../how-to-guides/plotting/api-plotting.md#dynamic-plots).

## oneClick

The following example reads a [table](../../../how-to-guides/new-and-empty-table.md) with [`readCsv`](../../data-import-export/CSV/readCsv.md), converts it to a `SelectableDataSetOneClick` with [`oneClick`](../../plot/oneClick.md), and plots it with [`plot`](../../plot/plot.md). The second argument, `true`, makes the plot wait for filters, so it shows no data until a user picks a value for `Instrument`.

<!-- skip-test: with requireAllFiltersToDisplay, the figure waits for an input filter, so the snapshotter times out serializing it. The screenshot below shows the expected result. -->

```groovy skip-test
import static io.deephaven.csv.CsvTools.readCsv

// sort by time, because large line charts need X values in ascending order
source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv").sort("Timestamp")
result = oneClick(source, true, "Instrument")
plotOneClick = plot("Plot", result, "Timestamp", "Price").show()
```

![The plot waits for a filter on the Instrument column and shows the Add Input Filters and Open Linker Tool buttons](../../../assets/how-to/oc-result-unfiltered.png)

[`oneClick`](../../plot/oneClick.md) also accepts a [partitioned table](../../../how-to-guides/partitioned-tables.md), whose key columns become the columns that users filter on.

## Methods that use SelectableDataSetOneClick

The following plotting methods accept a [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html), such as a `SelectableDataSetOneClick`:

- [`catPlot`](../../plot/catPlot.md)
- [`ohlcPlot`](../../plot/ohlcPlot.md)
- [`piePlot`](../../plot/piePlot.md)
- [`plot`](../../plot/plot.md)
- [`errorBarX`, `errorBarY`, and `errorBarXY`](/core/javadoc/io/deephaven/plot/PlottingConvenience.html)

[`catErrorBar`](/core/javadoc/io/deephaven/plot/PlottingConvenience.html), [`catHistPlot`](../../plot/catHistPlot.md), [`histPlot`](../../plot/histPlot.md), [`plotBy`](../../plot/plotBy.md), [`catPlotBy`](../../plot/catPlotBy.md), and [`ohlcPlotBy`](../../plot/ohlcPlotBy.md) also have overloads that take a [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html), but those overloads do not produce a plot that the UI can display.

## Related documentation

- [How to create dynamic plots with the built-in API](../../../how-to-guides/plotting/api-plotting.md#dynamic-plots)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Filter without writing queries](../../../how-to-guides/user-interface/filters.md)
- [Create new and empty tables](../../../how-to-guides/new-and-empty-table.md)
- [`catHistPlot`](../../plot/catHistPlot.md)
- [`catPlot`](../../plot/catPlot.md)
- [`catPlotBy`](../../plot/catPlotBy.md)
- [`histPlot`](../../plot/histPlot.md)
- [`ohlcPlot`](../../plot/ohlcPlot.md)
- [`ohlcPlotBy`](../../plot/ohlcPlotBy.md)
- [`oneClick`](../../plot/oneClick.md)
- [`piePlot`](../../plot/piePlot.md)
- [`plot`](../../plot/plot.md)
- [`plotBy`](../../plot/plotBy.md)
- [`readCsv`](../../data-import-export/CSV/readCsv.md)
- [`PlottingConvenience` Javadoc](/core/javadoc/io/deephaven/plot/PlottingConvenience.html)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSetOneClick.html)
