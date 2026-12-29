---
title: plot
---

The `plot` method creates an XY series plot, such as a line chart or a scatter plot. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
plot(seriesName, t, x, y)
plot(seriesName, sds, x, y)
plot(seriesName, x, y)
plot(seriesName, x, y, hasXTimeAxis, hasYTimeAxis)
plot(seriesName, function)
```

## Parameters

With `t` or `sds`, `x` and `y` are column names. Otherwise, `x` and `y` hold the values themselves. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`newTable`](../table-operations/create/newTable.md).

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
<Param name="x" type="String | double[] | float[] | int[] | long[] | short[] | Instant[] | Date[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the X values, or the X values themselves. `T` extends `Number`. [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) is only for the overload with `hasXTimeAxis` and `hasYTimeAxis`.

</Param>
<Param name="y" type="String | double[] | float[] | int[] | long[] | short[] | Instant[] | Date[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the Y values, or the Y values themselves. `T` extends `Number`. [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) is only for the overload with `hasXTimeAxis` and `hasYTimeAxis`.

</Param>
<Param name="hasXTimeAxis" type="boolean">

Whether to treat the X values as times. Used only with [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) values. Other types get a time axis automatically when they hold timestamps.

</Param>
<Param name="hasYTimeAxis" type="boolean">

Whether to treat the Y values as times. Used only with [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) values. Other types get a time axis automatically when they hold timestamps.

</Param>
<Param name="function" type="Closure<T> | DoubleUnaryOperator">

The function to plot, as a [closure](../../how-to-guides/groovy-closures.md) or a `DoubleUnaryOperator`. It takes an X value and returns the Y value. `T` extends `Number`. The UI cannot display a function plot, so compute the values in a [table](../../how-to-guides/new-and-empty-table.md) column instead.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the XY series.

## Examples

The following example plots distance over time from a [table](../../how-to-guides/new-and-empty-table.md).

```groovy order=source,plotSingle default=plotSingle
import static io.deephaven.csv.CsvTools.readCsv

source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/MetricCentury/csv/metriccentury.csv")

plotSingle = plot("Distance", source.where("SpeedKPH > 0"), "Time", "DistanceMeters").show()
```

To plot one series for each value in a grouping column, use [`plotBy`](./plotBy.md).

To add error bars, use [`errorBarX`, `errorBarY`, or `errorBarXY`](/core/javadoc/io/deephaven/plot/PlottingConvenience.html).

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create XY series plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#xy-series)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Groovy closures in queries](../../how-to-guides/groovy-closures.md)
- [`newTable`](../table-operations/create/newTable.md)
- [`oneClick`](./oneClick.md)
- [`plotBy`](./plotBy.md)
- [`plotStyle`](./plotStyle.md)
- [Strings](../query-language/types/strings.md)
- [`IndexableNumericData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html)
- [`PlottingConvenience` Javadoc](/core/javadoc/io/deephaven/plot/PlottingConvenience.html)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#plot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String))
