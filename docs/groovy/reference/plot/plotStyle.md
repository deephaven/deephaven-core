---
title: plotStyle
---

The `plotStyle` method sets how a plot draws its data — for example, as lines, bars, or points. It is most useful for [XY series plots](./plot.md) and [category plots](./catPlot.md), which can be drawn in several styles.

## Syntax

```groovy syntax
figure.plotStyle(plotStyle)
```

## Parameters

<ParamTable>
<Param name="plotStyle" type="String | PlotStyle">

The style to apply, as a [`PlotStyle`](/core/javadoc/io/deephaven/plot/PlotStyle.html) value or as its name in a [string](../query-language/types/strings.md). Strings are not case-sensitive.

- `AREA`
- `BAR`
- `ERROR_BAR`
- `HISTOGRAM`
- `LINE`
- `OHLC`
- `PIE`
- `SCATTER`
- `STACKED_AREA`
- `STACKED_BAR`
- `STEP`
- `TREEMAP`

Without `plotStyle`, [XY series plots](./plot.md) use `LINE` and [category plots](./catPlot.md) use `BAR`. [`catHistPlot`](./catHistPlot.md), [`histPlot`](./histPlot.md), [`ohlcPlot`](./ohlcPlot.md), [`piePlot`](./piePlot.md), and [`treemapPlot`](/core/javadoc/io/deephaven/plot/Figure.html#treemapPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String)) use the matching style automatically.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) whose axes use the style.

## Examples

The following example creates a single series plot using the `STACKED_AREA` style. It passes the style as a [string](../query-language/types/strings.md).

```groovy order=source,plotSingleStackedArea default=plotSingleStackedArea
import static io.deephaven.csv.CsvTools.readCsv

source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/MetricCentury/csv/metriccentury.csv")

plotSingleStackedArea = plot("Heart_rate", source, "Time", "HeartRate")
    .plotStyle("stacked_area")
    .show()
```

The following example creates a category plot with two series and stacks their bars. It passes the style as a [`PlotStyle`](/core/javadoc/io/deephaven/plot/PlotStyle.html) value.

```groovy order=sourceOne,sourceTwo,result default=result
import io.deephaven.plot.PlotStyle

sourceOne = newTable(
    stringCol("Categories", "A", "B", "C"),
    intCol("Values", 1, 3, 5)
)
sourceTwo = newTable(
    stringCol("Categories", "A", "B", "C"),
    intCol("Values", 2, 4, 6)
)

result = catPlot("Categories Plot One", sourceOne, "Categories", "Values")
    .catPlot("Categories Plot Two", sourceTwo, "Categories", "Values")
    .plotStyle(PlotStyle.STACKED_BAR)
    .chartTitle("Categories and Values")
    .show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create plots with the built-in API](../../how-to-guides/plotting/api-plotting.md)
- [`catHistPlot`](./catHistPlot.md)
- [`catPlot`](./catPlot.md)
- [`histPlot`](./histPlot.md)
- [`ohlcPlot`](./ohlcPlot.md)
- [`piePlot`](./piePlot.md)
- [`plot`](./plot.md)
- [Strings](../query-language/types/strings.md)
- [`PlotStyle` Javadoc](/core/javadoc/io/deephaven/plot/PlotStyle.html)
- [`treemapPlot` Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#treemapPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String,java.lang.String))
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#plotStyle(java.lang.String))
