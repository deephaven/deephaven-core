---
title: histPlot
---

The `histPlot` method creates a histogram, which divides numeric data into equal intervals (bins) and shows how many values fall in each one. Bins that hold no values are not drawn. The data comes from a [table](../../how-to-guides/new-and-empty-table.md) or from [arrays](../query-language/types/arrays.md) and lists. If the [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
histPlot(seriesName, t)
histPlot(seriesName, t, x, nbins)
histPlot(seriesName, t, x, xmin, xmax, nbins)
histPlot(seriesName, sds, x, nbins)
histPlot(seriesName, sds, x, xmin, xmax, nbins)
histPlot(seriesName, x, nbins)
histPlot(seriesName, x, xmin, xmax, nbins)
```

## Parameters

With `t` or `sds`, `x` is a column name. Without them, `x` holds the values.

`histPlot(seriesName, t)` plots a [table](../../how-to-guides/new-and-empty-table.md) that already holds the bins. That [table](../../how-to-guides/new-and-empty-table.md) must have the columns `BinMin`, `BinMid`, `BinMax`, and `Count`.

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that identifies the series on the plot. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. These overloads raise an error, so use `t` instead.

</Param>
<Param name="x" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T>">

The name of the column that holds the values to bin, or the values themselves. The values must be numeric: timestamps raise an error. `T` extends `Number`. The `T[]` overload raises an error for boxed arrays such as `Integer[]` and `Double[]`, so use a primitive array such as `int[]` instead. A `List` can hold `Short`, `Integer`, `Long`, `Float`, or `Double` values. The histogram leaves out values of any other type, including `BigDecimal`, which is the type of a Groovy decimal literal such as `1.5`. For decimal literals, use an array, such as `[1.5, 2.5] as double[]`.

</Param>
<Param name="xmin" type="double">

The lower end of the range to divide into bins. Values below it are left out. By default, the range covers all the data.

</Param>
<Param name="xmax" type="double">

The upper end of the range to divide into bins. Values above it are left out. By default, the range covers all the data.

</Param>
<Param name="nbins" type="int">

The number of bins.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the histogram.

## Examples

### Plot data from a table

The following example plots data from a [table](../../how-to-guides/new-and-empty-table.md).

```groovy order=source,result default=result
source = newTable(
    intCol("Values", 1, 2, 2, 3, 3, 3, 4, 4, 5)
)

result = histPlot("Histogram Values", source, "Values", 5)
    .chartTitle("Histogram of Values")
    .show()
```

### Limit the range

The following example plots data from an [array](../query-language/types/arrays.md). It sets `xmin` and `xmax`, so the histogram covers only the values from 2 to 4 and leaves out the 1 and the 5.

```groovy order=rangePlot
values = [1, 2, 2, 3, 3, 3, 4, 4, 5] as int[]

rangePlot = histPlot("Histogram Values", values, 2, 4, 5)
    .chartTitle("Histogram of Values")
    .show()
```

### Plot a table of bins

The following example plots a [table](../../how-to-guides/new-and-empty-table.md) that already holds the bins.

```groovy order=binsPlot,bins default=binsPlot
bins = newTable(
    doubleCol("BinMin", 0, 10, 20),
    doubleCol("BinMid", 5, 15, 25),
    doubleCol("BinMax", 10, 20, 30),
    longCol("Count", 4, 9, 2)
)

binsPlot = histPlot("Bins", bins).show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create histograms with the built-in API](../../how-to-guides/plotting/api-plotting.md#histogram)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Arrays](../query-language/types/arrays.md)
- [`catHistPlot`](./catHistPlot.md)
- [`plotStyle`](./plotStyle.md)
- [Strings](../query-language/types/strings.md)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#histPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,double,double,int))
