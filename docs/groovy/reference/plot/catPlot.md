---
title: catPlot
---

The `catPlot` method creates a category plot, which shows one Y value for each discrete category on the X axis. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
catPlot(seriesName, t, categories, y)
catPlot(seriesName, sds, categories, y)
catPlot(seriesName, categories, y)
```

## Parameters

With `t` or `sds`, `categories` and `y` are column names. Otherwise, `categories` and `y` hold the values themselves. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`newTable`](../table-operations/create/newTable.md).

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
<Param name="categories" type="String | T[] | List<T> | IndexableData<T>">

The name of the column that holds the categories, or the categories themselves. If a category appears in more than one row of `t`, the plot shows the value from the last of those rows. `T` extends `Comparable`, so a primitive array such as `int[]` does not work: use `Integer[]` instead. [`IndexableData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableData.html) categories require [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) values for `y`.

</Param>
<Param name="y" type="String | double[] | float[] | int[] | long[] | short[] | Instant[] | Date[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the Y values, or the Y values themselves. `T` extends `Number`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the category plot.

## Examples

The following example plots one value for each category in a [table](../../how-to-guides/new-and-empty-table.md).

```groovy order=source,result default=result
source = newTable(
    stringCol("Categories", "A", "B", "C"),
    intCol("Values", 1, 3, 5)
)

result = catPlot("Categories Plot", source, "Categories", "Values")
    .chartTitle("Categories and Values")
    .show()
```

To plot one series for each value in a grouping column, use [`catPlotBy`](./catPlotBy.md).

To add error bars, use [`catErrorBar`](/core/javadoc/io/deephaven/plot/PlottingConvenience.html) with a [table](../../how-to-guides/new-and-empty-table.md) and the `LINE` [plot style](./plotStyle.md). The UI does not show error bars in the default bar style, and it cannot display them with [`catErrorBarBy`](/core/javadoc/io/deephaven/plot/PlottingConvenience.html) or a [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html).

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create category plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#category)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`catHistPlot`](./catHistPlot.md)
- [`catPlotBy`](./catPlotBy.md)
- [`newTable`](../table-operations/create/newTable.md)
- [`oneClick`](./oneClick.md)
- [`plotStyle`](./plotStyle.md)
- [Strings](../query-language/types/strings.md)
- [`IndexableData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableData.html)
- [`IndexableNumericData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html)
- [`PlottingConvenience` Javadoc](/core/javadoc/io/deephaven/plot/PlottingConvenience.html)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#catPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String))
