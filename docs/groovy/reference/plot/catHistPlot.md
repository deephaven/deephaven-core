---
title: catHistPlot
---

The `catHistPlot` method creates a category histogram, which shows how many times each distinct value appears in the data. The data comes from a [table](../../how-to-guides/new-and-empty-table.md) or from [arrays](../query-language/types/arrays.md). If the [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
catHistPlot(seriesName, t, categories)
catHistPlot(seriesName, sds, categories)
catHistPlot(seriesName, categories)
```

## Parameters

With `t` or `sds`, `categories` is a column name. Without them, `categories` holds the values.

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that identifies the series on the plot. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. The UI cannot display a plot from this overload, so use `t` instead.

</Param>
<Param name="categories" type="String | double[] | float[] | int[] | long[] | T[] | List<T>">

The name of the column that holds the values to count, or the values themselves. `T` extends `Comparable`. The `List<T>` overload raises an error, so convert a list to an array first, for example with `as String[]`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the category histogram.

## Examples

### Count values in a table

The following example counts the values in a [table](../../how-to-guides/new-and-empty-table.md) column.

```groovy order=source,result default=result
source = newTable(
    intCol("Keys", 3, 2, 2, 1, 1, 1)
)

result = catHistPlot("Keys Count", source, "Keys")
    .chartTitle("Count of Each Key")
    .show()
```

### Count values in an array

The following example counts the values in an [array](../query-language/types/arrays.md), without a [table](../../how-to-guides/new-and-empty-table.md).

```groovy order=arrayPlot
keys = ["C", "B", "B", "A", "A", "A"] as String[]

arrayPlot = catHistPlot("Keys Count", keys)
    .chartTitle("Count of Each Key")
    .show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create category histograms with the built-in API](../../how-to-guides/plotting/api-plotting.md#category-histogram)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Arrays](../query-language/types/arrays.md)
- [`catPlot`](./catPlot.md)
- [`histPlot`](./histPlot.md)
- [`oneClick`](./oneClick.md)
- [Strings](../query-language/types/strings.md)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#catHistPlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String))
