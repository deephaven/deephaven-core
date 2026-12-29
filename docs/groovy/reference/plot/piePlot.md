---
title: piePlot
---

The `piePlot` method creates a pie chart, which shows each category's share of a total. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the chart updates in real time.

## Syntax

```groovy syntax
piePlot(seriesName, t, categories, y)
piePlot(seriesName, sds, categories, y)
piePlot(seriesName, categories, y)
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

The name of the column that holds the categories, or the categories themselves. If a category appears in more than one row of `t`, the chart uses only the value from the last of those rows. To show totals instead, aggregate the [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`sumBy`](../table-operations/group-and-aggregate/sumBy.md). `T` extends `Comparable`, so a primitive array such as `int[]` does not work: use `Integer[]` instead. [`IndexableData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableData.html) categories require [`IndexableNumericData`](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html) values for `y`.

</Param>
<Param name="y" type="String | double[] | float[] | int[] | long[] | short[] | T[] | List<T> | IndexableNumericData">

The name of the column that holds the numeric value of each category, or the numeric values themselves. The value sets the size of the slice. `T` extends `Number`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains the pie chart.

## Examples

The following example uses [`sumBy`](../table-operations/group-and-aggregate/sumBy.md) to total insurance expenses for each region, then plots each region's share.

```groovy order=totalInsurance,regionInsurance,pieChart default=pieChart
import static io.deephaven.csv.CsvTools.readCsv

totalInsurance = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/Insurance/csv/insurance.csv")

regionInsurance = totalInsurance.view("region", "expenses").sumBy("region")

pieChart = piePlot("Expenses by region", regionInsurance, "region", "expenses")
    .chartTitle("Expenses per region")
    .show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create pie charts with the built-in API](../../how-to-guides/plotting/api-plotting.md#pie)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`newTable`](../table-operations/create/newTable.md)
- [`oneClick`](./oneClick.md)
- [Strings](../query-language/types/strings.md)
- [`sumBy`](../table-operations/group-and-aggregate/sumBy.md)
- [`IndexableData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableData.html)
- [`IndexableNumericData` Javadoc](/core/javadoc/io/deephaven/plot/datasets/data/IndexableNumericData.html)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#piePlot(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String))
