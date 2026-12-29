---
title: catPlotBy
---

The `catPlotBy` method creates a [category plot](./catPlot.md) with one series for each unique value, or combination of values, in the `byColumns` columns. All the series share one chart. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

## Syntax

```groovy syntax
catPlotBy(seriesName, t, categories, y, byColumns...)
catPlotBy(seriesName, sds, categories, y, byColumns...)
```

## Parameters

<ParamTable>
<Param name="seriesName" type="Comparable">

The name that starts each series name on the plot. The group's value follows it, as in `Employee departments by type: Junior`. This is usually a [string](../query-language/types/strings.md).

</Param>
<Param name="t" type="Table">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data.

</Param>
<Param name="sds" type="SelectableDataSet">

A [`SelectableDataSet`](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html) that holds the data. The UI cannot display a plot from this overload because [`show`](/core/javadoc/io/deephaven/plot/Figure.html#show()) raises an error, so use `t` instead.

</Param>
<Param name="categories" type="String">

The name of the column in `t` or `sds` that holds the categories. If a category appears in more than one row of a series, the plot shows the value from the last of those rows.

</Param>
<Param name="y" type="String">

The name of the column in `t` or `sds` that holds the Y values.

</Param>
<Param name="byColumns" type="String...">

The names of one or more columns in `t` or `sds` that hold the grouping data. The plot has one series for each unique value, or combination of values, in these columns.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/javadoc/io/deephaven/plot/Figure.html) that contains one category series for each group.

## Examples

The following example creates two plots from the same [table](../../how-to-guides/new-and-empty-table.md). The first shows employee types along the X axis, with one series for each `Department`. The second swaps the two columns, so it shows departments along the X axis, with one series for each `EmployeeType`.

```groovy order=employeeTypesByDepartment,employeeDepartmentsByType,source
source = newTable(
    stringCol("Department", "HR", "HR", "HR", "IT", "IT", "IT"),
    stringCol("EmployeeType", "Junior", "Mid-Level", "Senior", "Junior", "Mid-Level", "Senior"),
    intCol("Count", 5, 12, 3, 7, 6, 2)
)

employeeTypesByDepartment = catPlotBy("No. of employees per dept.", source, "EmployeeType", "Count", "Department").show()
employeeDepartmentsByType = catPlotBy("Employee departments by type", source, "Department", "Count", "EmployeeType").show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create category plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#category)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`catPlot`](./catPlot.md)
- [`ohlcPlotBy`](./ohlcPlotBy.md)
- [`oneClick`](./oneClick.md)
- [`plotBy`](./plotBy.md)
- [Strings](../query-language/types/strings.md)
- [`SelectableDataSet` Javadoc](/core/javadoc/io/deephaven/plot/filters/SelectableDataSet.html)
- [Javadoc](/core/javadoc/io/deephaven/plot/Figure.html#catPlotBy(java.lang.Comparable,io.deephaven.engine.table.Table,java.lang.String,java.lang.String,java.lang.String...))
