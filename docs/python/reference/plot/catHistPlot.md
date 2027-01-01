---
title: plot_cat_hist
---

The `plot_cat_hist` method creates a category histogram, which shows how many times each distinct value appears in the data. The data comes from a [table](../../how-to-guides/new-and-empty-table.md) or from a Python list. If the [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_cat_hist(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    category: str | list[str] | list[int] | list[float] | None = None,
) -> Figure
```

## Parameters

Every call needs `category`. Pass `t` when it is a column name, and leave it out when it holds the values.

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data. Omit `t` to plot values from a Python list. The signature also accepts a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md), but the UI cannot display a plot made from one.

</Param>
<Param name="category" type="str | list[str] | list[int] | list[float] | None" optional>

The name of the column in `t` that holds the values to count, or a list of values to count.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the category histogram.

## Examples

### Count values in a table

The following example counts the values in a [table](../../how-to-guides/new-and-empty-table.md) column.

```python order=new_plot,source
from deephaven.plot.figure import Figure
from deephaven.column import int_col
from deephaven import new_table

source = new_table([int_col("Keys", [3, 2, 2, 1, 1, 1])])

new_plot = (
    Figure()
    .plot_cat_hist(series_name="Keys count", t=source, category="Keys")
    .chart_title(title="Count of Each Key")
    .show()
)
```

### Count values in a list

The following example counts the values in a Python list, without a [table](../../how-to-guides/new-and-empty-table.md).

```python order=list_plot
from deephaven.plot.figure import Figure

list_plot = (
    Figure()
    .plot_cat_hist(series_name="Keys count", category=["C", "B", "B", "A", "A", "A"])
    .chart_title(title="Count of Each Key")
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create category histograms with the built-in API](../../how-to-guides/plotting/api-plotting.md#category-histogram)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`plot_cat`](./catPlot.md)
- [`plot_xy_hist`](./histPlot.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_cat_hist)
