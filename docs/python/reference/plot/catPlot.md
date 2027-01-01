---
title: plot_cat
---

The `plot_cat` method creates a category plot, which shows one Y value for each discrete category on the X axis. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_cat(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    category: str | list[str] | list[int] | list[float] | None = None,
    y: str | list[int] | list[float] | list[Instant] | None = None,
    y_low: str | list[int] | list[float] | list[Instant] | None = None,
    y_high: str | list[int] | list[float] | list[Instant] | None = None,
    by: list[str] | None = None,
) -> Figure
```

## Parameters

Pass `t`, `category`, and `y`. The signature also accepts lists of values in place of column names, without `t`. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`new_table`](../table-operations/create/newTable.md).

To add error bars, pass both `y_low` and `y_high`, use a [table](../../how-to-guides/new-and-empty-table.md) for `t`, and set the [plot style](./plotStyle.md) to `LINE`. The UI does not show error bars in the default bar style, and it cannot display them with `by` or a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) or [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) that holds the data.

</Param>
<Param name="category" type="str | list[str] | list[int] | list[float] | None" optional>

The name of the column in `t` that holds the categories. If a category appears in more than one row of a series from a [table](../../how-to-guides/new-and-empty-table.md), the plot shows the value from the last of those rows.

</Param>
<Param name="y" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the Y values.

</Param>
<Param name="y_low" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the lower ends of the Y error bars. Requires `y_high`.

</Param>
<Param name="y_high" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the upper ends of the Y error bars. Requires `y_low`.

</Param>
<Param name="by" type="list[str] | None" optional>

The grouping columns. The plot has one series for each unique value, or combination of values, in these columns. Each series name combines `series_name` and the group's value. Requires `t`. `by` does not work with a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the category plot.

## Examples

### Plot data from a table

The following example plots one value for each category in a [table](../../how-to-guides/new-and-empty-table.md).

```python order=new_plot,source
from deephaven.plot.figure import Figure
from deephaven import new_table
from deephaven.column import int_col, string_col

source = new_table(
    [string_col("Categories", ["A", "B", "C"]), int_col("Values", [1, 3, 5])]
)

new_plot = (
    Figure()
    .plot_cat(
        series_name="Categories Plot", t=source, category="Categories", y="Values"
    )
    .chart_title(title="Categories and Values")
    .show()
)
```

### Plot one series per group

The following example uses `by` to plot one series for each value in the `Department` column.

```python order=grouped_plot,employees
from deephaven.plot.figure import Figure
from deephaven import new_table
from deephaven.column import int_col, string_col

employees = new_table(
    [
        string_col("Department", ["HR", "HR", "HR", "IT", "IT", "IT"]),
        string_col(
            "EmployeeType",
            ["Junior", "Mid-Level", "Senior", "Junior", "Mid-Level", "Senior"],
        ),
        int_col("Count", [5, 12, 3, 7, 6, 2]),
    ]
)

grouped_plot = (
    Figure()
    .plot_cat(
        series_name="Employees",
        t=employees,
        category="EmployeeType",
        y="Count",
        by=["Department"],
    )
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create category plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#category)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`new_table`](../table-operations/create/newTable.md)
- [`plot_cat_hist`](./catHistPlot.md)
- [`plot_style`](./plotStyle.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_cat)
