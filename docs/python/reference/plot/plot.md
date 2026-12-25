---
title: plot_xy
---

The `plot_xy` method creates an XY series plot, such as a line chart or a scatter plot. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_xy(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    x: str | list[int] | list[float] | list[Instant] | None = None,
    x_low: str | list[int] | list[float] | list[Instant] | None = None,
    x_high: str | list[int] | list[float] | list[Instant] | None = None,
    y: str | list[int] | list[float] | list[Instant] | None = None,
    y_low: str | list[int] | list[float] | list[Instant] | None = None,
    y_high: str | list[int] | list[float] | list[Instant] | None = None,
    function: Callable | None = None,
    by: list[str] | None = None,
    x_time_axis: bool | None = None,
    y_time_axis: bool | None = None,
) -> Figure
```

## Parameters

Pass `t`, `x`, and `y`. The signature also accepts lists of values in place of column names, without `t`. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`new_table`](../table-operations/create/newTable.md).

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) or [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) that holds the data.

</Param>
<Param name="x" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the X values.

</Param>
<Param name="x_low" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the lower ends of the X error bars. Requires `x_high`.

</Param>
<Param name="x_high" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the upper ends of the X error bars. Requires `x_low`.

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
<Param name="function" type="Callable | None" optional>

A function to plot. This parameter does not work: passing a Python function raises an error. To plot a function, compute its values in a [table](../../how-to-guides/new-and-empty-table.md) column.

</Param>
<Param name="by" type="list[str] | None" optional>

The grouping columns. The plot has one series for each unique value, or combination of values, in these columns. Each series name combines `series_name` and the group's value. Requires `t`. `by` does not work with a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

</Param>
<Param name="x_time_axis" type="bool | None" optional>

Whether to treat the X values as times. This parameter does not work: passing it raises an error. A timestamp column in `t` gets a time axis automatically.

</Param>
<Param name="y_time_axis" type="bool | None" optional>

Whether to treat the Y values as times. This parameter does not work: passing it raises an error. A timestamp column in `t` gets a time axis automatically.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the XY series.

## Examples

### Plot data from a table

The following example plots distance over time from a [table](../../how-to-guides/new-and-empty-table.md).

```python order=plot_single,source
from deephaven import read_csv
from deephaven.plot.figure import Figure

source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/MetricCentury/csv/metriccentury.csv"
)

plot_single = (
    Figure()
    .plot_xy(
        series_name="Distance",
        t=source.where(filters=["SpeedKPH > 0"]),
        x="Time",
        y="DistanceMeters",
    )
    .show()
)
```

### Plot one series per group

The following example uses `by` to plot one series for each value in the `Symbol` column.

```python order=grouped_plot,prices
from deephaven import new_table
from deephaven.column import double_col, int_col, string_col
from deephaven.plot.figure import Figure

prices = new_table(
    [
        string_col("Symbol", ["A", "A", "A", "B", "B", "B"]),
        int_col("Day", [1, 2, 3, 1, 2, 3]),
        double_col("Price", [10.0, 12.5, 11.0, 7.0, 8.0, 9.5]),
    ]
)

grouped_plot = (
    Figure()
    .plot_xy(series_name="Prices", t=prices, x="Day", y="Price", by=["Symbol"])
    .show()
)
```

### Add error bars

The following example draws a vertical error bar at each point with `y_low` and `y_high`.

```python order=error_bar_plot,measurements
from deephaven import empty_table
from deephaven.plot.figure import Figure

measurements = empty_table(10).update(
    ["X = i", "Y = X * 2", "Low = Y - 1", "High = Y + 1"]
)

error_bar_plot = (
    Figure()
    .plot_xy(
        series_name="Measurements",
        t=measurements,
        x="X",
        y="Y",
        y_low="Low",
        y_high="High",
    )
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create XY series plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#xy-series)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`new_table`](../table-operations/create/newTable.md)
- [`plot_style`](./plotStyle.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_xy)
