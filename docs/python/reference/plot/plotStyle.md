---
title: plot_style
---

`plot_style` is an argument of the [`axes`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.axes) method. It sets how the axes draw their data — for example, as lines, bars, or points. It is most useful for [XY series plots](./plot.md) and [category plots](./catPlot.md), which can be drawn in several styles.

## Syntax

```python syntax
Figure().axes(plot_style: str | PlotStyle | None = None) -> Figure
```

The [`axes`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.axes) method raises an error if every argument is `None`.

## Parameters

<ParamTable>
<Param name="plot_style" type="str | PlotStyle | None" optional>

The style to apply, as a [`PlotStyle`](/core/pydoc/code/deephaven.plot.plotstyle.html#deephaven.plot.plotstyle.PlotStyle) value or as its name in a string. Strings are not case-sensitive.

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
- `TREEMAP` (as a string only)

Without `plot_style`, [XY series plots](./plot.md) use `LINE` and [category plots](./catPlot.md) use `BAR`. [`plot_cat_hist`](./catHistPlot.md), [`plot_xy_hist`](./histPlot.md), [`plot_ohlc`](./ohlcPlot.md), [`plot_pie`](./piePlot.md), and [`plot_treemap`](./treemapPlot.md) use the matching style automatically.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) whose axes use the style.

## Examples

The following example creates a single series plot using the `STACKED_AREA` style.

```python order=plot_single_stacked_area,source
from deephaven import read_csv
from deephaven.plot.figure import Figure
from deephaven.plot import PlotStyle

source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/MetricCentury/csv/metriccentury.csv"
)

plot_single_stacked_area = (
    Figure()
    .axes(plot_style=PlotStyle.STACKED_AREA)
    .plot_xy(series_name="Heart_rate", t=source, x="Time", y="HeartRate")
    .show()
)
```

The following example creates a category plot with two series and stacks their bars. It passes the style as a string.

```python order=result,source_one,source_two
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.plot.figure import Figure

source_one = new_table(
    [string_col("Categories", ["A", "B", "C"]), int_col("Values", [1, 3, 5])]
)

source_two = new_table(
    [string_col("Categories", ["A", "B", "C"]), int_col("Values", [2, 4, 6])]
)

result = (
    Figure()
    .axes(plot_style="stacked_bar")
    .plot_cat(series_name="source_one", t=source_one, category="Categories", y="Values")
    .plot_cat(series_name="source_two", t=source_two, category="Categories", y="Values")
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create plots with the built-in API](../../how-to-guides/plotting/api-plotting.md)
- [`plot_cat`](./catPlot.md)
- [`plot_cat_hist`](./catHistPlot.md)
- [`plot_ohlc`](./ohlcPlot.md)
- [`plot_pie`](./piePlot.md)
- [`plot_treemap`](./treemapPlot.md)
- [`plot_xy`](./plot.md)
- [`plot_xy_hist`](./histPlot.md)
- [`axes` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.axes)
- [`PlotStyle` Pydoc](/core/pydoc/code/deephaven.plot.plotstyle.html#deephaven.plot.plotstyle.PlotStyle)
