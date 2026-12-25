---
title: plot_xy_hist
---

The `plot_xy_hist` method creates a histogram, which divides numeric data into equal intervals (bins) and shows how many values fall in each one. Bins that hold no values are not drawn. The data comes from a [table](../../how-to-guides/new-and-empty-table.md) or from a Python list. If the [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_xy_hist(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    x: str | list[int] | list[float] | list[Instant] | None = None,
    xmin: float | None = None,
    xmax: float | None = None,
    nbins: int | None = None,
) -> Figure
```

## Parameters

To bin data, pass `x` and `nbins` together, and add `t` when `x` is a column name. To limit the range, also pass both `xmin` and `xmax`. To plot a [table](../../how-to-guides/new-and-empty-table.md) that already holds the bins, pass only `t`. That [table](../../how-to-guides/new-and-empty-table.md) must have the columns `BinMin`, `BinMid`, `BinMax`, and `Count`. Any other combination raises an error.

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data. Omit `t` to plot values from a Python list. The signature also accepts a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md), but passing one raises an error.

</Param>
<Param name="x" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the values to bin, or a list of values to bin. The values must be numeric: timestamps raise an error.

</Param>
<Param name="xmin" type="float | None" optional>

The lower end of the range to divide into bins. Values below it are left out. Must be a `float`, such as `2.0`, and requires `xmax`. By default, the range covers all the data.

</Param>
<Param name="xmax" type="float | None" optional>

The upper end of the range to divide into bins. Values above it are left out. Must be a `float`, such as `4.0`, and requires `xmin`. By default, the range covers all the data.

</Param>
<Param name="nbins" type="int | None" optional>

The number of bins. Required with `x`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the histogram.

## Examples

### Plot data from a table

The following example plots data from a [table](../../how-to-guides/new-and-empty-table.md).

```python order=new_plot,source
from deephaven.plot.figure import Figure
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Values", [1, 2, 2, 3, 3, 3, 4, 4, 5])])

new_plot = (
    Figure()
    .plot_xy_hist(series_name="Histogram Values", t=source, x="Values", nbins=5)
    .chart_title(title="Histogram of Values")
    .show()
)
```

### Limit the range

The following example plots data from a NumPy array, converted to a list. It sets `xmin` and `xmax`, so the histogram covers only the values from 2 to 4 and leaves out the 1 and the 5.

```python order=range_plot
from deephaven.plot.figure import Figure

import numpy as np

np_source = np.array([1, 2, 2, 3, 3, 3, 4, 4, 5])

range_plot = (
    Figure()
    .plot_xy_hist(
        series_name="Histogram Values", x=list(np_source), xmin=2.0, xmax=4.0, nbins=5
    )
    .chart_title(title="Histogram of Values")
    .show()
)
```

### Plot a table of bins

The following example plots a [table](../../how-to-guides/new-and-empty-table.md) that already holds the bins.

```python order=bins_plot,bins
from deephaven.plot.figure import Figure
from deephaven import new_table
from deephaven.column import double_col, long_col

bins = new_table(
    [
        double_col("BinMin", [0.0, 10.0, 20.0]),
        double_col("BinMid", [5.0, 15.0, 25.0]),
        double_col("BinMax", [10.0, 20.0, 30.0]),
        long_col("Count", [4, 9, 2]),
    ]
)

bins_plot = Figure().plot_xy_hist(series_name="Bins", t=bins).show()
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create histograms with the built-in API](../../how-to-guides/plotting/api-plotting.md#histogram)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`plot_cat_hist`](./catHistPlot.md)
- [`plot_style`](./plotStyle.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_xy_hist)
