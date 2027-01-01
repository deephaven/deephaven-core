---
title: SelectableDataSet
---

A `SelectableDataSet` is a plot data source that users can filter from the UI. A plot built from one shows only the rows that match the values a user picks, for example with an [Input Filter](../../../how-to-guides/user-interface/filters.md#input-filters) or the [Linker](../../../how-to-guides/user-interface/filters.md#linker).

Create a `SelectableDataSet` with [`one_click`](../../plot/one-click.md) or [`one_click_partitioned_table`](../../plot/one-click-partitioned-table.md), then pass it to a plotting method to make a [dynamic plot](../../../how-to-guides/plotting/api-plotting.md#dynamic-plots).

## one_click

The following example reads a [table](../../../how-to-guides/new-and-empty-table.md) with [`read_csv`](../../data-import-export/CSV/readCsv.md), converts it to a `SelectableDataSet` with [`one_click`](../../plot/one-click.md), and plots it with [`plot_xy`](../../plot/plot.md). Because `require_all_filters` is `True`, the plot shows no data until a user picks a value for `Instrument`.

```python skip-test
from deephaven import read_csv
from deephaven.plot.selectable_dataset import one_click
from deephaven.plot import Figure

# sort by time, because large line charts need X values in ascending order
source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv"
).sort("Timestamp")
result = one_click(t=source, by=["Instrument"], require_all_filters=True)
plot = Figure().plot_xy(series_name="Plot", t=result, x="Timestamp", y="Price").show()
```

![An overlay appears with buttons to add Input Filters or open the Linker Tool](../../../assets/reference/required-clicks-true.png)

## one_click_partitioned_table

The following example partitions the same data by `Exchange` with [`partition_by`](../../table-operations/group-and-aggregate/partitionBy.md), then converts the [partitioned table](../../../how-to-guides/partitioned-tables.md) to a `SelectableDataSet` with [`one_click_partitioned_table`](../../plot/one-click-partitioned-table.md). The key column, `Exchange`, becomes the column that users filter on, so there is no `by` argument.

```python skip-test
from deephaven import read_csv
from deephaven.plot.selectable_dataset import one_click_partitioned_table
from deephaven.plot import Figure

# sort by time, because large line charts need X values in ascending order
source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv"
).sort("Timestamp")
partitioned_source = source.partition_by("Exchange")

result = one_click_partitioned_table(pt=partitioned_source, require_all_filters=True)
plot = Figure().plot_xy(series_name="Plot", t=result, x="Timestamp", y="Price").show()
```

As in the previous example, the plot shows an overlay instead of data until a user picks a value, this time for `Exchange`.

## Methods that use SelectableDataSet

The following plotting methods take a `SelectableDataSet` as their `t` argument:

- [`plot_cat`](../../plot/catPlot.md)
- [`plot_ohlc`](../../plot/ohlcPlot.md)
- [`plot_pie`](../../plot/piePlot.md)
- [`plot_xy`](../../plot/plot.md)

The signatures of [`plot_cat_hist`](../../plot/catHistPlot.md), [`plot_treemap`](../../plot/treemapPlot.md), and [`plot_xy_hist`](../../plot/histPlot.md) also list `SelectableDataSet`, but none of them can plot one: [`plot_treemap`](../../plot/treemapPlot.md) and [`plot_xy_hist`](../../plot/histPlot.md) raise an error, and the UI cannot display the plot from [`plot_cat_hist`](../../plot/catHistPlot.md).

## Related documentation

- [How to create dynamic plots with the built-in API](../../../how-to-guides/plotting/api-plotting.md#dynamic-plots)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Filter without writing queries](../../../how-to-guides/user-interface/filters.md)
- [Create new and empty tables](../../../how-to-guides/new-and-empty-table.md)
- [`one_click`](../../plot/one-click.md)
- [`one_click_partitioned_table`](../../plot/one-click-partitioned-table.md)
- [`partition_by`](../../table-operations/group-and-aggregate/partitionBy.md)
- [`plot_cat`](../../plot/catPlot.md)
- [`plot_cat_hist`](../../plot/catHistPlot.md)
- [`plot_ohlc`](../../plot/ohlcPlot.md)
- [`plot_pie`](../../plot/piePlot.md)
- [`plot_treemap`](../../plot/treemapPlot.md)
- [`plot_xy`](../../plot/plot.md)
- [`plot_xy_hist`](../../plot/histPlot.md)
- [`read_csv`](../../data-import-export/CSV/readCsv.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.selectable_dataset.html#deephaven.plot.selectable_dataset.SelectableDataSet)
