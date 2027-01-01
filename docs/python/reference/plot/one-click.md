---
title: one_click
---

The `one_click` method creates a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) from a [table](../../how-to-guides/new-and-empty-table.md), so that users can filter a plot from the UI. It partitions the [table](../../how-to-guides/new-and-empty-table.md) by the columns in `by`, and filters on those columns choose which rows a plot displays.

This is the data source for a [dynamic plot](../../how-to-guides/plotting/api-plotting.md#dynamic-plots): a plot that redraws to show only the rows that match the values a user picks in the UI.

## Syntax

```python syntax
one_click(t: Table, by: list[str] | None = None, require_all_filters: bool = False) -> SelectableDataSet
```

## Parameters

<ParamTable>
<Param name="t" type="Table">

The source [table](../../how-to-guides/new-and-empty-table.md).

</Param>
<Param name="by" type="list[str] | None" optional>

The columns that users can filter on. At least one column is required: leaving `by` at its default of `None` raises an error.

</Param>
<Param name="require_all_filters" type="bool" optional>

Whether the plot waits until every column in `by` has a [filter](../../how-to-guides/user-interface/filters.md).

- `False` (default): The plot displays data before all the filters are set. If only some of the columns in `by` have filters and no rows match them, the plot displays all the data.
- `True`: The plot displays data only after a filter is set on every column in `by`.

</Param>
</ParamTable>

## Returns

A [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

## Examples

The following example reads a [table](../../how-to-guides/new-and-empty-table.md) with [`read_csv`](../data-import-export/CSV/readCsv.md) and passes it to `one_click` to create a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) that filters on `Instrument`. It then plots the data set with [`plot_xy`](./plot.md). To filter the plot, select [**Controls > Input Filter**](../../how-to-guides/user-interface/filters.md#input-filters) in the UI.

```python order=plot
from deephaven import read_csv
from deephaven.plot.selectable_dataset import one_click
from deephaven.plot.figure import Figure
from deephaven.plot import PlotStyle

# use a small table, because scatter plots show every point
source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv"
).head(10_000)
oc = one_click(t=source, by=["Instrument"])
# use a scatter plot, because the plot shows all instruments together until a filter is applied
plot = (
    Figure()
    .plot_xy(series_name="Plot", t=oc, x="Timestamp", y="Price")
    .axes(plot_style=PlotStyle.SCATTER)
    .show()
)
```

## Related documentation

- [How to create dynamic plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#dynamic-plots)
- [Filter without writing queries](../../how-to-guides/user-interface/filters.md)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`one_click_partitioned_table`](./one-click-partitioned-table.md)
- [`plot_xy`](./plot.md)
- [`read_csv`](../data-import-export/CSV/readCsv.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.selectable_dataset.html#deephaven.plot.selectable_dataset.one_click)
