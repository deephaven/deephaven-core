---
title: one_click_partitioned_table
---

The `one_click_partitioned_table` method creates a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) from a [partitioned table](../../how-to-guides/partitioned-tables.md), so that users can filter a plot from the UI. The key columns of the [partitioned table](../../how-to-guides/partitioned-tables.md) become the columns that users can filter on.

This is the data source for a [dynamic plot](../../how-to-guides/plotting/api-plotting.md#dynamic-plots): a plot that redraws to show only the rows that match the values a user picks in the UI.

## Syntax

```python syntax
one_click_partitioned_table(
    pt: PartitionedTable,
    require_all_filters: bool = False,
) -> SelectableDataSet
```

## Parameters

<ParamTable>
<Param name="pt" type="PartitionedTable">

The source [partitioned table](../../how-to-guides/partitioned-tables.md). It must have at least one key column, and its constituent tables must contain the key columns. When creating it with [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md), leave `drop_keys` as `False`.

</Param>
<Param name="require_all_filters" type="bool" optional>

Whether the plot waits until every key column has a [filter](../../how-to-guides/user-interface/filters.md).

- `False` (default): The plot displays data before all the filters are set. If only some of the key columns have filters and no rows match them, the plot displays all the data.
- `True`: The plot displays data only after a filter is set on every key column.

</Param>
</ParamTable>

## Returns

A [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

## Examples

The following example partitions a [table](../../how-to-guides/new-and-empty-table.md) by `Exchange` with [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md), then passes the [partitioned table](../../how-to-guides/partitioned-tables.md) to `one_click_partitioned_table`. It plots the resulting [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) with [`plot_xy`](./plot.md). Because `require_all_filters` is `True`, the plot shows no data until a user filters on `Exchange`, for example with [**Controls > Input Filter**](../../how-to-guides/user-interface/filters.md#input-filters). Until then, the plot shows a message with **Add Input Filters** and **Open Linker Tool** buttons.

```python skip-test
from deephaven import read_csv
from deephaven.plot.selectable_dataset import one_click_partitioned_table
from deephaven.plot.figure import Figure

# sort by time, because large line charts need X values in ascending order
source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv"
).sort("Timestamp")

partitioned_source = source.partition_by("Exchange")

oc = one_click_partitioned_table(pt=partitioned_source, require_all_filters=True)
plot = Figure().plot_xy(series_name="Plot", t=oc, x="Timestamp", y="Price").show()
```

To let users filter on more than one column, partition by more than one column, such as `source.partition_by(["Exchange", "Instrument"])`.

## Related documentation

- [How to create dynamic plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#dynamic-plots)
- [Create and use partitioned tables](../../how-to-guides/partitioned-tables.md)
- [Filter without writing queries](../../how-to-guides/user-interface/filters.md)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`one_click`](./one-click.md)
- [`partition_by`](../table-operations/group-and-aggregate/partitionBy.md)
- [`plot_xy`](./plot.md)
- [`read_csv`](../data-import-export/CSV/readCsv.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.selectable_dataset.html#deephaven.plot.selectable_dataset.one_click_partitioned_table)
