---
title: oneClick
---

The `oneClick` method creates a [`SelectableDataSetOneClick`](../query-language/types/SelectableDataSetOneClick.md) from a [table](../../how-to-guides/new-and-empty-table.md) or a [partitioned table](../../how-to-guides/partitioned-tables.md), so that users can filter a plot from the UI. Filters on the chosen columns decide which rows a plot displays.

This is the data source for a [dynamic plot](../../how-to-guides/plotting/api-plotting.md#dynamic-plots): a plot that redraws to show only the rows that match the values a user picks in the UI.

## Syntax

```groovy syntax
oneClick(pTable)
oneClick(pTable, requireAllFiltersToDisplay)
oneClick(t, byColumns...)
oneClick(t, requireAllFiltersToDisplay, byColumns...)
```

## Parameters

<ParamTable>
<Param name="pTable" type="PartitionedTable">

The source [partitioned table](../../how-to-guides/partitioned-tables.md). Its key columns are the columns that users can filter on, and it must have at least one. Its constituent tables must contain the key columns, so do not set `dropKeys` to `true` when creating it with [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md).

</Param>
<Param name="t" type="Table">

The source [table](../../how-to-guides/new-and-empty-table.md). `oneClick` partitions it by `byColumns`.

</Param>
<Param name="byColumns" type="String...">

The names of the columns that users can filter on. At least one column is required.

</Param>
<Param name="requireAllFiltersToDisplay" type="boolean">

Whether the plot waits until every filter column has a [filter](../../how-to-guides/user-interface/filters.md).

- `true` (default): The plot displays data only after a filter is set on every column.
- `false`: The plot displays data before all the filters are set. If only some of the columns have filters and no rows match them, the plot displays all the data.

</Param>
</ParamTable>

## Returns

A [`SelectableDataSetOneClick`](../query-language/types/SelectableDataSetOneClick.md).

## Examples

### Wait for a filter

The following example reads a [table](../../how-to-guides/new-and-empty-table.md) with [`readCsv`](../data-import-export/CSV/readCsv.md) and passes it to `oneClick` to create a [`SelectableDataSetOneClick`](../query-language/types/SelectableDataSetOneClick.md) that filters on `Instrument`. It then plots the data set with [`plot`](./plot.md). The example does not set `requireAllFiltersToDisplay`, so the plot shows no data until a user filters on `Instrument`, for example with [**Controls > Input Filter**](../../how-to-guides/user-interface/filters.md#input-filters).

<!-- skip-test: with requireAllFiltersToDisplay, the figure waits for an input filter, so the snapshotter times out serializing it. The screenshot below shows the expected result. -->

```groovy skip-test
import static io.deephaven.csv.CsvTools.readCsv

// sort by time, because large line charts need X values in ascending order
source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv").sort("Timestamp")
oc = oneClick(source, "Instrument")
plotOneClick = plot("Plot", oc, "Timestamp", "Price").show()
```

![The plot waits for a filter on the Instrument column and shows the Add Input Filters and Open Linker Tool buttons](../../assets/how-to/oc-result-unfiltered.png)

### Show data before filters are set

The following example sets `requireAllFiltersToDisplay` to `false`, so the plot shows every instrument until a user filters on one.

```groovy order=unfilteredPlot
import static io.deephaven.csv.CsvTools.readCsv

// use a small table, because scatter plots show every point
source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv").head(10_000)
oc = oneClick(source, false, "Instrument")
// use a scatter plot, because the plot shows all instruments together until a filter is applied
unfilteredPlot = plot("Plot", oc, "Timestamp", "Price").plotStyle("scatter").show()
```

### Use a partitioned table

The following example partitions a [table](../../how-to-guides/new-and-empty-table.md) with [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md) and passes the [partitioned table](../../how-to-guides/partitioned-tables.md) to `oneClick`. The key column, `Exchange`, is the column that users filter on.

```groovy order=partitionedPlot
import static io.deephaven.csv.CsvTools.readCsv

source = readCsv("https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv").head(10_000)
partitionedSource = source.partitionBy("Exchange")
oc = oneClick(partitionedSource, false)
partitionedPlot = plot("Plot", oc, "Timestamp", "Price").plotStyle("scatter").show()
```

## Related documentation

- [How to create dynamic plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#dynamic-plots)
- [Create and use partitioned tables](../../how-to-guides/partitioned-tables.md)
- [Filter without writing queries](../../how-to-guides/user-interface/filters.md)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md)
- [`plot`](./plot.md)
- [`readCsv`](../data-import-export/CSV/readCsv.md)
- [`SelectableDataSetOneClick`](../query-language/types/SelectableDataSetOneClick.md)
- [Javadoc](/core/javadoc/io/deephaven/plot/filters/Selectables.html)
