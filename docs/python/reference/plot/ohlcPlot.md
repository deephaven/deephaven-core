---
title: plot_ohlc
---

The `plot_ohlc` method creates open, high, low, close (OHLC) plots. An OHLC plot shows four prices for each time slice: the first, highest, lowest, and last. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the plot updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_ohlc(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    x: str | list[Instant] | None = None,
    open: str | list[int] | list[float] | list[Instant] | None = None,
    high: str | list[int] | list[float] | list[Instant] | None = None,
    low: str | list[int] | list[float] | list[Instant] | None = None,
    close: str | list[int] | list[float] | list[Instant] | None = None,
    by: list[str] | None = None,
) -> Figure
```

## Parameters

Pass `t`, `x`, `open`, `high`, `low`, and `close`. The signature also accepts lists of values in place of column names, without `t`. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`new_table`](../table-operations/create/newTable.md).

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) or [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) that holds the data.

</Param>
<Param name="x" type="str | list[Instant] | None" optional>

The name of the column in `t` that holds the X values, which are usually timestamps. With `by`, the column type must be `Instant` or `java.util.Date`.

</Param>
<Param name="open" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the open values.

</Param>
<Param name="high" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the high values.

</Param>
<Param name="low" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the low values.

</Param>
<Param name="close" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the close values.

</Param>
<Param name="by" type="list[str] | None" optional>

The grouping columns. The plot has one series for each unique value, or combination of values, in these columns. Each series name combines `series_name` and the group's value. Requires `t`. `by` does not work with a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md).

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the OHLC series.

## Examples

### Plot one series

The following example groups BTC trades into one-minute bins and uses [`agg_by`](../table-operations/group-and-aggregate/aggBy.md) to compute the open, high, low, and close price of each bin. The trades in the file are not in time order, so the example [sorts](../table-operations/sort/sort.md) them by `Timestamp` first. That way, [`agg.first`](../table-operations/group-and-aggregate/AggFirst.md) and [`agg.last`](../table-operations/group-and-aggregate/AggLast.md) return the earliest and latest trade in each bin.

```python test-set=1 order=btc_plot,btc_ohlc
from deephaven import agg, read_csv
from deephaven.plot.figure import Figure

crypto_trades = (
    read_csv(
        "https://media.githubusercontent.com/media/deephaven/examples/main/CryptoCurrencyHistory/CSV/CryptoTrades_20210922.csv"
    )
    .update(["TimestampBin = lowerBin(Timestamp, MINUTE)"])
    .sort("Timestamp")
)

agg_list = [
    agg.first(cols=["Open = Price"]),
    agg.max_(cols=["High = Price"]),
    agg.min_(cols=["Low = Price"]),
    agg.last(cols=["Close = Price"]),
]

btc_ohlc = crypto_trades.where("Instrument = `BTC/USD`").agg_by(
    agg_list, by=["TimestampBin"]
)

btc_plot = (
    Figure()
    .figure_title("BTC OHLC - Sep 22 2021")
    .plot_ohlc(
        series_name="BTC",
        t=btc_ohlc,
        x="TimestampBin",
        open="Open",
        high="High",
        low="Low",
        close="Close",
    )
    .show()
)
```

### Plot one series per group

The following example uses `by` to plot daily stock prices, with one series for each value in the `Symbol` column.

```python order=grouped_plot,stock_ohlc
from deephaven import read_csv
from deephaven.plot.figure import Figure

stock_ohlc = (
    read_csv(
        "https://media.githubusercontent.com/media/deephaven/examples/main/TechStockPortfolio/csv/tech_stock_portfolio_slim.csv"
    )
    .where("Symbol in `INTC`, `MSFT`")
    .update("Date = parseInstant(Date + `T00:00:00 ET`)")
)

grouped_plot = (
    Figure()
    .plot_ohlc(
        series_name="Stock",
        t=stock_ohlc,
        x="Date",
        open="Open",
        high="High",
        low="Low",
        close="Close",
        by=["Symbol"],
    )
    .show()
)
```

## Shared axes

Like [XY series](./plot.md) plots, OHLC plots can show multiple series on the same chart, including on multiple X or Y axes. In the following example, [`x_twin`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.x_twin) gives ETH its own Y axis, so that its much lower price does not flatten the series. The example reuses the `crypto_trades`, `agg_list`, and `btc_ohlc` variables from [Plot one series](#plot-one-series).

```python test-set=1 order=btc_eth_plot,eth_ohlc
eth_ohlc = crypto_trades.where("Instrument = `ETH/USD`").agg_by(
    agg_list, by=["TimestampBin"]
)

btc_eth_plot = (
    Figure()
    .figure_title("BTC and ETH OHLC - Sep 22 2021")
    .plot_ohlc(
        series_name="BTC",
        t=btc_ohlc,
        x="TimestampBin",
        open="Open",
        high="High",
        low="Low",
        close="Close",
    )
    .x_twin()
    .plot_ohlc(
        series_name="ETH",
        t=eth_ohlc,
        x="TimestampBin",
        open="Open",
        high="High",
        low="Low",
        close="Close",
    )
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create OHLC plots with the built-in API](../../how-to-guides/plotting/api-plotting.md#ohlc)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`agg_by`](../table-operations/group-and-aggregate/aggBy.md)
- [`agg.first`](../table-operations/group-and-aggregate/AggFirst.md)
- [`agg.last`](../table-operations/group-and-aggregate/AggLast.md)
- [`new_table`](../table-operations/create/newTable.md)
- [`plot_xy`](./plot.md)
- [`sort`](../table-operations/sort/sort.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [`x_twin` Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.x_twin)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_ohlc)
