---
title: plot_pie
---

The `plot_pie` method creates a pie chart, which shows each category's share of a total. If the source [table](../../how-to-guides/new-and-empty-table.md) is ticking, the chart updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_pie(
    series_name: str,
    t: Table | SelectableDataSet | None = None,
    category: str | list[str] | list[int] | list[float] | None = None,
    y: str | list[int] | list[float] | list[Instant] | None = None,
) -> Figure
```

## Parameters

Pass `t`, `category`, and `y`. The signature also accepts lists of values in place of column names, without `t`. The UI cannot display a plot made that way, so put the values in a [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`new_table`](../table-operations/create/newTable.md).

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet | None" optional>

The [table](../../how-to-guides/new-and-empty-table.md) or [`SelectableDataSet`](../query-language/types/SelectableDataSet.md) that holds the data.

</Param>
<Param name="category" type="str | list[str] | list[int] | list[float] | None" optional>

The name of the column in `t` that holds the categories. If a category appears in more than one row of a [table](../../how-to-guides/new-and-empty-table.md), the chart uses only the value from the last of those rows. To show totals instead, aggregate the [table](../../how-to-guides/new-and-empty-table.md) first, for example with [`sum_by`](../table-operations/group-and-aggregate/sumBy.md).

</Param>
<Param name="y" type="str | list[int] | list[float] | list[Instant] | None" optional>

The name of the column in `t` that holds the numeric value of each category. The value sets the size of the slice.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the pie chart.

## Examples

The following example uses [`sum_by`](../table-operations/group-and-aggregate/sumBy.md) to total insurance expenses for each region, then plots each region's share.

```python order=new_plot,insurance,insurance_by_region
from deephaven.plot.figure import Figure
from deephaven import read_csv

insurance = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/Insurance/csv/insurance.csv"
)
insurance_by_region = insurance.view(formulas=["region", "expenses"]).sum_by(["region"])

new_plot = (
    Figure()
    .plot_pie(
        series_name="Expenses by region",
        t=insurance_by_region,
        category="region",
        y="expenses",
    )
    .chart_title(title="Expenses per region")
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create pie charts with the built-in API](../../how-to-guides/plotting/api-plotting.md#pie)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`new_table`](../table-operations/create/newTable.md)
- [`sum_by`](../table-operations/group-and-aggregate/sumBy.md)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_pie)
