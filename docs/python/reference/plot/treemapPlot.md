---
title: plot_treemap
---

The `plot_treemap` method creates a treemap from a [table](../../how-to-guides/new-and-empty-table.md). A treemap shows hierarchical data as nested rectangles. Each row is one section: `id` identifies it, `parent` names the section it sits inside, and `value` sets its size. If the [table](../../how-to-guides/new-and-empty-table.md) is ticking, the treemap updates in real time.

Deephaven recommends [Deephaven Express](/core/plotly/docs/) for most plotting tasks. The built-in plotting API is no longer under active development.

## Syntax

```python syntax
plot_treemap(
    series_name: str,
    t: Table | SelectableDataSet,
    id: str,
    parent: str,
    value: str | None = None,
    label: str | None = None,
    hover_text: str | None = None,
    color: str | None = None,
) -> Figure
```

## Parameters

<ParamTable>
<Param name="series_name" type="str">

The name that identifies the series on the plot.

</Param>
<Param name="t" type="Table | SelectableDataSet">

The [table](../../how-to-guides/new-and-empty-table.md) that holds the data. The signature also accepts a [`SelectableDataSet`](../query-language/types/SelectableDataSet.md), but passing one raises an error.

</Param>
<Param name="id" type="str">

The name of the column that holds the section IDs. If several rows have the same ID, the treemap uses only the last one.

</Param>
<Param name="parent" type="str">

The name of the column that holds the ID of each section's parent. Following the parents up from any section must end at one top-level value, called the root. The root does not need a row of its own.

</Param>
<Param name="value" type="str | None" optional>

The name of the column that holds the values that set the size of each section relative to the others.

</Param>
<Param name="label" type="str | None" optional>

The name of the column that holds the section labels. By default, each section is labeled with its ID.

</Param>
<Param name="hover_text" type="str | None" optional>

The name of the column that holds the text to show when a user hovers over a section.

</Param>
<Param name="color" type="str | None" optional>

The name of the column that holds the color of each section, as a hexadecimal string such as `#9edc6f`.

</Param>
</ParamTable>

## Returns

A new [`Figure`](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure) that contains the treemap.

## Examples

The following example shows the companies in the S&P 500, grouped by sector. It passes only the required parameters, so every company's section is the same size.

```python order=s_and_p,source
from deephaven import read_csv
from deephaven.plot.figure import Figure

source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/StandardAndPoors500Financials/csv/s_and_p_500_market_cap.csv"
)

s_and_p = (
    Figure()
    .plot_treemap(
        series_name="S&P 500 Companies by Sector", t=source, id="Label", parent="Parent"
    )
    .show()
)
```

The following example also sizes each company by market capitalization with `value`, and sets the `hover_text` and `color` of each section.

```python order=s_and_p_marketcap,source
from deephaven import read_csv
from deephaven.plot.figure import Figure

source = read_csv(
    "https://media.githubusercontent.com/media/deephaven/examples/main/StandardAndPoors500Financials/csv/s_and_p_500_market_cap.csv"
)

s_and_p_marketcap = (
    Figure()
    .plot_treemap(
        series_name="S&P 500 Market Cap",
        t=source,
        id="Label",
        parent="Parent",
        value="Value",
        hover_text="HoverText",
        color="Color",
    )
    .show()
)
```

## Related documentation

- [How to use the Chart Builder](../../how-to-guides/user-interface/chart-builder.md)
- [How to create treemaps with the built-in API](../../how-to-guides/plotting/api-plotting.md#treemaps)
- [Create new and empty tables](../../how-to-guides/new-and-empty-table.md)
- [Deephaven Express](/core/plotly/docs/)
- [`SelectableDataSet`](../query-language/types/SelectableDataSet.md)
- [Pydoc](/core/pydoc/code/deephaven.plot.figure.html#deephaven.plot.figure.Figure.plot_treemap)
