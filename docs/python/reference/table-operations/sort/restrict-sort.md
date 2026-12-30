---
title: restrict_sort_to
---

`restrict_sort_to` returns a table that allows sorting only on the specified columns, both in the UI and in code. It prevents users from accidentally running expensive [sort](./sort.md) operations as they interact with tables in the UI.

## Syntax

```python syntax
table.restrict_sort_to(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The column(s) on which sorting is allowed. Every column must exist in the table. If `cols` is empty, no column can be sorted.

</Param>
</ParamTable>

## Returns

A new table that only allows sorting on the columns specified in the `cols` argument.

## Derived tables

Whether a table derived from a `restrict_sort_to` result keeps the restriction depends on the operation:

- [`where`](../filter/where.md), [`update`](../select/update.md), and [`rename_columns`](../select/rename-columns.md) keep the restriction.
- [`select`](../select/select.md) and [`view`](../select/view.md) keep the restriction only when they rename or compute at least one column. When they only list existing columns, or when [`select`](../select/select.md) is called with no arguments, the result can be sorted on any column.
- [`drop_columns`](../select/drop-columns.md) and [`head`](../filter/head.md) remove the restriction, so the result can be sorted on any column.

In a derived table that keeps the restriction:

- A sortable column renamed with [`rename_columns`](../select/rename-columns.md) stays sortable under its new name.
- A column that [`update`](../select/update.md), [`select`](../select/select.md), or [`view`](../select/view.md) adds or replaces with a computed formula, such as `"Total = Price * 2"`, is not sortable.
- A column whose formula only names a sortable column, such as `"TickerCopy = Ticker"`, is sortable.

## Examples

The following example restricts sorting to the `Ticker` and `Exchange` columns, then sorts by each of them with [`sort`](./sort.md):

```python test-set=1 order=result,ticker_sorted,exchange_sorted
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Ticker", ["AAPL", "AAPL", "IBM", "IBM", "GOOG", "GOOG"]),
        string_col("Exchange", ["Nyse", "Arca", "Nyse", "Arca", "Nyse", "Arca"]),
        int_col("Price", [75, 80, 110, 100, 25, 30]),
    ]
)

result = source.restrict_sort_to(cols=["Ticker", "Exchange"])

ticker_sorted = result.sort(order_by=["Ticker"])
exchange_sorted = result.sort(order_by=["Exchange"])
```

Columns computed in a derived table are not sortable, but a column that copies a sortable column is. The following example adds a computed `Total` column and a `TickerCopy` column with [`update`](../select/update.md), then sorts by `TickerCopy`:

```python test-set=1 order=derived,derived_sorted
derived = result.update(formulas=["Total = Price * 2", "TickerCopy = Ticker"])
derived_sorted = derived.sort(order_by=["TickerCopy"])
```

`derived_sorted` is sorted by `TickerCopy`. Sorting `derived` by `Total` raises an error, because `Total` is computed.

Sorting on a column that is not in `cols` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError):

```python test-set=1 skip-test
price_sorted = result.sort(order_by=["Price"])
```

The error message includes the following text:

```text
Sorting is not allowed on this table, but was attempted on: Price; sortable columns: Ticker, Exchange
```

To lift the restriction, call [`clear_sorting_restrictions`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.clear_sorting_restrictions) on the restricted table:

```python test-set=1 order=price_sorted_cleared
price_sorted_cleared = result.clear_sorting_restrictions().sort(order_by=["Price"])
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Sort table data](../../../how-to-guides/sort.md)
- [`drop_columns`](../select/drop-columns.md)
- [`head`](../filter/head.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rename_columns`](../select/rename-columns.md)
- [`select`](../select/select.md)
- [`sort`](./sort.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`view`](../select/view.md)
- [`where`](../filter/where.md)
- [`restrict_sort_to` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.restrict_sort_to)
- [`clear_sorting_restrictions` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.clear_sorting_restrictions)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
