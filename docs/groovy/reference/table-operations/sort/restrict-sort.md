---
title: restrictSortTo
---

`restrictSortTo` returns a table that allows sorting only on the specified columns, both in the UI and in code. It prevents users from accidentally running expensive [sort](./sort.md) operations as they interact with tables in the UI.

## Syntax

```groovy syntax
table.restrictSortTo(String... allowedSortingColumns)
```

## Parameters

<ParamTable>
<Param name="allowedSortingColumns" type="String...">

The column(s) on which sorting is allowed. Every column must exist in the table. If no columns are given, no column can be sorted.

</Param>
</ParamTable>

## Returns

A new table that only allows sorting on the columns specified in the `allowedSortingColumns` argument.

## Derived tables

Whether a table derived from a `restrictSortTo` result keeps the restriction depends on the operation:

- [`where`](../filter/where.md), [`update`](../select/update.md), and [`renameColumns`](../select/rename-columns.md) keep the restriction.
- [`select`](../select/select.md) and [`view`](../select/view.md) keep the restriction only when they rename or compute at least one column. When they only list existing columns, or when [`select`](../select/select.md) is called with no arguments, the result can be sorted on any column.
- [`dropColumns`](../select/drop-columns.md) and [`head`](../filter/head.md) remove the restriction, so the result can be sorted on any column.

In a derived table that keeps the restriction:

- A sortable column renamed with [`renameColumns`](../select/rename-columns.md) stays sortable under its new name.
- A column that [`update`](../select/update.md), [`select`](../select/select.md), or [`view`](../select/view.md) adds or replaces with a computed formula, such as `"Total = Price * 2"`, is not sortable.
- A column whose formula only names a sortable column, such as `"TickerCopy = Ticker"`, is sortable.

## Examples

The following example restricts sorting to the `Ticker` and `Exchange` columns, then sorts by each of them with [`sort`](./sort.md):

```groovy test-set=1 order=result,tickerSorted,exchangeSorted
source = newTable(
    stringCol("Ticker", "AAPL", "AAPL", "IBM", "IBM", "GOOG", "GOOG"),
    stringCol("Exchange", "Nyse", "Arca", "Nyse", "Arca", "Nyse", "Arca"),
    intCol("Price", 75, 80, 110, 100, 25, 30),
)

result = source.restrictSortTo("Ticker", "Exchange")

tickerSorted = result.sort("Ticker")
exchangeSorted = result.sort("Exchange")
```

Columns computed in a derived table are not sortable, but a column that copies a sortable column is. The following example adds a computed `Total` column and a `TickerCopy` column with [`update`](../select/update.md), then sorts by `TickerCopy`:

```groovy test-set=1 order=derived,derivedSorted
derived = result.update("Total = Price * 2", "TickerCopy = Ticker")
derivedSorted = derived.sort("TickerCopy")
```

`derivedSorted` is sorted by `TickerCopy`. Sorting `derived` by `Total` throws a [`NotSortableException`](/core/javadoc/io/deephaven/engine/exceptions/NotSortableException.html), because `Total` is computed.

Sorting on a column that is not in `allowedSortingColumns` throws a [`NotSortableException`](/core/javadoc/io/deephaven/engine/exceptions/NotSortableException.html):

```groovy test-set=1 skip-test
priceSorted = result.sort("Price")
```

The exception has the following message:

```text
Sorting is not allowed on this table, but was attempted on: Price; sortable columns: Ticker, Exchange
```

To lift the restriction, call [`clearSortingRestrictions`](/core/javadoc/io/deephaven/engine/table/GridAttributes.html#clearSortingRestrictions()) on the restricted table:

```groovy test-set=1 order=priceSortedCleared
priceSortedCleared = result.clearSortingRestrictions().sort("Price")
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Sort table data](../../../how-to-guides/sort.md)
- [`dropColumns`](../select/drop-columns.md)
- [`head`](../filter/head.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`renameColumns`](../select/rename-columns.md)
- [`select`](../select/select.md)
- [`sort`](./sort.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`view`](../select/view.md)
- [`where`](../filter/where.md)
- [`restrictSortTo` Javadoc](/core/javadoc/io/deephaven/engine/table/GridAttributes.html#restrictSortTo(java.lang.String...))
- [`clearSortingRestrictions` Javadoc](/core/javadoc/io/deephaven/engine/table/GridAttributes.html#clearSortingRestrictions())
- [`NotSortableException` Javadoc](/core/javadoc/io/deephaven/engine/exceptions/NotSortableException.html)
