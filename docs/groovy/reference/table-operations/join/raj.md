---
title: raj
---

The `raj` method performs a [reverse as-of join](../../../how-to-guides/joins-timeseries-range.md#raj). It joins data from a left table and a right table based on one or more match columns. `raj` uses the match columns as keys to find data in the right table.

`raj` is an _inexact_ match join:

- Every match column except the last must match exactly.
- For the last match column, `raj` finds the right table value that is closest to the left table value _without going under_ it. An equal value also matches by default. To exclude equal values, write the last match column in the [`columnsToMatch`](#parameters) argument with the `<` operator, such as `"A < B"`.

For example, suppose the right table contains only the value `5` and the left table contains the values `4` and `6`. The left table's `4` matches the right table's `5`. The left table's `6` has no match, so `raj` keeps the row and fills its appended columns with null values.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Match columns can be of any data type, with two restrictions:

- Each left table match column must have the same type as the right table column it is matched to.
- The last match column must have a sortable type, such as a numeric, date-time, or string type.

Null values in exact match columns match each other. Custom objects used as keys in exact match columns must implement consistent `equals` and `hashCode` methods.

In the last match column, null sorts before every other value, and `NaN` sorts after every other value. This ordering can produce unexpected matches. A right table row with a `NaN` value matches when no other value qualifies, and a left table row with a null value matches the smallest right table value. With `<` instead of `<=`, null does not match null, and `NaN` does not match `NaN`. To avoid these matches, filter out rows with null or `NaN` values in the last match column before the join.

When several right table rows have equal values in every match column and all qualify as the closest match, `raj` uses the first of those rows in the right table.

## When to use

Use `raj` when the values in the last match column are not guaranteed to match exactly between the two tables. A common use case is joining on date-time columns to find, for each left table row, the right table row with the earliest timestamp at or after the left table row's timestamp. To find the closest value in the other direction, use [`aj`](./aj.md).

## Syntax

```groovy syntax
leftTable.raj(rightTable, columnsToMatch)
leftTable.raj(rightTable, columnsToMatch, columnsToAdd)
```

## Parameters

<ParamTable>
<Param name="rightTable" type="Table">

The right table. `raj` adds data from this table to the left table.

</Param>
<Param name="columnsToMatch" type="String">

One or more match conditions, as a comma-separated list.

In the following list, an _exact match_ means that the left and right values are equal. An _inexact match_ means that the right table value is the closest one that is greater than the left table value.

- `"X"` joins on column `X` in both the left and right tables. This is equivalent to `"X <= X"`.
- `"X < X"` joins only on inexact matches between column `X` in the left table and column `X` in the right table.
- `"A <= B"` joins on exact or inexact matches between column `A` in the left table and column `B` in the right table.
- `"A < B"` joins only on inexact matches between column `A` in the left table and column `B` in the right table.
- `"X, A <= B"` joins on exact matches of `X` in both tables, and on exact or inexact matches between column `A` in the left table and column `B` in the right table.
- `"X, A < B"` joins on exact matches of `X` in both tables, and only on inexact matches between column `A` in the left table and column `B` in the right table.
- `"X = Y, A <= B"` joins on exact matches of column `X` in the left table and column `Y` in the right table, and on exact or inexact matches between column `A` in the left table and column `B` in the right table.

The last match column, or the only one, is the inexact match. Every other match column must match exactly. Write the last match column as a single column name, or use the `<` or `<=` operator. The last match column cannot use `=`. For `>` and `>=`, use [`aj`](./aj.md).

</Param>
<Param name="columnsToAdd" type="String" optional>

The columns from the right table to add to the left table, as a comma-separated list:

- Omitting `columnsToAdd`, or passing an empty string (`""`), adds all columns from the right table to the left table, except those with the same name as a left table match column.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.

When a right table match column has a name that the left table does not have, `raj` adds that column to the result even if `columnsToAdd` does not list it:

- To rename the column, list it in `columnsToAdd` with a new name, such as `"QuoteTime = Timestamp"`.
- To keep the column under both names, list both, such as `"Timestamp, QuoteTime = Timestamp"`.

If an added column has the same name as a left table column, `raj` raises an error. Rename the added column to avoid the conflict. For example, when both tables have a `Timestamp` match column, `"QuoteTime = Timestamp"` adds the right table's value as `QuoteTime`.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table, plus additional columns containing data from the right table.

For each left table row, the appended values come from a single right table row:

- The exact match columns of the right table row equal those of the left table row.
- The last match column of the right table row holds the closest value that is greater than or equal to the left table value. If the last match column in `columnsToMatch` uses `<`, the right table value must be strictly greater.

If no right table row matches, the appended values are null.

## Examples

The first two examples join a `left` and `right` table on numeric columns named `X` and `Y`, respectively. Both `X` and `Y` contain the integer row index.

This example omits `columnsToAdd`, so `raj` adds _all_ columns from the `right` table to `result`. Every row in the `left` table has at least one row in the `right` table that satisfies `X <= Y`, so every row in `result` contains data from `right`. The closest value of `Y` is the one equal to `X`, so each row matches the right table row with the same index.

```groovy test-set=1 order=left,right,result
left = emptyTable(10).update("X = i", "LeftVals = randomInt(1, 100)")
right = emptyTable(10).update("Y = i", "RightVals = randomInt(1, 100)")

result = left.raj(right, "X <= Y")
```

The following example uses `X < Y` instead of `X <= Y` as the `columnsToMatch` argument. The last row of `left` no longer has a row in `right` that satisfies the condition, so the last row of `result` contains null values in the columns from `right`. Every other row matches the next value of `Y`.

```groovy test-set=1 order=result
result = left.raj(right, "X < Y")
```

The next three examples look at stock quotes and trades. Quotes are the published prices and sizes at which people are willing to trade a security, while trades are the prices and sizes of actual trades. These examples use `raj` to find the first quote at or after each trade, or strictly after it when the last match column uses `<`.

The following example joins the quote columns onto the trade table. Both tables have a `Timestamp` column, so the `columnsToAdd` argument adds the quote's timestamp as `QuoteTime`. The first `AAPL` trade, at 9:10, has no quote at the same time, so it matches the next `AAPL` quote, at 9:11. The last two `AAPL` trades have no `AAPL` quote at or after them, so their quote columns are null. Both `IBM` trades match a quote with the same timestamp.

```groovy test-set=2 order=trades,quotes,result
trades = newTable(
    stringCol("Ticker", "AAPL", "AAPL", "AAPL", "IBM", "IBM"),
    instantCol("Timestamp", parseInstant("2021-04-05T09:10:00 ET"), parseInstant("2021-04-05T09:31:00 ET"), parseInstant("2021-04-05T16:00:00 ET"), parseInstant("2021-04-05T16:00:00 ET"), parseInstant("2021-04-05T16:30:00 ET")),
    doubleCol("Price", 2.5, 3.7, 3.0, 100.50, 110),
    intCol("Size", 52, 14, 73, 11, 6)
)

quotes = newTable(
    stringCol("Ticker", "AAPL", "AAPL", "IBM", "IBM", "IBM"),
    instantCol("Timestamp", parseInstant("2021-04-05T09:11:00 ET"), parseInstant("2021-04-05T09:30:00 ET"), parseInstant("2021-04-05T16:00:00 ET"), parseInstant("2021-04-05T16:30:00 ET"), parseInstant("2021-04-05T17:00:00 ET")),
    doubleCol("Bid", 2.45, 3.2, 97, 102, 108),
    intCol("BidSize", 10, 20, 5, 13, 23),
    doubleCol("Ask", 2.5, 3.4, 105, 110, 111),
    intCol("AskSize", 83, 33, 47, 15, 5)
)

result = trades.raj(quotes, "Ticker, Timestamp", "QuoteTime = Timestamp, Bid, BidSize, Ask, AskSize")
```

The following example uses `<` rather than `<=` to exclude exact matches. The date-time columns have different names in the two tables, so the `columnsToMatch` argument names both. Each `IBM` trade now matches the next `IBM` quote instead of the quote with the same timestamp.

```groovy test-set=2 order=tradesRenamed,result
tradesRenamed = trades.renameColumns("Datetime = Timestamp")

result = tradesRenamed.raj(quotes, "Ticker, Datetime < Timestamp")
```

The following example joins on columns with different names. The `columnsToAdd` argument lists two columns from the right table and renames one of them. The result also includes `QuoteTime`, because it is a match column whose name does not exist in the left table.

```groovy test-set=2 order=tradesRenamed,quotesRenamed,result
tradesRenamed = trades.renameColumns("TradeTime = Timestamp")
quotesRenamed = quotes.renameColumns("QuoteTime = Timestamp")

result = tradesRenamed.raj(quotesRenamed, "Ticker, TradeTime <= QuoteTime", "Bid, Offer = Ask")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose a join method](../../../how-to-guides/joins-timeseries-range.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Data indexes](../../../how-to-guides/data-indexes.md)
- [`aj`](./aj.md)
- [`doubleCol`](../create/doubleCol.md)
- [`emptyTable`](../create/emptyTable.md)
- [`instantCol`](../create/instantCol.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`renameColumns`](../select/rename-columns.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#raj(TABLE,java.lang.String))
