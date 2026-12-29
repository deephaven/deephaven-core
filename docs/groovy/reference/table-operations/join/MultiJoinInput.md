---
title: MultiJoinInput
---

A `MultiJoinInput` describes one input table for a [multi-join](./multi-join.md): the table, its key columns, and the columns to add to the result. Pass one `MultiJoinInput` for each table to [`MultiJoinFactory.of`](./multi-join.md) when the tables have different key column names, or when only some of their columns are needed.

## Methods

The `of` methods create one `MultiJoinInput`:

```groovy syntax
MultiJoinInput.of(inputTable, columnsToMatch...)
MultiJoinInput.of(inputTable, columnsToMatch, columnsToAdd)
```

The `from` methods create an array with one `MultiJoinInput` for each table. All of the tables use the same key columns, and all of their other columns are added to the result:

```groovy syntax
MultiJoinInput.from(keys, inputTables)
MultiJoinInput.from(columnsToMatch, inputTables...)
```

> [!NOTE]
> When exactly two strings follow `inputTable`, the first is `columnsToMatch` and the second is `columnsToAdd`. To match on two key columns and add every other column, put both key columns in one comma-separated string and pass an empty string for `columnsToAdd`, as in `MultiJoinInput.of(t1, "Key1, Key2", "")`.

## Parameters

In `keys` and every form of `columnsToMatch`, a match has the format `"ResultKey = SourceKey"`, or `"Key"` when the key column keeps its name in the result.

In every form of `columnsToAdd`, an addition has the format `"ResultColumn = SourceColumn"`, or `"Column"` when the column keeps its name in the result. If `columnsToAdd` is omitted or empty, every column that is not a key column is added.

The inputs to one multi-join must have the same key columns in the result, with the same types. Each added column needs a unique name in the result. Each table can have at most one row for each combination of key values.

<ParamTable>
<Param name="inputTable" type="Table">

The table to include in the multi-join.

</Param>
<Param name="columnsToMatch" type="String...">

The key columns, as separate strings with one key column in each string. These strings are not split at commas.

</Param>
<Param name="columnsToMatch" type="String">

The key columns, as one comma-separated string. Used when `columnsToAdd` is a `String`, and in `from`.

</Param>
<Param name="columnsToMatch" type="String[]">

The key columns, as an array of strings.

</Param>
<Param name="columnsToMatch" type="JoinMatch[]">

The key columns, as an array of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) objects.

</Param>
<Param name="columnsToMatch" type="Collection<? extends JoinMatch>">

The key columns, as a collection of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) objects.

</Param>
<Param name="columnsToAdd" type="String">

The columns to add, as one comma-separated string. Used when `columnsToMatch` is a `String`.

</Param>
<Param name="columnsToAdd" type="String[]">

The columns to add, as an array of strings. Used when `columnsToMatch` is a `String[]`.

</Param>
<Param name="columnsToAdd" type="JoinAddition[]">

The columns to add, as an array of [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html) objects. Used when `columnsToMatch` is a `JoinMatch[]`.

</Param>
<Param name="columnsToAdd" type="Collection<? extends JoinAddition>">

The columns to add, as a collection of [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html) objects. Used when `columnsToMatch` is a collection.

</Param>
<Param name="keys" type="String[]">

The key columns that all of the tables share, as an array of strings.

</Param>
<Param name="inputTables" type="Table[]">

The tables to include in the multi-join, as an array.

</Param>
<Param name="inputTables" type="Table...">

The tables to include in the multi-join, as separate arguments.

</Param>
</ParamTable>

## Returns

- `MultiJoinInput.of` returns a `MultiJoinInput` object.
- `MultiJoinInput.from` returns a `MultiJoinInput[]` array.

## Examples

### Tables with different key column names

The following example joins three tables whose key columns have different names. Each `MultiJoinInput` maps its key column to `Symbol` in the result. The input for `trades` adds only the `Price` column, renamed to `LastPrice`. The other two inputs add every column that is not a key column.

```groovy order=result,quotes,trades,companies
import io.deephaven.engine.table.MultiJoinFactory
import io.deephaven.engine.table.MultiJoinInput

quotes = newTable(stringCol("Sym", "AAPL", "GOOG", "MSFT"), doubleCol("Bid", 189.5, 140.1, 410.2), doubleCol("Ask", 189.7, 140.3, 410.6))
trades = newTable(stringCol("Ticker", "AAPL", "MSFT", "NVDA"), doubleCol("Price", 189.6, 410.4, 875.3), intCol("Size", 100, 50, 25))
companies = newTable(stringCol("Symbol", "AAPL", "GOOG", "MSFT", "NVDA"), stringCol("Name", "Apple", "Alphabet", "Microsoft", "NVIDIA"))

quotesInput = MultiJoinInput.of(quotes, "Symbol = Sym")
tradesInput = MultiJoinInput.of(trades, "Symbol = Ticker", "LastPrice = Price")
companiesInput = MultiJoinInput.of(companies, "Symbol")

result = MultiJoinFactory.of(quotesInput, tradesInput, companiesInput).table()
```

`result` has one row for each symbol in any of the three tables. Where a table has no row for a symbol, the columns from that table are [null](../../query-language/types/nulls.md). For example, `Bid` and `Ask` are null for `NVDA`.

### Tables with the same key columns

The following example uses `from` to create the inputs for two tables that share the key columns `Symbol` and `Exchange`.

```groovy order=result,bids,asks
import io.deephaven.engine.table.MultiJoinFactory
import io.deephaven.engine.table.MultiJoinInput

bids = newTable(stringCol("Symbol", "AAPL", "AAPL", "MSFT"), stringCol("Exchange", "N", "Q", "Q"), doubleCol("Bid", 189.5, 189.4, 410.2))
asks = newTable(stringCol("Symbol", "AAPL", "AAPL", "MSFT"), stringCol("Exchange", "N", "Q", "N"), doubleCol("Ask", 189.7, 189.8, 410.6))

inputs = MultiJoinInput.from("Symbol, Exchange", bids, asks)

result = MultiJoinFactory.of(inputs).table()
```

`result` has one row for each combination of `Symbol` and `Exchange` in either table. `Ask` is null for `MSFT` on exchange `Q`, and `Bid` is null for `MSFT` on exchange `N`.

## Related documentation

- [How to join three or more tables](../../../how-to-guides/joins-exact-relational.md#join-three-or-more-tables)
- [`newTable`](../create/newTable.md)
- [Multi-join](./multi-join.md)
- [`MultiJoinTable`](./MultiJoinTable.md)
- [Null values](../../query-language/types/nulls.md)
- [`JoinAddition` Javadoc](/core/javadoc/io/deephaven/api/JoinAddition.html)
- [`JoinMatch` Javadoc](/core/javadoc/io/deephaven/api/JoinMatch.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/MultiJoinInput.html)
