---
title: Delivering high performance
---

The fastest work is the work a query engine never does. That's true for any database, but it matters most when your tables are live, meaning that their data keeps changing. A query on static data pays for wasted effort once. A query on live data pays for it again in every [update cycle](./table-update-model.md), for as long as it runs.

[Deephaven's design](./deephaven-design.md#mechanical-sympathy) explains how the engine does its work quickly, with columnar storage, bulk data movement, and compiled formulas. This guide covers the other half: how the engine avoids work in the first place, and how you can help it. Once you know what the engine can skip, you can predict which steps of a query are cheap, which are expensive, and what to change when one is slow.

The engine has four ways to avoid work, and a fifth strategy for the work that's left:

- **[Share instead of copy](#share-instead-of-copy)**: A new table reuses its parent's data wherever it can.
- **[Skip data that can't match](#skip-data-that-cant-match)**: A [filter](../how-to-guides/use-filters.md) rules out whole files and blocks before it looks at single rows.
- **[Look up instead of search](#look-up-instead-of-search)**: A [data index](../how-to-guides/data-indexes.md) records which rows have each key, so operations don't have to find them again.
- **[Process only what changed](#process-only-what-changed)**: When a live table updates, the engine works on the changes, not on the whole table.
- **[Spread the work out, or do it less often](#spread-the-work-out-or-do-it-less-often)**: Independent work runs in parallel, and work that nobody needs every second can wait.

You don't have to guess which one applies to your query. Deephaven records how long every operation takes, so you can [measure first](#measure-then-choose-a-strategy).

## Share instead of copy

A Deephaven table has two parts: a [row set](./table-update-model.md#describing-table-updates), which lists the row keys of the table's rows, and a set of columns, which hold the values. A _row key_ is a number that the engine uses to identify a row. Many operations change only one of the two parts, so the result can share the other with its parent.

| Operation                                                                                                                    | Rows                                                                        | Columns                                                                                                     |
| ---------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| [`where`](../reference/table-operations/filter/where.md)                                                                     | A new row set                                                               | Shares all the parent's columns                                                                             |
| [`view`](../reference/table-operations/select/view.md), [`update_view`](../reference/table-operations/select/update-view.md) | Shares the parent's row set                                                 | Shares existing columns, and stores only the formula for each new column                                    |
| [`update`](../reference/table-operations/select/update.md)                                                                   | Shares the parent's row set                                                 | Shares existing columns, and calculates and stores each new column                                          |
| [`select`](../reference/table-operations/select/select.md)                                                                   | Shares the parent's row set, or creates a new one with consecutive row keys | Copies columns unless they're already stored compactly in memory, and calculates and stores each new column |
| [`sort`](../reference/table-operations/sort/sort.md)                                                                         | Usually a new row set                                                       | Shares all the parent's columns, and stores the new order                                                   |
| [`natural_join`](../reference/table-operations/join/natural-join.md)                                                         | Shares the left table's row set                                             | Shares both tables' columns, and stores which right row matches each left row                               |

The following diagram shows two of these operations on a `trades` table. The green boxes are the only parts that the engine creates. The boxes with dashed borders are shared with `trades`, so nothing in them is copied:

<Svg src='../assets/conceptual/high-performance-sharing.svg' style={{height: 'auto', maxWidth: '100%'}} />

_[`where`](../reference/table-operations/filter/where.md) creates a new row set and no columns. [`update`](../reference/table-operations/select/update.md) creates one column and no row set._

Because [`where`](../reference/table-operations/filter/where.md) creates no columns, filtering a billion-row table doesn't copy the rows that pass. The result reads its values from the original table's columns.

When you add a column, you choose between two costs:

- [`update_view`](../reference/table-operations/select/update-view.md) stores only the formula. It costs almost nothing to create, but every operation that reads the column calculates it again. Use it when few rows are ever read.
- [`update`](../reference/table-operations/select/update.md) calculates each value once and keeps it in memory. Use it when several later steps read the column, or when the formula is slow.

See [Select and create columns](../how-to-guides/use-select-view-update.md) for a full comparison.

The engine also shares whole results. For certain operations, such as a [`sort`](../reference/table-operations/sort/sort.md) or an [aggregation](./aggregations.md), repeating the same operation on the same table returns the existing result, as long as that result is still in use. Other operations, such as a [`natural_join`](../reference/table-operations/join/natural-join.md) or an [`update`](../reference/table-operations/select/update.md) that calculates a new column, run again each time, so assign the result to a variable and reuse it.

## Skip data that can't match

When you filter a table, the obvious approach is to test every row. The engine avoids that where it can. With a technique called [predicate pushdown](../how-to-guides/predicate-pushdown.md), it rules out the largest pieces of data first, and each stage leaves less for the next one to check:

1. **Files.** If a table is [partitioned](../how-to-guides/data-import-export/parquet-import.md#read-partitioned-parquet-directories) by date and you filter for one date, the engine skips the files for other dates without reading any of their data.
2. **Columns.** If the engine knows that a column is sorted, has an [index](#look-up-instead-of-search), or holds a single value, it can find the matching rows without testing each one. [Sorting](../reference/table-operations/sort/sort.md) a table tells the engine that the column is sorted. If the data only happens to arrive in order, the engine doesn't know that it's sorted.
3. **Blocks within a file.** A Parquet file is divided into one or more row groups, and each one can record the smallest and largest value in each column. If you filter for prices over 100 and a row group's largest price is 80, the engine skips the whole row group.
4. **Rows.** The engine tests only the rows that the earlier stages couldn't decide, and loads only the parts of the file that hold them.

A row group's smallest and largest values can rule the row group out, but they can't prove that it contains a match. A row group with prices from 1 to 100 _might_ contain a price of 42, so the engine still has to test its rows. A row group with prices from 50 to 100 can't contain that price, so the engine never reads it.

You partition your files, sort tables, and create indexes yourself. The engine does everything else by default, but the way you write a query affects how much it can skip:

- **Filter on partitioning columns first.** Ruling out whole files is usually the biggest saving available. Make this filter the first thing you do to the table, because other operations, such as [`update`](../reference/table-operations/select/update.md), open every file.
- **Filter before you load data into memory.** The engine can skip files and row groups only while the data is still in files. If you call [`select`](../reference/table-operations/select/select.md) first, the engine reads every value before your filter can rule any out.
- **Pass filters together.** In a single [`where`](../reference/table-operations/filter/where.md), the engine first runs the filters that it can answer with the least work, even if you write them last. It runs the remaining filters in the order that you write them, so put the filter that removes the most rows first.
- **Avoid filters that fix the order.** [Filters that must run in order](./query-engine/parallelization.md) limit how far the engine can rearrange them. So do filters that call Python functions.

These techniques apply to live tables too. When new rows arrive, the engine can rule them out in the same ways. The exception is a [data index](#look-up-instead-of-search) on the whole table, which [`where`](../reference/table-operations/filter/where.md) uses only when it first filters the table, not when the table updates. [Predicate Pushdown Filtering](../how-to-guides/predicate-pushdown.md) describes each technique, the order the engine tries them in, and how to tune them.

## Look up instead of search

Many operations begin with the same question: which rows have a given key, such as the symbol `AAPL`? A [filter](../how-to-guides/use-filters.md) for one symbol asks it. So does a [join](../how-to-guides/joins-exact-relational.md) on symbol, an [aggregation](./aggregations.md) by symbol, and a [sort](../how-to-guides/sort.md) by symbol. Without help, each operation reads the key column and works out the answer for itself, and the next operation can't reuse it.

A [data index](../how-to-guides/data-indexes.md) keeps the answer. It's a table with one row for each distinct key, and each row holds the [row set](./table-update-model.md#describing-table-updates) for that key. For example, take a small table of trades:

| Row | Sym  | Price |
| --- | ---- | ----- |
| 0   | AAPL | 190   |
| 1   | MSFT | 410   |
| 2   | AAPL | 191   |
| 3   | GOOG | 170   |
| 4   | MSFT | 412   |
| 5   | AAPL | 189   |

An index on `Sym` looks like this:

| Sym  | Rows    |
| ---- | ------- |
| AAPL | 0, 2, 5 |
| MSFT | 1, 4    |
| GOOG | 3       |

To filter for `AAPL`, the engine finds that key in the index and gets its row set, instead of testing the symbol in every row. Six rows are too few for that to matter. In a table with 100 million rows and 1,000 symbols, the engine checks at most 1,000 keys instead of testing 100 million rows. An index changes only how the engine finds the rows. The result is the same with or without it.

### One index, many tables

An index stores row sets, so it's correct for any table that has the same row keys and the same key column. Sharing row sets helps here too. [`update`](../reference/table-operations/select/update.md) and [`view`](../reference/table-operations/select/view.md) share their parent's row set, so an index on the parent works for their results. [`where`](../reference/table-operations/filter/where.md) creates a new row set, so its result usually has no index until you create one.

The following diagram adds an index on `Sym` to the `trades` table from the earlier diagram. The index describes row set A, so look for the result that still uses row set A. The pale gray box marks a missing index, not a shared part:

<Svg src='../assets/conceptual/high-performance-index.svg' style={{height: 'auto', maxWidth: '100%'}} />

_The [`update`](../reference/table-operations/select/update.md) result still uses row set A, so the index works. The [`where`](../reference/table-operations/filter/where.md) result uses row set B, which the index doesn't describe._

The small table of trades shows why. If you filter it for prices over 190, the result has only rows 1, 2, and 4. The index still lists rows 0, 2, and 5 for `AAPL`, so a lookup would return two rows that aren't in the result.

You can check which tables have an index:

```python order=:log
from deephaven import empty_table
from deephaven.experimental.data_index import data_index, has_data_index

trades = empty_table(1000).update(["Sym = `S` + (i % 10)", "Price = 100 + i % 7"])
data_index(trades, ["Sym"])

with_total = trades.update("Total = Price * 2")
high_price = trades.where("Price > 103")

print(has_data_index(with_total, ["Sym"]))  # True
print(has_data_index(high_price, ["Sym"]))  # False
```

The lesson is to index early. Put the index on the table that your queries branch from, before each query filters it down. [Data index inheritance](../how-to-guides/data-indexes.md#data-index-inheritance) lists which operations keep an index.

### What an index costs

An index isn't free, and the costs come at different times:

- **To build it**, the engine reads every value in the key columns and groups the rows by key. That's about as much work as an [aggregation](./aggregations.md) on the same keys, and usually far more than a single [filter](../how-to-guides/use-filters.md). An index pays off when you use it more than once.
- **To hold it**, the engine keeps every distinct key and its row set in memory. Row sets are [compact](./deephaven-design.md#rowset-implementations) when a key's rows are next to each other, and larger when they're scattered.
- **To maintain it**, the engine updates the index whenever a live table's rows or key values change, whether or not anything uses it.

You can also [save an index with a Parquet file](../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), so that later queries read it instead of building it.

The cost of maintaining an index matters most for long-running queries. Most operations use an index only to calculate their first result. After that, they [process only what changed](#process-only-what-changed) and don't need it.

So on a live table, an index makes new queries start faster, in exchange for a little work whenever the table's rows or keys change. That's worth it when queries keep starting from the same table. It isn't when a few queries start once and run all day.

### When the engine ignores an index

Having an index doesn't guarantee that the engine uses it. The most common reasons that it reads the table directly are:

- **Each key has too few rows.** An index saves the most when each key covers many rows. If most keys have only a few, using the index can cost more than reading the table. [`where`](../reference/table-operations/filter/where.md) and [`sort`](../reference/table-operations/sort/sort.md) both check this before they use an index.
- **The keys don't match.** An [aggregation](./aggregations.md) by `Sym` doesn't use an index on both `Sym` and `Exchange`. A [`where`](../reference/table-operations/filter/where.md) on `Sym` can use it.
- **The operation can't use one.** [`join`](../reference/table-operations/join/join.md) never does, for example, but [`natural_join`](../reference/table-operations/join/natural-join.md) can.

[Usage in queries](../how-to-guides/data-indexes.md#usage-in-queries) gives the rules for each operation.

### Partitioning columns come with an index

If your data is stored in partitions, you already have an index on each partitioning column. Every row in a file has the same partition value, so the engine can build the index from the list of files. It doesn't read any column data to do it.

So the most effective index is often the one you choose when you write the data. Partition by a column that you filter on often and that has few distinct values, such as a date. See [Write to a key-value partitioned Parquet directory](../how-to-guides/data-import-export/parquet-export.md#write-to-a-key-value-partitioned-parquet-directory).

## Process only what changed

When a live table changes, it doesn't tell the tables that depend on it to start over. It sends them a [description of the change](./table-update-model.md#describing-table-updates): which rows were added, removed, modified, or moved, and which columns the modifications touched. This approach is called the [incremental update model](./table-update-model.md). Each operation uses that description to leave out as much as it can:

- [`where`](../reference/table-operations/filter/where.md) tests the new rows. It tests the modified rows again only if the update changed a column that the filter uses.
- [`update`](../reference/table-operations/select/update.md) calculates values for the new rows. It recalculates the modified rows only if the update changed a column that the formula uses.
- An [aggregation](./aggregations.md) adjusts the groups that the changed rows belong to, and leaves the others alone.

If an operation has no changes to report, the steps that depend only on its result don't run. For example, when new rows arrive and none of them pass a filter, the steps after the filter have nothing to do. As a result, the cost of a cycle usually depends on how much changed, not on how large the tables are.

### When a small change causes a lot of work

Sometimes one changed row affects many others. These cases explain many slow update cycles:

- **The right side of a [`natural_join`](../reference/table-operations/join/natural-join.md).** Suppose a million trades match one row in a table of companies. A change to that row marks a million rows in the result as modified. Every later step that uses the changed columns then has to process them.
- **The set table of a [`where_in`](../reference/table-operations/filter/where-in.md).** The set table holds the keys that [`where_in`](../reference/table-operations/filter/where-in.md) filters by. When it gains a key, any row that was filtered out before could now match. The engine has to check those rows again, unless it can find the matches in a [data index](../how-to-guides/data-indexes.md).
- **A [`sort`](../reference/table-operations/sort/sort.md) with rows arriving in the middle of the sorted order.** The engine leaves unused row keys, so a new row usually moves only a few of its neighbors. When many rows arrive in the same region, it has to move many more.

You can often reduce this extra work. In a [`natural_join`](../reference/table-operations/join/natural-join.md), name only the columns you need from the right table, because the [join](../reference/table-operations/join/natural-join.md) ignores changes to the others. If you need a [`sort`](../reference/table-operations/sort/sort.md) only to display the data, do it last, so that no other operation has to process the rows that move.

## Spread the work out, or do it less often

Some work can't be avoided. You can still split it across threads, or do it less often.

### Run work in parallel

The engine uses all available processors by default, in two ways:

- Tables that don't depend on each other update at the same time.
- Some operations split their own work across threads.

A formula or filter is _stateful_ if it depends on the order in which its rows are evaluated, or if it changes something outside itself. A stateful formula or filter can give wrong results when several threads run it at once, so you have to tell the engine to run it serially, one row after another. If two formulas in the same [`update`](../reference/table-operations/select/update.md) use the same outside state, also add a [Barrier](../reference/query-language/types/Barrier.md), which makes one formula finish before the other starts. Both are slower, so avoid stateful formulas and filters where you can. [Parallelizing queries](./query-engine/parallelization.md) explains the rules, and [partitioned tables](../how-to-guides/partitioned-tables.md) let you divide the work yourself.

### Update less often

A dashboard that people read doesn't need to change many times a second. [`snapshot_when`](../reference/table-operations/snapshot/snapshot-when.md) copies a live table on a schedule that you set, and every table that depends only on the copy updates only on that schedule.

Two details decide how much this saves:

- **Only the steps after the [snapshot](../reference/table-operations/snapshot/snapshot-when.md) do less work.** The source table, and everything before it, still updates in every update cycle. Take the snapshot before the expensive steps, not after them.
- **By default, each snapshot replaces every row.** If the table is large and little of it changes between snapshots, this can create more work for the later steps, not less. An [incremental snapshot](../how-to-guides/performance/reduce-update-frequency.md#control-what-each-snapshot-does) passes along only the rows that changed.

See [How to dial down the update frequency of ticking tables](../how-to-guides/performance/reduce-update-frequency.md) for examples.

## Measure, then choose a strategy

The engine makes some of these choices for you. It decides which filters to run first, whether an index is worth using, and when it can return a result that already exists. The rest are yours, and you can base them on measurements instead of guesses. Deephaven's [performance tables](../how-to-guides/performance/performance-tables.md) record the work that each operation does, and which one to open depends on the problem:

- **A query is slow to start.** The [Query Operation Performance Tree Table](../how-to-guides/performance/performance-tables.md#query-operation-performance-tree-table) shows the time that each operation took when it first ran, and how much memory use changed while it ran.
- **A live query falls behind.** The [Update Performance Log](../how-to-guides/performance/performance-tables.md#update-performance-log) shows how much time each operation spends on updates. To see which operations feed a slow one, [draw its ancestors](../how-to-guides/performance/performance-tables.md#update-performance-ancestors-log) as a graph.

Once you've found the slow step, match what you see to a strategy:

| What you see                                                                                                                                                                                  | What to try                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A query on files is slow to start.                                                                                                                                                            | [Filter on partitioning columns first](#skip-data-that-cant-match), and filter before you call [`select`](../reference/table-operations/select/select.md).                                                                                                                                                                           |
| Many queries [filter](../how-to-guides/use-filters.md), [sort](../how-to-guides/sort.md), or [group](../how-to-guides/grouping-data.md) one table by the same key, and each is slow to start. | Add a [data index](#look-up-instead-of-search) to the table they all start from.                                                                                                                                                                                                                                                     |
| Each new column adds a lot of memory.                                                                                                                                                         | Replace [`update`](../reference/table-operations/select/update.md) with [`update_view`](../reference/table-operations/select/update-view.md), or [`select`](../reference/table-operations/select/select.md) with [`view`](../reference/table-operations/select/view.md), for [columns that are rarely read](#share-instead-of-copy). |
| Several operations read a column with a slow formula.                                                                                                                                         | Store the column once with [`update`](../reference/table-operations/select/update.md).                                                                                                                                                                                                                                               |
| A few changed rows make an update cycle slow.                                                                                                                                                 | Look for a [join, sort, or `where_in`](#when-a-small-change-causes-a-lot-of-work) that spreads the change.                                                                                                                                                                                                                           |
| Tables update more often than anyone needs.                                                                                                                                                   | [Take snapshots](#update-less-often) before the expensive steps.                                                                                                                                                                                                                                                                     |

Change one thing, then measure again. An index or a stored column that helps one query can slow down another. [Troubleshoot query performance](./troubleshooting-steps.md) works through slow updates and high memory use step by step.

These strategies build on each other. Sharing row sets lets one index serve many tables. [Filtering](../how-to-guides/use-filters.md) early leaves fewer rows for every later step. On a live table, you save the same work again in every update cycle.

## Related documentation

- [Aggregations in Deephaven](./aggregations.md)
- [Deephaven's design](./deephaven-design.md)
- [Incremental update model](./table-update-model.md)
- [Parallelizing queries](./query-engine/parallelization.md)
- [Troubleshoot query performance](./troubleshooting-steps.md)
- [Create and use partitioned tables](../how-to-guides/partitioned-tables.md)
- [Data indexes](../how-to-guides/data-indexes.md)
- [Exact and relational joins](../how-to-guides/joins-exact-relational.md)
- [Export Deephaven tables to Parquet files](../how-to-guides/data-import-export/parquet-export.md)
- [Filter table data](../how-to-guides/use-filters.md)
- [Group and ungroup data](../how-to-guides/grouping-data.md)
- [How to dial down the update frequency of ticking tables](../how-to-guides/performance/reduce-update-frequency.md)
- [How to use Deephaven's performance tables for system monitoring](../how-to-guides/performance/performance-tables.md)
- [Predicate Pushdown Filtering](../how-to-guides/predicate-pushdown.md)
- [Read Parquet files into Deephaven tables](../how-to-guides/data-import-export/parquet-import.md)
- [Select and create columns](../how-to-guides/use-select-view-update.md)
- [Sort table data](../how-to-guides/sort.md)
- [Barrier](../reference/query-language/types/Barrier.md)
- [`data_index`](../reference/engine/data-index.md)
- [`empty_table`](../reference/table-operations/create/emptyTable.md)
- [`has_data_index`](../reference/engine/has-data-index.md)
- [`join`](../reference/table-operations/join/join.md)
- [`natural_join`](../reference/table-operations/join/natural-join.md)
- [`select`](../reference/table-operations/select/select.md)
- [`snapshot_when`](../reference/table-operations/snapshot/snapshot-when.md)
- [`sort`](../reference/table-operations/sort/sort.md)
- [`update`](../reference/table-operations/select/update.md)
- [`update_view`](../reference/table-operations/select/update-view.md)
- [`view`](../reference/table-operations/select/view.md)
- [`where`](../reference/table-operations/filter/where.md)
- [`where_in`](../reference/table-operations/filter/where-in.md)
- [`deephaven.experimental.data_index`](/core/pydoc/code/deephaven.experimental.data_index.html)
