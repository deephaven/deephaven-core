---
title: getDataIndex
---

`getDataIndex` retrieves an existing [data index](../../how-to-guides/data-indexes.md) for a table and key column(s), or returns `null` if none exists. It never creates an index. To create one, use [`getOrCreateDataIndex`](./getOrCreateDataIndex.md).

`getDataIndex` is a static method of the [`io.deephaven.engine.table.impl.indexer.DataIndexer`](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html) class. Import it with `import static io.deephaven.engine.table.impl.indexer.DataIndexer.getDataIndex`, as the examples below show.

## Syntax

```groovy syntax
index = getDataIndex(someTable, "KeyColumn1")
index = getDataIndex(someTable, "KeyColumn1", "KeyColumn2")
index = getDataIndex(someTable, ["KeyColumn1", "KeyColumn2"])
```

## Parameters

<ParamTable>
<Param name="table" type="Table">
The table from which to retrieve the data index.
</Param>
<Param name="keyColumnNames" type="String...">
The name(s) of the key column(s) defining the index (varargs).
</Param>
<Param name="keyColumnNames" type="Collection<String>">
The name(s) of the key column(s) defining the index, as a collection such as a Groovy list.
</Param>
</ParamTable>

## Returns

The [`DataIndex`](/core/javadoc/io/deephaven/engine/table/DataIndex.html) whose key columns are exactly the given columns. The order of the names does not matter. `getDataIndex` matches each name to the table's column itself, not to the name the index was created with. For example, after [`renameColumns`](../table-operations/select/rename-columns.md), calling `getDataIndex` on the renamed table with the new name finds the index created before the rename. That index's [`keyColumnNames`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#keyColumnNames()) method still reports the original name.

`getDataIndex` returns `null` in any of these cases:

- No such index exists.
- The table has an index on these key columns, but the index can no longer be used. For example, some of the Parquet files behind the table are missing their [saved index](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), or the index's backing table failed during an update.
- The index is [refreshing](../../conceptual/table-types.md) and is no longer [live](#how-long-the-index-is-kept).
- The index is [refreshing](../../conceptual/table-types.md) and [already computed](#when-the-index-is-computed), and the calling code runs on an [update graph thread](../../conceptual/periodic-update-graph-configuration.md#updatethreads) before the index finishes updating for the current update cycle. Code inside a [table listener](../../how-to-guides/table-listeners-groovy.md) runs on such a thread.
- No key column names are given.
- A key column does not exist in the table, and the table is not yet set up for indexing, as described below.

If a key column does not exist and the table is set up for indexing, `getDataIndex` throws a [`NoSuchColumnException`](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html).

A table is set up for indexing when its [row set](../../conceptual/table-update-model.md#describing-table-updates) has a [`DataIndexer`](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html), which holds the indexes for that row set. Tables that share a row set, such as a table and the result of [`update`](../table-operations/select/update.md) or [`view`](../table-operations/select/view.md) on it, are set up for indexing together. A table is set up for indexing once any of these has happened to it or to a table that shares its row set:

- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) was called with at least one key column, even if the call then failed because a column is missing.
- The table was [written to Parquet with index columns](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet).
- The table was replayed with [`replayGrouped`](../table-operations/create/Replayer.md) or [`replayGroupedLastBy`](../table-operations/create/Replayer.md).
- The table's source provides an index. A [partitioned Parquet table](../../how-to-guides/data-import-export/parquet-import.md#read-partitioned-parquet-directories) has an [index on each partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes), and a [static](../../conceptual/table-types.md#static-tables) Parquet table has the [indexes saved in its files](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet).

## How long the index is kept

`getDataIndex` finds an index while at least one table that shares the table's [row set](../../conceptual/table-update-model.md#describing-table-updates) keeps it:

- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) keeps each index it returns, so `getDataIndex` finds that index even when no variable refers to it.
- An index that the table's source provides, such as an index on a partitioning column or one [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), is always kept. [`removeDataIndex`](./removeDataIndex.md) cannot remove it.
- [`removeDataIndex`](./removeDataIndex.md) stops keeping an index for one table. Once no table that shares the row set keeps it, `getDataIndex` no longer finds it. See [When an index is removed](./removeDataIndex.md#when-an-index-is-removed).

Some operations, such as [writing a table to Parquet with index columns](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), create an index without keeping it. `getDataIndex` can return such an index until it is garbage collected. To keep it, call [`getOrCreateDataIndex`](./getOrCreateDataIndex.md).

A [refreshing](../../conceptual/table-types.md) index is found only while it is also [live](../../conceptual/liveness-scope-concept.md). The innermost open [liveness scope](../../conceptual/liveness-scope-concept.md) manages each refreshing index that `getDataIndex` returns. The index keeps updating until every liveness manager that manages it releases it. Liveness managers include liveness scopes and the table operations that use the index.

For how long a kept index lasts on static and refreshing tables, and when derived tables that share the [row set](../../conceptual/table-update-model.md#describing-table-updates) can find it, see [How long the index is kept in `getOrCreateDataIndex`](./getOrCreateDataIndex.md#how-long-the-index-is-kept).

## When the index is computed

An [uncoalesced](../community-questions/custom-data-sources.md#coalesced-vs-uncoalesced-tables) table, such as a [Parquet table](../../how-to-guides/data-import-export/parquet-import.md) that no operation has used yet, has not yet built its row set from its source. `getDataIndex` coalesces the table before it looks for an index, even when it then finds none. Coalescing finds the table's files and builds its row set, but it does not read column data.

An index that [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) created is already computed. An index that the table's source provides, such as an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), might not be computed yet when `getDataIndex` returns it. Deephaven computes it the first time an operation needs it or code calls the index's [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) method.

To learn when table operations compute and use an index, see [How table operations use a data index](./getOrCreateDataIndex.md#how-table-operations-use-a-data-index).

## Examples

The following example shows that `getDataIndex` returns `null`, and [`hasDataIndex`](./hasDataIndex.md) returns `false`, until [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) creates an index. After that, `getDataIndex` returns that same index.

```groovy order=:log
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.hasDataIndex

// Create a source table
def sourceTable = emptyTable(100).update(
    "Key1 = (int)i % 10",
    "Value = i"
)

// Attempt to get an index on Key1
def indexKey1NoCreate = getDataIndex(sourceTable, "Key1") // Retrieve only if it exists
println "Index on Key1 (no create): ${indexKey1NoCreate}"  // Output: null
println "Has index on Key1 after attempt: ${hasDataIndex(sourceTable, "Key1")}" // Output: false

// Now, explicitly create an index on Key1
def actualIndexKey1 = getOrCreateDataIndex(sourceTable, "Key1")

// Attempt to get the index on Key1 again
def indexKey1Exists = getDataIndex(sourceTable, "Key1") // Retrieve only if it exists
println "Index on Key1 (exists): ${indexKey1Exists}"  // Output: (DataIndex object)
println "Is indexKey1Exists the same as actualIndexKey1? ${indexKey1Exists == actualIndexKey1}" // Output: true
```

The following example creates an index on two key columns, then retrieves it with a Groovy list that names the columns in a different order. A lookup on only one of the two columns returns `null`, because `getDataIndex` matches the exact set of key columns.

```groovy order=:log
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex

// Create a source table
def sourceTable2 = emptyTable(50).update(
    "Symbol = \"SYM\" + (int)(i % 3)",
    "Exchange = \"EX\" + (int)(i % 2)",
    "Price = i * 1.1"
)

// Create an index on Symbol and Exchange, and save it to compare with later lookups
def indexSymbolExchange = getOrCreateDataIndex(sourceTable2, "Symbol", "Exchange")

// Retrieve the index with the Collection overload, listing the columns in a different order
def retrieved = getDataIndex(sourceTable2, ["Exchange", "Symbol"])
println "Same index? ${retrieved == indexSymbolExchange}" // Output: true

// No index exists on Symbol alone
println "Index on Symbol: ${getDataIndex(sourceTable2, "Symbol")}" // Output: null
```

## Related documentation

- [Incremental update model](../../conceptual/table-update-model.md)
- [Liveness scope concept](../../conceptual/liveness-scope-concept.md)
- [Periodic Update Graph](../../conceptual/periodic-update-graph-configuration.md)
- [Table types](../../conceptual/table-types.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [Listen to ticking tables](../../how-to-guides/table-listeners-groovy.md)
- [Read Parquet files into Deephaven tables](../../how-to-guides/data-import-export/parquet-import.md)
- [Custom data sources](../community-questions/custom-data-sources.md)
- [`emptyTable`](../table-operations/create/emptyTable.md)
- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md)
- [`hasDataIndex`](./hasDataIndex.md)
- [`removeDataIndex`](./removeDataIndex.md)
- [`renameColumns`](../table-operations/select/rename-columns.md)
- [`Replayer`](../table-operations/create/Replayer.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`BasicDataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html)
- [`DataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/DataIndex.html)
- [`DataIndexer` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html)
- [`NoSuchColumnException` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
