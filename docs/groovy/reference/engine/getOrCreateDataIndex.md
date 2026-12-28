---
title: getOrCreateDataIndex
---

A [data index](../../how-to-guides/data-indexes.md) maps each key value in a table to the rows that contain it. The engine can use an index to locate data by key faster, so some table operations perform better when one is present. `getOrCreateDataIndex` returns the data index for a given table and key column(s). If no usable index exists, it creates one.

To look up an index without creating one, use [`getDataIndex`](./getDataIndex.md), whose [Returns](./getDataIndex.md#returns) section lists when an existing index cannot be used. To check only whether an index exists, use [`hasDataIndex`](./hasDataIndex.md). To stop keeping an index for a table, use [`removeDataIndex`](./removeDataIndex.md).

`getOrCreateDataIndex` is a static method of the [`io.deephaven.engine.table.impl.indexer.DataIndexer`](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html) class. Import it with `import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex`, as the example below shows.

## Syntax

```groovy syntax
index = getOrCreateDataIndex(someTable, "KeyColumn1")
index = getOrCreateDataIndex(someTable, "KeyColumn1", "KeyColumn2")
index = getOrCreateDataIndex(someTable, ["KeyColumn1", "KeyColumn2"])
```

## Parameters

<ParamTable>
<Param name="table" type="Table">
The table from which to retrieve or create the data index.
</Param>
<Param name="keyColumnNames" type="String...">
The names of one or more key columns that define the index.
</Param>
<Param name="keyColumnNames" type="Collection<String>">
A collection of key column names that define the index, such as a Groovy list.
</Param>
</ParamTable>

## Returns

Returns the existing or newly created [`DataIndex`](/core/javadoc/io/deephaven/engine/table/DataIndex.html) whose key columns are exactly the given key columns, in any order.

`getOrCreateDataIndex` identifies a key column by its data, not its name. For example, after [`renameColumns`](../table-operations/select/rename-columns.md), `getOrCreateDataIndex` on the new name can return the index created before the rename. That index's [`keyColumnNames`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#keyColumnNames()) method still reports the original name.

The methods of the returned [`DataIndex`](/core/javadoc/io/deephaven/engine/table/DataIndex.html) include:

- [`keyColumnNames`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#keyColumnNames()): the names of the indexed key columns.
- [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()): the index's backing table, with one row for each unique key. It holds the key columns and a `dh_row_set` column with the row keys of the source rows that contain that key.

`getOrCreateDataIndex` throws an `IllegalArgumentException` if no key column names are given, and a [`NoSuchColumnException`](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html) if a key column does not exist.

## How long the index is kept

`getOrCreateDataIndex` keeps each index it returns for the table passed to it, so other operations can use the index without a reference to the returned [`DataIndex`](/core/javadoc/io/deephaven/engine/table/DataIndex.html). [`removeDataIndex`](./removeDataIndex.md) stops keeping an index for the table passed to it. How long a kept index lasts depends on the table:

- On a [static](../../conceptual/table-types.md#static-tables) table, the index lasts as long as any table that keeps it is in use.
- On a [refreshing](../../conceptual/table-types.md) table, the innermost open [liveness scope](../../conceptual/liveness-scope-concept.md) manages the returned index. The index and its backing [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) update as the table ticks, until every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages the index releases it. To control when the index stops updating, create it inside a [`LivenessScope`](./LivenessScope.md).

Some derived tables, such as the results of [`update`](../table-operations/select/update.md) and [`view`](../table-operations/select/view.md), share their parent's [row set](../../conceptual/table-update-model.md#describing-table-updates). An operation on any table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates) can find an index that `getOrCreateDataIndex` created while both of these hold:

- The table still has the index's key columns, unchanged.
- The index is still kept for at least one table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates).

An index that the table's source provides, such as a [partitioning-column index](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes) or an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), lasts as long as the table. Operations find it whether or not `getOrCreateDataIndex` returned it, and [`removeDataIndex`](./removeDataIndex.md) throws an `IllegalArgumentException` for it.

If a derived table replaces a key column, for example with [`update("X = X * 2")`](../table-operations/select/update.md), operations on that table cannot find the index on that column. See [Data index inheritance](../../how-to-guides/data-indexes.md#data-index-inheritance) for which derived tables inherit an index.

## How table operations use a data index

Table operations do not take a [data index](../../how-to-guides/data-indexes.md) as an argument. An operation that can use an index finds it on the table. The [Data indexes guide](../../how-to-guides/data-indexes.md#usage-in-queries) lists every operation that can use an index.

Computing an index builds its backing [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) of unique keys and their row keys. [`where`](../table-operations/filter/where.md) uses a table-level index only after the index is computed, and never computes one itself. It can still use the index saved in each Parquet file directly. See [Persist data indexes with Parquet](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) in the Data indexes guide. The time at which an index is computed depends on where the index comes from:

- When the table's source does not provide the index, `getOrCreateDataIndex` computes the index before it returns, unless the index is already computed. Operations can use the index right away. The call includes the time to compute the index.
- When the table's source provides the index, the index on a [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes) is already computed. Any other index that the source provides — such as an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) — is computed the first time a join, sort, aggregation, or [`whereIn`](../table-operations/filter/where-in.md) needs it, or when code calls its [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) method.

Which index an operation can use depends on its key columns:

- [Joins that can use an index](../../how-to-guides/data-indexes.md#join), [aggregations](../../how-to-guides/data-indexes.md#aggregate), and [`selectDistinct`](../table-operations/select/select-distinct.md) need an index whose key columns exactly match theirs. So do [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md), [`partitionedAggBy`](../table-operations/group-and-aggregate/partitionedAggBy.md), [`updateBy`](../table-operations/update-by-operations/updateBy.md), [`rollup`](../table-operations/create/rollup.md), and [`tree`](../table-operations/create/tree.md), which group rows the same way as an [aggregation](../../conceptual/aggregations.md). For [as-of joins](../../how-to-guides/joins-timeseries-range.md), such as [`aj`](../table-operations/join/aj.md) and [`raj`](../table-operations/join/raj.md), and for [`rangeJoin`](../table-operations/join/range-join.md), the index must match the join's exact-match columns.
- [`where`](../table-operations/filter/where.md) can use an index whose key columns include the filtered columns. For example, an index on `X` and `Y` can speed up a [`where`](../table-operations/filter/where.md) filter on `X`.
- [`whereIn`](../table-operations/filter/where-in.md) and [`whereNotIn`](../table-operations/filter/where-not-in.md) can use an index on all or some of their key columns in the table being filtered, and an index on exactly the key columns of the filter table.
- A [sort](../table-operations/sort/sort.md) can use an index on all of its sort columns, or an index on its leading sort columns.

[`where`](../table-operations/filter/where.md) skips the index for some filter types. [`where`](../table-operations/filter/where.md), [`whereIn`](../table-operations/filter/where-in.md), [`whereNotIn`](../table-operations/filter/where-not-in.md), and [sorts](../table-operations/sort/sort.md) also skip the index when each key value covers too few rows. See the [Data indexes guide](../../how-to-guides/data-indexes.md#performance).

## Examples

The following example creates single-column and multi-column [data indexes](../../how-to-guides/data-indexes.md) on a table and uses [`hasDataIndex`](./hasDataIndex.md) to confirm that each one exists. It also calls each index's [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) method to show the index's contents.

```groovy order=indexCategoryTable,indexCategoryGroupTable,sourceTable,:log
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.hasDataIndex

// Create a source table
sourceTable = emptyTable(100).update(
    "Category = \"Cat\" + (int)(i % 4)",
    "Group = (int)(i % 3)"
)

// Check if an index exists on Category (it doesn't yet)
println "Has index on Category BEFORE: ${hasDataIndex(sourceTable, "Category")}"  // Output: false

// Get or create an index on Category
indexCategory = getOrCreateDataIndex(sourceTable, "Category")
println "Index on Category: ${indexCategory}"  // Output: (DataIndex object)

// Check if an index exists on Category (it does now)
println "Has index on Category AFTER: ${hasDataIndex(sourceTable, "Category")}"  // Output: true

// Show the index's contents: one row per Category value, with the rows that contain it
indexCategoryTable = indexCategory.table()

// Get or create an index on Category and Group
indexCategoryGroup = getOrCreateDataIndex(sourceTable, "Category", "Group")
println "Index on Category, Group: ${indexCategoryGroup}"  // Output: (DataIndex object)
println "Has index on Category, Group: ${hasDataIndex(sourceTable, "Category", "Group")}" // Output: true

// Show the multi-column index's contents: one row per unique Category and Group combination
indexCategoryGroupTable = indexCategoryGroup.table()
```

`indexCategoryTable` has one row for each of the four `Category` values. Its `dh_row_set` column holds the row keys of the `sourceTable` rows that contain that value. `indexCategoryGroupTable` has one row for each unique combination of `Category` and `Group`.

## Related documentation

- [Aggregations](../../conceptual/aggregations.md)
- [Incremental update model](../../conceptual/table-update-model.md)
- [Liveness scope concept](../../conceptual/liveness-scope-concept.md)
- [Table types](../../conceptual/table-types.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [Inexact, time-series, and range joins](../../how-to-guides/joins-timeseries-range.md)
- [`aj`](../table-operations/join/aj.md)
- [`emptyTable`](../table-operations/create/emptyTable.md)
- [`getDataIndex`](./getDataIndex.md)
- [`hasDataIndex`](./hasDataIndex.md)
- [`LivenessScope`](./LivenessScope.md)
- [`partitionBy`](../table-operations/group-and-aggregate/partitionBy.md)
- [`partitionedAggBy`](../table-operations/group-and-aggregate/partitionedAggBy.md)
- [`raj`](../table-operations/join/raj.md)
- [`rangeJoin`](../table-operations/join/range-join.md)
- [`removeDataIndex`](./removeDataIndex.md)
- [`renameColumns`](../table-operations/select/rename-columns.md)
- [`rollup`](../table-operations/create/rollup.md)
- [`selectDistinct`](../table-operations/select/select-distinct.md)
- [`sort`](../table-operations/sort/sort.md)
- [`tree`](../table-operations/create/tree.md)
- [`update`](../table-operations/select/update.md)
- [`updateBy`](../table-operations/update-by-operations/updateBy.md)
- [`view`](../table-operations/select/view.md)
- [`where`](../table-operations/filter/where.md)
- [`whereIn`](../table-operations/filter/where-in.md)
- [`whereNotIn`](../table-operations/filter/where-not-in.md)
- [`BasicDataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html)
- [`DataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/DataIndex.html)
- [`DataIndexer` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html)
- [`NoSuchColumnException` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
