---
title: hasDataIndex
---

`hasDataIndex` checks if a table has a [data index](../../how-to-guides/data-indexes.md) for the given key column(s). A data index maps each key value to the rows that contain it, and many table operations can use one if it is present. To retrieve the index itself, use [`getDataIndex`](./getDataIndex.md).

`hasDataIndex` is a static method of the [`io.deephaven.engine.table.impl.indexer.DataIndexer`](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html) class. Import it with `import static`.

## Syntax

```groovy syntax
result = hasDataIndex(someTable, "KeyColumn1")
result = hasDataIndex(someTable, "KeyColumn1", "KeyColumn2")
result = hasDataIndex(someTable, ["KeyColumn1", "KeyColumn2"] as String[])
result = hasDataIndex(someTable, ["KeyColumn1", "KeyColumn2"])
```

## Parameters

<ParamTable>
<Param name="table" type="Table">
The table to check for an existing [data index](../../how-to-guides/data-indexes.md).
</Param>
<Param name="keyColumnNames" type="String...">
The name(s) of the key column(s) to check. This parameter also accepts a `String[]` array.
</Param>
<Param name="keyColumnNames" type="Collection<String>">
The name(s) of the key column(s) to check, as a collection such as a Groovy list.
</Param>
</ParamTable>

## Returns

Returns `true` if the table has a [data index](../../how-to-guides/data-indexes.md) whose key columns are exactly `keyColumnNames`, in any order, and that index is still valid and [live](./getDataIndex.md#how-long-the-index-is-kept); `false` otherwise, including when no key column names are given. Inside a [table listener](../../how-to-guides/table-listeners-groovy.md), the result can be `true` even though [`getDataIndex`](./getDataIndex.md#returns) returns `null`, because the index has not finished updating for the current update cycle.

A table can have a data index that [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) did not create for it. Deephaven creates one for each [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes), registers [indexes saved with Parquet files](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet), and some derived tables [inherit their parent's indexes](../../how-to-guides/data-indexes.md#data-index-inheritance).

`hasDataIndex` throws a [`NoSuchColumnException`](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html) if a key column does not exist in the table. This does not apply to a table that is not yet [set up for indexing](./getDataIndex.md#returns). For such a table, `hasDataIndex` returns `false` instead, even when a column name is misspelled.

The result describes the table at the time of the call. A later call for the same key column(s) can return `false` in these cases:

- [`removeDataIndex`](./removeDataIndex.md) removed the index.
- On a [refreshing](../../conceptual/table-types.md) table, the index's backing table failed during an update.
- On a refreshing table, every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages the index released it.
- On a [static](../../conceptual/table-types.md) table, the index was kept only for other tables that share this table's [row set](../../conceptual/table-update-model.md#describing-table-updates), and none of those tables is still in use.

## Examples

The following example uses [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) to create an index on `Key1` and then checks three sets of key columns. Only the check for `Key1` returns `true`. The check for `Key2` alone and the check for `Key1` and `Key2` together both return `false`, because `hasDataIndex` looks only for an index whose key columns are exactly the given columns.

```groovy order=:log,source
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.hasDataIndex

source = emptyTable(10).update("Key1 = i % 3", "Key2 = i % 2", "Value = i")

getOrCreateDataIndex(source, "Key1")

hasIndexOnKey1 = hasDataIndex(source, "Key1")
println "Index exists on Key1: ${hasIndexOnKey1}"  // Output: true

hasIndexOnKey2 = hasDataIndex(source, "Key2")
println "Index exists on Key2: ${hasIndexOnKey2}"  // Output: false

hasIndexOnKey1Key2 = hasDataIndex(source, "Key1", "Key2")
println "Index exists on Key1, Key2: ${hasIndexOnKey1Key2}" // Output: false
```

## Related documentation

- [Incremental update model](../../conceptual/table-update-model.md)
- [Liveness scopes](../../conceptual/liveness-scope-concept.md)
- [Table types](../../conceptual/table-types.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [Listen to ticking tables](../../how-to-guides/table-listeners-groovy.md)
- [`emptyTable`](../table-operations/create/emptyTable.md)
- [`getDataIndex`](./getDataIndex.md)
- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md)
- [`removeDataIndex`](./removeDataIndex.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`DataIndexer` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html)
- [`NoSuchColumnException` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
