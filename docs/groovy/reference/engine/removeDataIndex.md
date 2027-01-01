---
title: removeDataIndex
---

`removeDataIndex` stops keeping a table's [data index](../../how-to-guides/data-indexes.md) for the given key column(s). A [data index](../../how-to-guides/data-indexes.md) maps each key value to the rows that contain it, and many [table operations](../../how-to-guides/data-indexes.md#usage-in-queries) can use one if it is present.

[`getOrCreateDataIndex`](./getOrCreateDataIndex.md) keeps each index it returns for the table passed to it. `removeDataIndex` reverses this for one table. It also removes an index that no table keeps, such as one that an operation created for its own use.

`removeDataIndex` is a static method of the [`io.deephaven.engine.table.impl.indexer.DataIndexer`](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html) class. Import it with `import static io.deephaven.engine.table.impl.indexer.DataIndexer.removeDataIndex`, as the examples below show.

## When to use

Use `removeDataIndex` when a table no longer needs an index that [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) kept for it.

## Syntax

```groovy syntax
result = removeDataIndex(someTable, "KeyColumn1")
result = removeDataIndex(someTable, "KeyColumn1", "KeyColumn2")
result = removeDataIndex(someTable, ["KeyColumn1", "KeyColumn2"])
```

## Parameters

<ParamTable>
<Param name="table" type="Table">
The table for which to stop keeping the index.
</Param>
<Param name="keyColumnNames" type="String...">
The names of the index's key column(s).
</Param>
<Param name="keyColumnNames" type="Collection<String>">
The names of the index's key column(s), as a collection such as a Groovy list.
</Param>
</ParamTable>

## Returns

`true` if the table had a [`DataIndex`](/core/javadoc/io/deephaven/engine/table/DataIndex.html) for the key column(s) that was still valid and [live](./getDataIndex.md#how-long-the-index-is-kept), and the call either stopped keeping that index for the table or removed it. This happens in two cases:

- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) kept the index for the table. The table no longer keeps it.
- No table kept the index. The call removes it.

Otherwise, `false`. For example, `removeDataIndex` returns `false` in these cases:

- The table has no index for the key column(s).
- The index is kept only for other tables that share the table's [row set](../../conceptual/table-update-model.md#describing-table-updates), such as the result of [`update`](../table-operations/select/update.md) or [`view`](../table-operations/select/view.md) on the table.

A `true` result does not always mean that operations stop finding the index. See [When an index is removed](#when-an-index-is-removed).

If the table has not yet assembled its rows from its source, such as a [Parquet table](../../how-to-guides/data-import-export/parquet-import.md) that no operation has read from yet, `removeDataIndex` returns `false` without checking the key columns. Otherwise, it throws an exception in these cases:

- `IllegalArgumentException`: The index is one that the table's source provides, such as an index [saved with a Parquet table](../../how-to-guides/data-indexes.md#persist-data-indexes-with-parquet) or the index Deephaven creates for a [partitioning column](../../how-to-guides/data-indexes.md#partitioning-columns-as-data-indexes).
- [`NoSuchColumnException`](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html): A key column does not exist, and the table is [set up for indexing](./getDataIndex.md#returns). For a table that is not, `removeDataIndex` returns `false`.

## When an index is removed

[Data indexes](../../how-to-guides/data-indexes.md) belong to a table's [row set](../../conceptual/table-update-model.md#describing-table-updates). Some derived tables, such as the results of [`update`](../table-operations/select/update.md) and [`view`](../table-operations/select/view.md), share their parent's [row set](../../conceptual/table-update-model.md#describing-table-updates). Each of these tables finds the same index while it still has the index's key columns, unchanged.

`removeDataIndex` removes the index only when no table that shares the [row set](../../conceptual/table-update-model.md#describing-table-updates) still keeps it. Until then, every such table still finds the index, including the table passed to `removeDataIndex`.

Once an index is removed:

- Operations no longer find it, and [`getOrCreateDataIndex`](./getOrCreateDataIndex.md) creates a new one.
- Operations that already use the removed index continue to use it.
- On a [static](../../conceptual/table-types.md#static-tables) table, the removed index is reclaimed once nothing else references it.
- On a [refreshing](../../conceptual/table-types.md) table, the removed index can keep its backing [`table`](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html#table()) of keys and [row sets](../../conceptual/table-update-model.md#describing-table-updates) up to date until every [liveness scope](../../conceptual/liveness-scope-concept.md) and table operation that manages it releases it. To control when a refreshing index stops updating, create it inside a [`LivenessScope`](./LivenessScope.md).

## Examples

The following example creates an index on `Key`, removes it, and then tries to remove it again. The second call returns `false` because the table no longer has an index on `Key`.

```groovy order=:log,source
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.hasDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.removeDataIndex

source = emptyTable(10).update("Key = i % 3", "Value = i")

getOrCreateDataIndex(source, "Key")
println "Index exists: ${hasDataIndex(source, "Key")}"

println "Removed: ${removeDataIndex(source, "Key")}"
println "Index exists after removal: ${hasDataIndex(source, "Key")}"
println "Removed again: ${removeDataIndex(source, "Key")}"
```

The following example keeps an index on `Key` for both `source` and `derived`. Because `derived` is the result of [`update`](../table-operations/select/update.md) on `source`, the two tables share a [row set](../../conceptual/table-update-model.md#describing-table-updates). Removing the index for `derived` before `derived` keeps it returns `false`. Removing the index for `source` returns `true`. However, `source` still finds the index because the index is still kept for `derived`. Once the index is removed for `derived` too, neither table finds it.

```groovy order=:log,source,derived
import static io.deephaven.engine.table.impl.indexer.DataIndexer.getOrCreateDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.hasDataIndex
import static io.deephaven.engine.table.impl.indexer.DataIndexer.removeDataIndex

source = emptyTable(10).update("Key = i % 3", "Value = i")
derived = source.update("Doubled = Value * 2")

getOrCreateDataIndex(source, "Key")
println "Removed for derived before keeping it: ${removeDataIndex(derived, "Key")}"
getOrCreateDataIndex(derived, "Key")

println "Removed for source: ${removeDataIndex(source, "Key")}"
println "Source still has index: ${hasDataIndex(source, "Key")}"

println "Removed for derived: ${removeDataIndex(derived, "Key")}"
println "Source has index after both removals: ${hasDataIndex(source, "Key")}"
println "Derived has index after both removals: ${hasDataIndex(derived, "Key")}"
```

## Related documentation

- [Liveness scopes](../../conceptual/liveness-scope-concept.md)
- [Table types](../../conceptual/table-types.md)
- [Incremental update model](../../conceptual/table-update-model.md)
- [Data indexes](../../how-to-guides/data-indexes.md)
- [`emptyTable`](../table-operations/create/emptyTable.md)
- [`getDataIndex`](./getDataIndex.md)
- [`getOrCreateDataIndex`](./getOrCreateDataIndex.md)
- [`hasDataIndex`](./hasDataIndex.md)
- [`LivenessScope`](./LivenessScope.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`BasicDataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/BasicDataIndex.html)
- [`DataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/DataIndex.html)
- [`DataIndexer` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html)
- [`LivenessScope` Javadoc](/core/javadoc/io/deephaven/engine/liveness/LivenessScope.html)
- [`NoSuchColumnException` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
- [`removeDataIndex` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/indexer/DataIndexer.html#removeDataIndex(io.deephaven.engine.table.Table,java.lang.String...))
