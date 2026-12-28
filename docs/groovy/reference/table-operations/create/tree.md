---
title: tree
---

The Deephaven `tree` method creates a [tree table](../../../how-to-guides/tree-table.md) from a source table given an ID column name and parent column name.

Rows whose parent is null are the top-level rows of the tree. A row whose parent is not null and does not match the ID of any row in the table is an orphan. Orphans and their descendants do not appear in the tree. To include them, pass the source table to [`TreeTable.promoteOrphans`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#promoteOrphans(io.deephaven.engine.table.Table,java.lang.String,java.lang.String)) and call `tree` on the result.

`tree` does not support a [blink table](../../../conceptual/table-types.md#specialization-3-blink) source and throws an error if given one. To build a tree from a [blink table](../../../conceptual/table-types.md#specialization-3-blink), first convert it to an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only) with [`blinkToAppendOnly`](./blink-to-append-only.md).

## Syntax

```groovy syntax
import io.deephaven.engine.table.hierarchical.TreeTable

resultNoOrphans = source.tree(idColumn, parentColumn)
resultWithOrphans = TreeTable.promoteOrphans(source, idColumn, parentColumn).tree(idColumn, parentColumn)
```

## Parameters

<ParamTable>
<Param name="idColumn" type="String">

The name of the ID column. Each ID must be unique. If the source table has a duplicate ID, `tree` throws an error. If a [ticking](../../../conceptual/table-update-model.md) source table gains a duplicate ID later, the server logs an error and the [tree table](../../../how-to-guides/tree-table.md) can no longer update correctly.

</Param>
<Param name="parentColumn" type="String">

The name of the parent column. It must have the same type as the ID column.

</Param>
</ParamTable>

## Returns

A [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html).

## Methods

### Static

The [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) interface has the following static method:

- [`promoteOrphans(source, idColumn, parentColumn)`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#promoteOrphans(io.deephaven.engine.table.Table,java.lang.String,java.lang.String)) - Return a table derived from `source` in which the parent of every orphan is null. Calling `tree` on that table makes the orphans top-level rows.

### Instance

Each node of a [tree table](../../../how-to-guides/tree-table.md) is a table that holds the children of one row. The root node holds the top-level rows. A snapshot is the data that a client, such as the web UI, reads from the [tree table](../../../how-to-guides/tree-table.md) for the rows it has expanded.

A [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) inherits the methods of [`HierarchicalTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/HierarchicalTable.html), such as [`getSource`](/core/javadoc/io/deephaven/engine/table/hierarchical/HierarchicalTable.html#getSource()) and [`getRoot`](/core/javadoc/io/deephaven/engine/table/hierarchical/HierarchicalTable.html#getRoot()). It also has the following instance methods:

- [`getIdentifierColumn`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#getIdentifierColumn()) - Get the identifier column used to create the [tree table](../../../how-to-guides/tree-table.md), as a [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html).
- [`getNodeDefinition`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#getNodeDefinition()) - Get the [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) of the node tables that clients read in snapshots. It leaves out the internal columns that organize the tree and the row-depth and row-expanded columns, and it includes any formatting columns that recorded node operations add.
- [`getParentIdentifierColumn`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#getParentIdentifierColumn()) - Get the parent identifier column used to create the [tree table](../../../how-to-guides/tree-table.md), as a [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html).
- [`makeNodeOperationsRecorder`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#makeNodeOperationsRecorder()) - Create a [`TreeTable.NodeOperationsRecorder`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.NodeOperationsRecorder.html), which records formatting, [sorts](../sort/sort.md), and [filters](../filter/where.md) to apply to each node when a client requests a snapshot. A recorded [filter](../filter/where.md) runs on each node separately and does not keep the ancestors of matching rows.
- [`rebase(newSource)`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#rebase(io.deephaven.engine.table.Table)) - Create a new [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) based on `newSource`. The new [tree table](../../../how-to-guides/tree-table.md) keeps this [tree table](../../../how-to-guides/tree-table.md)'s identifier column, parent column, node filter columns, and node operations. Node filter columns come from [`withNodeFilterColumns`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withNodeFilterColumns(java.util.Collection)), and node operations come from [`withNodeOperations`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withNodeOperations(io.deephaven.engine.table.hierarchical.TreeTable.NodeOperationsRecorder)). `newSource` must have the same table definition as the source of this [tree table](../../../how-to-guides/tree-table.md).
- [`withFilter`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withFilter(io.deephaven.api.filter.Filter)) - Create a new [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) with the specified [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) applied to its columns. Each condition of the filter runs in one of two ways:
  - A condition that uses only columns designated with [`withNodeFilterColumns`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withNodeFilterColumns(java.util.Collection)) runs on each node. It does not keep the ancestors of matching rows.
  - Any other condition keeps the rows that match and every ancestor of each match, but not the descendants of a match.

  The filter cannot use [built-in variables](../../../how-to-guides/built-in-variables.md) such as `i` or [column array variables](../../../how-to-guides/work-with-arrays.md#using-the-underscore-operator). Apply such a [filter](../filter/where.md) to the source table before calling `tree`.
- [`withNodeFilterColumns`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withNodeFilterColumns(java.util.Collection)) - Create a new [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) with the given `Collection` of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects designated for node-level filtering, in addition to any columns already designated. Filter conditions that use only these columns run on each node. Node-level filtering is expected to be much faster than [filtering](../filter/where.md) the source table and rebuilding the tree, but node-level filters do not keep the ancestors of matching rows.
- [`withNodeOperations`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#withNodeOperations(io.deephaven.engine.table.hierarchical.TreeTable.NodeOperationsRecorder)) - Create a new [`TreeTable`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html) that applies the [recorded operations](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.NodeOperationsRecorder.html) to nodes when a client requests a snapshot. The recorder must come from [`makeNodeOperationsRecorder`](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html#makeNodeOperationsRecorder()) on the same tree table.

## Transport compression

To let the server compress a [tree table](../../../how-to-guides/tree-table.md)'s [Barrage](../../../conceptual/what-is-barrage.md) snapshots and subscriptions, call [`TransportCompressionAttribute.withCompression`](/core/javadoc/io/deephaven/extensions/barrage/TransportCompressionAttribute.html). Pass the [tree table](../../../how-to-guides/tree-table.md), followed by the names of the compression types to allow, most preferred first. `TransportCompressionAttribute` is in the `io.deephaven.extensions.barrage` package. The server ignores the source table's compression setting.

To return to the server's default compression types, pass the [tree table](../../../how-to-guides/tree-table.md) to [`TransportCompressionAttribute.resetCompression`](/core/javadoc/io/deephaven/extensions/barrage/TransportCompressionAttribute.html). If the server has no default compression types, it does not compress the [tree table](../../../how-to-guides/tree-table.md). See [Compress Barrage data](../../../how-to-guides/performance/barrage-performance.md#compress-barrage-data).

## Examples

The following example creates a [tree table](../../../how-to-guides/tree-table.md) from a static table.

```groovy order=result,source
source = emptyTable(100).updateView("ID = i", "Parent = i == 0 ? NULL_INT : (int)(i / 4)")

result = source.tree("ID", "Parent")
```

The following example creates a [tree table](../../../how-to-guides/tree-table.md) from a real-time table.

```groovy ticking-table order=null
t1 = emptyTable(10_000).updateView("ID = i", "Parent = i == 0 ? NULL_INT : (int)(i / 10)")
t2 = timeTable("PT0.01S").updateView("I = i % 10_000").lastBy("I")

source = t1.join(t2, "ID = I")

result = source.tree("ID", "Parent")
```

![A user navigates between the `source` table and the `result` tree table](../../../assets/reference/create/tree-table-realtime.gif)

`t2` adds a row about every 10 milliseconds. Each new `I` value adds the matching row of `t1` to `source`, so the [tree table](../../../how-to-guides/tree-table.md) grows as the data ticks. After 10,000 rows, the `I` values repeat, and the tree updates the `Timestamp` of existing rows instead of adding new ones.

The following example creates two [tree tables](../../../how-to-guides/tree-table.md) from a source table that contains orphans: one without orphan promotion and one with it.

```groovy order=resultNoOrphans,resultWithOrphans,source
import io.deephaven.engine.table.hierarchical.TreeTable

source = emptyTable(100).updateView("ID = i + 2", "Parent = i == 0 ? NULL_INT : i % 9")

resultNoOrphans = source.tree("ID", "Parent")
resultWithOrphans = TreeTable.promoteOrphans(source, "ID", "Parent").tree("ID", "Parent")
```

No row in `source` has an `ID` of 0 or 1, so the rows whose parent is 0 or 1 are orphans. `resultNoOrphans` leaves out the orphans and their descendants. `resultWithOrphans` shows the orphans as top-level rows, with their descendants beneath them.

## Related documentation

- [Hierarchical tables](../../../conceptual/hierarchical-tables.md)
- [Table types](../../../conceptual/table-types.md)
- [Table update model](../../../conceptual/table-update-model.md)
- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Barrage performance](../../../how-to-guides/performance/barrage-performance.md)
- [Built-in variables](../../../how-to-guides/built-in-variables.md)
- [Create a hierarchical tree table](../../../how-to-guides/tree-table.md)
- [Work with arrays](../../../how-to-guides/work-with-arrays.md)
- [`blinkToAppendOnly`](./blink-to-append-only.md)
- [`emptyTable`](./emptyTable.md)
- [`join`](../join/join.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`rollup`](./rollup.md)
- [`sort`](../sort/sort.md)
- [`timeTable`](./timeTable.md)
- [`updateView`](../select/update-view.md)
- [`where`](../filter/where.md)
- [`Table.tree` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#tree(java.lang.String,java.lang.String))
- [`TreeTable` Javadoc](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.html)
- [`HierarchicalTable` Javadoc](/core/javadoc/io/deephaven/engine/table/hierarchical/HierarchicalTable.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`Filter` Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
- [`TableDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
- [`TreeTable.NodeOperationsRecorder` Javadoc](/core/javadoc/io/deephaven/engine/table/hierarchical/TreeTable.NodeOperationsRecorder.html)
- [`TransportCompressionAttribute` Javadoc](/core/javadoc/io/deephaven/extensions/barrage/TransportCompressionAttribute.html)
