---
title: tree
---

The Deephaven `tree` method creates a [tree table](../../../how-to-guides/tree-table.md) from a source table given an ID column name and parent column name.

Rows whose parent is null are the top-level rows of the tree. A row whose parent is not null and does not match the ID of any row in the table is an orphan. Orphans and their descendants do not appear in the tree. To include them, set `promote_orphans` to `True`.

`tree` does not support a [blink table](../../../conceptual/table-types.md#specialization-3-blink) source and raises an error if given one. To build a tree from a [blink table](../../../conceptual/table-types.md#specialization-3-blink), first convert it to an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only) with [`blink_to_append_only`](./blink-to-append-only.md).

## Syntax

```python syntax
source.tree(id_col: str, parent_col: str, promote_orphans: bool = False) -> TreeTable
```

## Parameters

<ParamTable>
<Param name="id_col" type="str">

The name of the ID column. Each ID must be unique. If the source table has a duplicate ID, `tree` raises an error. If a [ticking](../../../conceptual/table-update-model.md) source table gains a duplicate ID later, the server logs an error and the [tree table](../../../how-to-guides/tree-table.md) can no longer update correctly.

</Param>
<Param name="parent_col" type="str">

The name of the parent column. It must have the same type as the ID column.

</Param>
<Param name="promote_orphans" type="bool" optional>

Whether to make orphans top-level rows of the tree instead of leaving them out. The default is `False`.

</Param>
</ParamTable>

## Returns

A [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable).

## Methods

Each node of a [tree table](../../../how-to-guides/tree-table.md) is a table that holds the children of one row. The root node holds the top-level rows. A snapshot is the data that a client, such as the web UI, reads from the [tree table](../../../how-to-guides/tree-table.md) for the rows it has expanded.

The [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable) that `tree` returns has the following methods:

- [`with_filters`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.with_filters) - Return a new [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable) with the given [filters](../filter/where.md) applied. The result keeps the rows that match and every ancestor of each match, but not the descendants of a match. The [filters](../filter/where.md) cannot use [built-in variables](../../../how-to-guides/built-in-variables.md) such as `i` or [column array variables](../../../how-to-guides/work-with-arrays.md#using-the-underscore-operator). Apply such a [filter](../filter/where.md) to the source table before calling `tree`.
- [`node_operation_recorder`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.node_operation_recorder) - Create a [`TreeNodeOperationsRecorder`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeNodeOperationsRecorder), which records formatting, [sorts](../sort/sort.md), and [filters](../filter/where.md) to apply to each node when a client requests a snapshot. Unlike [`with_filters`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.with_filters), a recorded [filter](../filter/where.md) runs on each node separately and does not keep the ancestors of matching rows.
- [`with_node_operations`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.with_node_operations) - Return a new [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable) that applies the recorded node operations when a client requests a snapshot. The recorder must come from [`node_operation_recorder`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.node_operation_recorder) on the same tree table.
- [`with_transport_compression`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.with_transport_compression) - Return a new [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable) that allows the server to compress its [Barrage](../../../conceptual/what-is-barrage.md) snapshots and subscriptions with the given compression types, listed most preferred first. The server ignores the source table's compression setting. See [Compress Barrage data](../../../how-to-guides/performance/barrage-performance.md#compress-barrage-data).
- [`reset_transport_compression`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.reset_transport_compression) - Return a new [`TreeTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable) that undoes [`with_transport_compression`](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable.with_transport_compression) and uses the server's default compression types. If the server has no default compression types, it does not compress the [tree table](../../../how-to-guides/tree-table.md).

## Examples

The following example creates a [tree table](../../../how-to-guides/tree-table.md) from a static table.

```python order=result,source
from deephaven import empty_table

source = empty_table(100).update_view(
    ["ID = i", "Parent = i == 0 ? NULL_INT : (int)(i / 4)"]
)

result = source.tree(id_col="ID", parent_col="Parent")
```

The following example creates a [tree table](../../../how-to-guides/tree-table.md) from a real-time table.

```python ticking-table order=null
from deephaven import empty_table, time_table

t1 = empty_table(10_000).update_view(
    ["ID = i", "Parent = i == 0 ? NULL_INT : (int)(i / 10)"]
)
t2 = time_table("PT0.01S").update_view(["I = i % 10_000"]).last_by("I")

source = t1.join(t2, "ID = I")

result = source.tree(id_col="ID", parent_col="Parent")
```

![A user navigates between the `source` table and the `result` tree table](../../../assets/reference/create/tree-table-realtime.gif)

`t2` adds a row about every 10 milliseconds. Each new `I` value adds the matching row of `t1` to `source`, so the [tree table](../../../how-to-guides/tree-table.md) grows as the data ticks. After 10,000 rows, the `I` values repeat, and the tree updates the `Timestamp` of existing rows instead of adding new ones.

The following example creates two [tree tables](../../../how-to-guides/tree-table.md) from a source table that contains orphans: one without orphan promotion and one with it.

```python order=result_no_orphans,result_with_orphans,source
from deephaven import empty_table

source = empty_table(100).update_view(
    ["ID = i + 2", "Parent = i == 0 ? NULL_INT : i % 9"]
)

result_no_orphans = source.tree(id_col="ID", parent_col="Parent")
result_with_orphans = source.tree(
    id_col="ID", parent_col="Parent", promote_orphans=True
)
```

No row in `source` has an `ID` of 0 or 1, so the rows whose parent is 0 or 1 are orphans. `result_no_orphans` leaves out the orphans and their descendants. `result_with_orphans` shows the orphans as top-level rows, with their descendants beneath them.

## Related documentation

- [Hierarchical tables](../../../conceptual/hierarchical-tables.md)
- [Table types](../../../conceptual/table-types.md)
- [Table update model](../../../conceptual/table-update-model.md)
- [What is Barrage?](../../../conceptual/what-is-barrage.md)
- [Barrage performance](../../../how-to-guides/performance/barrage-performance.md)
- [Built-in variables](../../../how-to-guides/built-in-variables.md)
- [Create a hierarchical tree table](../../../how-to-guides/tree-table.md)
- [Work with arrays](../../../how-to-guides/work-with-arrays.md)
- [`blink_to_append_only`](./blink-to-append-only.md)
- [`empty_table`](./emptyTable.md)
- [`join`](../join/join.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`rollup`](./rollup.md)
- [`sort`](../sort/sort.md)
- [`time_table`](./timeTable.md)
- [`update_view`](../select/update-view.md)
- [`where`](../filter/where.md)
- [`Table.tree` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.tree)
- [`TreeTable` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeTable)
- [`TreeNodeOperationsRecorder` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.TreeNodeOperationsRecorder)
