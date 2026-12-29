---
title: update_graph
---

The `update_graph` property returns the source table's [update graph](../../../conceptual/dag.md#update-graph-cycles), the engine component that propagates table updates. [Partitioned tables](../partitioned-tables/metadata-methods.md#update_graph) and [partitioned table proxies](../partitioned-tables/proxy.md) also have an `update_graph` property, which returns the update graph of the underlying table.

The lock functions in [`deephaven.update_graph`](/core/pydoc/code/deephaven.update_graph.html), such as [`shared_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.shared_lock) and [`exclusive_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.exclusive_lock), accept this object, the table itself, a partitioned table, or a partitioned table proxy.

## Syntax

```python syntax
source.update_graph -> UpdateGraph
```

## Parameters

`update_graph` is a property and takes no arguments.

## Returns

An [`UpdateGraph`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.UpdateGraph) object for the update graph that propagates the source table's updates.

> [!NOTE]
> `shared_lock` and `exclusive_lock` hold the update graph's shared or exclusive lock while their `with` block runs, which gives a consistent view of [refreshing](./is_refreshing.md) tables.
>
> Code run in the Deephaven console already runs under the update graph's exclusive lock. Listener callbacks run during an update cycle and must not take these locks. Code that runs on other threads, such as timer callbacks or background workers, uses them when several operations must see the same update cycle. Operations on a refreshing table that need a consistent view, such as [`update`](../select/update.md), [`select`](../select/select.md), and reading data with [`to_pandas`](../../pandas/to-pandas.md) or [`to_numpy`](../../numpy/to-numpy.md), acquire the shared lock automatically while [`auto_locking`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking) is enabled, which is the default, unless the thread already holds a lock. Other reads don't. [`to_string`](./to_string.md), for example, reads the table without a lock, so code on another thread wraps even a single call in [`shared_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.shared_lock). See [Synchronization and locking](../../../conceptual/query-engine/engine-locking.md#locking-from-python) and [Update graph locks and thread safety](../../../how-to-guides/table-listeners-python.md#update-graph-locks-and-thread-safety).

## Examples

The following example creates a table and prints the name of its update graph.

```python order=:log
from deephaven import empty_table

source = empty_table(5).update("IntCol = i")

print(source.update_graph)
```

The following example passes the table's update graph to [`shared_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.shared_lock) and checks which locks the current thread holds with [`has_exclusive_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.has_exclusive_lock) and [`has_shared_lock`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.has_shared_lock). Console code already runs under the exclusive lock, so the first check prints `True` for the exclusive lock and `False` for the shared lock. The `with` block holds the shared lock only while its body runs, so the second check prints `True`.

```python order=:log
from deephaven import empty_table, update_graph

source = empty_table(5).update("IntCol = i")
ug = source.update_graph

print(update_graph.has_exclusive_lock(ug), update_graph.has_shared_lock(ug))

with update_graph.shared_lock(ug):
    print(update_graph.has_shared_lock(ug))
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [`is_refreshing`](./is_refreshing.md)
- [`to_string`](./to_string.md)
- [`select`](../select/select.md)
- [`update`](../select/update.md)
- [`to_numpy`](../../numpy/to-numpy.md)
- [`to_pandas`](../../pandas/to-pandas.md)
- [`PartitionedTable` metadata properties](../partitioned-tables/metadata-methods.md)
- [`PartitionedTableProxy`](../partitioned-tables/proxy.md)
- [Synchronization and locking](../../../conceptual/query-engine/engine-locking.md)
- [Periodic update graph configuration](../../../conceptual/periodic-update-graph-configuration.md)
- [Update graph locks and thread safety](../../../how-to-guides/table-listeners-python.md#update-graph-locks-and-thread-safety)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.update_graph)
- [`deephaven.update_graph` Pydoc](/core/pydoc/code/deephaven.update_graph.html)
