---
title: is_refreshing
---

The `is_refreshing` property returns a boolean value that is `True` if the table is refreshing, or `False` if it is not.

A [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) table's rows can change as new data arrives, as in a [time table](../create/timeTable.md) or most tables derived from one. A static table never changes.

[`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) and [`PartitionedTableProxy`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy) objects have an `is_refreshing` property with the same meaning. For details, see [PartitionedTable metadata methods](../partitioned-tables/metadata-methods.md#is_refreshing).

## Syntax

```python syntax
source.is_refreshing -> bool
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A boolean value that is `True` if the table is refreshing or `False` if it is not.

## Example

The following example creates a static table with [`new_table`](../create/newTable.md) and a refreshing table with [`time_table`](../create/timeTable.md), then prints the result of `is_refreshing` for each. The static table returns `False` and the time table returns `True`.

```python ticking-table order=:log
from deephaven import time_table, new_table
from deephaven.column import string_col

t1 = new_table([string_col("Symbol", ["AAPL", "MSFT"])])

t2 = time_table("PT1S")

print(t1.is_refreshing)
print(t2.is_refreshing)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`new_table`](../create/newTable.md)
- [PartitionedTable metadata methods](../partitioned-tables/metadata-methods.md)
- [`time_table`](../create/timeTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.is_refreshing)
- [`PartitionedTable` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable)
- [`PartitionedTableProxy` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy)
