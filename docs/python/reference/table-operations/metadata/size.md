---
title: size
---

The `size` property returns the current number of rows in the source table.

For a [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) table, such as a [time table](../create/timeTable.md) or most tables derived from one, the row count can change on each update as rows are added or removed. `size` returns the number of rows at the moment it is read.

## Syntax

```python syntax
source.size -> int
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

An `int` value representing the current number of rows in the source table.

## Example

The following example creates two [static](../../../conceptual/table-types.md#static-tables) tables with [`new_table`](../create/newTable.md), one with one row and one with three rows, and prints the size of each. The output is `1` and `3`.

```python order=:log
from deephaven import new_table
from deephaven.column import string_col

t1 = new_table([string_col("Title", ["content"])])

t2 = new_table([string_col("Title", ["content", "string", "another string"])])

print(t1.size)
print(t2.size)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`new_table`](../create/newTable.md)
- [`time_table`](../create/timeTable.md)
- [`is_refreshing`](./is_refreshing.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.size)
