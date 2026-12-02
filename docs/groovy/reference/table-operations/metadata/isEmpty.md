---
title: isEmpty
---

The `isEmpty` method returns `true` if the table has no rows, and `false` otherwise. It is equivalent to checking whether the table's [`size`](../../../how-to-guides/metadata.md#size) is 0.

For a refreshing table, the result reflects the table's size when the method is called. To wait for a ticking table to receive its first rows, see [Use `awaitUpdate` to wait for data](../../../how-to-guides/initialization-and-updates.md#use-awaitupdate-to-wait-for-data).

## Syntax

```groovy syntax
source.isEmpty()
```

## Parameters

This method takes no arguments.

## Returns

A boolean value that is `true` if the table has no rows, and `false` otherwise.

## Example

The following example uses [`newTable`](../create/newTable.md) to create a one-row table and [`emptyTable`](../create/emptyTable.md) to create a zero-row table, then prints the result of `isEmpty` for each. The first call prints `false` because `t1` has one row, and the second prints `true` because `t2` has none.

```groovy order=:log
t1 = newTable(stringCol("Name", "Alice"), intCol("Age", 30))

t2 = emptyTable(0)

println t1.isEmpty()
println t2.isEmpty()
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [Initialization and updates](../../../how-to-guides/initialization-and-updates.md)
- [`emptyTable`](../create/emptyTable.md)
- [`newTable`](../create/newTable.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#isEmpty())
