---
title: numColumns
---

The `numColumns` method returns the number of columns in a table. This is equivalent to calling [`getDefinition`](./getDefinition.md) and then calling [`numColumns`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html#numColumns()) on the returned [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html).

## Syntax

```groovy syntax
source.numColumns()
```

## Parameters

This method takes no arguments.

## Returns

An `int` giving the number of columns defined in the source table.

## Example

The following example uses [`newTable`](../create/newTable.md) to create a table with three columns and prints the number of columns.

```groovy order=:log
source = newTable(
    stringCol("Name", "A", "B"),
    intCol("Value", 1, 2),
    doubleCol("Price", 2.5, 3.75)
)

println source.numColumns()
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`getDefinition`](./getDefinition.md)
- [`hasColumns`](./hasColumns.md)
- [`meta`](./meta.md)
- [`newTable`](../create/newTable.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#numColumns())
- [`TableDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
