---
title: getDefinition
---

The `getDefinition` method returns the source table's [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html). To get column metadata as a table, use [`meta`](./meta.md).

## Syntax

```groovy syntax
table.getDefinition()
```

## Parameters

This method takes no arguments.

## Returns

The source table's [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html), which describes each column's:

- name
- data type
- component type: the element type for array and vector columns, otherwise usually `null`
- column type: `Normal` or `Partitioning`

## Example

The following example uses [`newTable`](../create/newTable.md) to create a table with a string column, an integer column, and a double column. It then prints the table's definition and calls [`getColumnNames`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html#getColumnNames()) on that definition to print the list of column names.

```groovy order=:log
source = newTable(
    stringCol("Symbol", "AAPL", "MSFT", "GOOG"),
    intCol("Shares", 100, 250, 75),
    doubleCol("Price", 189.25, 411.10, 141.80),
)

println source.getDefinition()
println source.getDefinition().getColumnNames()
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`meta`](./meta.md)
- [`newTable`](../create/newTable.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#getDefinition())
- [`TableDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
