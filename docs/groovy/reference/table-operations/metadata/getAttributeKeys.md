---
title: getAttributeKeys
---

The `getAttributeKeys` method returns an immutable set of the keys (names) of all attributes that have values in the source table's [`AttributeMap`](/core/javadoc/io/deephaven/engine/table/AttributeMap.html).

Attributes are immutable key-value metadata on a table. The engine sets many attributes automatically. For example, an append-only [input table](../../../how-to-guides/input-tables.md) has the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE), [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes. Users can attach their own attributes with [`withAttributes`](../select/withAttributes.md), which returns a new table that carries them. For an overview, see [Access table metadata](../../../how-to-guides/metadata.md#attributes).

## Syntax

```groovy syntax
table.getAttributeKeys()
```

## Parameters

This method takes no arguments.

## Returns

An immutable `Set<String>` containing the keys (names) of all attributes that have values in the source table's [`AttributeMap`](/core/javadoc/io/deephaven/engine/table/AttributeMap.html).

## Examples

The following example uses [`AppendOnlyArrayBackedInputTable.make`](../create/InputTable.md) to create an append-only input table from a static table, then prints the attribute keys of both tables. The static `source` table has no attributes, so its set is empty. The append-only input table `result` has the `InputTable`, `AddOnly`, and `AppendOnly` attributes, so its set contains those three keys.

```groovy order=:log
import io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable

source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

result = AppendOnlyArrayBackedInputTable.make(source)

println source.getAttributeKeys()
println result.getAttributeKeys()
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create and use input tables](../../../how-to-guides/input-tables.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [`getAttribute`](./getAttribute.md)
- [`getAttributes`](./getAttributes.md)
- [`hasAttribute`](./hasAttribute.md)
- [`InputTable`](../create/InputTable.md)
- [`newTable`](../create/newTable.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`withAttributes`](../select/withAttributes.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#getAttributeKeys())
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
