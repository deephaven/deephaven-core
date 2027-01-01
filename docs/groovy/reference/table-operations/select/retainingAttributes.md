---
title: retainingAttributes
---

The `retainingAttributes` method returns a table that is the same as the source table but keeps only the specified [attributes](../../../how-to-guides/metadata.md#attributes).

## Syntax

```groovy syntax
table.retainingAttributes(toRetain)
```

## Parameters

<ParamTable>
<Param name="toRetain" type="Collection<String>">

The keys of attributes to retain. Keys that the source table does not have are ignored.

</Param>
</ParamTable>

## Returns

A table that is the same as the source table but keeps only the attributes whose keys are in `toRetain`. If retaining those keys would not change the table's attributes, the method may return the source table itself.

## Examples

The following example creates an append-only [input table](../../../how-to-guides/input-tables.md) that has the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE), [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes. The example then uses `retainingAttributes` to keep only the `AddOnly` attribute. Because `result` no longer has the `InputTable` attribute, it is a read-only view of the input table. The calls to [`getAttributeKeys`](../metadata/getAttributeKeys.md) print the attribute keys of the source table and of the result.

```groovy order=:log
import io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable

table = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

source = AppendOnlyArrayBackedInputTable.make(table)

result = source.retainingAttributes(["AddOnly"])

println source.getAttributeKeys()
println result.getAttributeKeys()
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create and use input tables](../../../how-to-guides/input-tables.md)
- [`getAttribute`](../metadata/getAttribute.md)
- [`getAttributeKeys`](../metadata/getAttributeKeys.md)
- [`getAttributes`](../metadata/getAttributes.md)
- [`hasAttribute`](../metadata/hasAttribute.md)
- [`newTable`](../create/newTable.md)
- [`withAttributes`](../select/withAttributes.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#retainingAttributes(java.util.Collection))
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
