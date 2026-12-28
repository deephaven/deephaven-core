---
title: getAttribute
---

The `getAttribute` method returns the value of the specified attribute from the source table's [`AttributeMap`](/core/javadoc/io/deephaven/engine/table/AttributeMap.html).

Attributes are immutable key-value metadata on a table. The engine sets many of them automatically. For example, an append-only [input table](../../../how-to-guides/input-tables.md) carries the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE), [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes. Users can attach their own attributes with [`withAttributes`](../select/withAttributes.md), which returns a new table that carries them.

## Syntax

```groovy syntax
table.getAttribute(key)
```

## Parameters

<ParamTable>
<Param name="key" type="String">

The name of the attribute.

</Param>
</ParamTable>

## Returns

The attribute's value as an `Object`, or `null` if the table has no attribute with that key. Attribute values cannot be `null`, so a `null` return always means the attribute is absent. To check whether an attribute exists, see [`hasAttribute`](./hasAttribute.md).

## Examples

The following example creates an [input table](../../../how-to-guides/input-tables.md) from a source table and then calls `getAttribute` on both. The source table has no [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE) attribute, so the first call returns `null`. The input table has [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE) set to `true`, so the second call returns `true`.

```groovy order=:log
import io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable

source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

result = AppendOnlyArrayBackedInputTable.make(source)

println source.getAttribute("AddOnly")
println result.getAttribute("AddOnly")
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create and use input tables](../../../how-to-guides/input-tables.md)
- [`newTable`](../create/newTable.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [`getAttributeKeys`](./getAttributeKeys.md)
- [`getAttributes`](./getAttributes.md)
- [`hasAttribute`](./hasAttribute.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`withAttributes`](../select/withAttributes.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#getAttribute(java.lang.String))
