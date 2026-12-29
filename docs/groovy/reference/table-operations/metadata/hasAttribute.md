---
title: hasAttribute
---

The `hasAttribute` method checks whether the specified [attribute](../../../how-to-guides/metadata.md#attributes) exists in the source table's [`AttributeMap`](/core/javadoc/io/deephaven/engine/table/AttributeMap.html).

Attributes are immutable key-value metadata on a table. The engine sets many attributes automatically. For example, an append-only [input table](../../../how-to-guides/input-tables.md) has the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE), [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes. Users can attach their own attributes with [`withAttributes`](../select/withAttributes.md), which returns a new table that carries them.

## Syntax

```groovy syntax
table.hasAttribute(key)
```

## Parameters

<ParamTable>
<Param name="key" type="String">

The name of the attribute.

</Param>
</ParamTable>

## Returns

A boolean value that is `true` if the specified attribute exists in the source table's [`AttributeMap`](/core/javadoc/io/deephaven/engine/table/AttributeMap.html), or `false` if it does not.

## Examples

The following example creates an [input table](../../../how-to-guides/input-tables.md), `result`, from a static table, `source`, and prints the result of `hasAttribute` for both. `source` does not have the `AddOnly` attribute, so the first call prints `false`. The input table has the `AddOnly` attribute, so the second call prints `true`.

```groovy order=:log
import io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable

source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

result = AppendOnlyArrayBackedInputTable.make(source)

println source.hasAttribute("AddOnly")
println result.hasAttribute("AddOnly")
```

## Related documentation

- [Create and use input tables](../../../how-to-guides/input-tables.md)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`getAttribute`](./getAttribute.md)
- [`getAttributeKeys`](./getAttributeKeys.md)
- [`getAttributes`](./getAttributes.md)
- [`newTable`](../create/newTable.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`withAttributes`](../select/withAttributes.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#hasAttribute(java.lang.String))
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
