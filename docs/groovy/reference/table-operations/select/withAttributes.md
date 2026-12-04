---
title: withAttributes
---

Attributes are named metadata values on a table. Deephaven uses predefined attributes, such as `InputTable` or `AddOnly`, as hints about how the table behaves, and you can add your own. Every table is an [`AttributeMap`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/AttributeMap.html), a map of attribute names to values.

The `withAttributes` method returns a table that is identical to the source table, but with the specified attributes added, replacing any attribute that already has the same name. If the source table is refreshing, the result ticks with it, receiving the same updates on every cycle. The two-argument form also removes the specified attributes. To see which attributes a table has, use [`getAttributes`](../metadata/getAttributes.md). To remove attributes, use [`withoutAttributes`](../create/withoutAttributes.md) or [`retainingAttributes`](./retainingAttributes.md).

The predefined `PluginName` attribute connects a table to a custom plugin: it tells the web UI which [JS table plugin](../../../how-to-guides/create-js-plugins.md#set-the-attribute-for-a-table-plugin) to load for the table.

> [!NOTE]
> Once a table exists, its attributes are fixed, so `withAttributes` never modifies the source table.

## Syntax

```groovy syntax
table.withAttributes(toAdd)
table.withAttributes(toAdd, toRemove)
```

## Parameters

<ParamTable>
<Param name="toAdd" type="Map<String,Object>">

Attribute key-value pairs to add to the result table. If a key already exists in the source table's `AttributeMap`, the new value replaces the existing one. Keys and values must not be `null`.

</Param>
<Param name="toRemove" type="Collection<String>">

Attribute keys to remove. A key that also appears in `toAdd` is added with its `toAdd` value, not removed.

</Param>
</ParamTable>

## Returns

A table with an `AttributeMap` that is the same as the source table's, but with the specified attributes added, replaced, or removed. If `toAdd` and `toRemove` would not change any of the source table's attributes, `withAttributes` returns the source table itself.

## Examples

In this example, we create a `source` table, then call `withAttributes` to create a `result` table that is identical to `source` but has the `MyAttribute` attribute added.

```groovy order=:log,source,result
source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

result = source.withAttributes(Map.of("MyAttribute", true))

println source.getAttributes()
println result.getAttributes()
```

The two-argument form adds and removes attributes in one call. In this example, we create a `source` table that has the `MyAttribute` attribute, then create a `result` table that adds `OtherAttribute` and removes `MyAttribute`.

```groovy order=:log,source,result
source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
).withAttributes(Map.of("MyAttribute", true))

result = source.withAttributes(Map.of("OtherAttribute", true), List.of("MyAttribute"))

println source.getAttributes()
println result.getAttributes()
```

## Related documentation

- [Create JS plugins](../../../how-to-guides/create-js-plugins.md)
- [`getAttribute`](../metadata/getAttribute.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [`getAttributeKeys`](../metadata/getAttributeKeys.md)
- [`getAttributes`](../metadata/getAttributes.md)
- [`hasAttribute`](../metadata/hasAttribute.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`withKeys`](../select/withKeys.md)
- [`withUniqueKeys`](../select/withUniqueKeys.md)
- [Javadoc: `withAttributes(Map)`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/AttributeMap.html#withAttributes(java.util.Map))
- [Javadoc: `withAttributes(Map, Collection)`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/AttributeMap.html#withAttributes(java.util.Map,java.util.Collection))
