---
title: withoutAttributes
---

Attributes are a table's named metadata values. Deephaven uses predefined attributes, such as [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE) or [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), as hints about how the table behaves, and you can add your own. The `withoutAttributes` method returns a table that is identical to the source table, but with the specified attributes removed. Only the metadata changes: the result shares the source table's data, and if the source is refreshing, the result receives the same updates on every cycle. To see which attributes a table has, use [`getAttributes`](../metadata/getAttributes.md).

## Syntax

```groovy syntax
table.withoutAttributes(toRemove)
```

## Parameters

<ParamTable>
<Param name="toRemove" type="Collection<String>">

The names of the attributes to remove.

</Param>
</ParamTable>

## Returns

A table with the specified attributes removed. Names that are not attributes of the source table are ignored; if none of the names are present, `withoutAttributes` returns the source table itself.

## Examples

The following example removes the [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE) and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes from a [time table](./timeTable.md) and uses [`getAttributes`](../metadata/getAttributes.md) to show the attributes before and after. By default, a time table sets both attributes to `true`. Deephaven treats a ticking table as add-only if either one is `true`, so the example removes both. The result still ticks exactly like `source`, but Deephaven no longer assumes that rows are only ever added.

```groovy ticking-table order=:log,source,result
source = timeTable("PT00:00:01")

println source.getAttributes()

result = source.withoutAttributes(["AddOnly", "AppendOnly"])

println result.getAttributes()
```

## Related documentation

- [`getAttribute`](../metadata/getAttribute.md)
- [`getAttributeKeys`](../metadata/getAttributeKeys.md)
- [`getAttributes`](../metadata/getAttributes.md)
- [`hasAttribute`](../metadata/hasAttribute.md)
- [`removeBlink`](./remove-blink.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`timeTable`](./timeTable.md)
- [`withAttributes`](../select/withAttributes.md)
- [`withKeys`](../select/withKeys.md)
- [`withUniqueKeys`](../select/withUniqueKeys.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#withoutAttributes(java.util.Collection))
