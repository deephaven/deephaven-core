---
title: getAttributes
---

The `getAttributes` method returns the source table's attributes as a map of attribute names to values, optionally filtered by key.

Attributes are immutable key-value metadata on a table. The engine sets many attributes automatically. For example, an append-only [input table](../../../how-to-guides/input-tables.md) has the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE), [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE) attributes. A [time table](../create/timeTable.md) that is not a [blink table](../../../conceptual/table-types.md#specialization-3-blink) has [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE) and [`AppendOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#APPEND_ONLY_TABLE_ATTRIBUTE). Users can attach their own attributes with [`withAttributes`](../select/withAttributes.md), which returns a new table that carries them.

## Syntax

```groovy syntax
table.getAttributes()
table.getAttributes(included)
```

## Parameters

<ParamTable>
<Param name="included" type="Predicate<String>" optional>

A predicate that selects which attribute keys to include. If omitted, the method returns all attributes.

</Param>
</ParamTable>

## Returns

An immutable `Map<String, Object>` of attribute names to values. With `included`, the map contains only the attributes whose keys `included` accepts.

## Example

The following example prints three attribute maps:

- `result`, an append-only [input table](../../../how-to-guides/input-tables.md), has the `InputTable`, `AddOnly`, and `AppendOnly` attributes. The value of `InputTable` is the table's updater object, so it prints as a class name followed by a hash code that differs from run to run. `AddOnly` and `AppendOnly` print as `true`.
- `result.getAttributes(Predicate.isEqual("AddOnly"))` passes a `Predicate<String>` and returns only the `AddOnly` attribute.
- `custom`, created from `source` with [`withAttributes`](../select/withAttributes.md), has the user-defined `MyAttribute` attribute.

```groovy order=:log
import io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable
import java.util.function.Predicate

source = newTable(
    doubleCol("Doubles", 3.1, 5.45, -1.0),
    stringCol("Strings", "Creating", "New", "Tables")
)

result = AppendOnlyArrayBackedInputTable.make(source)

println result.getAttributes()
println result.getAttributes(Predicate.isEqual("AddOnly"))

custom = source.withAttributes(Map.of("MyAttribute", "MyValue"))

println custom.getAttributes()
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create and use input tables](../../../how-to-guides/input-tables.md)
- [`getAttribute`](./getAttribute.md)
- [`getAttributeKeys`](./getAttributeKeys.md)
- [`hasAttribute`](./hasAttribute.md)
- [`InputTable`](../create/InputTable.md)
- [`newTable`](../create/newTable.md)
- [`retainingAttributes`](../select/retainingAttributes.md)
- [`timeTable`](../create/timeTable.md)
- [`withAttributes`](../select/withAttributes.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [`getAttributes()` Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#getAttributes())
- [`getAttributes(Predicate)` Javadoc](/core/javadoc/io/deephaven/engine/table/AttributeMap.html#getAttributes(java.util.function.Predicate))
