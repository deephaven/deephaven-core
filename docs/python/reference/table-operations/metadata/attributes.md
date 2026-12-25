---
title: attributes
---

The `attributes` method returns all attributes defined on the source table.

Attributes are immutable key-value metadata on a table. The engine sets many attributes automatically. For example, a [time table](../create/timeTable.md) has the `AddOnly` and `AppendOnly` attributes. A time table created with `blink_table=True` is a [blink table](../../../conceptual/table-types.md#specialization-3-blink) and has the `BlinkTable` attribute instead. Users can attach their own attributes with [`with_attributes`](../create/withAttributes.md), which returns a new table that carries them.

## Syntax

```python syntax
source.attributes() -> dict[str, Any]
```

## Parameters

This method takes no arguments.

## Returns

A `dict` that maps each attribute name to its value.

## Example

The following example prints the attributes of three tables:

- `tt`, a [time table](../create/timeTable.md) that is not a blink table, has the `AddOnly` and `AppendOnly` attributes, which the engine sets.
- `source`, a static table created with [`new_table`](../create/newTable.md), has no attributes, so `attributes` returns an empty `dict`.
- `result`, created from `source` with [`with_attributes`](../create/withAttributes.md), has the user-defined `MyAttribute` attribute.

```python ticking-table order=:log
from deephaven import new_table, time_table
from deephaven.column import string_col

tt = time_table("PT1S")

source = new_table([string_col("Strings", ["Creating", "New", "Tables"])])
result = source.with_attributes({"MyAttribute": "MyValue"})

print(tt.attributes())
print(source.attributes())
print(result.attributes())
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [`new_table`](../create/newTable.md)
- [`time_table`](../create/timeTable.md)
- [`with_attributes`](../create/withAttributes.md)
- [`without_attributes`](../create/withoutAttributes.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.attributes)
