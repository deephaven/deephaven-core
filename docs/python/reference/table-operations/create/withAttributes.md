---
title: with_attributes
---

Attributes are named metadata values on a table. Deephaven uses predefined attributes, such as `InputTable` or `AddOnly`, as hints about how the table behaves, and you can add your own. The `with_attributes` method returns a table that is identical to the source table, but with the specified attributes added, replacing any attribute that already has the same name. If the source table is refreshing, the result ticks with it, receiving the same updates on every cycle. To see which attributes a table has, use [`attributes`](../metadata/attributes.md). To remove attributes, use [`without_attributes`](./withoutAttributes.md).

The predefined `PluginName` attribute connects a table to a custom plugin: it tells the web UI which [JS table plugin](../../../how-to-guides/create-js-plugins.md#plugin-types) to load for the table.

> [!NOTE]
> Once a table exists, its attributes are fixed, so `with_attributes` never modifies the source table.

## Syntax

```python syntax
with_attributes(attrs: dict[str, Any]) -> Table
```

## Parameters

<ParamTable>
<Param name="attrs" type="dict[str, Any]">

A dictionary of table attribute names and their values. If a name is already an attribute of the source table, the new value replaces the existing one. Names and values must not be `None`.

</Param>
</ParamTable>

## Returns

A table with the specified attributes added or replaced. If every attribute in `attrs` already exists on the source table with the same value, the result is backed by the source table itself, so `result == source` is `True`.

## Examples

In this example, we create a `source` table, then call `with_attributes` to create a `result` table that is identical to `source` but has the `MyAttribute` attribute added.

```python order=:log,source,result
from deephaven import new_table
from deephaven.column import double_col, string_col

source = new_table(
    [
        double_col("Doubles", [3.1, 5.45, -1.0]),
        string_col("Strings", ["Creating", "New", "Tables"]),
    ]
)

attr_dict = {"MyAttribute": True}

result = source.with_attributes(attr_dict)

print(source.attributes())
print(result.attributes())
```

## Related documentation

- [`attributes`](../metadata/attributes.md)
- [Create JS plugins](../../../how-to-guides/create-js-plugins.md)
- [`time_table`](./timeTable.md)
- [`input_table`](./input-table.md)
- [`with_keys`](./withKeys.md)
- [`with_unique_keys`](./withUniqueKeys.md)
- [`without_attributes`](./withoutAttributes.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.with_attributes)
