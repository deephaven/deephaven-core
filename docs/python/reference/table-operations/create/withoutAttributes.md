---
title: without_attributes
---

Attributes are a table's named metadata values. Deephaven uses predefined attributes, such as [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE) or [`AddOnly`](/core/javadoc/io/deephaven/engine/table/Table.html#ADD_ONLY_TABLE_ATTRIBUTE), as hints about how the table behaves, and you can add your own. The `without_attributes` method returns a table that is identical to the source table, but with the specified attributes removed. Only the metadata changes: the result shares the source table's data, and if the source is refreshing, the result receives the same updates on every cycle. To see which attributes a table has, use [`attributes`](../metadata/attributes.md).

## Syntax

```python syntax
without_attributes(attrs: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="attrs" type="str | Sequence[str]">

The name of the attribute to remove, or a sequence of names.

</Param>
</ParamTable>

## Returns

A table with the specified attributes removed. Names that are not attributes of the source table are ignored; if none of the names are present, the result is backed by the source table itself.

## Examples

The following example removes the [`InputTable`](/core/javadoc/io/deephaven/engine/table/Table.html#INPUT_TABLE_ATTRIBUTE) attribute from an [input table](./input-table.md) and uses [`attributes`](../metadata/attributes.md) to show the attributes before and after. The result is no longer an input table, but it shares the input table's data and keeps its other attributes, such as `AddOnly` and `AppendOnly`.

```python order=:log,source,result
from deephaven import empty_table, input_table
from deephaven import dtypes as dht

init_table = empty_table(5).update(["X = i", "Y = (double)(2 * i)"])

my_col_defs = {"X": dht.int32, "Y": dht.double}

source = input_table(col_defs=my_col_defs)

source.add(init_table)

# see what attributes the input table has
print(source.attributes())

# remove attribute
result = source.without_attributes("InputTable")

# show that the "InputTable" attribute has been removed
print(result.attributes())
```

## Related documentation

- [`attributes`](../metadata/attributes.md)
- [`input_table`](./input-table.md)
- [`remove_blink`](./remove-blink.md)
- [`time_table`](./timeTable.md)
- [`with_attributes`](./withAttributes.md)
- [`with_keys`](./withKeys.md)
- [`with_unique_keys`](./withUniqueKeys.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.without_attributes)
