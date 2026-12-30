---
title: get_constituent
---

`get_constituent` returns the constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md) that has the given key values. A constituent table is one of the tables that a partitioned table holds.

## Syntax

```python syntax
get_constituent(key_values: Any | Sequence[Any]) -> Table | None
```

## Parameters

<ParamTable>
<Param name="key_values" type="Any | Sequence[Any]">

The key values of the constituent table to return. Give one value for each key column, in the order of the partitioned table's [`key_columns`](./metadata-methods.md#key_columns). When there is only one key column, the value does not need to be in a sequence.

To match a null key or an empty string, use a sequence, such as `[None]` or `[""]`.

</Param>
</ParamTable>

## Returns

The matching constituent table, or `None` if no constituent has the given key values. A value whose type does not match its key column can also return `None`, such as an integer for a string column. When [`constituent_changes_permitted`](./metadata-methods.md#constituent_changes_permitted) is `True`, the result can differ each time the method is called.

A [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) is raised in the following cases:

- The number of values is not the same as the number of key columns.
- A numeric key column cannot represent the value, such as a string or `1.5` for an integer column.
- More than one constituent has the given key values. This does not happen for a partitioned table created with [`partition_by`](../group-and-aggregate/partitionBy.md), because its keys are always unique. [`unique_keys`](./metadata-methods.md#unique_keys) shows whether a partitioned table guarantees unique keys.

## Examples

The following example partitions `source` by the `Key` column, whose values are `0`, `1`, and `2`. `get_constituent` then returns the constituent whose key is `2`.

```python order=result,source
from deephaven import empty_table

source = empty_table(10).update(["Key = i % 3", "Value = i"])
partitioned_table = source.partition_by(["Key"])

result = partitioned_table.get_constituent(2)
```

The following example partitions `source` by two key columns. `get_constituent` then returns the constituent where `Key1` is `0` and `Key2` is `2`.

```python order=result,source
from deephaven import empty_table

source = empty_table(10).update(["Key1 = i % 2", "Key2 = i % 3", "Value = i + 25"])
partitioned_table = source.partition_by(["Key1", "Key2"])

result = partitioned_table.get_constituent([0, 2])
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`keys`](./keys.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`update`](../select/update.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.get_constituent)
