---
title: keys
---

`keys` returns a table of the key values of a [partitioned table](../../../how-to-guides/partitioned-tables.md). The key values identify the constituent tables, which are the tables that a partitioned table holds.

## Syntax

```python syntax
keys() -> Table
```

## Parameters

This method takes no parameters.

## Returns

A table with one column for each key column and one row for each unique combination of key values. If the partitioned table has no key columns, the result contains the constituent column instead.

A partitioned table created with [`from_partitioned_table`](./from-partitioned-table.md) can declare its keys unique when they are not. In that case, the result has duplicate rows.

## Example

The following example partitions `source` by two key columns with [`partition_by`](../group-and-aggregate/partitionBy.md), then gets the key values. `keys` has six rows, one for each combination of `IntCol` and `StrCol`.

```python order=keys,source
from deephaven import empty_table

source = empty_table(12).update(
    ["IntCol = i % 3", "StrCol = i % 2 == 0 ? `A` : `B`", "Value = i * 2"]
)
partitioned_table = source.partition_by(["IntCol", "StrCol"])

keys = partitioned_table.keys()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`from_partitioned_table`](./from-partitioned-table.md)
- [`get_constituent`](./get-constituent.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.keys)
