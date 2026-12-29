---
title: merge
---

`merge` combines the constituent tables of a [partitioned table](../../../how-to-guides/partitioned-tables.md) into one table. Constituent tables are the tables that a partitioned table holds.

The constituents are stacked vertically, in their order in the partitioned table. The rows of each constituent stay together and keep their order. This is the same result as passing the constituents to the [`merge`](../merge/merge.md) function for lists of tables.

## Syntax

```python syntax
merge() -> Table
```

## Parameters

This method takes no parameters.

## Returns

A new table that contains the rows of every constituent table. If the partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), the result updates as the constituents change.

## Example

The following example partitions `source` by `IntCol`, which has three unique values, so `partitioned_table` has three constituent tables. `result` has the same rows as `source`, grouped by constituent: first the rows where `IntCol` is 0, then 1, then 2.

```python order=result,source
from deephaven import empty_table

source = empty_table(10).update(["IntCol = i % 3", "Value = i"])
partitioned_table = source.partition_by(["IntCol"])

result = partitioned_table.merge()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`merge`](../merge/merge.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.merge)
