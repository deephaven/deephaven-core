---
title: partition_by
---

`partition_by` partitions a table into constituent tables (also called subtables) by the values in its key columns. The result is a [partitioned table](../../../how-to-guides/partitioned-tables.md) — a table whose rows each hold one constituent table and the key values that identify it. All constituent tables have the source table's columns, except for the key columns when `drop_keys` is `True`.

When the source table is refreshing, the partitioned table is too: a new key value adds a constituent table, and a constituent table is removed when all of its key's rows are removed.

> [!NOTE]
> `partition_by` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when called on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). To partition a blink table, see [Partition a blink table](../../../conceptual/table-types.md#partition-a-blink-table).

## Syntax

```
table.partition_by(by: str | Sequence[str], drop_keys: bool = False) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str]">

The key column(s) by which to partition the table.

</Param>
<Param name="drop_keys" type="bool" optional>

Whether to drop key columns in the constituent tables. Default is `False`.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable`](../../../how-to-guides/partitioned-tables.md) containing one constituent table for each unique combination of values in the `by` columns.

## When to use `partition_by`

Use `partition_by` when you want to work with each key's rows as a separate table: filter or transform every constituent table, merge them back together, or retrieve one by its key.

- To keep one row per key, with the other columns grouped into arrays, use [`group_by`](./groupBy.md) instead.
- To compute aggregations and build the constituent tables in one pass, use [`partitioned_agg_by`](./partitionedAggBy.md).

## Examples

The following example partitions `source` by the single key column `X`. [`keys`](../partitioned-tables/keys.md) returns a table of the partitioned table's keys, `partition_keys`. Because `source` is static, [`constituent_tables`](../partitioned-tables/metadata-methods.md#constituent_tables) lists the constituent tables in the same order as the rows of `partition_keys`, so `const_table1` holds the rows where `X` is `A`.

```python order=source,partition_keys,const_table1,const_table2,const_table3
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

partitioned_table = source.partition_by(by="X")

partition_keys = partitioned_table.keys()

const_table1 = partitioned_table.constituent_tables[0]
const_table2 = partitioned_table.constituent_tables[1]
const_table3 = partitioned_table.constituent_tables[2]
```

The following example partitions the same `source` table by two key columns, `X` and `Y`. Each key is a combination of an `X` value and a `Y` value, so [`get_constituent`](../partitioned-tables/get-constituent.md) takes one value for each key column.

```python order=source,result_a_m
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

partitioned_table = source.partition_by(by=["X", "Y"])

result_a_m = partitioned_table.get_constituent(key_values=["A", "M"])
```

`result_a_m` contains the two rows of `source` where `X` is `A` and `Y` is `M`.

The following example partitions the same `source` table by `X` with `drop_keys=True`. Each constituent table contains only the `Y` and `Number` columns, because `X` is dropped. The partitioned table is still keyed by `X`, so [`get_constituent`](../partitioned-tables/get-constituent.md) retrieves a constituent table by its `X` value.

```python order=source,result_a
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

partitioned_table = source.partition_by(by="X", drop_keys=True)

result_a = partitioned_table.get_constituent(key_values="A")
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`from_constituent_tables`](../partitioned-tables/from-constituent-tables.md)
- [`from_partitioned_table`](../partitioned-tables/from-partitioned-table.md)
- [`get_constituent`](../partitioned-tables/get-constituent.md)
- [`keys`](../partitioned-tables/keys.md)
- [`constituent_tables`](../partitioned-tables/metadata-methods.md#constituent_tables)
- [`agg_by`](./aggBy.md)
- [`group_by`](./groupBy.md)
- [`partitioned_agg_by`](./partitionedAggBy.md)
- [`ungroup`](./ungroup.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.partition_by)
