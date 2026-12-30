---
title: from_constituent_tables
---

`from_constituent_tables` creates a [partitioned table](../../../how-to-guides/partitioned-tables.md) from existing tables. Each table passed to it becomes a constituent table, which is one of the tables that a partitioned table holds.

It is a class method of [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable), so it can be called on the class or on an instance.

## Syntax

```python syntax
PartitionedTable.from_constituent_tables(
    tables: Sequence[Table],
    constituent_table_columns: TableDefinitionLike | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="tables" type="Sequence[Table]">

The constituent tables. At least one table is required.

All of the tables must have the same column names and data types. The column order can differ.

</Param>
<Param name="constituent_table_columns" type="TableDefinitionLike | None" optional>

The column definitions of the constituent tables, as a [`TableDefinitionLike`](../create/TableDefinitionLike.md). Every table in `tables` must match it. The default is `None`, which uses the column definitions of the first table.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) with one row for each constituent table, in the order given. It has the following properties:

- The [constituent column](./metadata-methods.md#constituent_column) is named `__CONSTITUENT__`. It is the only column.
- There are no [key columns](./metadata-methods.md#key_columns), so constituents cannot be looked up by key.
- [`unique_keys`](./metadata-methods.md#unique_keys) and [`constituent_changes_permitted`](./metadata-methods.md#constituent_changes_permitted) are `False`.

## Examples

The following example creates a partitioned table from two tables. `result` is the partitioned table's underlying [`table`](./metadata-methods.md#table), which has one row for each constituent. `merged` is the output of [`merge`](./partitioned-table-merge.md), which stacks the constituents.

```python order=result,merged,source1,source2
from deephaven.table import PartitionedTable
from deephaven import empty_table

source1 = empty_table(5).update(["X = i", "Y = (i % 2 == 0) ? `A` : `B`"])
source2 = empty_table(5).update(["X = i + 2", "Y = (i % 3 == 1) ? `C` : `B`"])

pt = PartitionedTable.from_constituent_tables(tables=[source1, source2])

result = pt.table
merged = pt.merge()
```

The following example passes `constituent_table_columns` as a dictionary of column names and data types. The call raises an error if a table does not match the definition, so an explicit definition checks that the tables have the expected columns.

```python order=result,source1,source2
from deephaven.table import PartitionedTable
from deephaven import dtypes as dht
from deephaven import empty_table

source1 = empty_table(5).update(["X = i", "Y = (i % 2 == 0) ? `A` : `B`"])
source2 = empty_table(5).update(["X = i + 2", "Y = (i % 3 == 1) ? `C` : `B`"])

pt = PartitionedTable.from_constituent_tables(
    tables=[source1, source2],
    constituent_table_columns={"X": dht.int32, "Y": dht.string},
)

result = pt.merge()
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`from_partitioned_table`](./from-partitioned-table.md)
- [`merge`](./partitioned-table-merge.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`TableDefinitionLike`](../create/TableDefinitionLike.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.from_constituent_tables)
