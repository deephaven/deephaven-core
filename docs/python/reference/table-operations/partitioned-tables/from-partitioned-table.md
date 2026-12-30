---
title: from_partitioned_table
---

`from_partitioned_table` creates a [partitioned table](../../../how-to-guides/partitioned-tables.md) from an ordinary table that has a column of tables. Each table in that column becomes a constituent table, and the column is called the constituent column. The other columns can serve as key columns, which identify each constituent.

The [`agg.partition`](../group-and-aggregate/AggPartition.md) aggregation produces such a table. So does the [`table`](./metadata-methods.md#table) property of an existing partitioned table.

It is a class method of [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable), so it can be called on the class or on an instance.

## Syntax

```python syntax
PartitionedTable.from_partitioned_table(
    table: Table,
    key_cols: str | Sequence[str] | None = None,
    unique_keys: bool | None = None,
    constituent_column: str | None = None,
    constituent_table_columns: TableDefinitionLike | None = None,
    constituent_changes_permitted: bool | None = None,
) -> PartitionedTable
```

## Parameters

> [!IMPORTANT]
> Set all of the optional parameters, or none of them. Setting only some of them raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). When none are set, their values are [inferred from `table`](#inferred-values).

<ParamTable>
<Param name="table" type="Table">

The table that holds the constituent tables. Every constituent table must have the same column names and data types.

</Param>
<Param name="key_cols" type="str | Sequence[str] | None" optional>

The key column(s) of `table`.

</Param>
<Param name="unique_keys" type="bool | None" optional>

Whether each combination of key values is guaranteed to appear in only one row of `table`. The value is not checked against the data. If it is `True` and a combination is repeated, [`keys`](./keys.md) returns duplicate rows.

</Param>
<Param name="constituent_column" type="str | None" optional>

The name of the column in `table` that holds the constituent tables.

</Param>
<Param name="constituent_table_columns" type="TableDefinitionLike | None" optional>

The column definitions of the constituent tables, as a [`TableDefinitionLike`](../create/TableDefinitionLike.md).

</Param>
<Param name="constituent_changes_permitted" type="bool | None" optional>

Whether the set of constituent tables can change, which happens when `table` adds, removes, or replaces rows in the constituent column. When `table` is static, this value is ignored and treated as `False`.

The value is not checked when the partitioned table is created. If it is `False` and the set of constituent tables changes, or rows in `table` shift to new positions, the result of [`merge`](./partitioned-table-merge.md) fails with an error.

</Param>
</ParamTable>

### Inferred values

When only `table` is given, the other values are inferred as follows:

| Parameter                       | Inferred value                                                     |
| ------------------------------- | ------------------------------------------------------------------ |
| `key_cols`                      | Every column that does not hold tables                             |
| `unique_keys`                   | `False`                                                            |
| `constituent_column`            | The one column that holds tables                                   |
| `constituent_table_columns`     | The column definitions of the first constituent table              |
| `constituent_changes_permitted` | The value of [`table.is_refreshing`](../metadata/is_refreshing.md) |

For the values to be inferred, `table` must have exactly one column that holds tables, and at least one row. Otherwise, the call raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

## Returns

A [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable).

## Examples

### Infer the values

The following example creates a table of tables with [`agg_by`](../group-and-aggregate/aggBy.md) and [`agg.partition`](../group-and-aggregate/AggPartition.md), then creates a partitioned table from it. `Y` is the only column that does not hold tables, so it becomes the key column.

```python test-set=1 order=result,agg_table,source
from deephaven.table import PartitionedTable
from deephaven import agg, empty_table

source = empty_table(20).update(["X = i", "Y = i % 4", "Z = X * Y"])

agg_table = source.agg_by(agg.partition("Constituent"), by=["Y"])

pt = PartitionedTable.from_partitioned_table(agg_table)

result = pt.get_constituent(2)
```

### Set every value

The following example sets all of the optional parameters. [`agg_by`](../group-and-aggregate/aggBy.md) produces one row for each value of `Y`, so `unique_keys` can be `True`. `agg_table` is static, so `constituent_changes_permitted` is `False`.

```python test-set=1 order=result_explicit
pt_explicit = PartitionedTable.from_partitioned_table(
    table=agg_table,
    key_cols="Y",
    unique_keys=True,
    constituent_column="Constituent",
    constituent_table_columns=source.definition,
    constituent_changes_permitted=False,
)

result_explicit = pt_explicit.get_constituent(2)
```

## Related documentation

- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`agg_by`](../group-and-aggregate/aggBy.md)
- [`agg.partition`](../group-and-aggregate/AggPartition.md)
- [`empty_table`](../create/emptyTable.md)
- [`from_constituent_tables`](./from-constituent-tables.md)
- [`get_constituent`](./get-constituent.md)
- [`is_refreshing`](../metadata/is_refreshing.md)
- [`keys`](./keys.md)
- [`merge`](./partitioned-table-merge.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`TableDefinitionLike`](../create/TableDefinitionLike.md)
- [`update`](../select/update.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.from_partitioned_table)
