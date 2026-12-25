---
title: PartitionedTable metadata properties
---

A [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) has properties that describe it. They are properties rather than methods, so they are read without parentheses.

A [partitioned table](../../../how-to-guides/partitioned-tables.md) is built on an ordinary table that has one row for each constituent table. The constituent column holds the constituent tables. Any key columns hold the values that identify each constituent.

The examples on this page show the properties of `partitioned_table`, which is created with [`partition_by`](../group-and-aggregate/partitionBy.md) in the following code block:

```python test-set=1 order=source
from deephaven import empty_table

source = empty_table(5).update(["IntCol = i", "StrCol = `value`"])
partitioned_table = source.partition_by(["IntCol"])
```

## `constituent_changes_permitted`

Whether the set of constituent tables can change. The set changes when the [underlying table](#table) adds or removes a row, or replaces the table in a row. When this property is `False`, rows in the underlying table also cannot shift to new positions.

This property does not describe the data inside the constituent tables. When it is `False`, the data in the constituent tables can still change.

It is always `False` when the underlying table is static. For a partitioned table created with [`partition_by`](../group-and-aggregate/partitionBy.md), it is `True` when the source table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), because new key values add constituents.

```python syntax
PartitionedTable.constituent_changes_permitted -> bool
```

```python test-set=1 order=:log
print(partitioned_table.constituent_changes_permitted)
```

## `constituent_column`

The name of the column that holds the constituent tables. It is `__CONSTITUENT__` for partitioned tables created with [`partition_by`](../group-and-aggregate/partitionBy.md) or [`from_constituent_tables`](./from-constituent-tables.md). Partitioned tables created another way can use a different name.

```python syntax
PartitionedTable.constituent_column -> str
```

```python test-set=1 order=:log
print(partitioned_table.constituent_column)
```

## `constituent_table_columns`

The [`ColumnDefinition`](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnDefinition) of each column in the constituent tables. These are the values of the [`constituent_table_definition`](#constituent_table_definition).

```python syntax
PartitionedTable.constituent_table_columns -> Sequence[ColumnDefinition]
```

```python test-set=1 order=:log
for col in partitioned_table.constituent_table_columns:
    print(col.name, col.data_type)
```

## `constituent_table_definition`

The [`TableDefinition`](/core/pydoc/code/deephaven.table.html#deephaven.table.TableDefinition) of the constituent tables, which maps each column name to its column definition.

Every constituent table has the same number of columns as this definition, with the same names and data types. The column order can differ between constituents.

```python syntax
PartitionedTable.constituent_table_definition -> TableDefinition
```

```python test-set=1 order=definition
definition = partitioned_table.constituent_table_definition.table
```

## `constituent_tables`

The current constituent tables, as a sequence of [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) objects in the order of the [underlying table](#table). When [`constituent_changes_permitted`](#constituent_changes_permitted) is `True`, the result can differ each time the property is read.

```python syntax
PartitionedTable.constituent_tables -> Sequence[Table]
```

```python test-set=1 order=:log,first_constituent
tables = partitioned_table.constituent_tables
print(len(tables))

first_constituent = tables[0]
```

## `is_refreshing`

Whether the [underlying table](#table) is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), which means that it can change over time. It is always `True` when any constituent table is refreshing.

```python syntax
PartitionedTable.is_refreshing -> bool
```

```python test-set=1 order=:log
print(partitioned_table.is_refreshing)
```

## `key_columns`

The names of the key columns, in order. The sequence is empty when the partitioned table has no key columns. To get the key values, use [`keys`](./keys.md).

```python syntax
PartitionedTable.key_columns -> Sequence[str]
```

```python test-set=1 order=:log
print(partitioned_table.key_columns)
```

## `table`

The underlying [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) of the partitioned table. It has one row for each constituent table, and contains the constituent column, any key columns, and any other columns.

```python syntax
PartitionedTable.table -> Table
```

```python test-set=1 order=underlying_table
underlying_table = partitioned_table.table
```

## `unique_keys`

Whether each combination of key values is guaranteed to identify only one constituent table.

The value is set when the partitioned table is created. It is not computed from the data, so it can be `False` even when no keys are repeated. It is `True` for partitioned tables created with [`partition_by`](../group-and-aggregate/partitionBy.md).

```python syntax
PartitionedTable.unique_keys -> bool
```

```python test-set=1 order=:log
print(partitioned_table.unique_keys)
```

## `update_graph`

The [update graph](../../../conceptual/dag.md) that the partitioned table belongs to, as an [`UpdateGraph`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.UpdateGraph). An update graph tracks dependencies between tables and propagates changes through them. See the table property [`update_graph`](../metadata/update_graph.md) for how to use it.

```python syntax
PartitionedTable.update_graph -> UpdateGraph
```

```python test-set=1 order=:log
print(partitioned_table.update_graph)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`from_constituent_tables`](./from-constituent-tables.md)
- [`keys`](./keys.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`update`](../select/update.md)
- [`update_graph`](../metadata/update_graph.md)
- [`ColumnDefinition` Pydoc](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnDefinition)
- [`TableDefinition` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.TableDefinition)
- [`UpdateGraph` Pydoc](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.UpdateGraph)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable)
