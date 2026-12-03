---
title: columns
---

The `columns` property returns all of a table's column definitions as a list of [`ColumnDefinition`](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnDefinition) objects. To get only the column names, use [`column_names`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.column_names).

## Syntax

```python syntax
source.columns -> list[ColumnDefinition]
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A `list` of [`ColumnDefinition`](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnDefinition) objects, one per column, in table order. Each `ColumnDefinition` has the following properties:

- `name`: The column's name, as a `str`.
- `data_type`: The column's data type, as a [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType).
- `component_type`: The element type of an array or vector column, as a [`DType`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType), or `None` if the column has no component type.
- `column_type`: The column's [`ColumnType`](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnType), either `ColumnType.NORMAL` or `ColumnType.PARTITIONING`.

## Examples

The following example creates a [static](../../../conceptual/table-types.md#static-tables) table with [`new_table`](../create/newTable.md) and a [ticking](../../../conceptual/table-types.md) table with [`time_table`](../create/timeTable.md), then reads `columns` on each table and prints a dictionary that maps each column's `name` to its `data_type`. The output is `{'Symbol': java.lang.String, 'Shares': int, 'Price': double}` for `source` and `{'Timestamp': java.time.Instant}` for `tt`. `columns` works the same way on static and ticking tables.

```python ticking-table order=:log
from deephaven import new_table, time_table
from deephaven.column import double_col, int_col, string_col

source = new_table(
    [
        string_col("Symbol", ["AAPL"]),
        int_col("Shares", [100]),
        double_col("Price", [182.5]),
    ]
)

tt = time_table("PT1S")

print({col.name: col.data_type for col in source.columns})
print({col.name: col.data_type for col in tt.columns})
```

The following example prints the name, data type, and column type of each column definition in a table. The output is `Symbol java.lang.String ColumnType.NORMAL` and `Shares int ColumnType.NORMAL`.

```python order=:log
from deephaven import new_table
from deephaven.column import int_col, string_col

source = new_table(
    [
        string_col("Symbol", ["AAPL", "MSFT"]),
        int_col("Shares", [100, 250]),
    ]
)

for col in source.columns:
    print(col.name, col.data_type, col.column_type)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`has_columns`](./has_columns.md)
- [`meta_table`](./meta_table.md)
- [`new_table`](../create/newTable.md)
- [`time_table`](../create/timeTable.md)
- [`column_names` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.column_names)
- [`ColumnDefinition` Pydoc](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnDefinition)
- [`ColumnType` Pydoc](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnType)
- [`columns` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.columns)
- [`DType` Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.DType)
