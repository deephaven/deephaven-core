---
title: meta_table
---

The `meta_table` property returns a new table containing metadata about the source table's columns.

## Syntax

```python syntax
source.meta_table -> Table
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A table with one row per column of the source table, and the following columns:

- `Name`: The column's name.
- `DataType`: The column's data type, as a Java type name such as `int`, `double`, or `java.lang.String`.
- `ColumnType`: `Normal` for a normal column, or `Partitioning` for a partitioning column. A partitioning column takes its values from the storage layout, such as the `key=value` directory names in a [key-value partitioned Parquet directory](../../../how-to-guides/data-import-export/parquet-formats.md#key-value-partitioned-directories) — not from the data files.
- `IsPartitioning`: `true` if the column is a partitioning column, `false` otherwise.

## Example

The following example creates a table of temperature readings taken on three days in January and a metadata table for it. It then [averages](../group-and-aggregate/avgBy.md) the readings for each day and creates a metadata table for the result. Comparing the two metadata tables shows that the `Temp` column changes from an `int` column to a `double` column.

```python order=source,source_meta,result,result_meta
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("Day", ["Jan 1", "Jan 1", "Jan 2", "Jan 2", "Jan 3", "Jan 3"]),
        int_col("Temp", [45, 62, 48, 63, 39, 59]),
    ]
)

source_meta = source.meta_table

result = source.avg_by(by=["Day"])

result_meta = result.meta_table
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [`avg_by`](../group-and-aggregate/avgBy.md)
- [`columns`](./columns.md)
- [`new_table`](../create/newTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.meta_table)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#meta())
