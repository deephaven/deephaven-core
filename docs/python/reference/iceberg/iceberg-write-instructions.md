---
title: IcebergWriteInstructions
---

The `IcebergWriteInstructions` class specifies the Deephaven tables to write to an Iceberg table and, for a partitioned Iceberg table, the partition path for each. To write the tables, pass an `IcebergWriteInstructions` to the [`append`](./iceberg-table-writer.md#methods) method of an [`IcebergTableWriter`](./iceberg-table-writer.md).

## Syntax

```python syntax
IcebergWriteInstructions(
    tables: Table | Sequence[Table],
    partition_paths: str | Sequence[str] | None = None,
)
```

## Parameters

<ParamTable>
<Param name="tables" type="Table | Sequence[Table]">

The Deephaven table(s) to write. At least one table is required. Each table must have the same columns, with the same names and types, as the non-partitioning columns of the writer's table definition, which is the `table_definition` of the [`TableParquetWriterOptions`](./table-parquet-writer-options.md) used to create the [`IcebergTableWriter`](./iceberg-table-writer.md). Column order does not matter. The tables must not include partitioning columns. The writer checks the table definitions when it writes the tables.

</Param>
<Param name="partition_paths" type="str | Sequence[str] | None" Optional>

The partition paths where each table is written. A partition path is a string that names the Iceberg partition a table is written to. It has one `name=value` pair for each partitioning column of the Iceberg table, in the order the Iceberg table defines them, separated by `/`. For example, if the Iceberg table is partitioned by `Year` and `Month`, a partition path could be `Year=2021/Month=01`.

When writing to a partitioned Iceberg table, provide one partition path for each table in `tables`, in the same order as the tables.

When writing to a non-partitioned Iceberg table, do not provide partition paths. `partition_paths` defaults to `None`, and the writer writes the Deephaven tables to the root data directory of the Iceberg table.

When it writes the tables, the `IcebergTableWriter` raises an error if partition paths are missing for a partitioned Iceberg table, are given for a non-partitioned one, or do not match the Iceberg table's partitioning columns, or if a table's columns do not match the writer's non-partitioning columns. For the errors the constructor raises, see [Constructors](#constructors).

</Param>
</ParamTable>

## Methods

None.

## Constructors

Construct an `IcebergWriteInstructions` by calling the class directly, as shown in [Syntax](#syntax). The constructor raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if no tables are given, or if partition paths are given and their number differs from the number of tables.

## Examples

The following example creates an `IcebergWriteInstructions` for writing a single table to a non-partitioned Iceberg table:

```python order=source
from deephaven.experimental import iceberg
from deephaven import empty_table

source = empty_table(10).update(["X = i", "Y = 0.1 * X", "Z = pow(Y, 2)"])

write_instructions = iceberg.IcebergWriteInstructions(source)
```

The following example creates an `IcebergWriteInstructions` for writing two tables with the same definition to a non-partitioned Iceberg table, in which `Year` is an ordinary column:

```python order=source_2024,source_2025
from deephaven.experimental import iceberg
from deephaven import empty_table

source_2024 = empty_table(100).update(
    ["Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)"]
)
source_2025 = empty_table(50).update(
    ["Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)"]
)

write_instructions = iceberg.IcebergWriteInstructions([source_2024, source_2025])
```

The following example creates an `IcebergWriteInstructions` for writing the same two tables to an Iceberg table partitioned by `Year`. Each table goes to the partition named by its partition path. The example drops the `Year` column from each table with [`drop_columns`](../table-operations/select/drop-columns.md), because the partition path supplies its value:

```python order=source_2024,source_2025
from deephaven.experimental import iceberg
from deephaven import empty_table

source_2024 = empty_table(100).update(
    ["Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)"]
)
source_2025 = empty_table(50).update(
    ["Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)"]
)

write_instructions = iceberg.IcebergWriteInstructions(
    [source_2024.drop_columns("Year"), source_2025.drop_columns("Year")],
    partition_paths=["Year=2024", "Year=2025"],
)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`drop_columns`](../table-operations/select/drop-columns.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergWriteInstructions)
