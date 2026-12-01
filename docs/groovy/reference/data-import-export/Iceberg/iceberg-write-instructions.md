---
title: IcebergWriteInstructions
---

The `IcebergWriteInstructions` class specifies the Deephaven tables to write to an Iceberg table and, for a partitioned Iceberg table, the partition path for each. To write the tables, pass an `IcebergWriteInstructions` to the [`append`](./iceberg-table-writer.md#methods) or [`writeDataFiles`](./iceberg-table-writer.md#methods) method of an [`IcebergTableWriter`](./iceberg-table-writer.md).

## Constructors

Construct an `IcebergWriteInstructions` with its [builder](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html):

```groovy syntax
import io.deephaven.iceberg.util.IcebergWriteInstructions

instructions = IcebergWriteInstructions.builder()
    .addTables(table1, table2)
    .addPartitionPaths(partitionPath1, partitionPath2)
    .build()
```

The builder provides the following methods for adding tables and partition paths:

- [`addAllPartitionPaths`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html#addAllPartitionPaths(java.lang.Iterable)): Adds all specified partition paths to the write instructions. This method takes an `Iterable<String>` of partition paths.
- [`addAllTables`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html#addAllTables(java.lang.Iterable)): Adds all specified Deephaven tables to the write instructions. This method takes an `Iterable<? extends Table>` of Deephaven tables.
- [`addPartitionPaths`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html#addPartitionPaths(java.lang.String)): Adds the specified partition path(s) to the write instructions. This method takes a single `String`, or one or more strings passed as varargs (`String...`). To pass a collection, use `addAllPartitionPaths`.
- [`addTables`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html#addTables(io.deephaven.engine.table.Table)): Adds the specified Deephaven table(s) to the write instructions. This method takes a single `Table`, or one or more tables passed as varargs (`Table...`). To pass a collection, use `addAllTables`.

## Parameters

The builder methods set the following values:

- `tables`: The Deephaven tables to write. At least one table is required. Each table must have the same columns, with the same names and types, as the non-partitioning columns of the writer's table definition, which is the `tableDefinition` of the [`TableParquetWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html) used to create the [`IcebergTableWriter`](./iceberg-table-writer.md). Column order does not matter. The tables must not include partitioning columns. The writer checks the table definitions when it writes the tables.
- `partitionPaths`: The partition paths where each table is written. For a partitioned Iceberg table, provide one partition path for each table, in the same order as the tables. For a non-partitioned Iceberg table, do not provide partition paths. `partitionPaths` then defaults to an empty list, and the writer writes the Deephaven tables to the root data directory of the Iceberg table.

A partition path is a string that names the Iceberg partition a table is written to. It has one `name=value` pair for each partitioning column of the Iceberg table, in the order the Iceberg table defines them, separated by `/`. For example, if the Iceberg table is partitioned by `Year` and `Month`, a partition path could be `Year=2021/Month=01`.

[`build`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html#build()) throws an `IllegalArgumentException` if no tables were added, or if partition paths were added and their number differs from the number of tables. When it writes the tables, the `IcebergTableWriter` throws an `IllegalArgumentException` if partition paths are missing for a partitioned Iceberg table, are given for a non-partitioned one, or do not match the Iceberg table's partitioning columns. It throws a [`TableDefinition.IncompatibleTableDefinitionException`](/core/javadoc/io/deephaven/engine/table/TableDefinition.IncompatibleTableDefinitionException.html) if a table's columns do not match the writer's non-partitioning columns.

## Methods

- [`partitionPaths`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.html#partitionPaths()): Returns the partition paths where each table is written.
- [`tables`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.html#tables()): Returns the Deephaven tables to write.

## Examples

The following example constructs an `IcebergWriteInstructions` for writing a single table to a non-partitioned Iceberg table:

```groovy order=source
import io.deephaven.iceberg.util.IcebergWriteInstructions

source = emptyTable(10).update("X = i", "Y = 0.1 * X", "Z = pow(Y, 2)")

instructions = IcebergWriteInstructions.builder().addTables(source).build()
```

The following example constructs an `IcebergWriteInstructions` for writing two tables with the same definition to a non-partitioned Iceberg table, in which `Year` is an ordinary column:

```groovy order=source2024,source2025
import io.deephaven.iceberg.util.IcebergWriteInstructions

source2024 = emptyTable(100).update("Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)")
source2025 = emptyTable(50).update("Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)")

instructions = IcebergWriteInstructions.builder().addTables(source2024, source2025).build()
```

The following example constructs an `IcebergWriteInstructions` for writing the same two tables to an Iceberg table partitioned by `Year`. Each table goes to the partition named by its partition path. The example drops the `Year` column from each table with [`dropColumns`](../../table-operations/select/drop-columns.md), because the partition path supplies its value:

```groovy order=source2024,source2025
import io.deephaven.iceberg.util.IcebergWriteInstructions

source2024 = emptyTable(100).update("Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)")
source2025 = emptyTable(50).update("Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)")

instructions = IcebergWriteInstructions.builder()
    .addTables(source2024.dropColumns("Year"), source2025.dropColumns("Year"))
    .addPartitionPaths("Year=2024", "Year=2025")
    .build()
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`dropColumns`](../../table-operations/select/drop-columns.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`TableParquetWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html)
- [`IcebergWriteInstructions.Builder`](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.Builder.html)
- [`TableDefinition.IncompatibleTableDefinitionException`](/core/javadoc/io/deephaven/engine/table/TableDefinition.IncompatibleTableDefinitionException.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergWriteInstructions.html)
