---
title: IcebergTableWriter
---

The `IcebergTableWriter` class writes Deephaven tables to an Iceberg table. Each instance belongs to a single [`IcebergTableAdapter`](./iceberg-table-adapter.md).

A table's definition is its column names, their data types, and which columns are partitioning columns. The writer's table definition is the one given in the [`TableParquetWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html) used to create it.

A single instance of an `IcebergTableWriter` can write as many Deephaven tables as needed to the associated Iceberg table if each Deephaven table has the writer's table definition, minus any partitioning columns. Creating a writer validates its table definition against the Iceberg table: it checks required fields and partitioning against the table's current schema and partition spec, and it matches columns to fields, including type compatibility, in the schema that the writer options' [schema provider](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html) selects (the current schema by default). Columns mapped explicitly with `fieldIdToColumnName` are not checked for type compatibility. Writes made with that writer skip this schema validation, though each write still checks that its tables match the writer's non-partitioning columns. Using one `IcebergTableWriter` to write multiple Deephaven tables to the same Iceberg table is therefore faster than creating a new `IcebergTableWriter` for each Deephaven table.

If the Iceberg table is partitioned, each Deephaven table leaves out the partitioning columns, and their values come from the partition paths in the [`IcebergWriteInstructions`](./iceberg-write-instructions.md) passed to [`append`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html#append(io.deephaven.iceberg.util.IcebergWriteInstructions)) or [`writeDataFiles`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html#writeDataFiles(io.deephaven.iceberg.util.IcebergWriteInstructions)). Deephaven can write only to Iceberg tables whose partition spec uses identity transforms, with partitioning columns of type boolean, int, long, float, double, `String`, or `LocalDate`. The writer's table definition must mark exactly the partition spec's fields as partitioning columns, must include every required field of the Iceberg schema, and must contain only columns that match a field in the Iceberg schema or name mapping. Otherwise, creating the writer fails.

## Constructors

The [`IcebergTableAdapter.tableWriter`](./iceberg-table-adapter.md#methods) method constructs an `IcebergTableWriter`:

```groovy syntax
import io.deephaven.iceberg.util.*

icebergTableWriter = icebergTableAdapter.tableWriter(TableWriterOptions tableWriterOptions)
```

## Parameters

- `tableWriterOptions`: The [`TableWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableWriterOptions.html) that specify the writer's table definition, how its columns map to Iceberg fields, the sort order for new data, and data instructions such as S3 settings.

[`tableWriter`](./iceberg-table-adapter.md#methods) accepts only [`TableParquetWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html), which also sets Parquet writing options, and throws an `IllegalArgumentException` for any other implementation.

## Methods

- [`append`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html#append(io.deephaven.iceberg.util.IcebergWriteInstructions)): Append the Deephaven table(s) in the provided [`IcebergWriteInstructions`](./iceberg-write-instructions.md) to the existing Iceberg table as new data files in a single [snapshot](https://iceberg.apache.org/terms/#snapshot), writing each table to its partition path if the Iceberg table is partitioned. A snapshot is the state of an Iceberg table at a point in time.
- [`writeDataFiles`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html#writeDataFiles(io.deephaven.iceberg.util.IcebergWriteInstructions)): Write data from the Deephaven table(s) in the provided `IcebergWriteInstructions` to the Iceberg table without creating a new snapshot, and return the list of data files written. The caller can use these data files to create a transaction or snapshot.

## Examples

The following example creates an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md), drops any existing `nyc.source` table so the example can run more than once, uses its [`createTable`](./iceberg-catalog-adapter.md#methods) method to create a new Iceberg table and its [`IcebergTableAdapter`](./iceberg-table-adapter.md), and then creates an `IcebergTableWriter` that appends two tables with identical definitions to the non-partitioned Iceberg table.

This example uses the Docker deployment from the [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide. That deployment defines the `catalogUri`, `awsRegion`, `awsAccessKeyId`, `awsSecretAccessKey`, and `s3Endpoint` variables.

```groovy docker-config=iceberg order=sourceData2024,sourceData2025 reset
import io.deephaven.iceberg.util.*
import org.apache.iceberg.catalog.TableIdentifier

restAdapter = IcebergTools.createAdapter(
    "rustfs-iceberg",
    [
        "type": "rest",
        "uri": catalogUri,
        "client.region": awsRegion,
        "s3.access-key-id": awsAccessKeyId,
        "s3.secret-access-key": awsSecretAccessKey,
        "s3.endpoint": s3Endpoint,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
    ]
)

// Create sample data tables
sourceData2024 = emptyTable(100).update("Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)")
sourceData2025 = emptyTable(50).update("Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)")

// Drop nyc.source if it exists, so that this example can run more than once
restAdapter.catalog().dropTable(TableIdentifier.parse("nyc.source"), true)

// Get the table definition and create the Iceberg table
sourceDef = sourceData2024.getDefinition()
sourceAdapter = restAdapter.createTable("nyc.source", sourceDef)

// Configure the writer options
writerOptions = TableParquetWriterOptions.builder()
    .tableDefinition(sourceDef)
    .build()

// Create the writer and append the data
sourceWriter = sourceAdapter.tableWriter(writerOptions)
sourceWriter.append(IcebergWriteInstructions.builder()
    .addTables(sourceData2024, sourceData2025).build())
```

For how to build write instructions for a partitioned Iceberg table, see the partitioned example in [`IcebergWriteInstructions`](./iceberg-write-instructions.md#examples). For a complete partitioned write, see [Partitioned Iceberg tables](../../../how-to-guides/data-import-export/iceberg.md#partitioned-iceberg-tables).

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`SchemaProvider`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html)
- [`TableParquetWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html)
- [`TableWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableWriterOptions.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html)
