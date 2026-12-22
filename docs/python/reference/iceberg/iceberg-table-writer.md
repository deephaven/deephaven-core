---
title: IcebergTableWriter
---

The `IcebergTableWriter` class writes Deephaven tables to an Iceberg table. Each instance belongs to a single [`IcebergTableAdapter`](./iceberg-table-adapter.md).

A table's definition is its column names, their data types, and which columns are partitioning columns. The writer's table definition is the one given in the [`TableParquetWriterOptions`](./table-parquet-writer-options.md) used to create it.

A single instance of an `IcebergTableWriter` can write as many Deephaven tables as needed to the associated Iceberg table if each Deephaven table has the writer's table definition, minus any partitioning columns. Creating a writer validates its table definition against the Iceberg table: it checks required fields and partitioning against the table's current schema and partition spec, and it matches columns to fields, including type compatibility, in the schema that the writer options' [schema provider](./schema-provider.md) selects (the current schema by default). Columns mapped explicitly with `field_id_to_column_name` are not checked for type compatibility. Writes made with that writer skip this schema validation, though each write still checks that its tables match the writer's non-partitioning columns. Using one `IcebergTableWriter` to write multiple Deephaven tables to the same Iceberg table is therefore faster than creating a new `IcebergTableWriter` for each Deephaven table.

If the Iceberg table is partitioned, each Deephaven table leaves out the partitioning columns, and their values come from the partition paths in the [`IcebergWriteInstructions`](./iceberg-write-instructions.md) passed to [`append`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableWriter.append). Deephaven can write only to Iceberg tables whose partition spec uses identity transforms, with partitioning columns of type boolean, int, long, float, double, `String`, or `LocalDate`. The writer's table definition must mark exactly the partition spec's fields as partitioning columns, must include every required field of the Iceberg schema, and must contain only columns that match a field in the Iceberg schema or name mapping. Otherwise, creating the writer fails.

## Constructors

The [`table_writer`](./iceberg-table-adapter.md#methods) method of an [`IcebergTableAdapter`](./iceberg-table-adapter.md) constructs an `IcebergTableWriter`:

```python syntax
iceberg_table_writer = iceberg_table_adapter.table_writer(
    writer_options: TableParquetWriterOptions,
)
```

## Parameters

<ParamTable>
<Param name="writer_options" type="TableParquetWriterOptions">

The [`TableParquetWriterOptions`](./table-parquet-writer-options.md) that specify the writer's table definition, how its columns map to Iceberg fields, the sort order for new data, data instructions such as S3 settings, and Parquet writing options.

</Param>
</ParamTable>

## Methods

- [`append`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableWriter.append): Appends the Deephaven table(s) in the provided [`IcebergWriteInstructions`](./iceberg-write-instructions.md) to the existing Iceberg table as new data files in a single [snapshot](https://iceberg.apache.org/terms/#snapshot), writing each table to its partition path if the Iceberg table is partitioned. A snapshot is the state of an Iceberg table at a point in time.

The Python `IcebergTableWriter` does not wrap the Java [`writeDataFiles`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html#writeDataFiles(io.deephaven.iceberg.util.IcebergWriteInstructions)) method, which writes data files without creating a snapshot.

## Examples

The following example creates an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md), uses its [`create_table`](./iceberg-catalog-adapter.md#methods) method to create a new Iceberg table and its [`IcebergTableAdapter`](./iceberg-table-adapter.md), and then creates an `IcebergTableWriter` that appends two tables with identical definitions to the non-partitioned Iceberg table.

This example uses the Docker deployment from the [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide. That deployment defines the `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint` variables.

Because `create_table` fails if the table already exists, the example first drops any existing `nyc.source` table. The Python module has no function for dropping a table, so the example calls the [`dropTable`](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/catalog/Catalog.html#dropTable(org.apache.iceberg.catalog.TableIdentifier,boolean)) method of the Java Iceberg catalog behind the adapter. Its second argument, `True`, also deletes the table's data files.

```python docker-config=iceberg order=source_2024,source_2025 reset
from deephaven.experimental import iceberg
from deephaven import empty_table
import jpy

rest_adapter = iceberg.adapter(
    name="rustfs-iceberg",
    properties={
        "type": "rest",
        "uri": catalog_uri,
        "client.region": aws_region,
        "s3.access-key-id": aws_access_key_id,
        "s3.secret-access-key": aws_secret_access_key,
        "s3.endpoint": s3_endpoint,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    },
)

# Create sample data tables
source_2024 = empty_table(100).update(
    ["Year = 2024", "X = i", "Y = 2 * X", "Z = randomDouble(-1, 1)"]
)
source_2025 = empty_table(50).update(
    ["Year = 2025", "X = 100 + i", "Y = 3 * X", "Z = randomDouble(-100, 100)"]
)

# Drop nyc.source if it exists, so that this example can run more than once
TableIdentifier = jpy.get_type("org.apache.iceberg.catalog.TableIdentifier")
rest_adapter.j_object.catalog().dropTable(TableIdentifier.parse("nyc.source"), True)

# Get the table definition and create the Iceberg table
source_def = source_2024.definition
source_adapter = rest_adapter.create_table(
    table_identifier="nyc.source", table_definition=source_def
)

# Configure the writer options
writer_options = iceberg.TableParquetWriterOptions(table_definition=source_def)

# Create the writer and append the data
source_writer = source_adapter.table_writer(writer_options=writer_options)
source_writer.append(iceberg.IcebergWriteInstructions([source_2024, source_2025]))
```

For how to build write instructions for a partitioned Iceberg table, see the partitioned example in [`IcebergWriteInstructions`](./iceberg-write-instructions.md#examples). For a complete partitioned write, see [Partitioned Iceberg tables](../../how-to-guides/data-import-export/iceberg.md#partitioned-iceberg-tables).

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`SchemaProvider`](./schema-provider.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`IcebergTableWriter` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTableWriter.html)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableWriter)
