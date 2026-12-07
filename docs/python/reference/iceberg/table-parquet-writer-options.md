---
title: TableParquetWriterOptions
---

The `TableParquetWriterOptions` class configures how an [`IcebergTableWriter`](./iceberg-table-writer.md) writes Deephaven tables to an Iceberg table as Parquet data files: which columns to write, how they map to Iceberg columns, Parquet compression and encoding settings, the sort order, and instructions for the storage system. To create a writer with these options, pass them to the [`table_writer`](./iceberg-table-adapter.md#methods) method of an [`IcebergTableAdapter`](./iceberg-table-adapter.md).

## Syntax

```python syntax
TableParquetWriterOptions(
    table_definition: TableDefinition | Mapping[str, DType] | Iterable[ColumnDefinition] | JType,
    schema_provider: SchemaProvider | None = None,
    field_id_to_column_name: dict[int, str] | None = None,
    compression_codec_name: str | None = None,
    maximum_dictionary_keys: int | None = None,
    maximum_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    sort_order_provider: SortOrderProvider | None = None,
    data_instructions: s3.S3Instructions | None = None,
)
```

## Parameters

<ParamTable>
<Param name="table_definition" type="TableDefinition | Mapping[str, DType] | Iterable[ColumnDefinition] | JType">

The [table definition](../table-operations/create/TableDefinitionLike.md) to use when writing Iceberg data files. Every column in the definition must map to a field in the Iceberg schema. The definition can omit optional Iceberg fields, but it must include every required field and, as partitioning columns, every partition field of the table's partition spec. The tables that the writer writes must have the same columns as the definition's non-partitioning columns. The provided definition must contain at least one column.

Constructing `TableParquetWriterOptions` does not check the definition against the Iceberg table. [`table_writer`](./iceberg-table-adapter.md#methods) checks the schema, required-field, and partition requirements when it creates the writer, and fails if the table's partition spec uses any transform other than identity. The writer checks each table's columns when it writes that table.

</Param>
<Param name="schema_provider" type="SchemaProvider | None" Optional>

Extracts a schema from an Iceberg table. Deephaven uses the schema with `field_id_to_column_name` to map Deephaven columns from the table definition to Iceberg columns. Use [`SchemaProvider`](./schema-provider.md) to create one from the current schema, a schema ID, a snapshot ID, or the current snapshot. Defaults to `None`, which uses the current schema of the table.

</Param>
<Param name="field_id_to_column_name" type="dict[int, str] | None" Optional>

A one-to-one mapping of Iceberg field IDs to Deephaven column names from the table definition. A field ID is the integer that an [Iceberg schema](https://iceberg.apache.org/spec/#schemas-and-data-types) assigns to each column, and it stays the same when the column is renamed. The field IDs must exist in the schema that `schema_provider` selects, and every column name in the map must exist in `table_definition`. Columns that are not in the map are matched to Iceberg fields through the table's `schema.name-mapping.default` property, if it is set, and otherwise by column name. Defaults to `None`, which matches every column this way.

</Param>
<Param name="compression_codec_name" type="str | None" Optional>

The compression codec to use for writing the Parquet file. Allowed values include `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `LZO`, `LZ4`, `LZ4_RAW`, and `ZSTD`. Defaults to `None`, which uses `SNAPPY`.

</Param>
<Param name="maximum_dictionary_keys" type="int | None" Optional>

The maximum number of unique keys the Parquet writer adds to a dictionary page before it switches to non-dictionary encoding. In [dictionary encoding](https://parquet.apache.org/docs/file-format/data-pages/encodings/), each distinct value is stored once in a dictionary page, and the column data stores indexes into it. This setting applies only to string columns and to string array and string vector columns. Defaults to `None`, which uses 2^20 (1,048,576).

</Param>
<Param name="maximum_dictionary_size" type="int | None" Optional>

The maximum number of bytes the Parquet writer adds to a dictionary page before it switches to non-dictionary encoding. This setting applies only to string columns and to string array and string vector columns. Defaults to `None`, which uses 2^20 (1,048,576).

</Param>
<Param name="target_page_size" type="int | None" Optional>

The target Parquet file page size in bytes. Must be at least 2^11 bytes (2 KiB). Defaults to `None`, which uses 2^16 bytes (64 KiB). The `Parquet.minTargetPageSize` and `Parquet.defaultTargetPageSize` configuration properties change the minimum and the default.

</Param>
<Param name="sort_order_provider" type="SortOrderProvider | None" Optional>

The sort order for new data that this writer adds to an Iceberg table. Create one with [`SortOrderProvider`](./sort-order-provider.md). Deephaven fixes the sort order when it creates the writer, so later changes to the table's sort order do not affect that writer. Defaults to `None`, which uses the table's default sort order. If the table has no sort order, Deephaven does not sort new data. See the [Iceberg spec](https://iceberg.apache.org/spec/#sorting) for more details about sort order.

</Param>
<Param name="data_instructions" type="s3.S3Instructions | None" Optional>

Instructions for writing data files to a non-local file system, such as S3. Create them with [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions). Defaults to `None`, which derives the data instructions from the catalog properties.

</Param>
</ParamTable>

## Methods

None.

## Constructors

Construct a `TableParquetWriterOptions` by calling the class directly, with the parameters shown in [Syntax](#syntax).

## Examples

The examples below use a REST catalog and a [RustFS](https://rustfs.com/) S3-compatible object store, such as those in the [Deephaven example Iceberg REST catalog deployment](https://github.com/deephaven-examples/deephaven-iceberg-rest-catalog/). The examples use the variables `aws_region`, `s3_endpoint`, `aws_access_key_id`, `aws_secret_access_key`, `catalog_uri`, and `warehouse_location` for the S3 and Iceberg catalog connection details. The example deployment defines these variables through [application mode](../../how-to-guides/application-mode.md). With a different deployment, define these variables before running the examples.

The following example creates a `TableParquetWriterOptions` object for writing Deephaven tables to an Iceberg table:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg
from deephaven.experimental import s3
from deephaven import empty_table

source = empty_table(10).update(["X = i", "Y = 0.1 * X", "Z = pow(Y, 2)"])

source_def = source.definition

s3_instructions = s3.S3Instructions(
    region_name=aws_region,
    endpoint_override=s3_endpoint,
    credentials=s3.Credentials.basic(aws_access_key_id, aws_secret_access_key),
)

writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, data_instructions=s3_instructions
)
```

The following example writes with `ZSTD` compression and a 128 KiB target page size, and turns off sorting with [`SortOrderProvider.unsorted`](./sort-order-provider.md#constructors). It omits `data_instructions`, so Deephaven derives them from the catalog properties.

The example creates a catalog adapter with [`adapter`](./adapter.md). Because [`create_table`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.create_table) fails if the table already exists, the example then drops any existing table with the same identifier. The Python module has no function for dropping a table, so the example calls the `dropTable` method of the Java Iceberg catalog behind the adapter. Its second argument, `True`, also deletes the table's data files, and `dropTable` returns `False` instead of failing if the table does not exist. Next, it creates the Iceberg table, passes the options to [`table_writer`](./iceberg-table-adapter.md#methods) to create an [`IcebergTableWriter`](./iceberg-table-writer.md), and appends the source table to the Iceberg table:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg
from deephaven import empty_table
import jpy

source = empty_table(10).update(["X = i", "Y = 0.1 * X", "Z = pow(Y, 2)"])

catalog_adapter = iceberg.adapter(
    name="rustfs-iceberg",
    properties={
        "type": "rest",
        "uri": catalog_uri,
        "warehouse": warehouse_location,
        "client.region": aws_region,
        "s3.access-key-id": aws_access_key_id,
        "s3.secret-access-key": aws_secret_access_key,
        "s3.endpoint": s3_endpoint,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    },
)

# Drop the table if it exists, so that this example can run more than once
TableIdentifier = jpy.get_type("org.apache.iceberg.catalog.TableIdentifier")
catalog_adapter.j_object.catalog().dropTable(
    TableIdentifier.parse("nyc.writer_options_example"), True
)

table_adapter = catalog_adapter.create_table(
    table_identifier="nyc.writer_options_example", table_definition=source.definition
)

writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source.definition,
    compression_codec_name="ZSTD",
    target_page_size=2**17,
    sort_order_provider=iceberg.SortOrderProvider.unsorted(),
)

table_writer = table_adapter.table_writer(writer_options=writer_options)

table_writer.append(iceberg.IcebergWriteInstructions(source))
```

## Related documentation

- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`adapter`](./adapter.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`SchemaProvider`](./schema-provider.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableDefinitionLike`](../table-operations/create/TableDefinitionLike.md)
- [Application Mode](../../how-to-guides/application-mode.md)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`create_table` Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.create_table)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.TableParquetWriterOptions)
