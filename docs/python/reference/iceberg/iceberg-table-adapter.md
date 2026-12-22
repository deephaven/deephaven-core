---
title: IcebergTableAdapter
---

The `IcebergTableAdapter` class provides an interface for interacting with an Iceberg table. It enables listing snapshots, retrieving the table definition, reading the Iceberg table into a Deephaven table, and creating writers that write Deephaven tables to the Iceberg table.

## Constructors

The [`load_table`](./iceberg-catalog-adapter.md#methods) and [`create_table`](./iceberg-catalog-adapter.md#methods) methods of an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) return an `IcebergTableAdapter`:

```python syntax
iceberg_table_adapter = iceberg_catalog_adapter.load_table(
    table_identifier: str,
    resolver: InferenceResolver | UnboundResolver | None = None,
) -> IcebergTableAdapter

iceberg_table_adapter = iceberg_catalog_adapter.create_table(
    table_identifier: str,
    table_definition: TableDefinitionLike,
) -> IcebergTableAdapter
```

- `table_identifier`: The identifier of the Iceberg table to load or create, in the form `namespace.table`.
- `resolver`: The resolver, either an [`InferenceResolver`](./inference-resolver.md) or an [`UnboundResolver`](./unbound-resolver.md), that maps the Iceberg table's schema to the columns of the Deephaven table definition. The default is `None`, which uses an `InferenceResolver` with default options. Accepted only by `load_table`.
- `table_definition`: The [table definition](../table-operations/create/TableDefinitionLike.md) of the new Iceberg table. Partitioning columns in the definition define the new table's partition spec. Accepted only by `create_table`.

## Methods

- [`definition`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableAdapter.definition): Returns a Deephaven table that lists the columns of the Iceberg table's Deephaven table definition. The `instructions` parameter, an [`IcebergReadInstructions`](./iceberg-read-instructions.md), is deprecated and has no effect.
- [`snapshots`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableAdapter.snapshots): Returns a static Deephaven table that lists all snapshots of the Iceberg table, with the columns `Id` (the snapshot ID, which the `snapshot_id` parameter of `table` accepts), `Timestamp`, `Operation` (the operation that created the snapshot), `Summary` (a map of snapshot metadata), and `SnapshotObject` (the Iceberg `Snapshot` object).
- [`table`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableAdapter.table): Reads the Iceberg table into an [`IcebergTable`](./iceberg-table.md). All parameters are optional:
  - `snapshot_id`: The snapshot to read. The default is the most recent snapshot.
  - `update_mode`: The [update mode](./iceberg-update-mode.md). The default is [`IcebergUpdateMode.static`](./iceberg-update-mode.md#constructors).
  - `data_instructions`: An [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object with instructions for reading data files, useful when the files are on a non-local file system such as S3. By default, Deephaven derives them from the catalog.
  - `ignore_resolving_errors`: Whether to read columns that cannot be resolved in a data file as null values instead of raising an error. The default is `False`.
  - `instructions`: Deprecated. An [`IcebergReadInstructions`](./iceberg-read-instructions.md) object. Pass the parameters above directly instead. If any of them is set, `table` ignores `instructions`.
- [`table_writer`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableAdapter.table_writer): Creates a new [`IcebergTableWriter`](./iceberg-table-writer.md) from `writer_options`, a [`TableParquetWriterOptions`](./table-parquet-writer-options.md). This method validates that the table definition in the writer options is compatible with the Iceberg table schema.

## Examples

The following example creates an `IcebergTableAdapter` called `iceberg_taxis` from an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md). The example creates the catalog adapter with [`adapter`](./adapter.md), using a REST catalog and a local RustFS S3-compatible object store. It then uses the table adapter to get a table of all available snapshots, load the table definition, and load the `nyc.taxis` Iceberg table into a Deephaven table. The example uses the Docker deployment and connection variables defined in the [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide.

```python docker-config=iceberg order=taxis,taxi_snapshots,taxis_definition
from deephaven.experimental import iceberg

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

iceberg_taxis = rest_adapter.load_table("nyc.taxis")
taxi_snapshots = iceberg_taxis.snapshots()
taxis_definition = iceberg_taxis.definition()
taxis = iceberg_taxis.table()
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableDefinitionLike`](../table-operations/create/TableDefinitionLike.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTableAdapter)
