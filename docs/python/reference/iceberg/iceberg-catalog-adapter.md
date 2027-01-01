---
title: IcebergCatalogAdapter
---

The `IcebergCatalogAdapter` class provides an interface for interacting with [Apache Iceberg](https://iceberg.apache.org/) catalogs. A catalog keeps track of a set of Iceberg tables and groups them into namespaces. The class lists namespaces and tables, loads existing Iceberg tables, and creates new ones. For an introduction to Deephaven's Iceberg integration, see [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md).

## Constructors

An `IcebergCatalogAdapter` is constructed using one of the following methods:

- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)

`adapter_aws_glue` and `adapter_s3_rest` are deprecated. Use `adapter` instead.

## Methods

- [`namespaces`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.namespaces): Returns a table of the Iceberg namespaces that belong to a given namespace. If no namespace is given, it returns a table of the top-level namespaces.
- [`tables`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.tables): Returns a table of the tables in the specified namespace.
- [`load_table`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.load_table): Loads an existing Iceberg table from the catalog and returns an [`IcebergTableAdapter`](./iceberg-table-adapter.md) for it. An optional [`InferenceResolver`](./inference-resolver.md) or [`UnboundResolver`](./unbound-resolver.md) maps the Iceberg table's schema to a Deephaven table definition.
- [`create_table`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter.create_table): Creates a new Iceberg table in the catalog from a table identifier and a table definition, and returns an [`IcebergTableAdapter`](./iceberg-table-adapter.md) for it. Partitioning columns in the definition define the new table's partition spec. Fails if the table already exists.
- `close`: Closes the underlying Iceberg catalog, if the catalog supports closing.

An `IcebergCatalogAdapter` can also be used as a context manager in a `with` statement, which calls `close` on exit.

## Examples

The following example creates an `IcebergCatalogAdapter` for a REST catalog that stores its data in a local [RustFS](https://rustfs.com/) instance. It uses the Docker deployment described in [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg), which defines `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint`. It configures S3 access with the `s3_instructions` parameter of [`adapter`](./adapter.md), the recommended approach:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg
from deephaven.experimental.s3 import S3Instructions, Credentials

rest_adapter = iceberg.adapter(
    name="rustfs-iceberg",
    properties={
        "type": "rest",
        "uri": catalog_uri,
    },
    s3_instructions=S3Instructions(
        region_name=aws_region,
        credentials=Credentials.basic(aws_access_key_id, aws_secret_access_key),
        endpoint_override=s3_endpoint,
    ),
)
```

The following example creates an `IcebergCatalogAdapter` for an AWS Glue catalog. Because it sets no region or credentials, these come from the AWS default configuration:

```python skip-test
from deephaven.experimental import iceberg

glue_adapter = iceberg.adapter(
    name="aws-iceberg",
    properties={
        "type": "glue",
        "warehouse": "s3://lab-warehouse/sales",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    },
)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergCatalogAdapter)
