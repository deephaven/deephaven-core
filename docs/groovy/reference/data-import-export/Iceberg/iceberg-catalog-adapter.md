---
title: IcebergCatalogAdapter
---

`IcebergCatalogAdapter` is a class used to interact with [Apache Iceberg](https://iceberg.apache.org/) catalogs. A catalog keeps track of a set of Iceberg tables and groups them into namespaces. The class lists namespaces and tables, loads existing Iceberg tables, and creates new ones. For an introduction to Deephaven's Iceberg integration, see [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md).

## Constructors

An `IcebergCatalogAdapter` is constructed with one of the [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions)) overloads, or with [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions,io.deephaven.extensions.s3.S3Instructions)) when Deephaven's S3 instructions configure S3 access:

```groovy syntax
import io.deephaven.iceberg.util.*
import io.deephaven.extensions.s3.S3Instructions

adapter = IcebergTools.createAdapter(BuildCatalogOptions options)
adapter = IcebergTools.createAdapter(
    String name,
    Map<String, String> properties
)
adapter = IcebergTools.createAdapter(
    String name,
    Map<String, String> properties,
    Map<String, String> hadoopConfig
)
adapter = IcebergTools.createAdapter(org.apache.iceberg.catalog.Catalog catalog)
adapter = IcebergToolsS3.createAdapter(
    BuildCatalogOptions options,
    S3Instructions instructions
)
```

## Parameters

When constructing an `IcebergCatalogAdapter`, the following parameters can be specified:

- `options`: The [`BuildCatalogOptions`](./build-catalog-options.md) for building the catalog.
- `name`: The name of the catalog. If `null`, the name is `IcebergCatalog-<uri>` when the `uri` property is set, or `IcebergCatalog` otherwise.
- `properties`: A map of properties for the catalog.
- `hadoopConfig`: A map of Hadoop configuration properties.
- `catalog`: An instance of [`org.apache.iceberg.catalog.Catalog`](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/catalog/Catalog.html) to wrap.
- `instructions`: The [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) that configure the Deephaven-managed AWS clients. Deephaven also uses them to read and write table data when no other data instructions are set. Property injection, which is enabled by default, must stay enabled in `options`, or the call throws an `IllegalArgumentException`. The call also throws an `IllegalArgumentException` if the catalog properties set `client.factory` or `s3.client-factory-impl`, because Deephaven sets both itself.

## Methods

- [`catalog`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#catalog()): Returns the underlying Iceberg catalog used by the adapter.
- [`close`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#close()): Closes the underlying Iceberg catalog, if the catalog supports closing.
- [`createTable`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#createTable(java.lang.String,io.deephaven.engine.table.TableDefinition)): Creates a new Iceberg table in the catalog from a `tableIdentifier` and a `definition`, and returns an [`IcebergTableAdapter`](./iceberg-table-adapter.md) for it. Partitioning columns in the definition define the new table's partition spec. Fails if the table already exists.
- [`listNamespaces`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#listNamespaces()): Lists the top-level namespaces in the catalog, or the namespaces in a given namespace.
- [`listTables`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#listTables(org.apache.iceberg.catalog.Namespace)): Lists the tables in a given namespace.
- [`loadTable`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#loadTable(io.deephaven.iceberg.util.LoadTableOptions)): Loads an existing Iceberg table from the catalog and returns an [`IcebergTableAdapter`](./iceberg-table-adapter.md) for it. It takes a [`LoadTableOptions`](./load-table-options.md), or a table identifier as a `String` or `TableIdentifier`.
- [`namespaces`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#namespaces()): Lists the top-level namespaces in the catalog, or the namespaces in a given namespace, as a static Deephaven table.
- [`tables`](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html#tables(java.lang.String...)): Lists the tables in a given namespace as a static Deephaven table.

## Examples

The following example constructs an `IcebergCatalogAdapter` using the Docker deployment defined in [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg), which defines the connection variables `catalogUri`, `awsRegion`, `awsAccessKeyId`, `awsSecretAccessKey`, and `s3Endpoint`.

```groovy docker-config=iceberg order=null
import io.deephaven.iceberg.util.*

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
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`BuildCatalogOptions`](./build-catalog-options.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`S3Instructions` Javadoc](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html)
- [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html)
- [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergCatalogAdapter.html)
