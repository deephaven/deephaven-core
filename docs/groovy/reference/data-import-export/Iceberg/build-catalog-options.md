---
title: BuildCatalogOptions
---

The `BuildCatalogOptions` class specifies options to use when constructing an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) with [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions)) or [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions,io.deephaven.extensions.s3.S3Instructions)).

To pass [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) when creating the adapter, use [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions,io.deephaven.extensions.s3.S3Instructions)). For the other places that accept [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html), and for how Deephaven derives S3 settings from catalog properties when none are passed, see [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#interact-with-the-iceberg-catalog).

## Constructors

Construct a `BuildCatalogOptions` instance with its [builder](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html):

```groovy syntax
import io.deephaven.iceberg.util.*

options = BuildCatalogOptions.builder()
    .enablePropertyInjection(boolean enable)
    .name(String name)
    .putProperties(String key, String value)
    .putAllProperties(Map<String, ? extends String> entries)
    .putHadoopConfig(String key, String value)
    .putAllHadoopConfig(Map<String, ? extends String> entries)
    .build()
```

## Parameters

The `BuildCatalogOptions` [builder](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html) accepts the following parameters:

- `enablePropertyInjection`: Whether Deephaven adds its own values for the AWS catalog properties `s3.crt.enabled` and `client.factory`. These values work around upstream issues and supply defaults for Deephaven's Iceberg integration. The default is `true`. Deephaven adds a value only when the properties do not already set that key. Set this to `false` to manage all properties yourself.
  - [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions,io.deephaven.extensions.s3.S3Instructions)) requires `true`, and throws an `IllegalArgumentException` if this is `false`.
  - [`IcebergToolsS3.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions,io.deephaven.extensions.s3.S3Instructions)) also sets `client.factory` and `s3.client-factory-impl` itself, and throws an `IllegalArgumentException` if the properties already set either key.
- `name`: The catalog name. The default is `IcebergCatalog-<uri>` when the `uri` property is set, and `IcebergCatalog` otherwise.
- `putProperties` / `putAllProperties` (required): The catalog properties, such as `type`, `uri`, or `warehouse`, added one at a time or as a map. The properties must include either `type`, which names the catalog type such as `rest`, or `catalog-impl`, which names a fully qualified catalog implementation class. If neither is set, [`build`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html#build()) throws an `IllegalArgumentException`.
- `putHadoopConfig` / `putAllHadoopConfig`: The Hadoop configuration properties, added one at a time or as a map. Deephaven passes these properties to the Iceberg catalog as its Hadoop `Configuration`.

> [!NOTE]
> Deephaven does not support Iceberg's `ResolvingFileIO`, which is the default `FileIO` for REST catalogs. For a REST catalog, set the `io-impl` property to a concrete `FileIO` implementation, such as `org.apache.iceberg.aws.s3.S3FileIO`.

## Methods

A built `BuildCatalogOptions` instance provides the following methods:

- [`enablePropertyInjection`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.html#enablePropertyInjection()): Returns whether Deephaven property injection is enabled.
- [`hadoopConfig`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.html#hadoopConfig()): Returns the Hadoop configuration properties as a map.
- [`name`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.html#name()): Returns the name of the catalog.
- [`properties`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.html#properties()): Returns the user-supplied catalog properties as a map.

## Examples

The following example uses the [builder](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html) to construct a `BuildCatalogOptions` instance for a REST catalog. Building the options does not contact the catalog:

```groovy order=null
import io.deephaven.iceberg.util.BuildCatalogOptions

options = BuildCatalogOptions.builder()
    .enablePropertyInjection(true)
    .name("myCatalog")
    .putProperties("type", "rest")
    .putProperties("uri", "http://rest:8181")
    .putProperties("io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .build()
```

The following example uses the Docker deployment from [A Deephaven deployment for Iceberg](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg). That deployment provides the connection variables `catalogUri`, `awsRegion`, `awsAccessKeyId`, `awsSecretAccessKey`, and `s3Endpoint`. The example:

1. Adds the catalog properties with [`putAllProperties`](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html#putAllProperties(java.util.Map)). Because the example does not pass [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html), the properties include the S3 connection settings that Deephaven uses when a table is loaded: `client.region`, `s3.access-key-id`, `s3.secret-access-key`, and `s3.endpoint`. The properties also include `io-impl` set to `org.apache.iceberg.aws.s3.S3FileIO`, because Deephaven does not support the REST catalog's default `ResolvingFileIO` (see the note under [Parameters](#parameters)).
2. Passes the options to [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html#createAdapter(io.deephaven.iceberg.util.BuildCatalogOptions)).
3. Lists the catalog's top-level namespaces with [`namespaces`](./iceberg-catalog-adapter.md#methods).

```groovy docker-config=iceberg order=namespaces
import io.deephaven.iceberg.util.*

options = BuildCatalogOptions.builder()
    .name("rustfs-iceberg")
    .putAllProperties(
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
    .build()

restAdapter = IcebergTools.createAdapter(options)

namespaces = restAdapter.namespaces()
```

The `namespaces` table has one row, for the deployment's `nyc` namespace.

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`BuildCatalogOptions` Javadoc](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.html)
- [`BuildCatalogOptions.Builder` Javadoc](/core/javadoc/io/deephaven/iceberg/util/BuildCatalogOptions.Builder.html)
- [`IcebergTools` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html)
- [`IcebergToolsS3` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergToolsS3.html)
- [`S3Instructions` Javadoc](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html)
- [`TableParquetWriterOptions` Javadoc](/core/javadoc/io/deephaven/iceberg/util/TableParquetWriterOptions.html)
