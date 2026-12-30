---
title: LoadTableOptions
---

The `LoadTableOptions` class specifies options for loading an Iceberg table with [`IcebergCatalogAdapter.loadTable`](./iceberg-catalog-adapter.md#methods).

## Constructors

Construct a `LoadTableOptions` instance with its [builder](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.Builder.html):

```groovy syntax
import io.deephaven.iceberg.util.*

options = LoadTableOptions.builder()
    .id(String id)                                    // or .id(TableIdentifier id)
    .nameMapping(NameMappingProvider nameMapping)     // or .nameMapping(NameMapping nameMapping)
    .resolver(ResolverProvider resolver)
    .build()
```

## Parameters

The `LoadTableOptions` builder accepts the following parameters:

- `id` (required): A string or `org.apache.iceberg.catalog.TableIdentifier` that identifies the Iceberg table to load. The builder parses a string with `TableIdentifier.parse`, so `"nyc.taxis"` identifies the `taxis` table in the `nyc` namespace.
- `nameMapping` (optional): A [`NameMappingProvider`](/core/javadoc/io/deephaven/iceberg/util/NameMappingProvider.html) or `org.apache.iceberg.mapping.NameMapping`, used as a fallback to resolve fields in data files that were written without Iceberg field IDs. Use one of:
  - [`NameMappingProvider.fromTable`](/core/javadoc/io/deephaven/iceberg/util/NameMappingProvider.html#fromTable()) (default) - Reads the table's `schema.name-mapping.default` property, or uses an empty name mapping if that property is not set.
  - [`NameMappingProvider.empty`](/core/javadoc/io/deephaven/iceberg/util/NameMappingProvider.html#empty()) - Turns off the fallback.
  - [`NameMappingProvider.of`](/core/javadoc/io/deephaven/iceberg/util/NameMappingProvider.html#of(org.apache.iceberg.mapping.NameMapping)) - Supplies an explicit mapping.
- `resolver` (optional): A [`ResolverProvider`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html) that specifies how to resolve schema and partitioning information when loading the table. Use one of:
  - [`ResolverProvider.infer`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html#infer()) (default) - Infers the Deephaven table definition from the Iceberg table's current schema.
  - An [`InferenceResolver`](./inference-resolver.md).
  - An [`UnboundResolver`](./unbound-resolver.md).
  - An explicit [`Resolver`](/core/javadoc/io/deephaven/iceberg/util/Resolver.html).

## Methods

- [`id`](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.html#id()): Returns the table identifier.
- [`nameMapping`](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.html#nameMapping()): Returns the name mapping provider.
- [`resolver`](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.html#resolver()): Returns the resolver provider.

## Examples

The following example constructs a `LoadTableOptions` instance with a table identifier and the default name mapping and resolver:

```groovy order=null
import io.deephaven.iceberg.util.*

options = LoadTableOptions.builder()
    .id("nyc.taxis")
    .build()
```

The following example uses the Docker deployment defined in [A Deephaven deployment for Iceberg](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg). It:

1. Builds an [`InferenceResolver`](./inference-resolver.md) that fails if any Iceberg field has an unsupported data type.
2. Adds the resolver to a `LoadTableOptions` instance.
3. Passes the options to [`loadTable`](./iceberg-catalog-adapter.md#methods) and reads the resulting [`IcebergTableAdapter`](./iceberg-table-adapter.md) into a Deephaven table.

```groovy docker-config=iceberg order=taxis
import io.deephaven.iceberg.util.*

restAdapter = IcebergTools.createAdapter(
    "rustfs-iceberg",
    [
        "type": "rest",
        "uri": "http://rest:8181",
        "client.region": "us-east-1",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.endpoint": "http://rustfs:9000",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
    ]
)

resolver = InferenceResolver.builder()
    .failOnUnsupportedTypes(true)
    .build()

options = LoadTableOptions.builder()
    .id("nyc.taxis")
    .resolver(resolver)
    .build()

icebergTaxis = restAdapter.loadTable(options)

taxis = icebergTaxis.table()
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`BuildCatalogOptions`](./build-catalog-options.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`LoadTableOptions` Javadoc](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.html)
- [`LoadTableOptions.Builder` Javadoc](/core/javadoc/io/deephaven/iceberg/util/LoadTableOptions.Builder.html)
- [`NameMappingProvider` Javadoc](/core/javadoc/io/deephaven/iceberg/util/NameMappingProvider.html)
- [`ResolverProvider` Javadoc](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html)
- [`Resolver` Javadoc](/core/javadoc/io/deephaven/iceberg/util/Resolver.html)
