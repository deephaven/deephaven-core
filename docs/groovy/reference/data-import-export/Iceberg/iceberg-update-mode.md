---
title: IcebergUpdateMode
---

The `IcebergUpdateMode` class specifies how Deephaven loads and refreshes an Iceberg table. There are three available update modes. Pass an `IcebergUpdateMode` to the [`updateMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.Builder.html#updateMode(io.deephaven.iceberg.util.IcebergUpdateMode)) method of the [`IcebergReadInstructions`](./iceberg-read-instructions.md) builder to set whether the resulting table is static or refreshing. If `updateMode` is not called, Deephaven uses the static mode.

## Constructors

Create an `IcebergUpdateMode` with one of the class's static methods:

```groovy syntax
import io.deephaven.iceberg.util.IcebergUpdateMode

staticMode = IcebergUpdateMode.staticMode()
manualRefreshingMode = IcebergUpdateMode.manualRefreshingMode()
autoRefreshingMode = IcebergUpdateMode.autoRefreshingMode()
autoRefreshingModeRefreshInterval = IcebergUpdateMode.autoRefreshingMode(long refreshMs)
```

- [`staticMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#staticMode()): Deephaven loads the table once and never refreshes it.
- [`manualRefreshingMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#manualRefreshingMode()): Deephaven loads the table once and refreshes it only when [`IcebergTable.update`](./iceberg-table.md#methods) is called.
- [`autoRefreshingMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshingMode()) and [`autoRefreshingMode(refreshMs)`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshingMode(long)): Deephaven loads the table once and then checks for a new snapshot automatically every `refreshMs` milliseconds. See [Parameters](#parameters) for the default.

Calling [`IcebergTable.update`](./iceberg-table.md#methods) on a table read in static or auto-refreshing mode throws an `UnsupportedOperationException`.

In the two refreshing modes, the order of the rows in the table depends on the order in which Deephaven discovers the data files on refresh.

## Parameters

- `refreshMs` (`long`): The interval, in milliseconds, between automatic checks for a new snapshot. The value must be positive. When [`autoRefreshingMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshingMode()) is called without `refreshMs`, the interval is 60,000 milliseconds (1 minute).

## Methods

The `IcebergUpdateMode` class provides the following methods:

- [`autoRefreshMs`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshMs()): Returns the interval, in milliseconds, between automatic checks for a new snapshot. For the static and manual-refreshing modes, it returns 0.
- [`updateType`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#updateType()): Returns the mode's [`IcebergUpdateMode.IcebergUpdateType`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.IcebergUpdateType.html) (`STATIC`, `AUTO_REFRESHING`, or `MANUAL_REFRESHING`).

## Examples

This example requires the Docker deployment from the [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide. That deployment provides the connection variables `catalogUri`, `awsRegion`, `awsAccessKeyId`, `awsSecretAccessKey`, and `s3Endpoint`.

The following example creates four update modes: one each for [`staticMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#staticMode()) and [`manualRefreshingMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#manualRefreshingMode()), and two for auto-refreshing mode. The first auto-refreshing mode uses [`autoRefreshingMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshingMode()) with the default 60-second interval, and the second uses [`autoRefreshingMode(refreshMs)`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#autoRefreshingMode(long)) with a 30-second interval. The example then reads the same Iceberg table once in each mode.

```groovy docker-config=iceberg ticking-table order=null
import io.deephaven.iceberg.util.*

staticMode = IcebergUpdateMode.staticMode()
manualRefreshingMode = IcebergUpdateMode.manualRefreshingMode()
autoRefreshingMode60s = IcebergUpdateMode.autoRefreshingMode()
autoRefreshingMode30s = IcebergUpdateMode.autoRefreshingMode(30000)

restAdapter = IcebergTools.createAdapter(
    "generic-adapter",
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

icebergTaxis = restAdapter.loadTable("nyc.taxis")

taxisStatic = icebergTaxis.table(IcebergReadInstructions.builder().updateMode(staticMode).build())
taxisManual = icebergTaxis.table(IcebergReadInstructions.builder().updateMode(manualRefreshingMode).build())
taxisAuto60s = icebergTaxis.table(IcebergReadInstructions.builder().updateMode(autoRefreshingMode60s).build())
taxisAuto30s = icebergTaxis.table(IcebergReadInstructions.builder().updateMode(autoRefreshingMode30s).build())
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`BuildCatalogOptions`](./build-catalog-options.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`IcebergReadInstructions.Builder`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.Builder.html)
- [`IcebergUpdateMode.IcebergUpdateType`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.IcebergUpdateType.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html)
