---
title: IcebergTable
---

The `IcebergTable` interface represents an Iceberg table loaded into Deephaven. It extends the Deephaven [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) interface and inherits all Deephaven table methods. It also adds [`update`](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html#update()) overloads that refresh the table to a newer [snapshot](../../../how-to-guides/data-import-export/iceberg.md#read-a-specific-snapshot) when the table was read in [manual refresh mode](./iceberg-update-mode.md#constructors). Each snapshot records the state of the Iceberg table after a write.

## Constructors

The [`IcebergTableAdapter.table`](./iceberg-table-adapter.md#methods) method constructs an `IcebergTable`.

```groovy syntax
import io.deephaven.iceberg.util.*

icebergTable = icebergTableAdapter.table()
icebergTable = icebergTableAdapter.table(IcebergReadInstructions instructions)
```

## Parameters

- `instructions`: An optional [`IcebergReadInstructions`](./iceberg-read-instructions.md) object that specifies options such as data instructions, behavior on resolving errors, update mode, and snapshot ID. If it is omitted, `IcebergTableAdapter.table` reads the latest snapshot in static mode.

## Methods

`IcebergTable` adds three `update` overloads:

- [`update()`](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html#update()): Updates the table to the latest snapshot. It does nothing if the table already shows the latest snapshot.
- [`update(long snapshotId)`](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html#update(long)): Updates the table to the snapshot with the given ID. If the ID is not found in the table's list of snapshots, this method throws an `IllegalArgumentException`.
- [`update(Snapshot snapshot)`](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html#update(org.apache.iceberg.Snapshot)): Updates the table to the given [`org.apache.iceberg.Snapshot`](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/Snapshot.html).

These methods work only when the table was read with [`IcebergUpdateMode.manualRefreshingMode`](./iceberg-update-mode.md#constructors); in any other update mode, they throw an `UnsupportedOperationException`. A specified snapshot must be newer than the table's current snapshot, or the method throws an `IllegalArgumentException`. The resulting row additions and removals reach the table on a later update graph cycle, not before the method returns.

> [!NOTE]
> These `update` overloads are unrelated to the [`update`](../../table-operations/select/update.md) table operation, which adds formula columns. `IcebergTable` still inherits that operation from `Table`.

## Examples

The following example reads an Iceberg table in manual refresh mode, starting from the table's first snapshot, and then uses [`update`](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html#update()) to refresh it to the latest snapshot.

The example uses the Docker deployment from [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg), which defines the connection variables `catalogUri`, `awsRegion`, `awsAccessKeyId`, `awsSecretAccessKey`, and `s3Endpoint`. In that deployment, the first snapshot of `nyc.taxis` has no rows.

`taxisBefore` uses the [`snapshot`](../../table-operations/snapshot/snapshot.md) table operation to keep a static copy of `taxis` as it is before the refresh. After `update` runs and the next update cycle completes, `taxis` contains the rows from the latest Iceberg snapshot:

```groovy docker-config=iceberg ticking-table order=taxisBefore,taxis
import io.deephaven.iceberg.util.*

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

// Read the table as of its first snapshot, in manual refresh mode
firstSnapshotId = icebergTaxis.listSnapshots().get(0).snapshotId()

manualInstructions = IcebergReadInstructions.builder()
    .snapshotId(firstSnapshotId)
    .updateMode(IcebergUpdateMode.manualRefreshingMode())
    .build()

taxis = icebergTaxis.table(manualInstructions)

// Save a static copy of the table as it is now
taxisBefore = taxis.snapshot()

// Refresh the table to the latest snapshot
taxis.update()
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergTools`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`snapshot`](../../table-operations/snapshot/snapshot.md)
- [`update`](../../table-operations/select/update.md)
- [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTable.html)
