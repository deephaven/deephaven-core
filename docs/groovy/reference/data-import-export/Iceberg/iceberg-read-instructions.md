---
title: IcebergReadInstructions
---

The `IcebergReadInstructions` class specifies the instructions for reading Iceberg tables into Deephaven. These include special instructions for loading files from cloud storage, the update mode, the snapshot to read, and whether to ignore resolving errors. Pass an `IcebergReadInstructions` object to [`IcebergTableAdapter.table`](./iceberg-table-adapter.md) to read a table with these instructions.

> [!NOTE]
> The following members are deprecated:
>
> - **Builder methods `tableDefinition`, `putColumnRenames`, and `putAllColumnRenames`:** These have no effect.
> - **Instance methods `tableDefinition` and `columnRenames`:** These always return an empty value.
> - **Instance method `withColumnRenames`:** This returns the object unchanged.
> - **The [`IcebergTableAdapter.definition`](./iceberg-table-adapter.md) and [`definitionTable`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#definitionTable(io.deephaven.iceberg.util.IcebergReadInstructions)) overloads that take an `IcebergReadInstructions`:** These ignore the argument. Call them with no arguments instead.
>
> To choose columns, set their types, or map Deephaven column names to Iceberg fields, set a resolver such as [`UnboundResolver`](./unbound-resolver.md) in the [`LoadTableOptions`](./load-table-options.md) passed to [`IcebergCatalogAdapter.loadTable`](./iceberg-catalog-adapter.md).

## Constructors

Construct an `IcebergReadInstructions` object with its [builder](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.Builder.html):

```groovy syntax
import io.deephaven.iceberg.util.*

instructions = IcebergReadInstructions.builder()
    .dataInstructions(dataInstructions)
    .ignoreResolvingErrors(ignoreResolvingErrors)
    .snapshot(snapshot)
    .snapshotId(snapshotId)
    .updateMode(updateMode)
    .build()
```

`IcebergReadInstructions.DEFAULT` is a prebuilt instance with every parameter at its default value. Calling [`IcebergTableAdapter.table`](./iceberg-table-adapter.md) with no arguments uses it.

## Parameters

Set the following parameters with the builder:

- `dataInstructions`: Cloud-provider-specific instructions for reading data files, usually an [`S3Instructions`](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html) object. The object must be a type that the storage provider for the table's location accepts, and for S3 and GCS locations that type is `S3Instructions`. If not specified, Deephaven derives the data instructions from the catalog's properties. By default, Deephaven reads the files with the catalog's S3 client, so the region, credentials, and endpoint set here have no effect. Set those when creating the catalog adapter.
- `ignoreResolvingErrors`: Controls what happens when a column cannot be resolved in a data file where it should be present. When `true`, Deephaven silently returns `null` data for that column instead of failing. Such errors can mean an incorrect resolver or name mapping, or a problem with the Iceberg metadata or data files. Defaults to `false`.
- `snapshot`: The [`org.apache.iceberg.Snapshot`](https://iceberg.apache.org/javadoc/latest/org/apache/iceberg/Snapshot.html) to read. Get a `Snapshot` from [`IcebergTableAdapter`](./iceberg-table-adapter.md) methods such as [`currentSnapshot`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#currentSnapshot()) or [`listSnapshots`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#listSnapshots()). If neither this nor `snapshotId` is set, Deephaven reads the latest snapshot.
- `snapshotId`: The ID of the snapshot to read. If both this and `snapshot` are set, the ID of `snapshot` must equal `snapshotId`, or `build` throws an `IllegalArgumentException`. In auto-refresh mode, the table moves to the most recent snapshot regardless of this value. [`withSnapshot`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#withSnapshot(org.apache.iceberg.Snapshot)) and [`withSnapshotId`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#withSnapshotId(long)) apply the same check to the copy they return.
- `updateMode`: The [`IcebergUpdateMode`](./iceberg-update-mode.md) to use when reading the table. Defaults to the static mode that [`IcebergUpdateMode.staticMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergUpdateMode.html#staticMode()) returns.

The builder methods `tableDefinition`, `putColumnRenames`, and `putAllColumnRenames` are deprecated; see the note at the top of this page.

## Methods

- [`dataInstructions`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#dataInstructions()): The data instructions to use for reading Iceberg data files.
- [`ignoreResolvingErrors`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#ignoreResolvingErrors()): Whether to return `null` data for columns that cannot be resolved in a data file where they should be present, instead of failing.
- [`snapshot`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#snapshot()): The snapshot to load for reading.
- [`snapshotId`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#snapshotId()): The snapshot ID to load for reading.
- [`updateMode`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#updateMode()): The [`IcebergUpdateMode`](./iceberg-update-mode.md) to use when reading Iceberg data files.
- [`withSnapshot`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#withSnapshot(org.apache.iceberg.Snapshot)): Returns a copy of the instructions with the snapshot replaced by the specified snapshot.
- [`withSnapshotId`](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html#withSnapshotId(long)): Returns a copy of the instructions with the snapshot ID replaced by the specified snapshot ID.
- `tableDefinition`, `columnRenames`, `withColumnRenames`: Deprecated; see the note at the top of this page.

## Examples

The following example constructs an `IcebergReadInstructions` object that ignores resolving errors, reads a specific snapshot ID, and uses the static update mode:

```groovy order=null
import io.deephaven.iceberg.util.*

instructions = IcebergReadInstructions.builder()
    .ignoreResolvingErrors(true)
    .snapshotId(1234567890)
    .updateMode(IcebergUpdateMode.staticMode())
    .build()
```

To read a table with these instructions, pass the object to [`IcebergTableAdapter.table`](./iceberg-table-adapter.md), for example `icebergTable = tableAdapter.table(instructions)`.

The following example constructs an `IcebergReadInstructions` object with data instructions that tune how Deephaven reads the data files from S3. The region, credentials, and endpoint come from the catalog's properties:

```groovy order=null
import io.deephaven.iceberg.util.*
import io.deephaven.extensions.s3.*

s3Instructions = S3Instructions.builder()
    .readAheadCount(64)
    .readTimeout(parseDuration("PT10S"))
    .build()

instructions = IcebergReadInstructions.builder()
    .dataInstructions(s3Instructions)
    .build()
```

## Related documentation

- [Deephaven and Iceberg](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`IcebergReadInstructions` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.html)
- [`IcebergReadInstructions.Builder` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergReadInstructions.Builder.html)
- [`IcebergTableAdapter` Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html)
- [`S3Instructions` Javadoc](/core/javadoc/io/deephaven/extensions/s3/S3Instructions.html)
