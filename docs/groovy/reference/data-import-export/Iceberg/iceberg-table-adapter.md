---
title: IcebergTableAdapter
---

The `IcebergTableAdapter` class provides an interface for interacting with an Iceberg table. It enables listing snapshots, inspecting schemas and the table definition, reading the Iceberg table into a Deephaven table, and creating writers that write Deephaven tables to the Iceberg table.

## Constructors

The [`loadTable`](./iceberg-catalog-adapter.md#methods) and [`createTable`](./iceberg-catalog-adapter.md#methods) methods of an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) return an `IcebergTableAdapter`:

```groovy syntax
icebergTableAdapter = icebergCatalogAdapter.loadTable(String tableIdentifier)
icebergTableAdapter = icebergCatalogAdapter.loadTable(TableIdentifier tableIdentifier)
icebergTableAdapter = icebergCatalogAdapter.loadTable(LoadTableOptions options)
icebergTableAdapter = icebergCatalogAdapter.createTable(String tableIdentifier, TableDefinition definition)
icebergTableAdapter = icebergCatalogAdapter.createTable(TableIdentifier tableIdentifier, TableDefinition definition)
```

- `tableIdentifier`: The identifier of the Iceberg table to load or create, either a string in the form `namespace.table` or an `org.apache.iceberg.catalog.TableIdentifier`.
- `options`: A [`LoadTableOptions`](./load-table-options.md) that specifies the table identifier and, optionally, the following. Accepted only by `loadTable`.
  - `resolver`: Maps the Iceberg table schema to the Deephaven table definition. It can be an [`InferenceResolver`](./inference-resolver.md), an [`UnboundResolver`](./unbound-resolver.md), or an explicit [`Resolver`](/core/javadoc/io/deephaven/iceberg/util/Resolver.html). By default, the resolver infers the definition from the Iceberg schema. The `loadTable(String)` and `loadTable(TableIdentifier)` overloads always use this default.
  - `nameMapping`: A fallback for resolving fields from data files that are written without Iceberg field IDs. By default, the name mapping comes from the Iceberg table's `schema.name-mapping.default` property, or is empty if the table does not set that property.
- `definition`: The [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) of the new Iceberg table. Partitioning columns in the definition define the new table's partition spec. `createTable` derives the returned adapter's resolver from this definition. Accepted only by `createTable`.

## Methods

- [`catalog`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#catalog()): Returns the catalog used to access the Iceberg table.
- [`currentSchema`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#currentSchema()): Returns the current schema of the Iceberg table.
- [`currentSnapshot`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#currentSnapshot()): Returns the current snapshot of the Iceberg table, or `null` if the table has no snapshots.
- [`definition`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#definition()): Returns the Deephaven table definition of the Iceberg table as a [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html).
- [`definitionTable`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#definitionTable()): Returns the Deephaven table definition of the Iceberg table as a Deephaven table, with one row per column.
- [`icebergTable`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#icebergTable()): Returns the underlying Iceberg table.
- [`listSnapshots`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#listSnapshots()): Returns a list of all snapshots of the Iceberg table.
- [`locationUri`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#locationUri()): Returns the location URI of the Iceberg table.
- [`nameMapping`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#nameMapping()): Returns the name mapping used for the Iceberg table. The name mapping is a fallback for resolving fields from data files that are written without Iceberg field IDs.
- [`refresh`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#refresh()): Refreshes the Iceberg table metadata, including new snapshots and schemas. `currentSchema`, `currentSnapshot`, `listSnapshots`, `schemas`, `snapshots`, and `table` refresh the metadata before they run, so they reflect the latest catalog state. `schema` refreshes the metadata only when the requested schema ID is not already known.
- [`resolver`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#resolver()): Returns the resolver for the Iceberg table, which maps the Iceberg table schema to the Deephaven table definition. See [Constructors](#constructors) for how `loadTable` and `createTable` set it.
- [`schema`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#schema(int)): Returns the schema of the Iceberg table with the given schema ID, or an empty `Optional` if no schema has that ID.
- [`schemas`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#schemas()): Returns all schemas of the Iceberg table as a map from schema ID to schema.
- [`snapshots`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#snapshots()): Returns a static Deephaven table that lists all snapshots of the Iceberg table, with the columns `Id` (the snapshot ID, which the `snapshotId` read instruction accepts), `Timestamp`, `Operation` (the operation that created the snapshot), `Summary` (a map of snapshot metadata), and `SnapshotObject` (the Iceberg `Snapshot` object).
- [`table`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#table()): Reads the Iceberg table as an [`IcebergTable`](./iceberg-table.md). With no argument, the method reads the latest snapshot statically. To select a snapshot, [update mode](./iceberg-update-mode.md), or data instructions, or to read unresolvable columns as null values, pass an [`IcebergReadInstructions`](./iceberg-read-instructions.md) to the [`table(IcebergReadInstructions)`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#table(io.deephaven.iceberg.util.IcebergReadInstructions)) overload.
- [`tableIdentifier`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#tableIdentifier()): Returns the identifier of the Iceberg table.
- [`tableWriter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#tableWriter(io.deephaven.iceberg.util.TableWriterOptions)): Creates a new [`IcebergTableWriter`](./iceberg-table-writer.md) for this Iceberg table from a [`TableWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableWriterOptions.html). See [`IcebergTableWriter`](./iceberg-table-writer.md#parameters) for the accepted options. This method validates that the table definition in the writer options is compatible with the Iceberg table schema.
- [`toString`](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html#toString()): Returns the string representation of the underlying Iceberg table.

## Examples

The following example uses [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html#createAdapter(java.lang.String,java.util.Map)) to construct an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) for a REST catalog, then uses the catalog adapter's [`loadTable`](./iceberg-catalog-adapter.md#methods) method to load an `IcebergTableAdapter` called `icebergTaxis` for the existing `nyc.taxis` table. The example then uses the table adapter to get a table of all available snapshots, load the table definition, and load the Iceberg table into a Deephaven table. It uses the Docker deployment and connection variables defined in the [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide.

```groovy docker-config=iceberg order=taxis,taxiSnapshots,taxisDefinition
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

icebergTaxis = restAdapter.loadTable("nyc.taxis")

taxiSnapshots = icebergTaxis.snapshots()
taxisDefinition = icebergTaxis.definitionTable()
taxis = icebergTaxis.table()
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`Resolver`](/core/javadoc/io/deephaven/iceberg/util/Resolver.html)
- [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
- [`TableWriterOptions`](/core/javadoc/io/deephaven/iceberg/util/TableWriterOptions.html)
- [`IcebergTools.createAdapter`](/core/javadoc/io/deephaven/iceberg/util/IcebergTools.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/IcebergTableAdapter.html)
