---
title: IcebergTable
---

The `IcebergTable` class is a subclass of the Deephaven [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) class that represents an Iceberg table loaded into Deephaven. It inherits every `Table` method except `update`, which it replaces. When the table is read in [manual refresh mode](./iceberg-update-mode.md#constructors), its [`update`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTable.update) method refreshes it to a newer [snapshot](../../how-to-guides/data-import-export/iceberg.md#read-a-specific-snapshot) from the Iceberg catalog. Each snapshot records the state of the Iceberg table after a write.

## Constructors

[`IcebergTableAdapter.table`](./iceberg-table-adapter.md#methods) constructs an `IcebergTable`:

```python syntax
iceberg_table = table_adapter.table(
    snapshot_id: int | None = None,
    update_mode: IcebergUpdateMode | None = None,
    data_instructions: S3Instructions | None = None,
    ignore_resolving_errors: bool = False,
) -> IcebergTable
```

The method's first positional parameter is a deprecated `instructions` parameter, so pass the parameters below by keyword.

## Parameters

<ParamTable>
<Param name="snapshot_id" type="int | None" Optional>

The ID of the snapshot to read. The default is the most recent snapshot.

</Param>
<Param name="update_mode" type="IcebergUpdateMode | None" Optional>

The [update mode](./iceberg-update-mode.md) for the table. The default is [`IcebergUpdateMode.static`](./iceberg-update-mode.md#constructors).

</Param>
<Param name="data_instructions" type="S3Instructions | None" Optional>

[`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) for reading data files from a non-local file system, such as S3. If omitted, Deephaven derives the data instructions from the catalog.

</Param>
<Param name="ignore_resolving_errors" type="bool" Optional>

Whether to ignore unexpected resolving errors by returning null data for columns that cannot be resolved in data files where they should be present. The default is `False`.

</Param>
</ParamTable>

## Methods

- [`update(snapshot_id: int | None = None)`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTable.update): Updates the table to the snapshot with the specified ID, or to the most recent snapshot if no ID is given.

This method works only when the table's update mode is [`IcebergUpdateMode.manual_refresh`](./iceberg-update-mode.md#constructors). In any other update mode, it raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). A specified snapshot must exist in the table's list of snapshots and be newer than the table's current snapshot; otherwise, the method raises a `DHError`. Without a snapshot ID, `update` does nothing if the table already shows the most recent snapshot. The resulting row additions and removals reach the table on a later update graph cycle, not before `update` returns.

> [!NOTE]
> `IcebergTable.update` replaces the [`update`](../table-operations/select/update.md) table operation inherited from `Table`. On an `IcebergTable`, `update` refreshes the table to a newer snapshot; it does not add formula columns.

## Examples

The following example reads an Iceberg table in manual refresh mode, starting from the table's first snapshot, and then uses [`update`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTable.update) to refresh it to the latest snapshot.

The example uses the Docker deployment from [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg), which defines the connection variables `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint`. In that deployment, the first snapshot of `nyc.taxis` has no rows.

`taxis_before` uses the [`snapshot`](../table-operations/snapshot/snapshot.md) table operation to keep a static copy of `taxis` as it is before the refresh. After `update` runs and the next update cycle completes, `taxis` contains the rows from the latest Iceberg snapshot:

```python docker-config=iceberg ticking-table order=taxis_before,taxis
from deephaven.experimental import iceberg
from deephaven.numpy import to_numpy

rest_adapter = iceberg.adapter(
    name="generic-adapter",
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

iceberg_taxis = rest_adapter.load_table(table_identifier="nyc.taxis")

# Read the table as of its first snapshot, in manual refresh mode
first_snapshot_id = int(to_numpy(iceberg_taxis.snapshots(), cols=["Id"])[0][0])
taxis = iceberg_taxis.table(
    snapshot_id=first_snapshot_id,
    update_mode=iceberg.IcebergUpdateMode.manual_refresh(),
)

# Save a static copy of the table as it is now
taxis_before = taxis.snapshot()

# Refresh the table to the latest snapshot
taxis.update()
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`snapshot`](../table-operations/snapshot/snapshot.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`update`](../table-operations/select/update.md)
- [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table)
- [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergTable)
