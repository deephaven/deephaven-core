---
title: IcebergReadInstructions
---

The `IcebergReadInstructions` class holds instructions for reading Iceberg tables into Deephaven: special instructions for loading files from cloud storage, the update mode, the snapshot to read, and whether to ignore resolving errors.

> [!IMPORTANT]
> The following parameters are deprecated. The methods themselves are not.
>
> - **The `instructions` parameter of [`IcebergTableAdapter.table`](./iceberg-table-adapter.md):** Pass `snapshot_id`, `update_mode`, `data_instructions`, and `ignore_resolving_errors` to `table` directly. If any of them has a non-default value, `table` ignores the `instructions` argument.
> - **The `instructions` parameter of [`IcebergTableAdapter.definition`](./iceberg-table-adapter.md):** This parameter has no effect.
> - **The `table_definition` and `column_renames` parameters:** These have no effect. A non-empty value only emits a `DeprecationWarning`. To choose columns, set their types, or map Deephaven column names to Iceberg fields, pass an [`UnboundResolver`](./unbound-resolver.md) to [`IcebergCatalogAdapter.load_table`](./iceberg-catalog-adapter.md).
>
> No other Python API accepts an `IcebergReadInstructions` object.

## Syntax

```python syntax
IcebergReadInstructions(
    table_definition: TableDefinitionLike | None = None,
    data_instructions: S3Instructions | None = None,
    column_renames: dict[str, str] | None = None,
    update_mode: IcebergUpdateMode | None = None,
    snapshot_id: int | None = None,
    ignore_resolving_errors: bool = False,
)
```

## Parameters

<ParamTable>
<Param name="table_definition" type="TableDefinitionLike | None" optional>

Deprecated. This parameter has no effect. To choose columns or set their types, pass an [`UnboundResolver`](./unbound-resolver.md) to [`IcebergCatalogAdapter.load_table`](./iceberg-catalog-adapter.md) instead.

</Param>
<Param name="data_instructions" type="S3Instructions | None" optional>

Special instructions for reading data files from a non-local file system, as an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object. These apply to S3, S3-compatible storage, and Google Cloud Storage. If not given, Deephaven derives the data instructions from the catalog's properties. By default, Deephaven reads the files with the catalog's S3 client, so the region, credentials, and endpoint set here have no effect. Set those when creating the catalog adapter.

</Param>
<Param name="column_renames" type="dict[str, str] | None" optional>

Deprecated. This parameter has no effect. To map Deephaven column names to Iceberg fields, pass an [`UnboundResolver`](./unbound-resolver.md) to [`IcebergCatalogAdapter.load_table`](./iceberg-catalog-adapter.md) instead.

</Param>
<Param name="update_mode" type="IcebergUpdateMode | None" optional>

The [`IcebergUpdateMode`](./iceberg-update-mode.md) for the table. The default is the static mode that [`IcebergUpdateMode.static`](./iceberg-update-mode.md) returns.

</Param>
<Param name="snapshot_id" type="int | None" optional>

The snapshot ID to read. If not given, Deephaven reads the most recent snapshot. In auto-refresh mode, the table moves to the most recent snapshot regardless of this value.

</Param>
<Param name="ignore_resolving_errors" type="bool" optional>

Whether to ignore unexpected errors when resolving columns. When `True`, Deephaven reads null values for a column in any data file where the column should be present but cannot be resolved. Such errors can mean an incorrect resolver or name mapping, or a problem with the Iceberg metadata or data files. The default is `False`.

</Param>
</ParamTable>

## Methods

None.

## Constructors

Construct an `IcebergReadInstructions` object by calling the class directly, as shown in [Syntax](#syntax).

## Examples

The first two examples show the recommended way to read a table: pass the parameters to [`IcebergTableAdapter.table`](./iceberg-table-adapter.md) directly. The last two examples construct an `IcebergReadInstructions` object.

Where `table_adapter` is an [`IcebergTableAdapter`](./iceberg-table-adapter.md), the following call reads snapshot `1234567890` in manual-refresh mode, so the table stays on that snapshot until [`IcebergTable.update`](./iceberg-table.md) is called:

```python syntax
iceberg_table = table_adapter.table(
    update_mode=iceberg.IcebergUpdateMode.manual_refresh(),
    snapshot_id=1234567890,
)
```

The following example reads the `nyc.taxis` table with data instructions that tune how Deephaven reads the data files from S3. The region, credentials, and endpoint come from the catalog's properties. The example assumes the variables `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint` are already defined, as described in [Deephaven and Iceberg](../../how-to-guides/data-import-export/iceberg.md):

```python docker-config=iceberg order=null
from datetime import timedelta
from deephaven.experimental import iceberg
from deephaven.experimental import s3

s3_instructions = s3.S3Instructions(
    read_ahead_count=64,
    read_timeout=timedelta(seconds=10),
)

catalog_adapter = iceberg.adapter(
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
table_adapter = catalog_adapter.load_table(table_identifier="nyc.taxis")

taxis = table_adapter.table(data_instructions=s3_instructions)
```

The following example creates an `IcebergReadInstructions` object for an Iceberg table that refreshes automatically every 30 seconds. See [`IcebergUpdateMode`](./iceberg-update-mode.md) for all update modes.

```python order=null
from deephaven.experimental import iceberg

auto_refresh_instructions = iceberg.IcebergReadInstructions(
    update_mode=iceberg.IcebergUpdateMode.auto_refresh(auto_refresh_ms=30000)
)
```

The following example creates an `IcebergReadInstructions` object that reads a specific snapshot and ignores resolving errors:

```python order=null
from deephaven.experimental import iceberg

snapshot_instructions = iceberg.IcebergReadInstructions(
    snapshot_id=1234567890, ignore_resolving_errors=True
)
```

## Related documentation

- [Deephaven and Iceberg](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`IcebergReadInstructions` Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergReadInstructions)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
