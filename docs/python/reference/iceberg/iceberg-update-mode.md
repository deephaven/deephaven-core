---
title: IcebergUpdateMode
---

The `IcebergUpdateMode` class specifies how Deephaven loads and refreshes an Iceberg table. There are three available update modes. Pass an `IcebergUpdateMode` to the `update_mode` parameter of [`IcebergTableAdapter.table`](./iceberg-table-adapter.md#methods) to set whether the resulting table is static or refreshing. If `update_mode` is omitted, Deephaven uses the static mode.

## Constructors

Create an `IcebergUpdateMode` with one of the following class methods:

```python syntax
from deephaven.experimental import iceberg

iceberg.IcebergUpdateMode.static() -> IcebergUpdateMode
iceberg.IcebergUpdateMode.manual_refresh() -> IcebergUpdateMode
iceberg.IcebergUpdateMode.auto_refresh(auto_refresh_ms: int | None = None) -> IcebergUpdateMode
```

- [`static`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.static): Deephaven loads the Iceberg table once and never refreshes it.
- [`manual_refresh`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.manual_refresh): Deephaven loads the Iceberg table once and refreshes it only when [`IcebergTable.update`](./iceberg-table.md#methods) is called.
- [`auto_refresh`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.auto_refresh): Deephaven loads the Iceberg table once and then checks for a new snapshot automatically every `auto_refresh_ms` milliseconds. See [Parameters](#parameters) for the default.

Calling [`IcebergTable.update`](./iceberg-table.md#methods) on a table read in static or auto-refresh mode raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

In the two refreshing modes, the order of the rows in the table depends on the order in which Deephaven discovers the data files on refresh.

## Parameters

<ParamTable>
<Param name="auto_refresh_ms" type="int | None" Optional>

The interval, in milliseconds, between automatic checks for a new snapshot. Only [`auto_refresh`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.auto_refresh) takes this parameter. The value must be positive. If omitted, the interval is 60,000 milliseconds (1 minute).

</Param>
</ParamTable>

## Methods

None.

## Examples

This example requires the Docker deployment from the [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide. That deployment provides the connection variables `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint`.

The following example creates four update modes: one each for [`static`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.static) and [`manual_refresh`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.manual_refresh), and two for [`auto_refresh`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode.auto_refresh). The first auto-refresh mode uses the default 60-second interval, and the second uses a 30-second interval. The example then reads the same Iceberg table once in each mode.

```python docker-config=iceberg ticking-table order=null
from deephaven.experimental import iceberg

static_mode = iceberg.IcebergUpdateMode.static()
manual_refresh_mode = iceberg.IcebergUpdateMode.manual_refresh()
auto_refresh_mode_60s = iceberg.IcebergUpdateMode.auto_refresh()
auto_refresh_mode_30s = iceberg.IcebergUpdateMode.auto_refresh(auto_refresh_ms=30000)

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

iceberg_taxis = rest_adapter.load_table("nyc.taxis")

taxis_static = iceberg_taxis.table(update_mode=static_mode)
taxis_manual = iceberg_taxis.table(update_mode=manual_refresh_mode)
taxis_auto_60s = iceberg_taxis.table(update_mode=auto_refresh_mode_60s)
taxis_auto_30s = iceberg_taxis.table(update_mode=auto_refresh_mode_30s)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SchemaProvider`](./schema-provider.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.IcebergUpdateMode)
