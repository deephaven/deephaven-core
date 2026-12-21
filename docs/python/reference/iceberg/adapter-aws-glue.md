---
title: adapter_aws_glue
---

The `adapter_aws_glue` method creates an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) using an [AWS Glue](https://aws.amazon.com/glue/) catalog. The adapter lists the namespaces and tables in that catalog, loads existing Iceberg tables, and creates new ones. Loading and creating a table both return an [`IcebergTableAdapter`](./iceberg-table-adapter.md), which reads the Iceberg table into a Deephaven table and creates writers for it. For an overview of catalogs and adapters, see [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md).

> [!WARNING]
> `adapter_aws_glue` is deprecated and will be removed in a future release. Use [`adapter`](./adapter.md) with the `"type": "glue"` property instead. The second example in the [Examples](#examples) section shows the closest equivalent `adapter` call. To configure the region or credentials explicitly, pass an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object through the [`s3_instructions`](./adapter.md#parameters) parameter of `adapter`, the form Deephaven recommends. The [`adapter` examples](./adapter.md#examples) show this form.

## Syntax

```python syntax
adapter_aws_glue(
    catalog_uri: str,
    warehouse_location: str,
    name: str | None = None
) -> IcebergCatalogAdapter
```

## Parameters

<ParamTable>
<Param name="catalog_uri" type="str">

The URI of the AWS Glue catalog. The Glue catalog does not use this value to connect. It uses the Glue Data Catalog of the account and region in the AWS default configuration. Deephaven uses the URI only to form the default catalog name when `name` is not given.

</Param>
<Param name="warehouse_location" type="str">

The location of the Iceberg warehouse: the S3 location of the data files that back the catalog.

</Param>
<Param name="name" type="str | None" Optional>

A descriptive name of the catalog. If not given, the catalog name is `IcebergCatalog-` followed by the catalog URI.

</Param>
</ParamTable>

This method has no region or credential parameters. The region and credentials come from the AWS default configuration, such as environment variables, the shared AWS `config` and `credentials` files, or instance metadata. See the AWS SDK's [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) for the full lookup order.

`adapter_aws_glue` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the Deephaven Iceberg S3 extension is not on the server classpath, or if the catalog adapter cannot be built.

## Returns

An [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md).

## Examples

The following example creates a catalog adapter using an AWS Glue catalog:

```python skip-test
from deephaven.experimental import iceberg

cloud_adapter = iceberg.adapter_aws_glue(
    name="aws-iceberg",
    catalog_uri="s3://lab-warehouse/sales",
    warehouse_location="s3://lab-warehouse/sales",
)
```

The following example creates the closest equivalent catalog adapter with [`adapter`](./adapter.md), the replacement for `adapter_aws_glue`:

- `name` stays an argument.
- `"type": "glue"` selects the AWS Glue catalog.
- `catalog_uri` becomes the `uri` catalog property.
- `warehouse_location` becomes the `warehouse` catalog property.
- `io-impl` explicitly sets the `S3FileIO` implementation that `adapter_aws_glue` sets internally. A Glue catalog already uses `S3FileIO` by default, so the property is optional.
- `adapter_aws_glue` also sets `s3.crt.enabled` to `false`. `adapter` adds the same default unless its [`enable_property_injection`](./adapter.md#parameters) parameter is `False`, so the call below does not set it. With property injection on, `adapter` also sets `client.factory` to Deephaven's AWS client factory, which `adapter_aws_glue` does not set.

```python skip-test
from deephaven.experimental import iceberg

cloud_adapter = iceberg.adapter(
    name="aws-iceberg",
    properties={
        "type": "glue",
        "uri": "s3://lab-warehouse/sales",
        "warehouse": "s3://lab-warehouse/sales",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    },
)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.adapter_aws_glue)
