---
title: adapter_s3_rest
---

The `adapter_s3_rest` method creates an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) for an [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) whose data is stored in an [S3](https://aws.amazon.com/s3/)-compatible provider. For an overview of catalogs and adapters, see [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md).

> [!WARNING]
> `adapter_s3_rest` is deprecated and will be removed in a future release. Use [`adapter`](./adapter.md) instead. The [first `adapter` example](./adapter.md#examples) shows the recommended form, which configures S3 with an [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) object. The last example under [Examples](#examples) shows the closest `adapter` equivalent of `adapter_s3_rest`.

## Syntax

```python syntax
adapter_s3_rest(
    catalog_uri: str,
    warehouse_location: str,
    name: str | None = None,
    region_name: str | None = None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    end_point_override: str | None = None
) -> IcebergCatalogAdapter
```

## Parameters

<ParamTable>
<Param name="catalog_uri" type="str">

The URI of the REST catalog.

</Param>
<Param name="warehouse_location" type="str">

The location of the warehouse: the S3 location of the data files that back the catalog.

</Param>
<Param name="name" type="str | None" Optional>

A descriptive name of the catalog. If not given, the catalog name is `IcebergCatalog-` followed by the catalog URI.

</Param>
<Param name="region_name" type="str | None" Optional>

The S3 region name to use. If not given, the AWS SDK looks up the region from the following sources, in order:

- The `aws.region` system property
- The `AWS_REGION` environment variable
- `{user.home}/.aws/credentials`
- `{user.home}/.aws/config`
- The EC2 metadata service, when Deephaven runs on AWS EC2

</Param>
<Param name="access_key_id" type="str | None" Optional>

The access key for reading and writing files. To use static credentials, set both this parameter and `secret_access_key`. If either one is not given, the AWS SDK's [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) supplies the credentials. If the chain finds no credentials, Deephaven's own S3 client, which reads and writes table data, uses anonymous access.

</Param>
<Param name="secret_access_key" type="str | None" Optional>

The secret access key for reading and writing files. To use static credentials, set both this parameter and `access_key_id`. If either one is not given, the AWS SDK's [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) supplies the credentials. If the chain finds no credentials, Deephaven's own S3 client, which reads and writes table data, uses anonymous access.

</Param>
<Param name="end_point_override" type="str | None" Optional>

The S3 endpoint to connect to. Set this parameter to connect to a non-AWS, S3-compatible API. Connections to AWS do not usually need it.

</Param>
</ParamTable>

## Returns

An [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md).

## Examples

The examples below connect to a local REST catalog and a [RustFS](https://rustfs.com/) S3-compatible object store, such as those in the [Deephaven example Iceberg REST catalog deployment](https://github.com/deephaven-examples/deephaven-iceberg-rest-catalog/). The examples use the variables `catalog_uri`, `warehouse_location`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint` for the catalog and object store connection details. The example deployment defines these variables through [application mode](../../how-to-guides/application-mode.md). With a different deployment, define these variables before running the examples.

The following example creates a catalog adapter that uses a local RustFS instance and a local REST catalog:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg

local_adapter = iceberg.adapter_s3_rest(
    name="rustfs-iceberg",
    catalog_uri=catalog_uri,
    warehouse_location=warehouse_location,
    region_name=aws_region,
    access_key_id=aws_access_key_id,
    secret_access_key=aws_secret_access_key,
    end_point_override=s3_endpoint,
)
```

The following example creates the same kind of catalog adapter with [`adapter`](./adapter.md), the replacement for `adapter_s3_rest`. The `name` argument passes directly to `adapter`. Each other `adapter_s3_rest` parameter that has a value becomes an Iceberg catalog property in `properties`. `adapter_s3_rest` adds the two key properties only when both keys are given. For a parameter without a value, leave its property out of `properties` instead of setting it to `None`. Two more properties replace settings that `adapter_s3_rest` makes internally:

| `adapter_s3_rest` parameter            | `adapter` property                              |
| -------------------------------------- | ----------------------------------------------- |
| `catalog_uri`                          | `uri`                                           |
| `warehouse_location`                   | `warehouse`                                     |
| `region_name`                          | `client.region`                                 |
| `access_key_id`                        | `s3.access-key-id`                              |
| `secret_access_key`                    | `s3.secret-access-key`                          |
| `end_point_override`                   | `s3.endpoint`                                   |
| None; sets the REST catalog internally | `type`: `rest`                                  |
| None; sets `S3FileIO` internally       | `io-impl`: `org.apache.iceberg.aws.s3.S3FileIO` |

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg

local_adapter = iceberg.adapter(
    name="rustfs-iceberg",
    properties={
        "type": "rest",
        "uri": catalog_uri,
        "warehouse": warehouse_location,
        "client.region": aws_region,
        "s3.access-key-id": aws_access_key_id,
        "s3.secret-access-key": aws_secret_access_key,
        "s3.endpoint": s3_endpoint,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    },
)
```

The `type` property set to `rest` selects the REST catalog, the same catalog that `adapter_s3_rest` selects with its `catalog-impl` value. The `io-impl` property selects `S3FileIO` for file I/O.

`adapter_s3_rest` also sets `s3.crt.enabled` to `false`. `adapter` adds that same default unless its [`enable_property_injection`](./adapter.md#parameters) parameter is `False`, so the call above does not set it. With property injection on, `adapter` also sets `client.factory` to Deephaven's AWS client factory, which `adapter_s3_rest` does not set.

This call is not the form Deephaven recommends. Deephaven recommends the form in the [first `adapter` example](./adapter.md#examples), which passes an `S3Instructions` object with the [`s3_instructions`](./adapter.md#parameters) parameter in place of the `s3.*` and `client.region` properties. The `s3_instructions` parameter description explains why.

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [Application Mode](../../how-to-guides/application-mode.md)
- [`adapter`](./adapter.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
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
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.adapter_s3_rest)
