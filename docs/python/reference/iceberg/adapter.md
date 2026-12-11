---
title: adapter
---

The `adapter` method creates an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md) from configuration properties. It is a general-purpose constructor that creates adapters for many Iceberg catalog types. For an overview of catalogs and adapters, see [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md).

`adapter` replaces the deprecated [`adapter_aws_glue`](./adapter-aws-glue.md) and [`adapter_s3_rest`](./adapter-s3-rest.md) methods. Each of those pages shows the closest equivalent `adapter` call.

## Syntax

```python syntax
adapter(
    name: str | None = None,
    properties: dict[str, str] | None = None,
    hadoop_config: dict[str, str] | None = None,
    s3_instructions: S3Instructions | None = None,
    enable_property_injection: bool = True,
) -> IcebergCatalogAdapter
```

## Parameters

<ParamTable>
<Param name="name" type="str | None" Optional>

A descriptive name of the catalog. If omitted, the name is `IcebergCatalog-<uri>` when the `uri` property is set, or `IcebergCatalog` otherwise.

</Param>
<Param name="properties" type="dict[str, str] | None" Optional>

The properties of the catalog. These map to the Iceberg catalog Java API properties. Although the argument defaults to `None`, `adapter` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) unless `properties` includes one of the following:

- `catalog-impl`: The Java catalog implementation class name, such as `org.apache.iceberg.rest.RESTCatalog` or `org.apache.iceberg.aws.glue.GlueCatalog`.
- `type`: The catalog type alias. Iceberg's built-in types are `rest`, `glue`, `hadoop`, `jdbc`, `hive`, `nessie`, and `bigquery`.

Deephaven does not include the Iceberg modules for Hive, Nessie, or BigQuery catalogs, whether the catalog is selected with `type` or `catalog-impl`. To use one of these catalogs, add its module (`iceberg-hive-metastore`, `iceberg-nessie`, or `iceberg-bigquery`) and the libraries that module requires to the server classpath. A JDBC catalog requires the JDBC driver for its database on the server classpath. See [Install and use Java packages](../../how-to-guides/install-and-use-java-packages.md) for how to add JARs to the classpath.

Additional optional properties include:

- `uri`: The URI of the catalog.
- `warehouse`: The root path of the data warehouse.
- `client.region`: The region of the AWS client.
- `s3.access-key-id`: The access key ID for the S3 client.
- `s3.secret-access-key`: The secret access key for the S3 client.
- `s3.endpoint`: The endpoint for the S3 client.
- `io-impl`: The implementation class for the I/O operations, such as `org.apache.iceberg.aws.s3.S3FileIO` for S3-compatible storage.

</Param>
<Param name="hadoop_config" type="dict[str, str] | None" Optional>

Hadoop configuration properties. Deephaven sets each entry on the Hadoop `Configuration` object that it passes to the Iceberg catalog. By default, no Hadoop configuration properties are set.

</Param>
<Param name="s3_instructions" type="S3Instructions | None" Optional>

The [`S3Instructions`](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions) for configuring the Deephaven-managed AWS clients. If omitted, the catalog adapter uses Iceberg-managed AWS clients configured from `properties`.

Deephaven recommends this parameter for S3 connectivity because it keeps the Iceberg-managed and Deephaven-managed AWS clients consistent. If `properties` configures the AWS clients only through Iceberg's native AWS properties, Deephaven infers its client settings from those properties, but in advanced cases the two clients can differ. When they differ, catalog browsing might work while reading table data fails.

Deephaven also uses these instructions to read and write table data when the `data_instructions` argument is not set on the table adapter's [`table`](./iceberg-table-adapter.md#methods) method (for reads) or on [`TableParquetWriterOptions`](./table-parquet-writer-options.md) (for writes).

When this parameter is set, `enable_property_injection` must be `True`, and `properties` must not set `client.factory` or `s3.client-factory-impl`, because Deephaven sets both itself.

</Param>
<Param name="enable_property_injection" type="bool" Optional>

Whether Deephaven automatically adds properties to the catalog configuration. Deephaven adds two properties, each only when the `properties` argument does not already set it: `s3.crt.enabled` set to `false`, because Deephaven does not support the AWS CRT-based S3 client, and `client.factory` set to `io.deephaven.iceberg.util.DeephavenAwsClientFactory`, Deephaven's AWS client factory. When `s3_instructions` is set, Deephaven instead sets `client.factory` to a factory built from those instructions, so this default is not added. Deephaven never changes a key that is already present in `properties`. If this parameter is `False`, Deephaven passes the property map exactly as supplied. This parameter must be `True` if the call sets `s3_instructions`. The default is `True`.

</Param>
</ParamTable>

## Returns

An [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md).

## Examples

The first two examples use a local deployment with a REST catalog that stores its data in [RustFS](https://rustfs.com/), an S3-compatible object store. They assume that the variables `catalog_uri`, `aws_region`, `aws_access_key_id`, `aws_secret_access_key`, and `s3_endpoint` hold the catalog and S3 connection details. [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md) describes this deployment and explains where these variables come from.

The following example creates a catalog adapter that configures S3 access with the `s3_instructions` parameter, the recommended approach:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg
from deephaven.experimental.s3 import S3Instructions, Credentials

s3_adapter = iceberg.adapter(
    name="s3-instructions-adapter",
    properties={
        "type": "rest",
        "uri": catalog_uri,
    },
    s3_instructions=S3Instructions(
        region_name=aws_region,
        credentials=Credentials.basic(aws_access_key_id, aws_secret_access_key),
        endpoint_override=s3_endpoint,
    ),
)
```

The following example connects to the same catalog but configures S3 access with Iceberg's native AWS properties instead of `s3_instructions`. As described under `s3_instructions` in [Parameters](#parameters), in advanced cases this form can leave the Iceberg-managed and Deephaven-managed AWS clients inconsistent:

```python docker-config=iceberg order=null
from deephaven.experimental import iceberg

properties_adapter = iceberg.adapter(
    name="properties-adapter",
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
```

The following example does not use the local deployment. It creates an Iceberg catalog adapter that connects to an AWS Glue catalog. Because it sets no region or credentials, these come from the AWS default configuration, such as environment variables, the shared AWS `config` and `credentials` files, or instance metadata.

The reference page for the deprecated [`adapter_aws_glue`](./adapter-aws-glue.md) method maps that method's parameters to this call. The Glue catalog does not use the `uri` property to connect. The example keeps it only to mirror the `catalog_uri` argument of `adapter_aws_glue`. The property is optional:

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
- [Install and use Java packages](../../how-to-guides/install-and-use-java-packages.md)
- [`adapter_aws_glue`](./adapter-aws-glue.md)
- [`adapter_s3_rest`](./adapter-s3-rest.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergReadInstructions`](./iceberg-read-instructions.md)
- [`IcebergTable`](./iceberg-table.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`IcebergTableWriter`](./iceberg-table-writer.md)
- [`IcebergUpdateMode`](./iceberg-update-mode.md)
- [`IcebergWriteInstructions`](./iceberg-write-instructions.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`SchemaProvider`](./schema-provider.md)
- [`SortOrderProvider`](./sort-order-provider.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`S3Instructions` Pydoc](/core/pydoc/code/deephaven.experimental.s3.html#deephaven.experimental.s3.S3Instructions)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.adapter)
