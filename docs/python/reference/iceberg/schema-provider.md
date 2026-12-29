---
title: SchemaProvider
---

The `SchemaProvider` class specifies which Iceberg schema to use when reading from or writing to an [Iceberg table](../../how-to-guides/data-import-export/iceberg.md). An Iceberg table keeps every version of its schema, each with a numeric schema ID, and each snapshot normally records the ID of the schema it was written with. A `SchemaProvider` selects the table's current schema, the schema of the table's current snapshot, a schema by its schema ID, or the schema of a snapshot by its snapshot ID. Use a `SchemaProvider` when a table's schema has evolved and a read or write needs a schema other than the current one, or to pin the schema Deephaven uses to map Deephaven columns to Iceberg fields.

[`InferenceResolver`](./inference-resolver.md), [`UnboundResolver`](./unbound-resolver.md), and [`TableParquetWriterOptions`](./table-parquet-writer-options.md) each accept a `SchemaProvider` as their `schema_provider` argument. Each of these classes defaults `schema_provider` to `None`, which uses the table's current schema, the same schema that `SchemaProvider.from_current` selects.

Deephaven resolves the schema once: when [`load_table`](./iceberg-catalog-adapter.md#methods) runs, for a resolver, and when [`table_writer`](./iceberg-table-adapter.md#methods) creates the writer, for `TableParquetWriterOptions`. The resolved schema does not change if the Iceberg table's schema changes later, including when a refreshing table picks up new snapshots. If the provider cannot find its schema, the `load_table` or `table_writer` call raises an error.

## Syntax

```python syntax
from deephaven.experimental import iceberg

iceberg.SchemaProvider.from_current() -> SchemaProvider
iceberg.SchemaProvider.from_current_snapshot() -> SchemaProvider
iceberg.SchemaProvider.from_schema_id(schema_id: int) -> SchemaProvider
iceberg.SchemaProvider.from_snapshot_id(snapshot_id: int) -> SchemaProvider
```

## Constructors

- [`from_current`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SchemaProvider.from_current): Uses the Iceberg table's current schema.
- [`from_current_snapshot`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SchemaProvider.from_current_snapshot): Uses the schema of the table's current snapshot. This can differ from `from_current` when the table's schema has changed since the current snapshot was written. Fails if the table has no current snapshot, as with a newly created table, or if the current snapshot has no schema ID.
- [`from_schema_id`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SchemaProvider.from_schema_id): Uses the schema with the given schema ID. Fails if the table has no schema with this ID.
- [`from_snapshot_id`](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SchemaProvider.from_snapshot_id): Uses the schema of the snapshot with the given snapshot ID. [`IcebergTableAdapter.snapshots`](./iceberg-table-adapter.md#methods) returns a table of the table's snapshots, with each snapshot's ID in the `Id` column. Fails if the table has no snapshot with this ID, or if that snapshot has no schema ID.

## Parameters

<ParamTable>
<Param name="schema_id" type="int">
The ID of the Iceberg schema to use. Used by `from_schema_id`.
</Param>
<Param name="snapshot_id" type="int">
The ID of the Iceberg snapshot whose schema to use. Used by `from_snapshot_id`.
</Param>
</ParamTable>

## Methods

None.

## Examples

The following example creates a `SchemaProvider` with three of the constructors and passes one to each of [`InferenceResolver`](./inference-resolver.md), [`UnboundResolver`](./unbound-resolver.md), and [`TableParquetWriterOptions`](./table-parquet-writer-options.md). The schema ID `1` and snapshot ID `123456789` are placeholders for IDs that exist in the table:

```python order=null
from deephaven.experimental import iceberg
from deephaven import dtypes as dht

source_def = {
    "Area": dht.string,
    "Category": dht.string,
    "Price": dht.double,
}

# Use the current schema
default_schema = iceberg.SchemaProvider.from_current()

# Use a specific schema by ID
schema_by_id = iceberg.SchemaProvider.from_schema_id(1)

# Use a schema from a specific snapshot
schema_by_snapshot = iceberg.SchemaProvider.from_snapshot_id(123456789)

# Pass SchemaProvider to an InferenceResolver
resolver = iceberg.InferenceResolver(schema_provider=default_schema)

# Pass SchemaProvider to an UnboundResolver
unbound_resolver = iceberg.UnboundResolver(
    table_definition=source_def, schema_provider=schema_by_snapshot
)

# Pass SchemaProvider to TableParquetWriterOptions
writer_options = iceberg.TableParquetWriterOptions(
    table_definition=source_def, schema_provider=schema_by_id
)
```

The following example resolves a provider against a real table. It creates a catalog adapter with [`adapter`](./adapter.md), then loads the `nyc.taxis` Iceberg table with an `InferenceResolver` that infers the Deephaven table definition from the schema of the table's current snapshot. The example uses the Docker deployment and connection variables defined in the [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide:

```python docker-config=iceberg order=taxis_definition
from deephaven.experimental import iceberg

rest_adapter = iceberg.adapter(
    name="rustfs-iceberg",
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

schema_from_current_snapshot = iceberg.SchemaProvider.from_current_snapshot()

iceberg_taxis = rest_adapter.load_table(
    "nyc.taxis",
    resolver=iceberg.InferenceResolver(schema_provider=schema_from_current_snapshot),
)
taxis_definition = iceberg_taxis.definition()
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`adapter`](./adapter.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`IcebergTableAdapter`](./iceberg-table-adapter.md)
- [`InferenceResolver`](./inference-resolver.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`TableParquetWriterOptions`](./table-parquet-writer-options.md)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.SchemaProvider)
