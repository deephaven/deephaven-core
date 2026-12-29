---
title: InferenceResolver
---

The `InferenceResolver` class provides inference options for mapping Iceberg fields to Deephaven columns when loading an Iceberg table with [`load_table`](./iceberg-catalog-adapter.md#methods). Use it when the structure of the table is not known in advance and the mapping should come from the Iceberg schema.

`load_table` uses an `InferenceResolver` with default settings when no `resolver` is given.

Column names come from the Iceberg field names. Nested field names are joined with `_` and converted into valid, unique Deephaven column names.

## Syntax

```python syntax
InferenceResolver(
    infer_partitioning_columns: bool = False,
    fail_on_unsupported_types: bool = False,
    schema_provider: SchemaProvider | None = None
)
```

## Parameters

<ParamTable>
<Param name="infer_partitioning_columns" type="bool" Optional>

Whether to infer partitioning columns from the table's latest Iceberg [partition spec](https://iceberg.apache.org/spec/#partitioning). Inference uses only the spec's [identity transforms](https://iceberg.apache.org/spec/#partition-transforms), which partition on a column's raw value. Defaults to `False`. **Warning:** Only enable this option when the latest Iceberg partition spec contains identity transforms that are not expected to change. The inferred partitioning columns assume that every current and future data file in the table uses this partition spec, or a superset of it.

</Param>
<Param name="fail_on_unsupported_types" type="bool" Optional>

Whether inference fails if any Iceberg field cannot be mapped to a Deephaven column. When `False`, fields that cannot be mapped are left out of the resulting table definition. Defaults to `False`.

</Param>
<Param name="schema_provider" type="SchemaProvider | None" Optional>

The [`SchemaProvider`](./schema-provider.md) that selects the Iceberg schema to use for inference. Defaults to the current schema of the Iceberg table.

</Param>
</ParamTable>

## Constructors

Construct an `InferenceResolver` by calling the class directly, as shown in [Syntax](#syntax).

## Methods

None.

## Examples

The following example creates an `InferenceResolver` with the default settings. It does not infer partitioning columns, does not fail on unsupported types, and uses the table's current schema:

```python order=null
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver()
```

The following example creates an `InferenceResolver` that infers partitioning columns. See the warning in the `infer_partitioning_columns` [parameter description](#parameters) before enabling this option:

```python order=null
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver(infer_partitioning_columns=True)
```

The following example creates an `InferenceResolver` that fails if any Iceberg field cannot be mapped to a Deephaven column:

```python order=null
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver(fail_on_unsupported_types=True)
```

The following example creates an `InferenceResolver` that infers the mapping from the Iceberg schema with a given schema ID. The schema ID `1` is a placeholder for a schema ID that exists in the table:

```python order=null
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver(
    schema_provider=iceberg.SchemaProvider.from_schema_id(1)
)
```

The following example creates an `InferenceResolver` that infers the mapping from the Iceberg schema of a given snapshot ID. The snapshot ID `123456789` is a placeholder for a snapshot ID that exists in the table:

```python order=null
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver(
    schema_provider=iceberg.SchemaProvider.from_snapshot_id(123456789)
)
```

The following example passes a resolver to [`load_table`](./iceberg-catalog-adapter.md#methods). It requires an existing [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md), `catalog_adapter`, connected to a catalog that contains the `nyc.taxis` table:

```python syntax
from deephaven.experimental import iceberg

resolver = iceberg.InferenceResolver(fail_on_unsupported_types=True)

iceberg_table_adapter = catalog_adapter.load_table("nyc.taxis", resolver=resolver)
```

## Related documentation

- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`SchemaProvider`](./schema-provider.md)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.InferenceResolver)
