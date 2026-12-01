---
title: UnboundResolver
---

The `UnboundResolver` class provides options for explicitly mapping Deephaven columns to Iceberg fields when loading an Iceberg table. Use this class when the desired Deephaven table definition is known and the mapping of columns to Iceberg fields should be explicit. Mappings by field ID stay valid when the Iceberg schema changes over time (schema evolution). Pass an `UnboundResolver` to the `resolver` parameter of [`IcebergCatalogAdapter.load_table`](./iceberg-catalog-adapter.md#methods).

## Syntax

```python syntax
UnboundResolver(
    table_definition: TableDefinitionLike,
    column_instructions: Mapping[str, int | str] | None = None,
    schema_provider: SchemaProvider | None = None
)
```

## Parameters

<ParamTable>
<Param name="table_definition" type="TableDefinitionLike">

The Deephaven table definition to use when loading the Iceberg table, as any [`TableDefinitionLike`](../table-operations/create/TableDefinitionLike.md) value. Because Iceberg partitioning can change over time, include partitioning columns only when the Iceberg table always uses identity partitions for those columns, meaning the partition value is the column value unchanged. Declare a partitioning column with [`col_def`](/core/pydoc/code/deephaven.column.html#deephaven.column.col_def) by setting `column_type` to [`ColumnType.PARTITIONING`](/core/pydoc/code/deephaven.column.html#deephaven.column.ColumnType.PARTITIONING). If the Iceberg partition for that column is not an identity partition, loading the table raises an error.

</Param>
<Param name="column_instructions" type="Mapping[str, int | str] | None" Optional>

A mapping from Deephaven column names to the Iceberg fields they read from. An `int` value identifies a schema field by ID. Iceberg assigns every field a permanent numeric ID, shown as `id` in the Iceberg schema JSON in [Examples](#examples). A `str` value identifies a schema field by name. Any other value type raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). Every key must be a column in `table_definition`. The resolver matches columns not in this map to Iceberg fields with the same name.

</Param>
<Param name="schema_provider" type="SchemaProvider | None" Optional>

The Iceberg schema to use for mapping, provided as a [`SchemaProvider`](./schema-provider.md). If not specified, the resolver uses the Iceberg table's current schema.

</Param>
</ParamTable>

## Constructors

Construct an `UnboundResolver` by calling the class directly, as shown in [Syntax](#syntax).

## Methods

None.

## Examples

The examples on this page use the following Iceberg table schema:

```json
{
  "type": "struct",
  "fields": [
    {
      "id": 1,
      "name": "area",
      "type": "string",
      "required": false
    },
    {
      "id": 2,
      "name": "item_type",
      "type": "string",
      "required": false
    },
    {
      "id": 3,
      "name": "price",
      "type": "float",
      "required": false
    }
  ],
  "schema-id": 0,
  "identifier-field-ids": []
}
```

The following Deephaven table definition is the target for the examples below. Its column names differ from the Iceberg field names, so the resolver must map them explicitly. Each Deephaven column type must be compatible with its Iceberg field type. For example, the `double` column `Price` reads the Iceberg `float` field `price`:

```python test-set=1 order=null
from deephaven import dtypes as dht

my_definition = {
    "Area": dht.string,
    "Category": dht.string,
    "Price": dht.double,
}
```

Map columns by field ID rather than by field name when possible. A field ID stays the same when an Iceberg schema changes, but a field name can change, so ID-based mappings are more robust to schema evolution. The following example constructs an `UnboundResolver` from column instructions that map Deephaven column names to Iceberg field IDs:

```python test-set=1 order=null
from deephaven.experimental import iceberg

resolver_ids = iceberg.UnboundResolver(
    table_definition=my_definition,
    column_instructions={"Area": 1, "Category": 2, "Price": 3},
)
```

To map by field name instead, use `str` values. The following example constructs an `UnboundResolver` from column instructions that map Deephaven column names to Iceberg field names:

```python test-set=1 order=null
from deephaven.experimental import iceberg

resolver_names = iceberg.UnboundResolver(
    table_definition=my_definition,
    column_instructions={"Area": "area", "Category": "item_type", "Price": "price"},
)
```

To load an Iceberg table with a resolver, pass it to [`load_table`](./iceberg-catalog-adapter.md#methods), where `catalog_adapter` is an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md):

```python syntax
my_table_adapter = catalog_adapter.load_table(
    "my_namespace.my_table", resolver=resolver_ids
)
```

## Related documentation

- [`InferenceResolver`](./inference-resolver.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`SchemaProvider`](./schema-provider.md)
- [`TableDefinitionLike`](../table-operations/create/TableDefinitionLike.md)
- [`col_def` Pydoc](/core/pydoc/code/deephaven.column.html#deephaven.column.col_def)
- [Iceberg and Deephaven](../../how-to-guides/data-import-export/iceberg.md)
- [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.experimental.iceberg.html#deephaven.experimental.iceberg.UnboundResolver)
