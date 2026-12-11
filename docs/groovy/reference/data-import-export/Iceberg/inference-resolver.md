---
title: InferenceResolver
---

The `InferenceResolver` class is a [`ResolverProvider`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html) passed as the `resolver` of [`LoadTableOptions`](./load-table-options.md). It provides options for inferring the Deephaven table definition, and its mapping to Iceberg fields, from the Iceberg schema. Use it when the structure of the table is not known in advance.

`LoadTableOptions` uses an `InferenceResolver` with default settings when no resolver is set. The [`loadTable`](./iceberg-catalog-adapter.md#methods) overloads that take only a table identifier do the same.

## Constructors

Use the `InferenceResolver` [builder](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html) to construct an instance:

```groovy syntax
import io.deephaven.iceberg.util.InferenceResolver

resolver = InferenceResolver.builder()
    .failOnUnsupportedTypes(failOnUnsupportedTypes)
    .inferPartitioningColumns(inferPartitioningColumns)
    .namerFactory(namerFactory)
    .schema(schemaProvider)
    .build()
```

- [`failOnUnsupportedTypes`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html#failOnUnsupportedTypes(boolean)): Whether inference fails if any Iceberg field cannot be mapped to a Deephaven column. When `false`, fields that cannot be mapped are left out of the resulting table definition. Defaults to `false`.
- [`inferPartitioningColumns`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html#inferPartitioningColumns(boolean)): Whether to infer partitioning columns from the table's latest Iceberg [partition spec](https://iceberg.apache.org/spec/#partitioning). Inference uses only the spec's [identity transforms](https://iceberg.apache.org/spec/#partition-transforms), which partition on a column's raw value. Defaults to `false`. **Warning:** Only enable this option when the latest Iceberg partition spec contains identity transforms that are not expected to change. The inferred partitioning columns assume that every current and future data file in the table uses this partition spec, or a superset of it.
- [`namerFactory`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html#namerFactory(io.deephaven.iceberg.util.InferenceInstructions.Namer.Factory)): The [`io.deephaven.iceberg.util.InferenceInstructions.Namer.Factory`](/core/javadoc/io/deephaven/iceberg/util/InferenceInstructions.Namer.Factory.html) to use for naming columns. Defaults to `Namer.Factory.fieldName("_")`, which joins nested field names with `_` and converts the result into a valid, unique Deephaven column name. [`Namer.Factory.fieldId`](/core/javadoc/io/deephaven/iceberg/util/InferenceInstructions.Namer.Factory.html#fieldId()) instead names each column `FieldId_` followed by the field's Iceberg field ID.
- [`schema`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html#schema(io.deephaven.iceberg.util.SchemaProvider)): The [`io.deephaven.iceberg.util.SchemaProvider`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html) to use when extracting the schema from the Iceberg table. Defaults to `SchemaProvider.fromCurrent`, the current schema of the Iceberg table.

## Methods

- [`walk`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.html#walk(io.deephaven.iceberg.util.ResolverProvider.Visitor)): Walks the resolver with the specified [`ResolverProvider.Visitor`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.Visitor.html).

## Examples

The following example builds an `InferenceResolver` with the default settings. It does not infer partitioning columns, does not fail on unsupported types, uses the default namer factory, and uses the table's current schema:

```groovy order=null
import io.deephaven.iceberg.util.InferenceResolver

resolver = InferenceResolver.builder().build()
```

The following example builds an `InferenceResolver` that infers partitioning columns when loading an Iceberg table into Deephaven. See the warning in the `inferPartitioningColumns` [builder option description](#constructors) before enabling this option:

```groovy order=null
import io.deephaven.iceberg.util.InferenceResolver

resolver = InferenceResolver.builder()
    .inferPartitioningColumns(true)
    .build()
```

The following example builds an `InferenceResolver` that fails when any Iceberg field cannot be mapped to a Deephaven column:

```groovy order=null
import io.deephaven.iceberg.util.InferenceResolver

resolver = InferenceResolver.builder()
    .failOnUnsupportedTypes(true)
    .build()
```

The following example builds an `InferenceResolver` that infers the table definition from the Iceberg schema with a given schema ID. The schema ID `1` is a placeholder for a schema ID that exists in the table:

```groovy order=null
import io.deephaven.iceberg.util.InferenceResolver
import io.deephaven.iceberg.util.SchemaProvider

resolver = InferenceResolver.builder()
    .schema(SchemaProvider.fromSchemaId(1))
    .build()
```

The following example builds an `InferenceResolver` that infers the table definition from the Iceberg schema of a given snapshot ID. The snapshot ID `123456789` is a placeholder for a snapshot ID that exists in the table:

```groovy order=null
import io.deephaven.iceberg.util.InferenceResolver
import io.deephaven.iceberg.util.SchemaProvider

resolver = InferenceResolver.builder()
    .schema(SchemaProvider.fromSnapshotId(123456789))
    .build()
```

The following example passes a resolver to [`loadTable`](./iceberg-catalog-adapter.md#methods) in a [`LoadTableOptions`](./load-table-options.md). It requires an existing [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md), `catalogAdapter`, connected to a catalog that contains the `nyc.taxis` table:

```groovy syntax
import io.deephaven.iceberg.util.InferenceResolver
import io.deephaven.iceberg.util.LoadTableOptions

resolver = InferenceResolver.builder()
    .failOnUnsupportedTypes(true)
    .build()

options = LoadTableOptions.builder().id("nyc.taxis").resolver(resolver).build()

icebergTableAdapter = catalogAdapter.loadTable(options)
```

## Related documentation

- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`UnboundResolver`](./unbound-resolver.md)
- [`LoadTableOptions`](./load-table-options.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`ResolverProvider`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html)
- [`InferenceResolver.Builder`](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.Builder.html)
- [`InferenceInstructions.Namer.Factory`](/core/javadoc/io/deephaven/iceberg/util/InferenceInstructions.Namer.Factory.html)
- [`SchemaProvider`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html)
- [`ResolverProvider.Visitor`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.Visitor.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/InferenceResolver.html)
