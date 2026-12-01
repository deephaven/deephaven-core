---
title: UnboundResolver
---

The `UnboundResolver` class is a [`ResolverProvider`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html) passed as the `resolver` of [`LoadTableOptions`](./load-table-options.md). Use it when the Deephaven table definition to load is known in advance and an explicit mapping from Deephaven columns to Iceberg fields can be provided.

## Constructors

Construct an `UnboundResolver` with its [builder](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html):

```groovy syntax
import io.deephaven.iceberg.util.UnboundResolver

resolver = UnboundResolver.builder()
    .definition(definition)
    .putAllColumnInstructions(entries)
    .putColumnInstructions(key, value)
    .schema(schema)
    .build()
```

- [`definition`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html#definition(io.deephaven.engine.table.TableDefinition)): Required. Sets the Deephaven [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) to use when loading the Iceberg table. Because Iceberg partitioning can change over time, include partitioning columns only when the Iceberg table always uses identity partitions for those columns, meaning the partition value is the column value unchanged. If the Iceberg partition for a partitioning column is not an identity partition, loading the table throws a [`MappingException`](/core/javadoc/io/deephaven/iceberg/util/Resolver.MappingException.html).
- [`putAllColumnInstructions`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html#putAllColumnInstructions(java.util.Map)): Adds each Deephaven column name in the map and its corresponding [`ColumnInstructions`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html) to the resolver. Optional.
- [`putColumnInstructions`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html#putColumnInstructions(java.lang.String,io.deephaven.iceberg.util.ColumnInstructions)): Adds a single Deephaven column name and its corresponding [`ColumnInstructions`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html) to the resolver. Optional.
- [`schema`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html#schema(io.deephaven.iceberg.util.SchemaProvider)): Sets the [`SchemaProvider`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html) for the resolver. Optional. If not set, the resolver uses [`SchemaProvider.fromCurrent`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html#fromCurrent()), the table's current schema.

Create each `ColumnInstructions` value with [`ColumnInstructions.schemaField`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#schemaField(int)) to map a column to an Iceberg field by field ID, or [`ColumnInstructions.schemaFieldName`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#schemaFieldName(java.lang.String)) to map it by field name. A field ID is the permanent number Iceberg assigns to each schema field.

Two other factories cover special cases. A partitioning column can map to an Iceberg partition field with [`ColumnInstructions.partitionField`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#partitionField(int)), and a non-partitioning column can be left unmapped with [`ColumnInstructions.unmapped`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#unmapped()). An unmapped column is not read from the Iceberg data files and contains null values.

Each column instruction key must be a column in the definition. The resolver matches definition columns with no instruction to Iceberg fields with the same name.

## Methods

- [`columnInstructions`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.html#columnInstructions()): Returns the column instructions set on the builder, keyed by Deephaven column name. Definition columns without an entry are not included. The resolver maps them to Iceberg fields with the same name.
- [`definition`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.html#definition()): Returns the Deephaven table definition.
- [`schema`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.html#schema()): Returns the Iceberg schema provider to use for mapping. The default is [`SchemaProvider.fromCurrent`](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html#fromCurrent()).
- [`walk`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.html#walk(io.deephaven.iceberg.util.ResolverProvider.Visitor)): Walks the resolver with the specified [`ResolverProvider.Visitor`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.Visitor.html).

## Examples

The following example constructs an `UnboundResolver` for the `nyc.taxis` table, which comes from the Docker deployment defined in the [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md#a-deephaven-deployment-for-iceberg) guide. It builds a [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) with [`ColumnDefinition`](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html) column names that follow Deephaven's naming conventions and uses [`ColumnInstructions.schemaField`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#schemaField(int)) to map each one to an Iceberg field ID.

The field IDs follow the order of the fields in the `nyc.taxis` Iceberg schema, whose field names mostly differ from the Deephaven column names. For example, field 2 is `tpep_pickup_datetime`, which this definition names `PickupTime`.

Field IDs do not change when a field is renamed, so this mapping is more robust to Iceberg schema changes than one based on field names.

```groovy order=null
import io.deephaven.iceberg.util.ColumnInstructions
import io.deephaven.iceberg.util.UnboundResolver
import io.deephaven.engine.table.TableDefinition
import io.deephaven.engine.table.ColumnDefinition

taxisDef = TableDefinition.of(
    ColumnDefinition.ofLong("VendorID"),
    ColumnDefinition.ofTime("PickupTime"),
    ColumnDefinition.ofTime("DropoffTime"),
    ColumnDefinition.ofDouble("NumPassengers"),
    ColumnDefinition.ofDouble("TripDistance"),
    ColumnDefinition.ofDouble("RateCodeID"),
    ColumnDefinition.ofString("StoreAndFwdFlag"),
    ColumnDefinition.ofLong("PickupLocationID"),
    ColumnDefinition.ofLong("DropoffLocationID"),
    ColumnDefinition.ofLong("PaymentType"),
    ColumnDefinition.ofDouble("FareAmount"),
    ColumnDefinition.ofDouble("Extra"),
    ColumnDefinition.ofDouble("MtaTax"),
    ColumnDefinition.ofDouble("Tip"),
    ColumnDefinition.ofDouble("Tolls"),
    ColumnDefinition.ofDouble("ImprovementSurcharge"),
    ColumnDefinition.ofDouble("TotalCost"),
    ColumnDefinition.ofDouble("CongestionSurcharge"),
    ColumnDefinition.ofDouble("AirportFee")
)
resolver = UnboundResolver.builder()
    .definition(taxisDef)
    .putColumnInstructions("VendorID", ColumnInstructions.schemaField(1))
    .putColumnInstructions("PickupTime", ColumnInstructions.schemaField(2))
    .putColumnInstructions("DropoffTime", ColumnInstructions.schemaField(3))
    .putColumnInstructions("NumPassengers", ColumnInstructions.schemaField(4))
    .putColumnInstructions("TripDistance", ColumnInstructions.schemaField(5))
    .putColumnInstructions("RateCodeID", ColumnInstructions.schemaField(6))
    .putColumnInstructions("StoreAndFwdFlag", ColumnInstructions.schemaField(7))
    .putColumnInstructions("PickupLocationID", ColumnInstructions.schemaField(8))
    .putColumnInstructions("DropoffLocationID", ColumnInstructions.schemaField(9))
    .putColumnInstructions("PaymentType", ColumnInstructions.schemaField(10))
    .putColumnInstructions("FareAmount", ColumnInstructions.schemaField(11))
    .putColumnInstructions("Extra", ColumnInstructions.schemaField(12))
    .putColumnInstructions("MtaTax", ColumnInstructions.schemaField(13))
    .putColumnInstructions("Tip", ColumnInstructions.schemaField(14))
    .putColumnInstructions("Tolls", ColumnInstructions.schemaField(15))
    .putColumnInstructions("ImprovementSurcharge", ColumnInstructions.schemaField(16))
    .putColumnInstructions("TotalCost", ColumnInstructions.schemaField(17))
    .putColumnInstructions("CongestionSurcharge", ColumnInstructions.schemaField(18))
    .putColumnInstructions("AirportFee", ColumnInstructions.schemaField(19))
    .build()
```

To map a Deephaven column to an Iceberg field by name instead of by field ID, use [`ColumnInstructions.schemaFieldName`](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html#schemaFieldName(java.lang.String)), such as `putColumnInstructions("PickupTime", ColumnInstructions.schemaFieldName("tpep_pickup_datetime"))`.

To load an Iceberg table with the resolver, pass it to a [`LoadTableOptions`](./load-table-options.md) object and pass that object to [`loadTable`](./iceberg-catalog-adapter.md#methods), where `catalogAdapter` is an [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md):

```groovy syntax
import io.deephaven.iceberg.util.LoadTableOptions

options = LoadTableOptions.builder().id("nyc.taxis").resolver(resolver).build()
icebergTaxis = catalogAdapter.loadTable(options)
```

## Related documentation

- [`InferenceResolver`](./inference-resolver.md)
- [`IcebergCatalogAdapter`](./iceberg-catalog-adapter.md)
- [`LoadTableOptions`](./load-table-options.md)
- [Iceberg and Deephaven](../../../how-to-guides/data-import-export/iceberg.md)
- [`ColumnInstructions` Javadoc](/core/javadoc/io/deephaven/iceberg/util/ColumnInstructions.html)
- [`SchemaProvider` Javadoc](/core/javadoc/io/deephaven/iceberg/util/SchemaProvider.html)
- [`ResolverProvider`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.html)
- [`UnboundResolver.Builder`](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.Builder.html)
- [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
- [`MappingException`](/core/javadoc/io/deephaven/iceberg/util/Resolver.MappingException.html)
- [`ResolverProvider.Visitor`](/core/javadoc/io/deephaven/iceberg/util/ResolverProvider.Visitor.html)
- [`ColumnDefinition`](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html)
- [Javadoc](/core/javadoc/io/deephaven/iceberg/util/UnboundResolver.html)
