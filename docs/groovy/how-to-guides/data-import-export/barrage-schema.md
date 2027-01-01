---
title: Barrage schema annotation
---

Deephaven tables support `Object`-typed columns that can hold arbitrary Java objects. When Deephaven exports a table over [Arrow Flight](./arrow-flight.md) using the [Barrage](../../conceptual/what-is-barrage.md) format, it describes the data with an Apache Arrow schema. The schema tells the client which Arrow type, or wire format, each column uses.

By default, Deephaven sends `Object`, `Map`, and other columns with no native Arrow mapping as Arrow `Utf8` strings, so the client receives strings instead of the original values. To set the wire format explicitly, put an Arrow schema in the table's [`BarrageSchema`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_SCHEMA_ATTRIBUTE) attribute, whose name is the constant [`Table.BARRAGE_SCHEMA_ATTRIBUTE`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_SCHEMA_ATTRIBUTE).

This guide shows how to:

- Export `Union` and `Map` columns with their real Arrow types.
- Opt a column into run-end or dictionary encoding.
- Check which encoding Deephaven used for each column, from a subscriber or from the server log.

## When to use schema annotation

Annotate the schema when you are:

- Exporting `Object`-typed columns that contain `Union` types (e.g., columns that may hold either `String` or `Double` values)
- Exporting `Map` columns where key/value types need explicit Arrow type definitions, including maps whose values are a `Union`
- Opting into [run-end encoding](https://arrow.apache.org/docs/format/Columnar.html#run-end-encoded-layout) to send each run of repeated values once
- Opting into [dictionary encoding](https://arrow.apache.org/docs/format/Columnar.html#dictionary-encoded-layout) to send each distinct value once
- Exporting any other column whose default Arrow type isn't the type the client needs

### Encoding auto-detection

You don't always need to annotate a column to get an encoding. Starting in version 43.0, the [server properties](../configuration/configuration-properties.md#how-to-set-properties) [`BarrageUtil.ree.autoDetectEnabled` and `BarrageUtil.dictionary.autoDetectEnabled`](../configuration/configuration-properties.md#barrage-encoding) are both on by default. In 42.x releases, both properties exist but are off by default. While either is enabled, an [Arrow Flight](./arrow-flight.md) client can receive run-end encoded or dictionary-encoded columns from a table you never annotated.

Once a table has a schema attribute, the server follows that schema exactly, regardless of what these properties are set to. It doesn't auto-detect an encoding for any column of that table, so a column the schema leaves unencoded is sent unencoded. To keep the encodings auto-detection picks today and change only some columns, start the builder with `BarrageSchemaBuilder.from(table, true)`, as [Choose a starting point](#choose-a-starting-point) describes.

## Steps to annotate a schema

[`BarrageSchemaBuilder`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageSchemaBuilder.html) builds the schema for you:

1. Start the builder from the table: `BarrageSchemaBuilder.from(table)`. The builder holds one column per table column, each with the wire type Deephaven sends by default.
2. Change the columns you need:
   - `putColumn(name, wireType)` sets a column's wire type. The wire type is an Arrow type, such as `ArrowType.Utf8.INSTANCE`, or a [`WireType`](/core/javadoc/io/deephaven/extensions/barrage/util/WireType.html) for a type with children, such as `WireType.denseUnion(String, Double)` or `WireType.map(String, String)`.
   - `putEncoding(name, encoding)` sets a column's encoding, a [`ColumnEncoding`](/core/javadoc/io/deephaven/extensions/barrage/ColumnEncoding.html) such as `ColumnEncoding.RUN_END_ENCODED_INT32`. Set the wire type first and the encoding last: `putColumn` removes the column's encoding, since an encoding is chosen for a wire type.
   - `removeColumn(name)` leaves a column out of the export.
3. Call [`build`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageSchemaBuilder.html#build()), and attach the schema with [`withAttributes`](../../reference/table-operations/select/withAttributes.md) as the last step before export: `table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))`. Most table operations drop the attribute, as the note below lists.

The schema decides which columns Deephaven sends, and in what order: Deephaven sends the schema's fields in the schema's order, and doesn't send a table column the schema leaves out. Before sending any data, Deephaven checks the schema against the table: each field must name a different column of the table, with a wire type Deephaven can write for the column's type and an encoding that applies to the column. A schema that fails the check fails the export; the client sees only an error ID, and the server log lists the problems. To see the problems in your own script, call [`BarrageUtil.schemaCheckCompatibility(schema, table)`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageUtil.html#schemaCheckCompatibility(org.apache.arrow.vector.types.pojo.Schema,io.deephaven.engine.table.Table)), which lists every problem at once.

The table, not the schema, supplies the display metadata Deephaven sends with each column, such as the column's description and whether the column is sortable. Set those with the table's attributes, such as [`withColumnDescriptions`](/core/javadoc/io/deephaven/engine/table/GridAttributes.html#withColumnDescriptions(java.util.Map)).

> [!NOTE]
> [`withAttributes`](../../reference/table-operations/select/withAttributes.md) returns a new table. These operations keep the schema attribute on their result:
>
> - [Filters](../use-filters.md), such as [`where`](../../reference/table-operations/filter/where.md), [`whereIn`](../../reference/table-operations/filter/where-in.md), and [`whereNotIn`](../../reference/table-operations/filter/where-not-in.md)
> - [`sort`](../../reference/table-operations/sort/sort.md), [`sortDescending`](../../reference/table-operations/sort/sort-descending.md), and [`reverse`](../../reference/table-operations/sort/reverse.md)
> - [`flatten`](../../reference/table-operations/create/flatten.md)
> - [`firstBy`](../../reference/table-operations/group-and-aggregate/firstBy.md), [`lastBy`](../../reference/table-operations/group-and-aggregate/lastBy.md), and [`aggAllBy`](../../reference/table-operations/group-and-aggregate/AggAllBy.md) with a [first](../../reference/table-operations/group-and-aggregate/AggFirst.md) or [last](../../reference/table-operations/group-and-aggregate/AggLast.md) aggregation
> - [`partitionBy`](../../reference/table-operations/group-and-aggregate/partitionBy.md), which copies it to each constituent table
> - [`merge`](../../reference/table-operations/merge/merge.md), when every table it merges carries an equal schema
> - [`withAttributes`](../../reference/table-operations/select/withAttributes.md) and the other attribute methods, unless they remove it
>
> Most other operations drop it, including [`select`](../../reference/table-operations/select/select.md), [`view`](../../reference/table-operations/select/view.md), [`update`](../../reference/table-operations/select/update.md), [`head`](../../reference/table-operations/filter/head.md), and [`aggBy`](../../reference/table-operations/group-and-aggregate/aggBy.md).

### Choose a starting point

- `BarrageSchemaBuilder.from(table)` starts from what the table exports now. For a table without a schema attribute, that is one column per table column with the default wire type and no encoding. For a table that already has a schema attribute, such as a table uploaded over [Arrow Flight](./arrow-flight.md), the builder starts from that attribute, so a change keeps the rest of the attribute.
- `BarrageSchemaBuilder.from(table, true)` also sets each column's encoding to the one [auto-detection](#encoding-auto-detection) picks for the table. The detection reads the table's data once, when the builder is created, and the result is fixed in the schema. For a table that already has a schema attribute, the builder keeps the attribute's columns and wire types, but the detection replaces every encoding, so an encoding the detection doesn't pick is dropped.
- `BarrageSchemaBuilder.from(table.getDefinition())` starts over from the table's column definitions: one column per column definition, with the default wire type and no encoding. A schema attribute the table already has is ignored.
- `BarrageSchemaBuilder.from(schema)` starts from an existing schema, and `BarrageSchemaBuilder.empty()` starts with no columns, for building a schema column by column.

A starting point only seeds the columns, so a schema built from one table can be attached to another table with the same columns.

## Example: Annotate `Union<String, Double>` columns

The following example creates a table whose `Value` column holds a `String` in even rows and a `Double` in odd rows. The schema sends the column as a [dense union](https://arrow.apache.org/docs/format/Columnar.html#dense-union) with `String` and `Double` branches. When Deephaven exports the table over [Arrow Flight](./arrow-flight.md) with [Barrage](../../conceptual/what-is-barrage.md), it sends the column as an Arrow `Union` instead of as strings.

Deephaven writes each value to the first branch whose type is the value's Java class or a supertype of it, and writes each null value to the first branch. The export fails if a non-null value matches no branch. List the branches in the order Deephaven should try them. [Sparse unions](https://arrow.apache.org/docs/format/Columnar.html#sparse-union) are also supported, with `WireType.sparseUnion`.

```groovy order=table,unionTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder
import io.deephaven.extensions.barrage.util.BarrageUtil
import io.deephaven.extensions.barrage.util.WireType

// Table creation: even rows hold a String, odd rows hold a Double
table = emptyTable(20).update(
    "Row = ii",
    "Value = ii % 2 == 0 ? (Object) (`str-` + ii) : (Object) (ii * 0.5)"
)

// Send Value as a dense union of String and Double
def schema = BarrageSchemaBuilder.from(table)
    .putColumn("Value", WireType.denseUnion(String, Double))
    .build()
BarrageUtil.schemaCheckCompatibility(schema, table)

// Attach the schema. withAttributes returns a new table to export and leaves the original unchanged.
unionTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

`unionTable` looks the same as `table` in the console, because the schema changes only how Deephaven sends the column. To see the `Union` type a client receives, run the check in [Verify the encoding from a subscriber](#verify-the-encoding-from-a-subscriber) against `unionTable`.

## Example: Annotate `Map<String, String>` columns

The following example creates a table with a column of `Map<String, String>`. The schema sends the column as an Arrow `Map` with `String` keys and values, instead of as strings. On the wire, an Arrow `Map` holds its `key` and `value` fields in a child struct named `entries`; the builder creates that layout.

```groovy order=table,mapStringTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder
import io.deephaven.extensions.barrage.util.WireType

// Table creation: each row holds a Map<String, String>
table = emptyTable(20).update(
    "Row = ii",
    "Map = java.util.Map.of(`Color`, ii % 2 == 0 ? `red` : `blue`, `Size`, ii % 3 == 0 ? `small` : `large`)"
)

def schema = BarrageSchemaBuilder.from(table)
    .putColumn("Map", WireType.map(String, String))
    .build()

// Attach the schema. withAttributes returns a new table to export and leaves the original unchanged.
mapStringTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

As with the `Union` example, the difference shows only on the wire.

For a `Map<String, Integer>` column, change only the value type: `WireType.map(String, Integer)`.

## Example: Annotate `Map<String, Union>` columns

This example demonstrates using `Union` for values in a `Map` with `String` keys. The `Union` can contain a `String`, `Double`, `Long`, or `Integer`. Each map in the example holds one value of each type.

```groovy order=table,mapUnionTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder
import io.deephaven.extensions.barrage.util.WireType

// Table creation: each map holds a String, a Double, a Long, and an Integer value
table = emptyTable(20).update(
    "Row = ii",
    "Map = java.util.Map.of(`Name`, (Object) (`item-` + ii), `Price`, (Object) (ii * 1.5), `Id`, (Object) ii, `Quantity`, (Object) (int) (ii % 5))"
)

def schema = BarrageSchemaBuilder.from(table)
    .putColumn("Map", WireType.map(WireType.of(String), WireType.denseUnion(String, Double, Long, Integer)))
    .build()

// Attach the schema. withAttributes returns a new table to export and leaves the original unchanged.
mapUnionTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

As with the `Union` example, the difference shows only on the wire.

## Example: Run-end encode a column

[Run-end encoding (REE)](https://arrow.apache.org/docs/format/Columnar.html#run-end-encoded-layout) is a wire-level optimization for columns whose values repeat in consecutive runs. Instead of sending every value, Deephaven serializes the column as two child arrays:

- `run_ends` — a non-nullable integer array of cumulative 1-based end indices, one per run.
- `values` — the value that each run repeats, one per run.

A column of 1,000 rows where each integer repeats 100 times in a row costs 10 `run_ends` entries and 10 `values` entries instead of 1,000 integers.

REE changes only the transport. Deephaven still stores the column unencoded, with its type unchanged.

A record batch is the set of rows [Barrage](../../conceptual/what-is-barrage.md) sends in one Arrow message. Deephaven encodes each record batch separately, so the last run end equals that batch's row count.

The encoding sets the integer width of the run ends:

- `ColumnEncoding.RUN_END_ENCODED_INT16` — the narrowest width, which limits each record batch to 32,767 rows (Java's `Short.MAX_VALUE`).
- `ColumnEncoding.RUN_END_ENCODED_INT32` — the width auto-detection uses, which allows about 2.1 billion rows per record batch.
- `ColumnEncoding.RUN_END_ENCODED_INT64` — the widest supported width.

The following example run-end encodes the `Status` column, which holds runs of `OPEN` and `CLOSED` values:

```groovy order=table,reeTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.ColumnEncoding
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder

table = emptyTable(100).update(
    "Status = (ii % 10 < 7) ? `OPEN` : `CLOSED`",
    "Value = (int) ii"
)

def schema = BarrageSchemaBuilder.from(table)
    .putEncoding("Status", ColumnEncoding.RUN_END_ENCODED_INT32)
    .build()

// Attach the schema. withAttributes returns a new table to export and leaves the original unchanged.
reeTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

To confirm that Deephaven sends the column run-end encoded, see [Verify the encoding from a subscriber](#verify-the-encoding-from-a-subscriber) below.

## Example: Dictionary encode a column

[Dictionary encoding](https://arrow.apache.org/docs/format/Columnar.html#dictionary-encoded-layout) is a wire-level optimization for low-cardinality columns. Instead of sending each value in full, Deephaven sends each unique value to a subscriber once, in a `DictionaryBatch` message, and replaces each row with a compact integer index. Deephaven sends a value again only after it resets the dictionary, as the caution below describes.

A string column with 1,000 rows drawn from only 5 distinct values costs 5 full string entries in the dictionary plus 1,000 integer indices, rather than 1,000 full strings.

Dictionary encoding changes only the transport. Deephaven still stores the column unencoded, with its type unchanged. Dictionary encoding applies to columns of a single value, not to array, `Vector`, or `Map` columns, or to a column sent as a union or a map.

The encoding sets the integer type used for indices:

- `ColumnEncoding.DICTIONARY_ENCODED_INT8` (8-bit signed) — the most compact option, but limits a single update or snapshot to at most 128 distinct values, as the caution below explains.
- `ColumnEncoding.DICTIONARY_ENCODED_INT16` (16-bit signed) — a compact option, but limits a single update or snapshot to at most 32,768 distinct values.
- `ColumnEncoding.DICTIONARY_ENCODED_INT32` (32-bit signed) — the recommended option, which handles up to about 2.1 billion distinct values.
- `ColumnEncoding.DICTIONARY_ENCODED_INT64` (64-bit signed) — an accepted option that adds no capacity over `Int32`, because Deephaven computes indices as 32-bit integers.

> [!CAUTION]
> Deephaven sends dictionary updates as deltas, so entries accumulate as new unique values appear. To prevent unbounded growth on the server and client, Deephaven resets the dictionary before writing a message in either of these cases:
>
> - The dictionary has grown larger than the table or the subscriber's [viewport](../../conceptual/what-is-barrage.md#viewports).
> - The message's new values could push the dictionary past what the index type can represent: 128 distinct values for `Int8`, or 32,768 for `Int16`.
>
> A reset flushes the current dictionary, which then accumulates only newly encountered values. The index limit therefore applies to the distinct values in one message, not to every value the column has ever held.
>
> Deephaven throws an error at serialization time if the values in a single update or snapshot exceed what the index type can represent. Use `Int8` or `Int16` only when the number of distinct values a column holds at one time stays within that limit.

The following example dictionary encodes the `Status` column, which holds only three distinct values:

```groovy order=table,dictTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.ColumnEncoding
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder

table = emptyTable(100).update(
    "Status = (ii % 3 == 0) ? `OPEN` : (ii % 3 == 1) ? `CLOSED` : `PENDING`",
    "Value = (int) ii"
)

def schema = BarrageSchemaBuilder.from(table)
    .putEncoding("Status", ColumnEncoding.DICTIONARY_ENCODED_INT32)
    .build()

// Attach the schema. withAttributes returns a new table to export and leaves the original unchanged.
dictTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

[`build`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageSchemaBuilder.html#build()) gives each dictionary its own ID, so you don't track the IDs other columns use. Deephaven sends every dictionary unordered: the server adds values to a dictionary in the order the values first appear in the data.

To confirm that Deephaven sends `Status` dictionary encoded, run the check in [Verify the encoding from a subscriber](#verify-the-encoding-from-a-subscriber) against `dictTable`.

## Example: Combine encodings

A column can be both run-end encoded and dictionary encoded: Deephaven sends each run once, and each run's value as a dictionary index. Use [`ColumnEncoding.of`](/core/javadoc/io/deephaven/extensions/barrage/ColumnEncoding.html) with a run-end width and a dictionary index width:

```groovy order=table,bothTable
import io.deephaven.engine.table.Table
import io.deephaven.extensions.barrage.ColumnEncoding
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder
import io.deephaven.extensions.barrage.util.BarrageUtil

table = emptyTable(100).update(
    "Status = (ii % 10 < 7) ? `OPEN` : `CLOSED`",
    "Value = (int) ii"
)

def schema = BarrageSchemaBuilder.from(table)
    .putEncoding("Status", ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32))
    .build()

// Read back the encoding the schema gives Status
println BarrageUtil.schemaColumnEncoding(schema, "Status")

bothTable = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))
```

[`BarrageUtil.schemaColumnEncoding`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageUtil.html#schemaColumnEncoding(org.apache.arrow.vector.types.pojo.Schema,java.lang.String)) reads a column's encoding back from any schema. Pass it `BarrageUtil.schemaFromTable(table)` to see the encodings [auto-detection](#encoding-auto-detection) picks for a table you didn't annotate.

## Verify the encoding from a subscriber

Every subscriber receives the schema Deephaven exported the table with. A subscriber that runs the Deephaven Java engine, such as another Deephaven server that resolves the table through a [URI](../use-uris.md), stores that schema on the table it receives, in the same [`BarrageSchema`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_SCHEMA_ATTRIBUTE) attribute. For a table you annotated, reading the attribute back tells you exactly which encoding Deephaven used for each column.

To check the encoding from a subscriber:

1. Run the [run-end encoded example](#example-run-end-encode-a-column) so that `reeTable` exists.
2. Make sure the server you subscribe to allows [anonymous authentication](../authentication/auth-anon.md).
3. Subscribe to `reeTable` over a [URI](../use-uris.md) with [`resolve`](../../reference/data-import-export/uri.md), from a second Deephaven instance or from the same one.
4. Read the attribute from the table that [`resolve`](../../reference/data-import-export/uri.md) returns. Don't read it from a derived table. Most operations drop the attribute, as [Steps to annotate a schema](#steps-to-annotate-a-schema) describes.

The following code subscribes and prints the encoding of each column:

```groovy skip-test
import io.deephaven.engine.table.Table
import org.apache.arrow.vector.types.pojo.ArrowType
import static io.deephaven.uri.ResolveTools.resolve

// Subscribe to the exported table; clientTable is a live Barrage subscription
clientTable = resolve("dh+plain://localhost:10000/scope/reeTable")

// The schema the server actually exported with, as an org.apache.arrow.vector.types.pojo.Schema
wireSchema = clientTable.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)

for (field in wireSchema.getFields()) {
    boolean ree = field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded
    // A dictionary lives on the field itself, or on the REE values child when doubly encoded
    def valuesField = ree ? field.getChildren().get(1) : field
    println "${field.getName()}: run_end_encoded=${ree}" +
        (ree ? " run_ends=${field.getChildren().get(0).getType()}" : "") +
        " dictionary_encoded=${valuesField.getDictionary() != null}" +
        " arrow_type=${valuesField.getType()}"
}
```

This prints:

```text
Status: run_end_encoded=true run_ends=Int(32, true) dictionary_encoded=false arrow_type=Utf8
Value: run_end_encoded=false dictionary_encoded=false arrow_type=Int(32, true)
```

`Status` arrived as `RunEndEncoded` with `Int32` run ends, exactly as annotated, while Deephaven sent `Value` unencoded. Running the same check against `dictTable` from the [dictionary-encoded example](#example-dictionary-encode-a-column) prints `dictionary_encoded=true` for `Status` instead.

The same check works on a static table you did not annotate: it shows which encodings [auto-detection](#encoding-auto-detection) picked. With both auto-detection properties turned off, it prints `false` for `run_end_encoded` and `dictionary_encoded` on every column.

Don't rely on this check for a ticking table you didn't annotate. The server picks encodings by sampling the table's current data each time it computes a schema, so the encoding this check reports can differ from the one the subscription uses. Subscriptions at the same update interval share one schema, computed when the first subscription started. A subscription at a different update interval gets its own. The [server log](#verify-the-encoding-from-the-server-log) records each computation. For an encoding that stays fixed, and that this check reports exactly, annotate the table.

Use `println wireSchema.toJson()` to dump the entire export schema, including each field's `deephaven:type` metadata, which records the Deephaven column type the field came from.

> [!NOTE]
> Because both encodings are transport-only, the subscriber's `Status` column is still a `String` and its [`TableDefinition`](/core/javadoc/io/deephaven/engine/table/TableDefinition.html) is the same either way. The schema attribute is the only place that shows how Deephaven sent the bytes.

## Verify the encoding from the server log

The server also logs which encoding it chose for each column each time it computes a table's [Barrage](../../conceptual/what-is-barrage.md) schema. That happens on every export and on every direct call to [`BarrageUtil.schemaFromTable`](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageUtil.html#schemaFromTable(io.deephaven.engine.table.Table)), so a table can appear in the log more than once.

To see the log, raise the level of the `io.deephaven.extensions.barrage.util.BarrageUtil` logger:

- `DEBUG` logs a one-line summary each time.
- `TRACE` also logs the complete Arrow schema.

You can raise the level in any of these ways:

- Start the server with the `logback-debug.xml` configuration described in [Enable debug logging](../logs.md#enable-debug-logging). It logs every logger at `DEBUG`, which includes the one-line summary.
- Add a `<logger>` element for this logger to your own Logback configuration file, and pass that file with `-Dlogback.configurationFile`. Use this to get `TRACE`, or to raise only this logger.
- Change the level at runtime with `ch.qos.logback.classic.Logger#setLevel`.

The following `<logger>` element, placed inside `<configuration>`, sets the level to `DEBUG`:

```xml
<logger name="io.deephaven.extensions.barrage.util.BarrageUtil" level="DEBUG"/>
```

The log names each table by its [`BarragePerformanceTableKey`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_PERFORMANCE_KEY_ATTRIBUTE) attribute. The attribute's name is the constant [`Table.BARRAGE_PERFORMANCE_KEY_ATTRIBUTE`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_PERFORMANCE_KEY_ATTRIBUTE), and [Barrage metrics for performance monitoring](../performance/barrage-performance.md) describes it. If the table has no such attribute, the log uses the table description. For a table whose [`BarragePerformanceTableKey`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_PERFORMANCE_KEY_ATTRIBUTE) attribute is `orders`, the log lines look like this, with the timestamp and thread columns omitted:

```text
DEBUG | i.d.e.b.util.BarrageUtil | Barrage schema for orders: 2 columns, encodings from explicit BarrageSchema: Status=REE(INT32)
TRACE | i.d.e.b.util.BarrageUtil | Barrage schema for orders: Schema<Status: RunEndEncoded<run_ends: Int(32, true) not null, values: Utf8> not null, Value: Int(32, true)>(metadata: {...})
```

These lines use the default `logback.xml` layout. Under `logback-debug.xml`, the logger column shows the full class name.

The summary reports where the encodings came from: an explicit [`BarrageSchema`](/core/javadoc/io/deephaven/engine/table/Table.html#BARRAGE_SCHEMA_ATTRIBUTE) attribute or auto-detection. Use it to confirm what the server chose for a table you did not annotate yourself.

## Related documentation

- [What is Barrage?](../../conceptual/what-is-barrage.md)
- [Arrow Flight and Deephaven](./arrow-flight.md)
- [Use URIs to share tables](../use-uris.md)
- [Filter table data](../use-filters.md)
- [Enable anonymous authentication](../authentication/auth-anon.md)
- [Barrage metrics for performance monitoring](../performance/barrage-performance.md)
- [Retrieve logs](../logs.md)
- [Configuration properties reference](../configuration/configuration-properties.md)
- [`aggAllBy`](../../reference/table-operations/group-and-aggregate/AggAllBy.md)
- [`aggBy`](../../reference/table-operations/group-and-aggregate/aggBy.md)
- [`AggFirst`](../../reference/table-operations/group-and-aggregate/AggFirst.md)
- [`AggLast`](../../reference/table-operations/group-and-aggregate/AggLast.md)
- [`emptyTable`](../../reference/table-operations/create/emptyTable.md)
- [`firstBy`](../../reference/table-operations/group-and-aggregate/firstBy.md)
- [`flatten`](../../reference/table-operations/create/flatten.md)
- [`head`](../../reference/table-operations/filter/head.md)
- [`lastBy`](../../reference/table-operations/group-and-aggregate/lastBy.md)
- [`merge`](../../reference/table-operations/merge/merge.md)
- [`partitionBy`](../../reference/table-operations/group-and-aggregate/partitionBy.md)
- [`resolve`](../../reference/data-import-export/uri.md)
- [`reverse`](../../reference/table-operations/sort/reverse.md)
- [`select`](../../reference/table-operations/select/select.md)
- [`sort`](../../reference/table-operations/sort/sort.md)
- [`sortDescending`](../../reference/table-operations/sort/sort-descending.md)
- [`update`](../../reference/table-operations/select/update.md)
- [`view`](../../reference/table-operations/select/view.md)
- [`where`](../../reference/table-operations/filter/where.md)
- [`whereIn`](../../reference/table-operations/filter/where-in.md)
- [`whereNotIn`](../../reference/table-operations/filter/where-not-in.md)
- [`withAttributes`](../../reference/table-operations/select/withAttributes.md)
- [`BarrageSchemaBuilder` Javadoc](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageSchemaBuilder.html)
- [`BarrageUtil` Javadoc](/core/javadoc/io/deephaven/extensions/barrage/util/BarrageUtil.html)
- [`ColumnEncoding` Javadoc](/core/javadoc/io/deephaven/extensions/barrage/ColumnEncoding.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [`TableDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.html)
- [`WireType` Javadoc](/core/javadoc/io/deephaven/extensions/barrage/util/WireType.html)
