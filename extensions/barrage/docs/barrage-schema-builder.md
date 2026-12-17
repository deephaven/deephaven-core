# Barrage schema builder

How `BarrageSchemaBuilder` and `WireType` build the Arrow schema a table carries in the `BarrageSchema`
attribute (`Table.BARRAGE_SCHEMA_ATTRIBUTE`), which choices the builder makes for the caller, what the builder
checks, and what the export now checks in turn. The Python wrapper, `deephaven.barrage_schema`, puts the same
model behind pyarrow types. Ticket: DH-23054.

Code: `extensions/barrage/src/main/java/io/deephaven/extensions/barrage/util/BarrageSchemaBuilder.java`,
`WireType.java` beside the builder, the export rules in `BarrageUtil.java`, and `py/server/deephaven/barrage_schema.py`.

## The problem

A table exported over Barrage or Arrow Flight is sent with a default wire type per column, chosen from the column's
Java type, and with the encodings the server's auto-detection picks. A table that needs something else, such as a
run-end encoded column, a dictionary with a chosen index width, a `Union` or `Map` wire type, or a `long` column sent
as `Timestamp(MILLISECOND)`, carries an Arrow `Schema` in the `BarrageSchema` attribute, and the export follows that
schema.

Before the builder, every caller wrote that schema by hand from Arrow's `Field`, `FieldType`, and `ArrowType`
classes, and every hand-built schema had to get the following right:

- **Layout.** A `Union` needs a child field per branch and an `int[]` of type ids that lines up with the children. A
  `Map` needs a non-nullable `entries` struct around a non-nullable key and a value. A run-end encoded column needs a
  non-nullable `run_ends` child of the right integer width and a `values` child. A `Map<String, Union>` nests both,
  about 40 lines of Java.
- **Dictionary ids.** Each dictionary needs an id that collides with no other column's id, including the ids
  auto-detection gave columns the caller never touched.
- **Coverage and order.** The schema had to hold one field per table column, in table order. The subscription path
  pairs column sources with schema fields by position, so a schema with a missing, extra, or reordered field sent a
  column under another column's field, or failed with a `NullPointerException`.
- **Unwrapping.** Re-encoding a column of an existing schema (an uploaded table's attribute, for example) meant
  unwrapping the run-end and dictionary layers by hand, and the default field could not be reused as a `values`
  child, since auto-detection may already have encoded the default field.
- **Python.** A Python caller reached each of those Java classes through about 20 `jpy.get_type` calls.

The how-to guides (`docs/{groovy,python}/how-to-guides/data-import-export/barrage-schema.md` and
`arrow-flight.md`) carried those snippets and warnings, and so did several in-repo tests.

## Terms

- **Wire type:** the Arrow type a column is sent as, before any encoding. `Utf8`, `Timestamp(MILLISECOND)`, a
  `Union`, a `Map`, and a `List` are wire types.
- **Encoding:** a run-end encoding, a dictionary encoding, or both, applied over a wire type. A `ColumnEncoding`
  names the run-end width (`INT16`, `INT32`, `INT64`) and the dictionary index width (`INT8` to `INT64`).
- **Wire field:** a column's unencoded field: the wire type, children, nullability, and metadata.
- **Starting point:** the source the builder's columns are seeded from: a table, a table definition, an Arrow
  schema, or nothing.
- **Export:** any path that sends a table's schema and data: a Barrage subscription, a Barrage snapshot, and a Flight
  `DoGet`.

## Design

### One column, two parts

The builder holds an insertion-ordered map from column name to two parts: the column's wire field and the column's
encoding (absent when the column is not encoded). `build()` walks the columns in order and applies each encoding to
the column's wire field with the same `applyEncoding` the export uses. Keeping the two parts apart is what lets a
caller re-encode a column without unwrapping run-end children, and lets the builder number every dictionary in one
pass.

The builder keeps no table and no definition. A starting point only seeds the columns, so a schema seeded from one
table can be attached to another table of the same shape. Checks against a table belong to
`BarrageUtil.schemaCheckCompatibility`, which takes the built schema, never to `build()`.

### Starting points

| Starting point | Seeds |
| --- | --- |
| `from(Table)` | The table's `BARRAGE_SCHEMA_ATTRIBUTE`, imported as `from(Schema)` imports a schema, when the table has one; otherwise the same columns as `from(TableDefinition)`. |
| `from(TableDefinition)` | One column per table column, with the default wire type for the column's Java type, and no encodings. An `ObjectVector<Instant>` column defaults to `List<Timestamp>`, as the export sends. `from(table.getDefinition())` ignores an attribute the table has. |
| `from(Table, true)` | As `from(Table)`, with every column's encoding replaced by the encoding the server's auto-detection picks for the table, sampled once, when the builder is created. A table with the attribute keeps the attribute's columns and wire types, but the detection decides every encoding, so a stale encoding is dropped. A detected dictionary is left off a column whose attribute wire type is a list, union, or map. |
| `from(Schema)` | One column per schema field, in schema order, with each field's wire type and encoding. A run-end or dictionary encoded field stays encoded the same way; the dictionary id is not kept. |
| `empty()` | No columns. Each `putColumn` adds a column, in call order. |

`from(Schema)` decodes each field with `decodeField`, the inverse of `applyEncoding`: the method unwraps a run-end
parent to the `values` child, strips the dictionary, and returns the wire field and the encoding. A schema with two
fields of the same name is rejected.

`from(Table, true)` fixes the detected encodings in the schema. A table exported without an attribute re-detects at
each export, while a built schema keeps the encodings chosen when the builder was created, even as the data changes.
A table with fewer rows than the sampling minimum gets only the structural choices. With both auto-detection
properties off, `from(table, true)` equals `from(table)` with every encoding cleared.

The parameter is named `forceEncodingDetection` (`force_encoding_detection` in Python) because the detection
overrides an attribute's encodings, which the export never does: an export follows an attached attribute exactly.
The builder is where a caller asks for the detection on purpose, for example to refresh the encodings of an uploaded
table or of a table whose attribute was attached for an older shape of the data, while keeping the attribute's wire
types and columns.

### Wire types

`putColumn(name, ArrowType)` sets a scalar wire type. `putColumn(name, WireType)` sets a wire type with children:

```java
WireType.of(Class<?> javaType)                  // the export's default Arrow type for the class
WireType.denseUnion(String.class, Double.class) // or sparseUnion; branches as classes or WireTypes
WireType.map(String.class, String.class)        // .withSortedKeys() for ArrowType.Map(true)
WireType.map(WireType.of(String.class), WireType.denseUnion(String.class, Double.class))
WireType.of(Class<?> javaType, ArrowType type)  // a union branch or map child sent as a chosen Arrow type
```

`WireType` generates what a hand-built field spelled out. Union type ids run `0..n-1`. Branch names derive from the
Arrow type (`utf8`, `float64`, ...), suffixed when two branches share a type; `withName` sets a branch name, which
clients such as pyarrow read but which does not affect branch selection. Map children take Arrow's fixed names
(`entries`, `key`, `value`). Nullability is set to the only correct value: union branches and map values are
nullable, map keys and the `entries` struct are not. A caller who needs another flag uses `putField`.

Java classes matter only inside a `Union` or `Map`. The export picks a union branch, and the writer for a union branch
or map child, from the child's `deephaven:type` metadata, falling back to the class the Arrow type implies. So
`WireType` adds `deephaven:type` to a child exactly when the child's class differs from that default, as for a
`ZonedDateTime` branch or a `Short` key. A union whose branch can never be chosen (a branch class that is a supertype
of a later branch's class) and a union with no branches are rejected.

At the top level, the export writes each column as the column source's Java type, whatever the schema says. A
top-level `WireType` therefore carries no `deephaven:type`, and `putColumn` rejects a top-level
`WireType.of(Class, ArrowType)`, since the class would change nothing that is sent. A caller who wants a receiving
Deephaven reader to create a different column type (an `Instant` column from a `long` sent as
`Timestamp(MILLISECOND)`) puts a field with `deephaven:type` through `putField`.

`putField(Field)` replaces a column with a raw field: name, type, children, metadata, and encoding. `putField` is the
escape hatch for any shape `WireType` does not describe. `removeColumn(name)` drops a column.

### Encodings, and why call order matters

`putEncoding(name, encoding)` replaces a column's encoding and leaves the wire type alone. `clearEncoding(name)`
removes the encoding. Both fail for a column the builder does not have.

```java
Schema schema = BarrageSchemaBuilder.from(table)
        .putColumn("Value", WireType.denseUnion(String.class, Double.class))
        .putColumn("D", new ArrowType.Timestamp(TimeUnit.MILLISECOND, null))
        .putEncoding("Status", ColumnEncoding.RUN_END_ENCODED_INT32)
        .putEncoding("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT16)
        .putEncoding("Code", ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT32)) // RunEndEncoded<Dictionary<Utf8>>
        .build();
BarrageUtil.schemaCheckCompatibility(schema, table);
Table exported = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema));
```

`putColumn` replaces the whole column, so `putColumn` also removes the column's encoding, whether the encoding was
put earlier, read by `from(Schema)`, or auto-detected. An encoding is chosen for a wire type: auto-detection picks a
dictionary or a run-end width for the default type, and a dictionary does not apply to a `Union` or a `Map`. A kept
encoding would be stale after a new wire type, or would fail at `build()`. A caller therefore sets wire types first
and encodings last. Losing an encoding costs only compactness, never correctness.

Run-end encoding applies over any wire type the server writes, including a `Union`, a `Map`, an array, and a
`Vector`. A dictionary applies only over a scalar wire type.

### Reads

`getColumnNames()` and `hasColumn(name)` describe the builder's columns while a caller edits them. Questions about a
column's encoding or wire type are asked of a schema rather than of the builder, through static functions in
`BarrageUtil` that take any Barrage schema, whatever built the schema:

- `schemaColumnEncoding(schema, column)` returns the column's `ColumnEncoding`, or empty for an unencoded column.
- `schemaWireField(schema, column)` returns the column's unencoded field: the wire type, children, nullability, and
  metadata, without the run-end or top-level dictionary encoding.

Both fail for a column the schema has no field for. The schema may be a built one, an uploaded table's attribute, or
`schemaFromTable(table)`, the schema an export sends. For a table without an attribute, that last schema shows what
auto-detection picked: `schemaColumnEncoding(schemaFromTable(table), "Sym")`. Keeping the reads on the schema gives
one place to ask, and an answer that matches what the export sends.

### `build()`

`build()` returns one field per column, in column order, with each encoding applied. Dictionary ids run from 0
through the columns in order; within a column, the dictionaries nested below the top level (a dictionary on a list's
element, put through `putField`) come first, then the column's own dictionary, so every id in the schema is unique.
These are the ids the client sees: the export adds metadata to the built fields but never renumbers a dictionary. `build()` checks only what needs no table: a dictionary
over a complex wire type (a `List`, `Union`, or `Map`, for example) and an unsigned nested dictionary index are
rejected. `build()` does not
change the builder and can be called again.

### `schemaCheckCompatibility`

`BarrageUtil.schemaCheckCompatibility(Schema, Table)` and `schemaCheckCompatibility(Schema, TableDefinition)` check a
schema against the table the schema is for, and throw one `IllegalArgumentException` listing every problem. The check
takes a built schema rather than a builder, so a schema from anywhere (the builder, an upload, pyarrow) is checked the
same way. The implementation sits in `BarrageSchemaBuilder`, beside the encoding and writer rules the check applies,
and decodes each field separately, so a repeated or malformed field is one problem among the others. The checks:

- Each field names a different table column (`BarrageUtil.describeCoverageMismatch`). A table column with no field
  is not a problem: the export does not send the column.
- A writer exists for each column's pair of Java type and wire type. The check builds the writer through
  `DefaultChunkWriterFactory`, the code the export runs, so a field the writer rejects (an interval unit a `Duration`
  cannot fill, for example) fails the check. A pair with no writer at all (a `String` column sent as `Int32`) fails
  the check too, where a coverage check alone let the pair reach the wire and fail only in the subscriber's reader. A class the factory does not know, sent as `Utf8`
  or `Binary`, passes through the factory's `toString` fallback, unless the fallback is disabled. A run-end encoded
  list element is checked through the element's `values` child. A run-end encoded union branch or map key or value is
  rejected, since the union and map writers write such a child unencoded, and a union holds between 1 and 127 branches.
- Each encoding applies to the column: no dictionary over a `List`, `Union`, or `Map` wire type, no unsigned
  dictionary index, and no dictionary on an array, `Vector`, or `Map` column, the columns auto-detection never
  dictionary encodes. `build()` already rejects the first two for a built schema; the check repeats them for a schema
  made elsewhere.
- A run-end field follows the Arrow layout Deephaven reads: a signed 16, 32, or 64 bit `run_ends` child that is not
  dictionary encoded, and a dictionary, if any, on the `values` child rather than on the run-end field. A dictionary on
  the run-end field itself would make the column plain indices into a dictionary of run-end encoded values, which
  saves nothing, and Deephaven reads only the `values` child's dictionary, so the export would drop the dictionary
  without a word. `from(Schema)` and the read functions reject the same fields.

A new name on a builder seeded from a table is accepted by `putColumn` and `build()`, and reported by
`schemaCheckCompatibility`, since the builder keeps no table to reject the name against.

### Metadata

`build()` emits only metadata that changes behavior: `deephaven:type` on union branches and map children whose class
differs from the Arrow default, and whatever a caller puts on a `putField` field. A schema that carried generated
metadata would freeze those values into the attribute, so `from(Schema)` strips the generated `deephaven:` keys from
a schema read from a subscription, and keeps only `deephaven:type` and `deephaven:componentType`. The export imports
the attached attribute through `from(Schema)` too, then merges the remaining field metadata over the metadata the
export generates from the table: the attribute's `deephaven:type`, `deephaven:componentType`, and keys outside the
`deephaven:` prefix win, and the table supplies every other `deephaven:` key.

### Python

`deephaven.barrage_schema.build_schema` builds the schema in one call, takes pyarrow types, and returns a
`BarrageSchema`:

```python
from deephaven.barrage_schema import BARRAGE_SCHEMA_ATTRIBUTE, ColumnEncoding, DictWidth, build_schema
import pyarrow as pa

schema = build_schema(
    table,
    column_types={
        "Value": pa.dense_union([pa.field("str_val", pa.string()), pa.field("double_val", pa.float64())]),
        "Attrs": pa.map_(pa.string(), pa.string()),
    },
    encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT16)},
)
schema.check_compatibility(table)
exported = table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
```

- `build_schema(source, *, column_types, encodings, exclude, force_encoding_detection)` starts from a `Table`, a
  `TableDefinition`, a `BarrageSchema`, a `pa.Schema`, or nothing, as the Java starting points do;
  `force_encoding_detection` is accepted only with a `Table`. Keyword arguments replace the Java builder's chained
  calls: `column_types` applies first and `encodings` after, so an encoding always applies to the column's final wire
  type, whatever order the caller writes the arguments in. An encoding of `None` clears the column's encoding, and
  `exclude` leaves columns out.
- `column_types` takes any pyarrow type or field, which crosses to Java as Arrow IPC bytes, as `deephaven.arrow.to_table`
  already passes a pyarrow schema, so union and map types come from pyarrow's own constructors and no Python-side
  mapping of Arrow types to Java classes is needed. A `pa.Field` also keeps the field's nullability and metadata, as
  `putField` does, which is how a Python caller sets a top-level `deephaven:type`. A `pa.run_end_encoded` or
  `pa.dictionary` type sets the wire type and the encoding together, with the dictionary id reassigned. A run-end or
  index type Deephaven does not write (an unsigned index, for example) is rejected.
- `ColumnEncoding` is a frozen dataclass over the `RunEndWidth` and `DictWidth` enums, so an invalid width cannot be
  written.
- `BarrageSchema` wraps the Java `Schema` as a `JObjectWrapper`, so `with_attributes` takes the wrapper and
  `table.attributes()` returns one. The wrapper reads a schema the way the `BarrageUtil` functions do:
  `column_names`, `column_encoding(name)`, `wire_field(name)` (a `pa.Field`), and `check_compatibility(table)`.
  `to_pyarrow()` and `BarrageSchema.from_pyarrow(schema)` convert to and from a `pa.Schema`, and
  `export_schema(table)` wraps `schemaFromTable`. The module name already says "schema", so the names drop the prefix
  the Java names carry.
- `BARRAGE_SCHEMA_ATTRIBUTE` names the attribute, so a Python caller no longer looks the name up through jpy.

## Export changes

The builder relies on the export following an attribute exactly, so the work also fixed the places where the export
did not.

- **An attribute that does not fit the table fails the export.** Every table export runs
  `schemaCheckCompatibility` on the attribute before building any writer, so a field that names no column or the same
  column as another field, a wire type the server cannot write for the column's Java type, or an encoding that does
  not apply fails the export with the check's `IllegalArgumentException`, which lists every problem. The server's
  error transformer hides a plain exception from a remote client, which sees only "Details Logged w/ID", while the
  server log holds the message; the attribute is a niche feature, and the table's column names are not the client's business. The author gets the details by running
  `schemaCheckCompatibility` in the script that attaches the schema, where an exception reaches the console, or a
  persistent query's failure, in full. Formatting columns count like any other column.
- **The attribute's order wins, and a column the attribute leaves out is not sent.** The schema message used to list
  the attribute's fields in the attribute's order while the subscription path paired them with column sources in
  table order, and a snapshot sent table columns the attribute left out. `firstBy` and `lastBy` keep the attribute but
  move key columns to the front, so a `lastBy` of an uploaded table sent each moved column under another column's
  field. The export now sends exactly the attribute's columns, in the attribute's order, each paired with the column
  of the same name; leaving a column out of the attribute (`removeColumn`) is the way to drop a column no client can
  read. No view of the table is made: `SchemaColumnMap` pairs schema positions with table positions, the writers and
  the producer's column sources are built in schema order, a request's column set is translated to table positions
  for the snapshot, the snapshot's column data is put back in schema order, and an update's modified columns are
  translated to schema positions. For a table without an attribute, or with one in table order, the map is the
  identity and translates nothing.
- **The export builds every schema through the builder.** `schemaFromTable` works in two steps:
  - The **base schema** is the output of `build()`, from `from(attribute)` or from `from(table, autoDetect)`. It
    holds the field types, children, and encodings, with every dictionary numbered from 0, and only the metadata the
    builder keeps.
  - The **export schema**, from `makeExportSchema`, is the base schema plus what the exported table says about
    itself: the generated `deephaven:` field metadata (Java type tags, description, sortability, partitioning, format
    column links, input table flags), the schema metadata from the table's attributes, and the `columnsAsList` outer
    list when the request asks. The export schema is what the client receives, and the writers are built from the
    same fields.

  **The export schema must describe the table being exported, as that table is when the export runs.** The export
  computes the export schema from that table and request, and never takes the export half from the attribute, from a
  cached schema, or from the table the attribute was built for. A snapshot or DoGet computes the export schema per
  request; a subscription producer computes the export schema once, when created for the table, and every subscriber
  to that producer gets the same schema. The base schema is the only part an author supplies.

  The two steps follow the two sources. The base schema is what an author chooses and is portable: the builder keeps
  no table, and an attribute survives `lastBy`, `sort`, and other operations onto tables with other attributes and
  another column order. The export half depends on the table and the request, so one attribute gives different export
  schemas for different tables and requests; an attribute that stored the export half would describe the table the
  attribute was built for, with stale descriptions and sortability. The encoding and dictionary numbering code the
  export used to duplicate is gone.

  Since `from(Schema)` drops the `deephaven:` keys the export generates, the table now supplies those keys even when
  the attribute carries them; the attribute used to win. `deephaven:type`, `deephaven:componentType`, and keys outside
  the `deephaven:` prefix still come from the attribute. The client sees the dictionary ids `build()` assigns,
  not the attribute's: importing the attribute renumbers its dictionaries from 0, as `main` did, and the export then
  keeps those ids unchanged. An attribute `build()` rejects (a dictionary over a complex wire type, an unsigned
  dictionary index, a malformed run-end field) fails the export's compatibility check instead of failing in a
  writer.
- **A run-end encoded attribute column keeps the column's Java type on Deephaven readers.** Readers take a run-end
  column's type from the `values` child, but the export put the generated `deephaven:type` on the parent only, so
  through an attribute a `BigDecimal` column read back as `byte[]` and a `ZonedDateTime` column as `Instant`. The
  export now merges the generated metadata into the `values` child too, as an auto-detected run-end column already
  had; the child's own metadata still wins.
- **Type tags follow from the column type alone.** An attribute's presence no longer adds
  `deephaven:componentType = java.lang.String` to arrays of classes Deephaven does not send natively.
- **`columnsAsList` wraps the plain default field.** `makeSchema` with `columnsAsList` built a `byte[]` column as
  `List<Int8>` inside the outer list, while the subscription path sends `List<Binary>`. No production path calls
  `makeSchema` with `columnsAsList`, so no client sees a difference.

With those fixes, attaching `from(table, true).build()` changes nothing on the wire: the same types, encodings, and
metadata as an export without an attribute, for every default column type, with and without `columnsAsList`.

## Decisions recorded

| Decision | Why |
| --- | --- |
| An attached schema is followed exactly; a column never given an encoding goes out unencoded | The export already turns auto-detection off for the whole table when an attribute is present, and a schema that says exactly what goes on the wire is the point of the attribute. `from(table, true)` seeds the detected encodings for a caller who wants the detected encodings. Rejected: a per-column "auto" marker that would re-detect untouched columns at each export |
| `putColumn` removes the column's encoding | An encoding is chosen for a wire type; a kept encoding can be stale or invalid under a new wire type, and losing an encoding costs only compactness |
| The builder keeps no table; `build()` checks nothing that needs a table | A schema seeded from one table may be attached to another. `schemaCheckCompatibility` checks against a table on request, and the export runs the same check whatever built the schema |
| Checks and column reads take a schema, as `BarrageUtil.schema*` functions, not a builder | A schema from the builder, an upload, pyarrow, or the export's own `schemaFromTable` is checked and read the same way, and the builder only builds. The `schema` prefix follows `schemaFromTable` and `schemaBytesFromTable` |
| The export's attribute check throws a plain exception (the `IllegalArgumentException` from `schemaCheckCompatibility`), not a `StatusRuntimeException` | The error transformer obfuscates a plain exception, so a remote client does not learn the table's columns. The author's feedback comes from `schemaCheckCompatibility`, which runs in the author's own script and is not obfuscated |
| `schemaCheckCompatibility` reports every problem in one `IllegalArgumentException` | A caller fixing a schema sees every problem at once; the name follows `TableDefinition.checkCompatibility` |
| The export runs the whole compatibility check, not only a coverage check | Schemas from `from(Schema)`, `empty()`, pyarrow, or hand-built code reach the export without any check. A coverage check alone let a wire type the server cannot write reach the wire, where a `String` column sent as `Int32` failed only in the subscriber's reader |
| The attribute's order wins, and a column the attribute leaves out is not sent | Clients read the schema message, so the schema's order is the order a client sees; leaving a column out is a simple way to drop a column no client can read. Extra and repeated fields still fail, since they name no data |
| The export translates column positions instead of exporting a view | A view adds a table, and a listener on a ticking table, for each export of a reordered attribute. Translating positions touches only the export's own column arrays, and for the usual table, with no attribute or one in table order, translates nothing |
| `build()` numbers every dictionary; a seeded dictionary id is not kept | Unique ids without the caller tracking the ids auto-detection or an earlier schema used |
| A top-level `deephaven:type` only through `putField` | The export writes each column as the column source's type, so a top-level class changes only what a receiving Deephaven reader creates, which is rare |
| `from(Table)` and `from(TableDefinition)` both exist | `from(Table)` starts from what the table exports, which is the attribute when the table has one, so a change to an uploaded or annotated table keeps the rest of the schema; `from(table, true)` needs the table to sample data. The definition form starts over from the columns, and serves callers with no table yet |
| Every dictionary is sent unordered | The server writes a dictionary's values in the order the values first appear, and appends values as later batches tick, so an `ordered` flag would claim an order the data does not have |
| Encodings apply to whole columns; `WireType` has no encoding on a child | One place to set an encoding (`putEncoding`) and one to read it (`schemaColumnEncoding`) keeps the API simple. A nested encoding stays possible through `putField` or a pyarrow type, and `schemaCheckCompatibility` rejects the nested encodings the writers cannot send |
| No encoding shortcuts such as `dictionaryEncode(name)` | The `ColumnEncoding` constants cover every case; shortcuts can come later if the docs read poorly without shortcuts |
| A separate Python module, `deephaven.barrage_schema` | `deephaven.barrage` loads client session classes at import, and `deephaven.arrow` is about pyarrow tables, not export schemas |

## Open questions

- **Shared dictionaries.** Two columns sharing one dictionary id is not expressible, since `ColumnEncoding` carries
  no id; `build()` always gives each column a separate id. Not planned.
- **Struct wire type.** The server has no struct writer yet (DH-18679). Once a writer exists, a `WireType.struct`
  factory can sit beside `denseUnion` and `map` without changing the existing API.
- **Encodings inside union branches and map children.** The union and map writers resolve each child through
  `getDefaultType`, which unwraps a run-end field, so a run-end union branch or map value is written unencoded;
  `schemaCheckCompatibility` rejects one. A dictionary in a union branch or map value has no test. Not planned: the encodings
  mainly shrink Deephaven-to-Deephaven traffic, where whole-column encodings suffice, and exports of nested encodings
  to other Arrow clients are rare.

## Tests

In `extensions/barrage/src/test/java/io/deephaven/extensions/barrage/util/` unless the table names another location.

| Guarantee | Test |
| --- | --- |
| A seeded builder gives an object vector of `Instant` a list of timestamps | `BarrageSchemaBuilderTest.testObjectVectorOfInstantDefaultsToListOfTimestamp` |
| Attaching the default schema changes nothing on the wire | `BarrageSchemaBuilderTest.testAttachedDefaultChangesNothingOnTheWire` |
| A run-end attribute column keeps the reader type | `BarrageSchemaBuilderTest.testRunEndEncodedAttributeColumnKeepsReaderType` |
| `from(Schema)` round-trips wire types and encodings and strips generated metadata | `BarrageSchemaBuilderTest.testFromSchemaRoundTripsWireTypesAndEncodings`, `testFromSchemaRenumbersDictionaries`, `testFromReceivedSchemaDropsGeneratedMetadata` |
| `from(Table)` starts from a table's attribute; the definition starts over | `BarrageSchemaBuilderTest.testFromTableStartsFromTheSchemaAttribute`; Python `test_table_with_attribute_starts_from_attribute` |
| Every dictionary is sent unordered, top level and nested | `BarrageSchemaBuilderTest.testDictionariesAreSentUnordered` |
| An update that modifies only an omitted column sends no message | `server/.../BarrageMessageTypeRoundTripTest.testUpdateOfOnlyAnOmittedColumnSendsNoMessage` |
| A field naming no column, or snapshot column data of the wrong length, fails `SchemaColumnMap` | `BarrageUtilTest.testSchemaColumnMapRejectsAFieldWithNoColumn`, `testSchemaOrderRejectsColumnDataOfTheWrongLength` |
| `putColumn` removes the encoding; `putEncoding` keeps the wire type | `BarrageSchemaBuilderTest.testPutColumnRemovesEncoding`, `testEncodingChangesKeepWireType` |
| Builder reads and `removeColumn` | `BarrageSchemaBuilderTest.testGetColumnNamesIsACopyInOrder`, `testHasColumn`, `testRemoveColumn` |
| Schema reads, including the encodings auto-detection picked | `BarrageSchemaBuilderTest.testSchemaColumnEncoding`, `testSchemaColumnEncodingReportsAutoDetection`, `testSchemaWireFieldIsUnencoded`; Python `test_column_encoding`, `test_column_encoding_of_export_schema`, `test_wire_field` |
| Dictionary ids are unique, including nested dictionaries | `BarrageSchemaBuilderTest.testDictionaryIdsAreUniqueAndDense`, `testNestedDictionaryIdsAreRenumbered` |
| `schemaCheckCompatibility` reports every problem, including for a schema made without the builder, and accepts another table of the same shape | `BarrageSchemaBuilderTest.testCheckCompatibilityReportsEveryProblem`, `testCheckCompatibilityOfASchemaMadeElsewhere`, `testSeedFromOneTableAndCheckCompatibilityWithAnother`, `testUnwritablePairingsFailCompatibilityCheck` |
| `WireType` builds the fields the docs built by hand | `WireTypeTest.testDocsUnionOfStringAndDouble`, `testDocsMapOfStringToString`, `testDocsMapOfStringToUnion` |
| `deephaven:type` on union branches and map children only when needed | `WireTypeTest.testBranchWithDefaultClassHasNoTypeMetadata`, `testBranchWithNonDefaultClassHasTypeMetadata`, `testMapChildTypeMetadata` |
| Unions, maps, and run-end encoding over unions and maps round-trip through the writers and readers | `BarrageSchemaBuilderRoundTripTest` |
| Nested wire types round-trip: a union with a list or map branch, maps of lists and of maps, `String[][]`, run-end over a union with a list branch, and run-end list elements | `BarrageSchemaBuilderRoundTripTest.testUnionWithListBranch`, `testUnionWithMapBranch`, `testMapOfLists`, `testMapOfMaps`, `testNestedStringArrays`, `testRunEndEncodedUnionWithListBranch`, `testRunEndEncodedListElements` |
| Nested wire types built in Python export to an Arrow client (pyarrow) | `py/server/tests/test_barrage_schema.py` `test_nested_types_export_to_pyarrow` |
| A run-end union branch or map key or value, and a union of more than 127 branches, fail the check | `BarrageSchemaBuilderTest.testRunEndEncodedUnionBranchAndMapValueFailCompatibilityCheck`, `testUnionWithTooManyBranchesFailsCompatibilityCheck` |
| An attribute that does not fit the table fails the export, naming the fields in the server log and hiding them from the client | `BarrageUtilTest.testSchemaAttributeSelectsAndOrdersColumns`; through a subscription and the error transformer: `server/.../BarrageMessageTypeRoundTripTest.testSchemaAttributeWithExtraFieldFailsSubscription` |
| The export sends the attribute's columns in the attribute's order and leaves out the others | `BarrageUtilTest.testSchemaAttributeSelectsAndOrdersColumns`; static and refreshing snapshots: `BarrageUtilTest.testSnapshotSendsSchemaAttributeColumnsInSchemaOrder`; ticking subscriptions to a `lastBy` result and to a subset: `server/.../BarrageMessageTypeRoundTripTest.testReorderedSchemaAttributeFullSubscriptionTicking`, `testSubsetSchemaAttributeFullSubscriptionTicking`; Python `test_export_follows_schema_order`, `test_remove_column` |
| A built schema drives a ticking subscription | `server/.../BarrageMessageTypeRoundTripTest.testBarrageSchemaBuilderFullSubscriptionTicking` |
| The Python wrapper | `py/server/tests/test_barrage_schema.py` |

The in-repo schemas that were built by hand now use the builder and act as regression tests:
`py/server/tests/barrage_encodings.py`, `py/client-ticking/tests/test_ticking_encodings.py`, the GWT
`RunEndEncodedTestGwt` and `DictionaryEncodedTestGwt`, and the `BarrageGrpcPropagateBenchmark` and
`BarrageMessageProducerPropagateBenchmark` schemas. `BarrageChunkFactoryTest` and `BarrageMessageTypeRoundTripTest`
still build raw Arrow fields on purpose, including shapes the builder rejects.
