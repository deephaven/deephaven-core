//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.vector.VectorExpansionKernel;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.Vector;
import io.grpc.StatusRuntimeException;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Builds the Arrow {@link Schema} for {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, the attribute that tells the server how
 * to send a table's columns over Barrage and Arrow Flight. Each column has a wire type (the Arrow type the column is
 * sent as) and an optional {@link ColumnEncoding} (run-end encoding, dictionary encoding, or both). Set a column's wire
 * type first and the column's encoding after: {@link #putColumn(String, WireType)} replaces the column, so the call
 * sets the wire type and removes any encoding, while {@link #putEncoding(String, ColumnEncoding)} changes only the
 * encoding. An encoding is chosen for a wire type, so a new wire type starts unencoded.
 *
 * <pre>{@code
 * Schema schema = BarrageSchemaBuilder.from(table)
 *         .putColumn("Value", WireType.denseUnion(String.class, Double.class))
 *         .putColumn("D", new ArrowType.Timestamp(TimeUnit.MILLISECOND, null))
 *         .putEncoding("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT32)
 *         .putEncoding("Status", ColumnEncoding.RUN_END_ENCODED_INT32)
 *         .putEncoding("D", ColumnEncoding.RUN_END_ENCODED_INT32)
 *         .build();
 * BarrageUtil.schemaCheckCompatibility(schema, table);
 * Table exported = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema));
 * }</pre>
 *
 * <h2>Starting points</h2>
 * <ul>
 * <li>{@link #from(Table)}: the table's {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} when the table has one, imported as
 * {@link #from(Schema)} imports a schema, so a change to an annotated table keeps the rest of the attribute; otherwise
 * one column per table column, as {@link #from(TableDefinition)}.</li>
 * <li>{@link #from(TableDefinition)}: one column per column definition, each with the wire type a default export uses
 * for the column's Java type, and no encoding. Pass {@code table.getDefinition()} to start over from the table's column
 * definitions and ignore an attribute the table already has.</li>
 * <li>{@link #from(Table, boolean)} with {@code true}: as {@link #from(Table)}, with every column's encoding replaced
 * by the encoding the server's auto-detection picks for the table when the builder is created, even for a table with an
 * attribute.</li>
 * <li>{@link #from(Schema)}: the columns, wire types, and encodings of an existing schema, such as the attribute of an
 * uploaded table.</li>
 * <li>{@link #empty()}: no columns.</li>
 * </ul>
 * A starting point only seeds the columns: the builder keeps no table or definition, so a schema seeded from one table
 * can be attached to another. On every builder, a {@code putColumn} for a new name adds the column at the end.
 *
 * <h2>What the attribute changes</h2> An attached attribute is followed exactly: the server's encoding auto-detection
 * is off for the whole table, so a column the attribute leaves unencoded is sent unencoded. The attribute lists the
 * columns the server sends, in the order sent: a table column the attribute leaves out is not sent, which drops a
 * column no client can read, and {@link #removeColumn(String)} leaves a column out. Each field must name a different
 * table column, with a wire type the server can write for the column's Java type; the export of an attribute that does
 * not fit the table fails. Pass the built schema to {@link BarrageUtil#schemaCheckCompatibility(Schema, Table)} to
 * check the schema against the table the schema is for, and get every problem at once instead of a failed export.
 * {@link BarrageUtil#schemaColumnEncoding(Schema, String)} and {@link BarrageUtil#schemaWireField(Schema, String)} read
 * a column back from any schema, including the one {@link BarrageUtil#schemaFromTable(Table)} reports for a table
 * without an attribute.
 *
 * <h2>Supported encodings</h2> Run-end encoding applies to every wire type, including a list, a union, and a map.
 * Dictionary encoding applies to scalar wire types only: not to a list, a union, or a map, and not to an array,
 * {@code Vector}, or {@code Map} column. {@link #build()} rejects a dictionary over a list, a union, or a map;
 * {@link BarrageUtil#schemaCheckCompatibility(Schema, TableDefinition)} also rejects a dictionary on an array,
 * {@code Vector}, or {@code Map} column.
 *
 * <h2>Metadata</h2> {@link #build()} adds only the metadata that changes what the server writes: {@code deephaven:type}
 * on a union branch, map key, or map value whose Java class differs from the Arrow type's default. The export adds the
 * remaining {@code deephaven:} metadata (descriptions, sortability, the column's Java type) from the table. A field
 * passed to {@link #putField(Field)} keeps the metadata the caller gave the field, but the export removes every
 * {@code deephaven:} key the export generates (such as {@code deephaven:description} or {@code deephaven:isSortable})
 * from the attribute's fields and then adds the values the table supplies; a key the table supplies no value for is not
 * sent. Set those keys through the table's attributes instead. {@code deephaven:type}, {@code deephaven:componentType},
 * and keys outside the {@code deephaven:} prefix reach the client as given.
 * <p>
 * Every dictionary is sent unordered ({@code ordered=false}), at the top level and nested, whatever the field passed to
 * {@link #putField(Field)} or the schema passed to {@link #from(Schema)} says: the server writes a dictionary's values
 * in the order the values first appear in the data, so the dictionary's order carries no meaning.
 */
public final class BarrageSchemaBuilder {

    private static final String DH_TYPE_KEY = BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG;
    private static final String DH_COMPONENT_TYPE_KEY =
            BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_COMPONENT_TYPE_TAG;

    /** A column's unencoded field and encoding. */
    private static final class Column {
        Field logical;
        @Nullable
        ColumnEncoding encoding;

        Column(@NotNull final Field logical, @Nullable final ColumnEncoding encoding) {
            this.logical = logical;
            this.encoding = encoding;
        }
    }

    /** The columns, in schema order. */
    private final LinkedHashMap<String, Column> columns = new LinkedHashMap<>();

    private BarrageSchemaBuilder() {}

    // region starting points

    /**
     * Starts from what {@code table} exports today, without auto-detection: the table's
     * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, imported as {@link #from(Schema)} imports a schema, when the table has
     * one; otherwise {@code table}'s columns, each with the wire type a default export uses for the column's Java type,
     * and no encoding, as {@link #from(TableDefinition) from(table.getDefinition())} gives. To start over from the
     * table's column definitions and ignore the attribute, call {@code from(table.getDefinition())}.
     *
     * @param table the table
     * @return the builder
     * @throws IllegalArgumentException if the table's {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} is not a {@link Schema},
     *         or is a schema {@link #from(Schema)} rejects
     */
    public static BarrageSchemaBuilder from(@NotNull final Table table) {
        return from(table, false);
    }

    /**
     * Starts from what {@code table} exports, as {@link #from(Table)} does, and with {@code forceEncodingDetection}
     * replaces every column's encoding with the encoding the server's auto-detection picks for the table now.
     * <p>
     * The columns, their order, and their wire types come from the table's {@link Table#BARRAGE_SCHEMA_ATTRIBUTE},
     * imported as {@link #from(Schema)} imports a schema, when the table has one, and otherwise from the table's
     * columns, each with the wire type a default export uses for the column's Java type. To start over from the table's
     * column definitions instead, call {@link #from(TableDefinition) from(table.getDefinition())}.
     * <p>
     * Without {@code forceEncodingDetection}, each column keeps the attribute's encoding, or none for a table without
     * the attribute. With {@code forceEncodingDetection}, the detection decides every column's encoding, even over an
     * attribute: a column the detection picks nothing for is sent unencoded, even when the attribute encoded the
     * column. The detection picks an encoding for the column's default wire type, so a column whose attribute wire type
     * is a list, union, or map, which takes no dictionary, keeps only the run-end part of the detected encoding. The
     * detection runs under the export's configuration ({@code BarrageUtil.ree.autoDetectEnabled},
     * {@code BarrageUtil.dictionary.autoDetectEnabled}, and the related sampling properties), so a builder started with
     * {@code true} from a table without the attribute, and built unchanged, sends what an export of the table sends.
     * The export itself never detects over an attribute: the export follows an attached attribute exactly.
     * <p>
     * The detection reads the table's data once, when the builder is created, and the result is fixed in the built
     * schema. A table exported without the attribute is detected again at each export instead. A table with too few
     * rows to sample, such as a ticking table that starts empty, gets only the encodings that structural detection
     * picks without reading data. {@link #putEncoding(String, ColumnEncoding)} and {@link #clearEncoding(String)}
     * override a detected encoding.
     *
     * @param table the table
     * @param forceEncodingDetection whether to replace every column's encoding, including the encodings of the table's
     *        {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, with the auto-detected encoding
     * @return the builder
     * @throws IllegalArgumentException if the table's {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} is not a {@link Schema},
     *         or is a schema {@link #from(Schema)} rejects
     */
    public static BarrageSchemaBuilder from(@NotNull final Table table, final boolean forceEncodingDetection) {
        Objects.requireNonNull(table, "table");
        final Object attribute = table.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        final BarrageSchemaBuilder builder;
        if (attribute == null) {
            builder = from(table.getDefinition());
        } else if (attribute instanceof Schema) {
            builder = from((Schema) attribute);
        } else {
            throw new IllegalArgumentException(Table.BARRAGE_SCHEMA_ATTRIBUTE + " must hold an Arrow Schema, not "
                    + attribute.getClass().getName());
        }
        if (forceEncodingDetection) {
            final Map<String, ColumnEncoding> detected = BarrageUtil.inferEncodings(table);
            builder.columns.forEach(
                    (name, column) -> column.encoding = applicableEncoding(detected.get(name), column.logical));
        }
        return builder;
    }

    /**
     * Starts from {@code definition}'s columns, each with the wire type a default export uses for the column's Java
     * type, and no encoding.
     *
     * @param definition the table definition
     * @return the builder
     */
    public static BarrageSchemaBuilder from(@NotNull final TableDefinition definition) {
        Objects.requireNonNull(definition, "definition");
        final BarrageSchemaBuilder builder = new BarrageSchemaBuilder();
        for (final ColumnDefinition<?> column : definition.getColumns()) {
            builder.columns.put(column.getName(), new Column(
                    BarrageUtil.defaultField(column.getName(), column.getDataType(), column.getComponentType(),
                            Collections.emptyMap()),
                    null));
        }
        return builder;
    }

    /**
     * Starts from the fields of {@code schema}, in order, each with the field's wire type and encoding; for example the
     * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} of an uploaded table.
     * <p>
     * The encodings are imported: a run-end encoded or dictionary encoded field becomes a column with that wire type
     * (the values type) and that {@link ColumnEncoding}, so the built schema sends the column encoded the same way.
     * {@link #putEncoding(String, ColumnEncoding)} and {@link #clearEncoding(String)} change an imported encoding, and
     * {@link #putColumn(String, WireType)} removes the encoding along with the old wire type.
     * <p>
     * Dictionary ids and {@code ordered} flags in {@code schema} are not kept: {@link #build()} numbers every
     * dictionary from 0 and sends every dictionary unordered. The schema's own metadata is not kept either, since the
     * export builds schema metadata from the table's attributes. Field metadata is kept, except the {@code deephaven:}
     * keys a server generates at export (descriptions, sortability, and so on), which a schema received from a server
     * carries and which describe the table the schema came from. The export imports an attached attribute the same way,
     * so those keys always come from the exported table. {@code deephaven:type} and {@code deephaven:componentType} are
     * kept.
     *
     * @param schema the schema
     * @return the builder
     * @throws IllegalArgumentException if two fields share a name, or a field's dictionary index is unsigned
     */
    public static BarrageSchemaBuilder from(@NotNull final Schema schema) {
        Objects.requireNonNull(schema, "schema");
        final BarrageSchemaBuilder builder = new BarrageSchemaBuilder();
        for (final Field field : schema.getFields()) {
            if (builder.columns.containsKey(field.getName())) {
                throw new IllegalArgumentException("Schema has two fields named " + field.getName());
            }
            final BarrageUtil.DecodedField decoded = decode(field);
            final Field logical = withMetadata(decoded.logical, withoutGeneratedMetadata(decoded.logical));
            builder.columns.put(field.getName(), new Column(logical, decoded.encoding));
        }
        return builder;
    }

    /**
     * Starts with no columns; {@code putColumn} adds each column, in call order.
     *
     * @return the builder
     */
    public static BarrageSchemaBuilder empty() {
        return new BarrageSchemaBuilder();
    }

    // endregion starting points

    // region wire types

    /**
     * Replaces column {@code name} with the scalar Arrow type {@code type} and no encoding. Same as
     * {@link #putColumn(String, WireType) putColumn(name, WireType.of(type))}.
     *
     * @param name the column name
     * @param type the Arrow type; for a list, a union, or a map, use {@link #putColumn(String, WireType)}
     * @return this builder
     * @throws IllegalArgumentException if {@code type} needs children
     */
    public BarrageSchemaBuilder putColumn(@NotNull final String name, @NotNull final ArrowType type) {
        return putColumn(name, WireType.of(type));
    }

    /**
     * Replaces column {@code name} with wire type {@code type} and no encoding: an encoding set before, read by
     * {@link #from(Schema)}, or picked by auto-detection is removed, since an encoding is chosen for a wire type. Call
     * {@link #putEncoding(String, ColumnEncoding)} after this method to encode the column. A new name adds the column
     * at the end.
     * <p>
     * The column's own Java type decides what is written at the top level, so {@code type} may not pair a class with an
     * Arrow type ({@link WireType#of(Class, ArrowType)}), and may not carry a name ({@link WireType#withName(String)}).
     * To have a receiving Deephaven reader create a different column type than the sender's, put a field with
     * {@code deephaven:type} metadata through {@link #putField(Field)}.
     *
     * @param name the column name
     * @param type the wire type
     * @return this builder
     * @throws IllegalArgumentException if {@code type} pairs a class with an Arrow type or carries a name
     */
    public BarrageSchemaBuilder putColumn(@NotNull final String name, @NotNull final WireType type) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        if (type.isExplicitPairing()) {
            throw new IllegalArgumentException("Column " + name + ": " + type + " pairs a Java class with an Arrow "
                    + "type, but a column is written as the column's own Java type, so the class changes nothing. Use "
                    + "putColumn(name, ArrowType) to choose the Arrow type, or putField with deephaven:type metadata "
                    + "for a different column type on a receiving Deephaven reader.");
        }
        if (type.name() != null) {
            throw new IllegalArgumentException("Column " + name + ": withName applies to union branches; the column "
                    + "name is the name passed to putColumn");
        }
        final Field logical = type.toColumnField(name);
        final Column column = columns.get(name);
        if (column != null) {
            column.logical = logical;
            column.encoding = null;
        } else {
            columns.put(name, new Column(logical, null));
        }
        return this;
    }

    /**
     * Replaces the column named {@code field.getName()} with {@code field}: the field's type, children, nullability,
     * and metadata become the column's wire type, and the field's run-end or dictionary encoding, if any, becomes the
     * column's encoding. A run-end encoded field's column takes the nullability of the {@code values} child, since the
     * {@code values} child holds the nulls. The field's dictionary id is not kept. Use for a field that the other
     * methods cannot describe, such as a top-level field with {@code deephaven:type} metadata. A new name adds the
     * column at the end.
     *
     * @param field the field
     * @return this builder
     * @throws IllegalArgumentException if the field's dictionary index is unsigned
     */
    public BarrageSchemaBuilder putField(@NotNull final Field field) {
        Objects.requireNonNull(field, "field");
        final BarrageUtil.DecodedField decoded = decode(field);
        final Column column = columns.get(field.getName());
        if (column != null) {
            column.logical = decoded.logical;
            column.encoding = decoded.encoding;
        } else {
            columns.put(field.getName(), new Column(decoded.logical, decoded.encoding));
        }
        return this;
    }

    /**
     * Removes column {@code name}, for example a column the table the schema is for does not have.
     *
     * @param name the column name
     * @return this builder
     * @throws IllegalArgumentException if the builder has no column {@code name}
     */
    public BarrageSchemaBuilder removeColumn(@NotNull final String name) {
        existingColumn(name);
        columns.remove(name);
        return this;
    }

    // endregion wire types

    // region encodings

    /**
     * Sets column {@code name}'s encoding, replacing any previous encoding; the column's wire type is kept. Call after
     * any {@code putColumn} for the column, since {@code putColumn} removes the encoding. To add a dictionary to a
     * run-end encoded column, put the combined encoding, for example
     * {@code ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT32)}.
     *
     * @param name the column name
     * @param encoding the encoding; use {@link #clearEncoding(String)} to remove an encoding
     * @return this builder
     * @throws IllegalArgumentException if the builder has no column {@code name}
     */
    public BarrageSchemaBuilder putEncoding(@NotNull final String name, @NotNull final ColumnEncoding encoding) {
        Objects.requireNonNull(encoding, "encoding is null; use clearEncoding(name) to remove a column's encoding");
        existingColumn(name).encoding = encoding;
        return this;
    }

    /**
     * Removes column {@code name}'s encoding, so the column is sent as the column's wire type; the wire type is kept.
     *
     * @param name the column name
     * @return this builder
     * @throws IllegalArgumentException if the builder has no column {@code name}
     */
    public BarrageSchemaBuilder clearEncoding(@NotNull final String name) {
        existingColumn(name).encoding = null;
        return this;
    }

    // endregion encodings

    // region reads

    /**
     * Returns the names of the builder's columns, in schema order.
     *
     * @return the column names
     */
    public List<String> getColumnNames() {
        return List.copyOf(columns.keySet());
    }

    /**
     * Returns whether the builder has column {@code name}: whether {@code putColumn} would replace a column or add one.
     *
     * @param name the column name
     * @return whether the builder has the column
     */
    public boolean hasColumn(@NotNull final String name) {
        return columns.containsKey(Objects.requireNonNull(name, "name"));
    }

    // endregion reads

    // region output

    /**
     * The implementation of {@link BarrageUtil#schemaCheckCompatibility(Schema, TableDefinition)}, beside the encoding
     * and writer rules the checks apply. Each field is decoded separately, so a repeated or malformed field is one
     * problem among the others rather than the end of the check.
     *
     * @param schema the schema
     * @param definition the definition of the table the schema is for
     * @throws IllegalArgumentException listing every problem found
     */
    static void checkCompatibility(@NotNull final Schema schema, @NotNull final TableDefinition definition) {
        final List<String> problems = new ArrayList<>();
        final String mismatch = BarrageUtil.describeCoverageMismatch(
                schema.getFields().stream().map(Field::getName).collect(Collectors.toList()),
                definition.getColumnNames());
        if (mismatch != null) {
            problems.add("each field must name a different table column: " + mismatch);
        }
        final Set<String> seen = new HashSet<>();
        for (final Field field : schema.getFields()) {
            final String name = field.getName();
            if (!seen.add(name)) {
                // the coverage problem above names the repeated field
                continue;
            }
            final Column[] decoded = new Column[1];
            collectProblem(problems, name, () -> {
                final BarrageUtil.DecodedField decodedField = decode(field);
                decoded[0] = new Column(decodedField.logical, decodedField.encoding);
            });
            final Column column = decoded[0];
            if (column == null) {
                continue;
            }
            collectProblem(problems, name, () -> checkEncoding(name, column));
            collectProblem(problems, name, () -> renumberNestedDictionaries(name, column.logical, new AtomicInteger()));
            final ColumnDefinition<?> columnDefinition = definition.getColumn(name);
            if (columnDefinition == null) {
                continue;
            }
            collectProblem(problems, name, () -> checkDictionaryApplies(name, column, columnDefinition.getDataType()));
            collectProblem(problems, name, () -> checkWritable(name,
                    ReinterpretUtils.maybeConvertToPrimitiveDataType(columnDefinition.getDataType()),
                    columnDefinition.getComponentType(),
                    column.logical));
        }
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException("The Barrage schema does not fit the table (" + problems.size()
                    + (problems.size() == 1 ? " problem" : " problems") + "; table columns are "
                    + definition.getColumnNames() + "):\n  - " + String.join("\n  - ", problems));
        }
    }

    /**
     * Builds the schema: one field per column, in order, with each column's encoding applied and every dictionary
     * numbered from 0. The builder can keep being used after {@code build()}.
     * <p>
     * {@code build()} checks only what needs no table: that no dictionary is put over a list, a union, or a map, and
     * that no dictionary index is unsigned. Pass the schema to
     * {@link BarrageUtil#schemaCheckCompatibility(Schema, Table)} to check the schema against the table the schema is
     * for.
     *
     * @return the schema, ready for {@code withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))}
     * @throws IllegalArgumentException if a dictionary encoding does not apply to a column's wire type, or a nested
     *         dictionary index is unsigned
     */
    public Schema build() {
        final AtomicInteger nextDictId = new AtomicInteger(0);
        final List<Field> fields = new ArrayList<>(columns.size());
        for (final Map.Entry<String, Column> entry : columns.entrySet()) {
            final String name = entry.getKey();
            final Column column = entry.getValue();
            checkEncoding(name, column);
            final Field logical = renumberNestedDictionaries(name, column.logical, nextDictId);
            fields.add(column.encoding == null
                    ? logical
                    : BarrageUtil.applyEncoding(logical, column.encoding, nextDictId));
        }
        return new Schema(fields);
    }

    @Override
    public String toString() {
        final StringBuilder out = new StringBuilder("BarrageSchemaBuilder{");
        columns.forEach((name, column) -> {
            if (out.charAt(out.length() - 1) != '{') {
                out.append(", ");
            }
            out.append(name).append(": ").append(column.logical.getType());
            if (column.encoding != null) {
                out.append(' ').append(column.encoding);
            }
        });
        return out.append('}').toString();
    }

    // endregion output

    // region internals

    private static void collectProblem(
            @NotNull final List<String> problems,
            @NotNull final String column,
            @NotNull final Runnable check) {
        try {
            check.run();
        } catch (final IllegalArgumentException e) {
            problems.add(e.getMessage());
        } catch (final RuntimeException e) {
            // A malformed field (a missing child, say) can fail deep in type resolution; report the failure as the
            // column's problem rather than lose the problems already found.
            problems.add("Column " + column + ": the schema could not be checked: " + e);
        }
    }

    private Column existingColumn(@NotNull final String name) {
        Objects.requireNonNull(name, "name");
        final Column column = columns.get(name);
        if (column == null) {
            throw new IllegalArgumentException("No column " + name + "; columns are " + columns.keySet()
                    + ". Put the column with putColumn first.");
        }
        return column;
    }

    private static BarrageUtil.DecodedField decode(@NotNull final Field field) {
        final BarrageUtil.DecodedField decoded = BarrageUtil.decodeField(field);
        final Field dictBearing = field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded
                ? field.getChildren().get(1)
                : field;
        final DictionaryEncoding dictionary = dictBearing.getDictionary();
        if (dictionary != null && !dictionary.getIndexType().getIsSigned()) {
            throw new IllegalArgumentException("Field " + field.getName() + " has an unsigned dictionary index ("
                    + dictionary.getIndexType() + "); Deephaven writes signed indices. Use a ColumnEncoding "
                    + "dictionary width instead.");
        }
        return decoded;
    }

    /**
     * Returns {@code field} with each dictionary below the top level, such as a dictionary on a list's element, given
     * the next id from {@code nextDictId}, so ids stay unique across the schema.
     *
     * @param column the column name, for messages
     * @param field the column's unencoded field
     * @param nextDictId the next free dictionary id
     * @return the field with renumbered nested dictionaries
     * @throws IllegalArgumentException if a nested dictionary index is unsigned, or a nested dictionary is over a list,
     *         union, map, or other complex wire type, which the export cannot send as a dictionary
     */
    private static Field renumberNestedDictionaries(
            @NotNull final String column,
            @NotNull final Field field,
            @NotNull final AtomicInteger nextDictId) {
        if (field.getChildren().isEmpty()) {
            return field;
        }
        final List<Field> children = new ArrayList<>(field.getChildren().size());
        for (final Field child : field.getChildren()) {
            Field renumbered = renumberNestedDictionaries(column, child, nextDictId);
            final DictionaryEncoding dictionary = renumbered.getDictionary();
            if (dictionary != null) {
                // as for a column's own encoding, a dictionary entry must be a single value
                if (renumbered.getType().isComplex()) {
                    throw new IllegalArgumentException("Column " + column + ": field " + child.getName()
                            + ": dictionary encoding does not apply to a " + renumbered.getType().getTypeID()
                            + " wire type");
                }
                if (!dictionary.getIndexType().getIsSigned()) {
                    throw new IllegalArgumentException("Column " + column + ": field " + child.getName()
                            + " has an unsigned dictionary index (" + dictionary.getIndexType()
                            + "); Deephaven writes signed indices");
                }
                renumbered = new Field(renumbered.getName(),
                        new FieldType(renumbered.isNullable(), renumbered.getType(),
                                // the server writes values in first-seen order, so no dictionary is ordered
                                new DictionaryEncoding(nextDictId.getAndIncrement(), false,
                                        dictionary.getIndexType()),
                                renumbered.getMetadata()),
                        renumbered.getChildren());
            }
            children.add(renumbered);
        }
        return new Field(field.getName(), field.getFieldType(), children);
    }

    private static Field withMetadata(@NotNull final Field field, @NotNull final Map<String, String> metadata) {
        return new Field(field.getName(),
                new FieldType(field.isNullable(), field.getType(), field.getDictionary(), metadata),
                field.getChildren());
    }

    /**
     * Returns {@code field}'s metadata without the {@code deephaven:} keys a server generates at export, keeping
     * {@code deephaven:type} and {@code deephaven:componentType}.
     */
    private static Map<String, String> withoutGeneratedMetadata(@NotNull final Field field) {
        final Map<String, String> metadata = new LinkedHashMap<>();
        field.getMetadata().forEach((key, value) -> {
            if (!key.startsWith(BarrageUtil.ATTR_DH_PREFIX)
                    || key.equals(DH_TYPE_KEY)
                    || key.equals(DH_COMPONENT_TYPE_KEY)) {
                metadata.put(key, value);
            }
        });
        return metadata;
    }

    /** Rejects a dictionary over a complex wire type, where a dictionary entry would not be a single value. */
    /**
     * Returns the part of a detected {@code encoding} that {@code field}'s wire type takes. The detection picks for the
     * default wire type, and a list, union, or map wire type from an attribute takes no dictionary, so such a field
     * keeps only the run-end part.
     */
    @Nullable
    private static ColumnEncoding applicableEncoding(
            @Nullable final ColumnEncoding encoding,
            @NotNull final Field field) {
        if (encoding == null || !encoding.isDictionaryEncoded() || !field.getType().isComplex()) {
            return encoding;
        }
        return encoding.isRunEndEncoded() ? ColumnEncoding.of(encoding.runEndWidth(), null) : null;
    }

    private static void checkEncoding(@NotNull final String name, @NotNull final Column column) {
        final ColumnEncoding encoding = column.encoding;
        if (encoding != null && encoding.isDictionaryEncoded() && column.logical.getType().isComplex()) {
            throw new IllegalArgumentException("Column " + name + ": dictionary encoding does not apply to a "
                    + column.logical.getType().getTypeID() + " wire type; call clearEncoding(\"" + name
                    + "\") or put a run-end encoding instead");
        }
    }

    /**
     * Rejects a dictionary on an array, {@code Vector}, or {@code Map} column sent as a scalar wire type; a complex
     * wire type is reported by {@link #checkEncoding(String, Column)}.
     */
    private static void checkDictionaryApplies(
            @NotNull final String name,
            @NotNull final Column column,
            @NotNull final Class<?> dataType) {
        if (column.encoding == null || !column.encoding.isDictionaryEncoded() || column.logical.getType().isComplex()) {
            return;
        }
        if (dataType.isArray() || Vector.class.isAssignableFrom(dataType) || Map.class.isAssignableFrom(dataType)) {
            throw new IllegalArgumentException("Column " + name + ": dictionary encoding does not apply to a "
                    + dataType.getSimpleName() + " column: arrays, vectors, and maps compare by identity or "
                    + "travel as nested types, so a dictionary does not deduplicate them");
        }
    }

    /**
     * Checks that the server can write chunks of {@code type} as {@code field}, mirroring the writer selection in
     * {@link DefaultChunkWriterFactory}.
     *
     * @param column the column name, for messages
     * @param type the Java type of the chunks the writer receives
     * @param componentType the component type of an array or vector {@code type}, or {@code null}
     * @param field the unencoded field
     */
    private static void checkWritable(
            @NotNull final String column,
            @NotNull final Class<?> type,
            @Nullable final Class<?> componentType,
            @NotNull final Field field) {
        final ArrowType.ArrowTypeID typeId = field.getType().getTypeID();
        // the factory picks a registered writer before the built-in list, map, union, and struct writers, so the
        // built-in shape rules below apply only when no writer is registered
        if (DefaultChunkWriterFactory.INSTANCE.hasRegisteredWriter(typeId, type)) {
            checkWriterBuilds(column, type, componentType, field);
            return;
        }
        switch (typeId) {
            case Null:
                return;
            case List:
            case ListView:
            case FixedSizeList: {
                final Class<?> elementType;
                if (Vector.class.isAssignableFrom(type)) {
                    elementType = VectorExpansionKernel.getComponentType(type, componentType);
                } else if (type.isArray()) {
                    // the list writer writes elements as the definition's component type, which may be narrower
                    elementType = componentType != null ? componentType : type.getComponentType();
                } else {
                    throw notWritable(column, type, field, "a list needs an array or Vector column");
                }
                if (field.getChildren().size() != 1) {
                    throw notWritable(column, type, field, "a list needs exactly one element child, not "
                            + field.getChildren().size());
                }
                checkWritable(column, elementType, elementType.getComponentType(), field.getChildren().get(0));
                return;
            }
            case Map: {
                // the map writer casts each value to Map, so an Object column holding maps can be sent as a map
                if (type.isPrimitive() || !canHoldSameValue(type, Map.class)) {
                    throw notWritable(column, type, field, "a map needs a column that can hold java.util.Map values");
                }
                // the map writer reads the key and the value from the one entries struct
                if (field.getChildren().size() != 1
                        || field.getChildren().get(0).getType().getTypeID() != ArrowType.ArrowTypeID.Struct
                        || field.getChildren().get(0).getChildren().size() != 2) {
                    throw notWritable(column, type, field,
                            "a map needs one entries struct holding exactly a key and a value");
                }
                for (final Field child : field.getChildren().get(0).getChildren()) {
                    checkChild(column, child);
                }
                return;
            }
            case Union: {
                if (type.isPrimitive()) {
                    throw notWritable(column, type, field, "a union needs an Object column");
                }
                if (field.getChildren().isEmpty()) {
                    throw notWritable(column, type, field, "a union needs at least one branch");
                }
                if (field.getChildren().size() > Byte.MAX_VALUE) {
                    throw notWritable(column, type, field, "a union holds at most " + Byte.MAX_VALUE
                            + " branches, not " + field.getChildren().size());
                }
                final int[] typeIds = ((ArrowType.Union) field.getType()).getTypeIds();
                // the union writer and reader map each branch through the type ids, so the ids must be given
                if (typeIds == null || typeIds.length != field.getChildren().size()) {
                    throw notWritable(column, type, field, "a union needs one type id per branch, but has "
                            + (typeIds == null ? "none" : typeIds.length + " type ids") + " for "
                            + field.getChildren().size() + " branches");
                }
                // a reader maps each type id to the branch that declares the id, so the ids must be distinct values
                // that fit the type-id byte
                if (typeIds != null && (Arrays.stream(typeIds).distinct().count() != typeIds.length
                        || Arrays.stream(typeIds).anyMatch(id -> id < 0 || id > Byte.MAX_VALUE))) {
                    throw notWritable(column, type, field, "a union needs distinct type ids from 0 to "
                            + Byte.MAX_VALUE + ", not " + Arrays.toString(typeIds));
                }
                for (final Field child : field.getChildren()) {
                    checkChild(column, child);
                }
                // The union writer sends each value to the first branch whose class accepts the value, so some
                // branch has to be able to accept a value of the column's type.
                if (field.getChildren().stream().noneMatch(child -> canHoldSameValue(type,
                        TypeUtils.getBoxedType(BarrageUtil.getDefaultType(child).type())))) {
                    throw notWritable(column, type, field, "no branch accepts a " + type.getName() + " value");
                }
                return;
            }
            case Struct:
                throw notWritable(column, type, field, "the server has no struct writer yet (DH-18679)");
            case LargeUtf8:
            case LargeBinary:
            case LargeList:
            case LargeListView:
                throw notWritable(column, type, field, "the server does not write 64-bit offsets");
            case RunEndEncoded:
                // A column's own encoding is applied at build(), so a run-end field here sits below the top level,
                // such as a list element; the writer writes the values child as the same Java type.
                final String runEndProblem = BarrageUtil.runEndFieldProblem(field);
                if (runEndProblem != null) {
                    throw notWritable(column, type, field, runEndProblem);
                }
                checkWritable(column, type, componentType, field.getChildren().get(1));
                return;
            default:
                // Unregistered Object types sent as strings or bytes are written through toString(), unless the
                // factory's fallback is disabled.
                final boolean toStringCandidate = !type.isPrimitive()
                        && (typeId == ArrowType.ArrowTypeID.Utf8 || typeId == ArrowType.ArrowTypeID.Binary);
                if (!toStringCandidate) {
                    throw notWritable(column, type, field, "no writer is registered for the pair");
                }
                checkWriterBuilds(column, type, componentType, field);
        }
    }

    /**
     * Builds the writer the export would build for chunks of {@code type} sent as {@code field}. A registered supplier
     * can still reject the field, for example an interval unit a Duration cannot fill, and the factory's
     * {@code toString()} fallback can be disabled.
     *
     * @param column the column name, for messages
     * @param type the Java type of the chunks the writer receives
     * @param componentType the component type of an array or vector {@code type}, or {@code null}
     * @param field the unencoded field
     */
    private static void checkWriterBuilds(
            @NotNull final String column,
            @NotNull final Class<?> type,
            @Nullable final Class<?> componentType,
            @NotNull final Field field) {
        try {
            DefaultChunkWriterFactory.INSTANCE.newWriterPojo(BarrageTypeInfo.make(type, componentType, field));
        } catch (final StatusRuntimeException e) {
            throw notWritable(column, type, field, String.valueOf(e.getStatus().getDescription()));
        } catch (final RuntimeException e) {
            throw notWritable(column, type, field, String.valueOf(e.getMessage()));
        }
    }

    /**
     * Whether a value can be an instance of both {@code a} and {@code b}: one class extends the other, or one is an
     * interface and the other a class that a subclass could extend to implement the interface.
     */
    private static boolean canHoldSameValue(@NotNull final Class<?> a, @NotNull final Class<?> b) {
        if (a.isAssignableFrom(b) || b.isAssignableFrom(a)) {
            return true;
        }
        return (a.isInterface() && !Modifier.isFinal(b.getModifiers()))
                || (b.isInterface() && !Modifier.isFinal(a.getModifiers()));
    }

    /** Checks a union branch or a map key or value. */
    private static void checkChild(@NotNull final String column, @NotNull final Field child) {
        if (child.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            // The union and map writers resolve a child through getDefaultType, which unwraps the run-end field, so
            // the export would write plain values under a run-end encoded field.
            throw new IllegalArgumentException("Column " + column + ": run-end encoding does not apply to a union "
                    + "branch or a map key or value (" + child.getName() + "); run-end encode the whole column "
                    + "instead");
        }
        final BarrageTypeInfo<Field> typeInfo;
        try {
            typeInfo = BarrageUtil.getDefaultType(child);
        } catch (final StatusRuntimeException e) {
            throw new IllegalArgumentException("Column " + column + ": the server has no Java type for "
                    + child.getType() + " (" + child.getName() + "): " + e.getStatus().getDescription());
        }
        checkWritable(column, typeInfo.type(), typeInfo.componentType(), child);
    }

    private static IllegalArgumentException notWritable(
            @NotNull final String column,
            @NotNull final Class<?> type,
            @NotNull final Field field,
            @NotNull final String reason) {
        return new IllegalArgumentException("Column " + column + ": the server cannot write " + type.getName()
                + " values as " + field.getType() + " (" + field.getName() + "): " + reason);
    }

    // endregion internals
}
