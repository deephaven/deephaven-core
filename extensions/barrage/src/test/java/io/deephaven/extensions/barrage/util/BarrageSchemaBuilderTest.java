//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.extensions.barrage.ColumnEncoding.DictWidth;
import io.deephaven.extensions.barrage.ColumnEncoding.RunEndWidth;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.VarBinaryChunkWriter;
import io.deephaven.qst.type.Type;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.LongVector;
import io.deephaven.vector.ObjectVector;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static io.deephaven.engine.util.TableTools.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class BarrageSchemaBuilderTest extends RefreshingTableTestCase {

    private static final String DH_TYPE = BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG;
    private static final ArrowType MILLIS = new ArrowType.Timestamp(TimeUnit.MILLISECOND, null);

    private static final TableDefinition DEFINITION = TableDefinition.of(
            ColumnDefinition.ofInt("I"),
            ColumnDefinition.ofString("S"),
            ColumnDefinition.ofTime("T"),
            ColumnDefinition.ofLong("L"),
            ColumnDefinition.of("A", Type.intType().arrayType()),
            ColumnDefinition.fromGenericType("V", ObjectVector.class, Instant.class),
            ColumnDefinition.fromGenericType("O", Object.class),
            ColumnDefinition.fromGenericType("M", Map.class));

    // region starting points

    @Test
    public void testObjectVectorOfInstantDefaultsToListOfTimestamp() {
        final Field vector = BarrageSchemaBuilder.from(DEFINITION).build().findField("V");
        assertThat(vector.getType()).isEqualTo(new ArrowType.List());
        assertThat(vector.getChildren().get(0).getType()).isEqualTo(BarrageUtil.NANO_SINCE_EPOCH_TYPE);
    }

    /** A class with no Arrow mapping; a column of the class is sent through {@code toString}. */
    private static final class Opaque {
    }

    /** Every kind of column a default export has a rule for. */
    private static final TableDefinition ALL_TYPES = TableDefinition.of(
            ColumnDefinition.ofByte("Byte"),
            ColumnDefinition.ofShort("Short"),
            ColumnDefinition.ofInt("Int"),
            ColumnDefinition.ofLong("Long"),
            ColumnDefinition.ofFloat("Float"),
            ColumnDefinition.ofDouble("Double"),
            ColumnDefinition.ofChar("Char"),
            ColumnDefinition.ofBoolean("Boolean"),
            ColumnDefinition.ofString("String"),
            ColumnDefinition.ofTime("Instant"),
            ColumnDefinition.fromGenericType("Zoned", ZonedDateTime.class),
            ColumnDefinition.fromGenericType("LocalDate", LocalDate.class),
            ColumnDefinition.fromGenericType("LocalTime", LocalTime.class),
            ColumnDefinition.fromGenericType("BigDecimal", BigDecimal.class),
            ColumnDefinition.fromGenericType("BigInteger", BigInteger.class),
            ColumnDefinition.of("ByteArray", Type.byteType().arrayType()),
            ColumnDefinition.of("CharArray", Type.charType().arrayType()),
            ColumnDefinition.of("IntArray", Type.intType().arrayType()),
            ColumnDefinition.of("DoubleArray", Type.doubleType().arrayType()),
            ColumnDefinition.of("StringArray", Type.stringType().arrayType()),
            ColumnDefinition.of("InstantArray", Type.instantType().arrayType()),
            ColumnDefinition.fromGenericType("IntVector", IntVector.class),
            ColumnDefinition.fromGenericType("LongVector", LongVector.class),
            ColumnDefinition.fromGenericType("StringVector", ObjectVector.class, String.class),
            ColumnDefinition.fromGenericType("InstantVector", ObjectVector.class, Instant.class),
            ColumnDefinition.fromGenericType("Object", Object.class),
            ColumnDefinition.fromGenericType("Map", Map.class),
            ColumnDefinition.fromGenericType("Opaque", Opaque.class),
            ColumnDefinition.fromGenericType("OpaqueArray", Opaque[].class, Opaque.class));

    /**
     * The builder's default for a table is what the export sends for the table: attaching
     * {@code from(table, true).build()} changes no field, with or without {@code columnsAsList}. A rule added to the
     * export but not to {@link BarrageUtil#defaultField} or the encoding inference fails this test.
     */
    @Test
    public void testAttachedDefaultChangesNothingOnTheWire() {
        final Table allTypes = newTable(ALL_TYPES);
        final Table data = emptyTable(5_000).update(
                "Rep = (int) (ii / 500)",
                "Sym = `S` + (ii % 3)",
                "Val = ii");
        final List<BarrageOptions> optionsList = List.of(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS,
                BarrageSubscriptionOptions.builder().columnsAsList(true).build());
        for (final Table table : List.of(allTypes, data)) {
            final Table attached = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                    checkBuilt(BarrageSchemaBuilder.from(table, true), table)));
            for (final BarrageOptions options : optionsList) {
                final Schema expected = BarrageUtil.schemaFromTable(options, table);
                final Schema actual = BarrageUtil.schemaFromTable(options, attached);
                assertThat(fieldDifferences("", expected.getFields(), actual.getFields()))
                        .as("columnsAsList=%s", options.columnsAsList())
                        .isEmpty();
                // the attribute itself is listed among the table's unsent attributes; nothing else differs
                final Map<String, String> actualMetadata = new HashMap<>(actual.getCustomMetadata());
                actualMetadata.keySet().removeIf(key -> key.contains(Table.BARRAGE_SCHEMA_ATTRIBUTE));
                assertThat(actualMetadata).isEqualTo(expected.getCustomMetadata());
            }
        }
    }

    @Test
    public void testRunEndEncodedAttributeColumnKeepsReaderType() {
        // readers take a run-end encoded column's type from the values child, which the export must tag as it tags
        // an auto-detected run-end encoded column
        final Table table = newTable(TableDefinition.of(
                ColumnDefinition.fromGenericType("BD", BigDecimal.class),
                ColumnDefinition.fromGenericType("Z", ZonedDateTime.class)));
        final Schema schema = BarrageSchemaBuilder.from(table)
                .putEncoding("BD", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putEncoding("Z", ColumnEncoding.of(RunEndWidth.INT16, DictWidth.INT32))
                .build();
        final Schema exported = BarrageUtil.schemaFromTable(
                table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema)));
        assertThat(BarrageUtil.getDefaultType(exported.findField("BD")).type()).isEqualTo(BigDecimal.class);
        assertThat(BarrageUtil.getDefaultType(exported.findField("Z")).type()).isEqualTo(ZonedDateTime.class);
    }

    /**
     * Lists every difference between two field lists, field by field: name, type, nullability, dictionary, metadata,
     * and children, so a failure names what differs instead of printing two long schemas whose text matches.
     */
    private static List<String> fieldDifferences(
            final String path, final List<Field> expected, final List<Field> actual) {
        final List<String> differences = new java.util.ArrayList<>();
        if (expected.size() != actual.size()) {
            differences.add(path + ": " + expected.size() + " fields expected, " + actual.size() + " found");
            return differences;
        }
        for (int ii = 0; ii < expected.size(); ++ii) {
            final Field want = expected.get(ii);
            final Field got = actual.get(ii);
            final String at = path + "/" + want.getName();
            if (!want.getName().equals(got.getName())) {
                differences.add(at + ": name " + got.getName());
            }
            if (!want.getType().equals(got.getType())) {
                differences.add(at + ": type " + want.getType() + " expected, " + got.getType() + " found");
            }
            if (want.isNullable() != got.isNullable()) {
                differences.add(at + ": nullable " + want.isNullable() + " expected, " + got.isNullable() + " found");
            }
            if (!java.util.Objects.equals(want.getDictionary(), got.getDictionary())) {
                differences.add(at + ": dictionary " + want.getDictionary() + " expected, " + got.getDictionary()
                        + " found");
            }
            if (!want.getMetadata().equals(got.getMetadata())) {
                differences.add(at + ": metadata " + want.getMetadata() + " expected, " + got.getMetadata()
                        + " found");
            }
            differences.addAll(fieldDifferences(at, want.getChildren(), got.getChildren()));
        }
        return differences;
    }

    @Test
    public void testPutAndClearEncodingOverrideDetectedEncoding() {
        final Table table = emptyTable(5_000).update("Rep = (int) (ii / 500)", "Val = ii");
        final Schema built = BarrageSchemaBuilder.from(table, true)
                .clearEncoding("Rep")
                .putEncoding("Val", ColumnEncoding.RUN_END_ENCODED_INT64)
                .build();
        assertThat(encodings(built)).isEqualTo(Map.of("Val", ColumnEncoding.RUN_END_ENCODED_INT64));
    }

    /**
     * {@code from(table)} on a table with a {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} starts from the attribute, so a
     * change keeps the rest of the attribute. {@code from(table, true)} keeps the attribute's columns and wire types
     * but replaces every encoding with the detected one, dropping an encoding the detection does not pick.
     * {@code from(table.getDefinition())} starts over from the table's columns.
     */
    @Test
    public void testFromTableStartsFromTheSchemaAttribute() {
        final Table table = emptyTable(5_000).update("Rep = (int) (ii / 500)", "Val = ii", "S = `s` + (ii % 3)");
        final Schema attribute = BarrageSchemaBuilder.from(table)
                .removeColumn("Rep")
                .putColumn("Val", MILLIS)
                .putEncoding("Val", ColumnEncoding.RUN_END_ENCODED_INT64)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .build();
        final Table annotated = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, attribute));

        assertThat(BarrageSchemaBuilder.from(annotated).build()).isEqualTo(attribute);
        assertThat(BarrageSchemaBuilder.from(annotated, false).build()).isEqualTo(attribute);
        assertThat(BarrageSchemaBuilder.from(annotated).getColumnNames()).containsExactly("Val", "S");

        // forced detection keeps the attribute's columns and wire types, and the detection decides every encoding: Val
        // holds no runs, so the attribute's run-end encoding on Val is dropped
        final Schema redetected = BarrageSchemaBuilder.from(annotated, true).build();
        assertThat(redetected.getFields().stream().map(Field::getName)).containsExactly("Val", "S");
        assertThat(BarrageUtil.schemaWireField(redetected, "Val").getType()).isEqualTo(MILLIS);
        final Map<String, ColumnEncoding> expected = new HashMap<>(encodings(BarrageSchemaBuilder.from(table, true)
                .build()));
        expected.keySet().retainAll(List.of("Val", "S"));
        assertThat(expected).doesNotContainKey("Val");
        assertThat(encodings(redetected)).isEqualTo(expected);

        // the definition form, or a table without the attribute, starts over from the table's columns
        assertThat(BarrageSchemaBuilder.from(annotated.getDefinition()).getColumnNames())
                .containsExactly("Rep", "Val", "S");
        assertThat(encodings(BarrageSchemaBuilder.from(annotated.getDefinition()).build())).isEmpty();
        assertThat(BarrageSchemaBuilder
                .from(annotated.withoutAttributes(List.of(Table.BARRAGE_SCHEMA_ATTRIBUTE)), true).build())
                .isEqualTo(BarrageSchemaBuilder.from(table, true).build());

        final Table notASchema = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, "not a schema"));
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(notASchema, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must hold an Arrow Schema, not java.lang.String");
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(notASchema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must hold an Arrow Schema, not java.lang.String");
    }

    /**
     * The detection picks an encoding for a column's default wire type, so forced detection over an attribute that
     * sends a column as a union, which takes no dictionary, leaves the detected dictionary off the column.
     */
    @Test
    public void testForcedDetectionSkipsADictionaryOverAComplexWireType() {
        final Table table = emptyTable(5_000).update("S = `s` + (ii % 3)");
        final Table annotated = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                BarrageSchemaBuilder.from(table).putColumn("S", WireType.denseUnion(String.class, Double.class))
                        .build()));
        if (BarrageUtil.DICT_AUTO_DETECT_ENABLED && BarrageUtil.DICT_SAMPLING_ENABLED) {
            assertThat(encodings(BarrageSchemaBuilder.from(table, true).build()).get("S").isDictionaryEncoded())
                    .isTrue();
        }
        final Schema redetected = BarrageSchemaBuilder.from(annotated, true).build();
        assertThat(redetected.findField("S").getType()).isInstanceOf(ArrowType.Union.class);
        assertThat(redetected.findField("S").getDictionary()).isNull();
        final ColumnEncoding encoding = encodings(redetected).get("S");
        assertThat(encoding == null || !encoding.isDictionaryEncoded()).isTrue();
    }

    @Test
    public void testFromSchemaRoundTripsWireTypesAndEncodings() {
        final Schema original = BarrageSchemaBuilder.empty()
                .putColumn("U", WireType.denseUnion(String.class, Double.class))
                .putColumn("S", ArrowType.Utf8.INSTANCE)
                .putEncoding("S", ColumnEncoding.of(RunEndWidth.INT16, DictWidth.INT16))
                .putColumn("D", MILLIS)
                .putEncoding("D", ColumnEncoding.DICTIONARY_ENCODED_INT8)
                .build();
        final Schema rebuilt = BarrageSchemaBuilder.from(original).build();
        assertThat(rebuilt).isEqualTo(original);
        assertThat(encodings(rebuilt)).isEqualTo(Map.of(
                "S", ColumnEncoding.of(RunEndWidth.INT16, DictWidth.INT16),
                "D", ColumnEncoding.DICTIONARY_ENCODED_INT8));
    }

    @Test
    public void testFromSchemaRenumbersDictionaries() {
        final Schema schema = new Schema(List.of(
                dictionaryField("A", 7),
                dictionaryField("B", 3)));
        final Schema rebuilt = BarrageSchemaBuilder.from(schema).build();
        assertThat(rebuilt.getFields()).extracting(field -> field.getDictionary().getId()).containsExactly(0L, 1L);
    }

    /**
     * The server writes a dictionary's values in the order the values first appear, so the built schema sends every
     * dictionary unordered, at the top level and nested, even when the imported schema says the dictionary is ordered.
     */
    @Test
    public void testDictionariesAreSentUnordered() {
        final ArrowType.Int index = new ArrowType.Int(32, true);
        final Field top = new Field("T",
                new FieldType(true, ArrowType.Utf8.INSTANCE, new DictionaryEncoding(4, true, index)), List.of());
        final Field element = new Field("item",
                new FieldType(true, ArrowType.Utf8.INSTANCE, new DictionaryEncoding(5, true, index)), List.of());
        final Field list = new Field("L", FieldType.nullable(ArrowType.List.INSTANCE), List.of(element));

        final Schema fromSchema = BarrageSchemaBuilder.from(new Schema(List.of(top, list))).build();
        assertThat(fromSchema.findField("T").getDictionary().isOrdered()).isFalse();
        assertThat(fromSchema.findField("L").getChildren().get(0).getDictionary().isOrdered()).isFalse();

        final Schema putField = BarrageSchemaBuilder.empty().putField(top).putField(list).build();
        assertThat(putField.findField("T").getDictionary().isOrdered()).isFalse();
        assertThat(putField.findField("L").getChildren().get(0).getDictionary().isOrdered()).isFalse();
    }

    @Test
    public void testFromSchemaAppendsNewColumns() {
        final Schema schema = BarrageSchemaBuilder.empty().putColumn("A", ArrowType.Utf8.INSTANCE).build();
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(schema).putColumn("B", MILLIS);
        assertThat(builder.getColumnNames()).containsExactly("A", "B");
    }

    @Test
    public void testFromNullSchemaFails() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.from((Schema) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("schema");
    }

    @Test
    public void testFromSchemaWithDuplicateNamesFails() {
        final Field field = new Field("A", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(new Schema(List.of(field, field))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("two fields named A");
    }

    @Test
    public void testFromReceivedSchemaDropsGeneratedMetadata() {
        final Table table = emptyTable(3).update("I = (int) ii", "S = `s` + ii");
        final Schema received = BarrageUtil.schemaFromTable(table);
        assertThat(received.findField("I").getMetadata()).containsKey(BarrageUtil.ATTR_DH_PREFIX + "isSortable");

        final Schema rebuilt = BarrageSchemaBuilder.from(received).build();
        assertThat(rebuilt.getFields()).allSatisfy(field -> assertThat(field.getMetadata().keySet())
                .allMatch(key -> key.equals(DH_TYPE)
                        || key.equals(BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_COMPONENT_TYPE_TAG)));
        assertThat(rebuilt.findField("I").getMetadata()).containsEntry(DH_TYPE, "int");

        // the rebuilt schema exports the table the same way the received schema did
        final Table annotated = table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, rebuilt));
        assertThat(stripMetadata(BarrageUtil.schemaFromTable(annotated))).isEqualTo(stripMetadata(received));
    }

    @Test
    public void testEmptyBuildsColumnsInPutOrder() {
        assertThat(BarrageSchemaBuilder.empty().build().getFields()).isEmpty();
        final Schema built = BarrageSchemaBuilder.empty()
                .putColumn("B", ArrowType.Utf8.INSTANCE)
                .putColumn("A", WireType.of(int.class))
                .putColumn("B", MILLIS)
                .build();
        assertThat(built.getFields()).extracting(Field::getName).containsExactly("B", "A");
        assertThat(built.findField("B").getType()).isEqualTo(MILLIS);
    }

    // endregion starting points

    // region putColumn and putEncoding

    @Test
    public void testPutColumnRemovesEncoding() {
        // an encoding put before putColumn is removed; one put after applies to the new wire type
        final Schema encodingFirst = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("L", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putColumn("L", MILLIS)
                .build();
        assertThat(encodingFirst.findField("L").getType()).isEqualTo(MILLIS);
        final Schema columnFirst = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("L", MILLIS)
                .putEncoding("L", ColumnEncoding.RUN_END_ENCODED_INT32)
                .build();
        assertThat(columnFirst.findField("L").getType()).isEqualTo(ArrowType.RunEndEncoded.INSTANCE);
        assertThat(columnFirst.findField("L").getChildren().get(1).getType()).isEqualTo(MILLIS);

        // an encoding read from a schema is removed
        final Schema encoded = BarrageSchemaBuilder.empty()
                .putColumn("S", ArrowType.Utf8.INSTANCE)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .build();
        final Field retyped = BarrageSchemaBuilder.from(encoded)
                .putColumn("S", WireType.denseUnion(String.class, Double.class))
                .build().findField("S");
        assertThat(retyped.getType()).isInstanceOf(ArrowType.Union.class);
        assertThat(retyped.getDictionary()).isNull();

        // an auto-detected encoding is removed
        final Table table = emptyTable(5_000).update("Rep = (int) (ii / 500)");
        final BarrageSchemaBuilder detected = BarrageSchemaBuilder.from(table, true);
        if (BarrageUtil.REE_AUTO_DETECT_ENABLED && BarrageUtil.REE_SAMPLING_ENABLED) {
            assertThat(encodings(detected.build())).containsKey("Rep");
        }
        assertThat(encodings(detected.putColumn("Rep", new ArrowType.Int(64, true)).build())).isEmpty();
    }

    @Test
    public void testEncodingChangesKeepWireType() {
        final Schema reeMillis = BarrageSchemaBuilder.empty()
                .putColumn("D", MILLIS)
                .putEncoding("D", ColumnEncoding.RUN_END_ENCODED_INT32)
                .build();

        // add a dictionary under the run-end encoding
        final Field both = BarrageSchemaBuilder.from(reeMillis)
                .putEncoding("D", ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT32))
                .build().findField("D");
        assertThat(both.getType()).isEqualTo(ArrowType.RunEndEncoded.INSTANCE);
        assertThat(both.getChildren().get(1).getType()).isEqualTo(MILLIS);
        assertThat(both.getChildren().get(1).getDictionary()).isNotNull();

        // a new wire type starts unencoded
        final Field retyped = BarrageSchemaBuilder.from(reeMillis)
                .putColumn("D", ArrowType.Utf8.INSTANCE)
                .build().findField("D");
        assertThat(retyped.getType()).isEqualTo(ArrowType.Utf8.INSTANCE);

        // clearing the encoding leaves the plain wire type
        final Field cleared = BarrageSchemaBuilder.from(reeMillis).clearEncoding("D").build().findField("D");
        assertThat(cleared.getType()).isEqualTo(MILLIS);
        assertThat(cleared.getDictionary()).isNull();
    }

    @Test
    public void testSecondPutEncodingReplacesFirst() {
        final Schema built = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("S", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .build();
        assertThat(encodings(built)).isEqualTo(Map.of("S", ColumnEncoding.DICTIONARY_ENCODED_INT16));
    }

    @Test
    public void testPutEncodingBeforePutColumnFails() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.empty().putEncoding("S", ColumnEncoding.RUN_END_ENCODED_INT32))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("No column S")
                .hasMessageContaining("putColumn");
    }

    @Test
    public void testRemoveColumn() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .removeColumn("S")
                .removeColumn("M");
        assertThat(builder.getColumnNames()).containsExactly("I", "T", "L", "A", "V", "O");
        assertThat(builder.hasColumn("S")).isFalse();
        final Schema built = builder.build();
        assertThat(built.getFields()).extracting(Field::getName).containsExactly("I", "T", "L", "A", "V", "O");
        assertThat(encodings(built)).isEmpty();

        // a removed column put again goes at the end, with no encoding
        builder.putColumn("S", ArrowType.Utf8.INSTANCE);
        assertThat(builder.getColumnNames()).endsWith("O", "S");
        assertThat(BarrageUtil.schemaColumnEncoding(builder.build(), "S")).isEmpty();

        assertThatThrownBy(() -> builder.removeColumn("M"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("No column M");
    }

    @Test
    public void testRemoveColumnTheTableLacksPassesCompatibilityCheck() {
        final Table table = emptyTable(1).update("I = (int) ii", "S = `s`");
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(table)
                .putColumn("Extra", ArrowType.Utf8.INSTANCE);
        assertThatThrownBy(() -> checkBuilt(builder, table))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Extra");
        checkBuilt(builder.removeColumn("Extra"), table);
    }

    @Test
    public void testNewColumnOnTableBuilderIsAddedAndFailsCompatibilityCheck() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION);
        assertThatThrownBy(() -> builder.putEncoding("Nope", ColumnEncoding.RUN_END_ENCODED_INT32))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("No column Nope");
        assertThatThrownBy(() -> builder.clearEncoding("Nope"))
                .isInstanceOf(IllegalArgumentException.class);

        // a starting point only seeds the columns: a new name is added at the end, and build() does not object
        builder.putColumn("Nope", MILLIS).putField(new Field("Nope2", FieldType.nullable(MILLIS), null));
        assertThat(builder.getColumnNames()).endsWith("Nope", "Nope2");
        assertThat(builder.build().getFields()).hasSize(DEFINITION.numColumns() + 2);

        assertThatThrownBy(() -> checkBuilt(builder, DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields that match no column [Nope, Nope2]")
                .hasMessageContaining("table columns are [I, S, T");
    }

    @Test
    public void testSeedFromOneTableAndCheckCompatibilityWithAnother() {
        // seeded from DEFINITION, attached to a table with the same columns but a String in place of the long
        final Schema schema = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .build();
        final TableDefinition sameShape = TableDefinition.of(DEFINITION.getColumns().stream()
                .map(column -> column.getName().equals("L") ? ColumnDefinition.ofString("L") : column)
                .collect(Collectors.toList()));
        final BarrageSchemaBuilder reseeded = BarrageSchemaBuilder.from(schema);
        // L's default Int64 wire type has no writer for a String column
        assertThatThrownBy(() -> checkBuilt(reseeded, sameShape))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1 problem")
                .hasMessageContaining("Column L");
        checkBuilt(reseeded.putColumn("L", ArrowType.Utf8.INSTANCE), sameShape);
        assertThat(encodings(reseeded.build())).containsOnlyKeys("S");
    }

    @Test
    public void testCheckCompatibilityReportsEveryProblem() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.empty()
                .putColumn("S", new ArrowType.Int(32, true)) // a String column cannot be written as Int32
                .putColumn("I", ArrowType.Utf8.INSTANCE) // no int fallback; order and the missing column are fine
                .putColumn("A", WireType.of(int[].class))
                .putEncoding("A", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putColumn("Extra", ArrowType.Utf8.INSTANCE);
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.ofInt("I"),
                ColumnDefinition.ofString("S"),
                ColumnDefinition.of("A", Type.intType().arrayType()),
                ColumnDefinition.ofLong("Missing"));
        assertThatThrownBy(() -> checkBuilt(builder, definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3 problems")
                .hasMessageContaining("fields that match no column [Extra]")
                .hasMessageContaining("Column S: the server cannot write")
                .hasMessageContaining("Column I: the server cannot write");

        // a dictionary over the array column's list wire type, in a schema made without the builder (build() rejects
        // the encoding), is reported once
        final Schema dictionaryOnArray = new Schema(BarrageSchemaBuilder.from(definition).build().getFields().stream()
                .map(field -> field.getName().equals("A")
                        ? BarrageUtil.applyEncoding(field, ColumnEncoding.DICTIONARY_ENCODED_INT32, new AtomicInteger())
                        : field)
                .collect(Collectors.toList()));
        assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(dictionaryOnArray, definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1 problem")
                .hasMessageContaining("Column A: dictionary encoding does not apply to a List wire type");
    }

    @Test
    public void testCheckCompatibilityOfASchemaMadeElsewhere() {
        // a repeated field and a malformed run-end field, which the builder cannot produce, are problems in the same
        // report as the others
        final Field s = new Field("S", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        final Field badRunEnd = new Field("L", FieldType.nullable(ArrowType.RunEndEncoded.INSTANCE), List.of(
                new Field("run_ends", FieldType.notNullable(new ArrowType.Int(32, true)), null)));
        final Field intAsString = new Field("I", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.ofString("S"), ColumnDefinition.ofLong("L"), ColumnDefinition.ofInt("I"));
        assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(
                new Schema(List.of(s, s, badRunEnd, intAsString)), definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3 problems")
                .hasMessageContaining("fields named more than once [S]")
                .hasMessageContaining("a run-end field needs exactly a run_ends and a values child, not 1 children")
                .hasMessageContaining("Column I");
        // the same check accepts a table in place of the definition
        BarrageUtil.schemaCheckCompatibility(BarrageUtil.schemaFromTable(emptyTable(1).update("I = (int) ii")),
                emptyTable(1).update("I = (int) ii"));
    }

    @Test
    public void testPutNullEncodingPointsAtClearEncoding() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(DEFINITION).putEncoding("S", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("clearEncoding");
    }

    @Test
    public void testPutFieldSetsWireTypeEncodingAndMetadata() {
        final Field ree = BarrageUtil.applyEncoding(
                new Field("L", new FieldType(true, MILLIS, null, Map.of(DH_TYPE, Instant.class.getName())), null),
                ColumnEncoding.RUN_END_ENCODED_INT64, new java.util.concurrent.atomic.AtomicInteger());
        final Schema built = BarrageSchemaBuilder.from(DEFINITION).putField(ree).build();
        final Field field = built.findField("L");
        assertThat(encodings(built)).isEqualTo(Map.of("L", ColumnEncoding.RUN_END_ENCODED_INT64));
        assertThat(field.getChildren().get(1).getType()).isEqualTo(MILLIS);
        assertThat(field.getChildren().get(1).getMetadata()).containsEntry(DH_TYPE, Instant.class.getName());
    }

    // endregion putColumn and putEncoding

    // region reads

    @Test
    public void testGetColumnNamesIsACopyInOrder() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION);
        final List<String> names = builder.getColumnNames();
        assertThat(names).containsExactly("I", "S", "T", "L", "A", "V", "O", "M");
        assertThatThrownBy(() -> names.add("X")).isInstanceOf(UnsupportedOperationException.class);
        builder.putColumn("X", ArrowType.Utf8.INSTANCE);
        assertThat(names).doesNotContain("X");
        assertThat(BarrageSchemaBuilder.empty().getColumnNames()).isEmpty();
    }

    @Test
    public void testHasColumn() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION);
        assertThat(builder.hasColumn("S")).isTrue();
        assertThat(builder.hasColumn("s")).isFalse();
        assertThat(builder.hasColumn("Nope")).isFalse();
        assertThatThrownBy(() -> builder.hasColumn(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    public void testSchemaColumnEncoding() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .putEncoding("L", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putEncoding("T", ColumnEncoding.of(RunEndWidth.INT16, DictWidth.INT32));
        final Schema built = builder.build();
        assertThat(BarrageUtil.schemaColumnEncoding(built, "S")).contains(ColumnEncoding.DICTIONARY_ENCODED_INT16);
        assertThat(BarrageUtil.schemaColumnEncoding(built, "L")).contains(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertThat(BarrageUtil.schemaColumnEncoding(built, "T"))
                .contains(ColumnEncoding.of(RunEndWidth.INT16, DictWidth.INT32));
        assertThat(BarrageUtil.schemaColumnEncoding(built, "I")).isEmpty();

        builder.clearEncoding("S").putColumn("L", MILLIS);
        assertThat(BarrageUtil.schemaColumnEncoding(builder.build(), "S")).isEmpty();
        assertThat(BarrageUtil.schemaColumnEncoding(builder.build(), "L")).isEmpty();

        assertThatThrownBy(() -> BarrageUtil.schemaColumnEncoding(built, "Nope"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no field Nope");
    }

    @Test
    public void testSchemaColumnEncodingReportsAutoDetection() {
        // the export's schema for a table without an attribute carries the encodings auto-detection picked
        final Table table = emptyTable(5_000).update("Rep = (int) (ii / 500)", "Val = ii");
        final Schema exported = BarrageUtil.schemaFromTable(table);
        for (final String column : List.of("Rep", "Val")) {
            assertThat(BarrageUtil.schemaColumnEncoding(exported, column))
                    .isEqualTo(Optional.ofNullable(BarrageUtil.inferEncodings(table).get(column)));
        }
        assertThat(BarrageUtil.schemaColumnEncoding(exported, "Val")).isEmpty();
        if (BarrageUtil.REE_AUTO_DETECT_ENABLED && BarrageUtil.REE_SAMPLING_ENABLED) {
            assertThat(BarrageUtil.schemaColumnEncoding(exported, "Rep").map(ColumnEncoding::isRunEndEncoded))
                    .contains(true);
        }
    }

    @Test
    public void testSchemaWireFieldIsUnencoded() {
        final Schema built = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("L", MILLIS)
                .putEncoding("L", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .build();

        final Field wireL = BarrageUtil.schemaWireField(built, "L");
        assertThat(wireL.getName()).isEqualTo("L");
        assertThat(wireL.getType()).isEqualTo(MILLIS);
        assertThat(wireL.getDictionary()).isNull();
        assertThat(built.findField("L").getType()).isEqualTo(ArrowType.RunEndEncoded.INSTANCE);

        final Field wireS = BarrageUtil.schemaWireField(built, "S");
        assertThat(wireS.getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
        assertThat(wireS.getDictionary()).isNull();
        assertThat(built.findField("S").getDictionary()).isNotNull();

        // a complex wire type keeps its children
        final Field wireA = BarrageUtil.schemaWireField(built, "A");
        assertThat(wireA.getType()).isInstanceOf(ArrowType.List.class);
        assertThat(wireA.getChildren()).hasSize(1);

        // a field of an export's schema keeps the export's deephaven:type metadata
        final Schema exported = BarrageUtil.schemaFromTable(emptyTable(1).update("I = (int) ii"));
        assertThat(BarrageUtil.schemaWireField(exported, "I").getMetadata()).containsEntry(DH_TYPE, "int");

        assertThatThrownBy(() -> BarrageUtil.schemaWireField(built, "Nope"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no field Nope");
    }

    // endregion reads

    // region build

    @Test
    public void testDictionaryIdsAreUniqueAndDense() {
        final Schema seed = new Schema(List.of(dictionaryField("X", 0), dictionaryField("Y", 0)));
        final Schema built = BarrageSchemaBuilder.from(seed)
                .putColumn("Z", ArrowType.Utf8.INSTANCE)
                .putEncoding("Z", ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT32))
                .putColumn("W", ArrowType.Utf8.INSTANCE)
                .build();
        final List<Long> ids = built.getFields().stream()
                .map(field -> field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded
                        ? field.getChildren().get(1)
                        : field)
                .filter(field -> field.getDictionary() != null)
                .map(field -> field.getDictionary().getId())
                .collect(Collectors.toList());
        assertThat(ids).containsExactly(0L, 1L, 2L);
    }

    @Test
    public void testNestedDictionaryIdsAreRenumbered() {
        final Field element = new Field("item",
                new FieldType(true, ArrowType.Utf8.INSTANCE,
                        new DictionaryEncoding(7, false, new ArrowType.Int(32, true))),
                List.of());
        final Field list = new Field("A", FieldType.nullable(ArrowType.List.INSTANCE), List.of(element));
        final Schema built = BarrageSchemaBuilder.empty()
                .putColumn("S", ArrowType.Utf8.INSTANCE)
                .putEncoding("S", ColumnEncoding.of(null, DictWidth.INT32))
                .putField(list)
                .putColumn("U", ArrowType.Utf8.INSTANCE)
                .putEncoding("U", ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT16))
                .build();
        assertThat(built.findField("S").getDictionary().getId()).isEqualTo(0);
        assertThat(built.findField("A").getChildren().get(0).getDictionary().getId()).isEqualTo(1);
        assertThat(built.findField("A").getChildren().get(0).getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
        assertThat(built.findField("U").getChildren().get(1).getDictionary().getId()).isEqualTo(2);

        final Field unsigned = new Field("A", FieldType.nullable(ArrowType.List.INSTANCE), List.of(new Field("item",
                new FieldType(true, ArrowType.Utf8.INSTANCE,
                        new DictionaryEncoding(0, false, new ArrowType.Int(32, false))),
                List.of())));
        assertThatThrownBy(() -> BarrageSchemaBuilder.empty().putField(unsigned).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsigned dictionary index");

        // a nested dictionary over a list, as for a column's own encoding, is rejected by build() and by the check
        final DictionaryEncoding anyDictionary = new DictionaryEncoding(0, false, new ArrowType.Int(32, true));
        final Field innerList = new Field("item", new FieldType(true, ArrowType.List.INSTANCE, anyDictionary),
                List.of(new Field("item", new FieldType(true, ArrowType.Utf8.INSTANCE, anyDictionary), List.of())));
        final Field listOfDictionaryLists =
                new Field("SS", FieldType.nullable(ArrowType.List.INSTANCE), List.of(innerList));
        assertThatThrownBy(() -> BarrageSchemaBuilder.empty().putField(listOfDictionaryLists).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column SS: field item: dictionary encoding does not apply to a List wire type");
        final TableDefinition stringArrays =
                TableDefinition.of(ColumnDefinition.fromGenericType("SS", String[][].class));
        assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(
                new Schema(List.of(listOfDictionaryLists)), stringArrays))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dictionary encoding does not apply to a List wire type");
    }

    @Test
    public void testUnionBranchMetadataThroughBuilder() {
        final Field union = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("O", WireType.denseUnion(java.time.ZonedDateTime.class, String.class))
                .build().findField("O");
        assertThat(union.getMetadata()).isEmpty();
        assertThat(union.getChildren().get(0).getMetadata()).containsKey(DH_TYPE);
        assertThat(union.getChildren().get(1).getMetadata()).isEmpty();
    }

    @Test
    public void testDictionaryOverComplexWireTypeFails() {
        final BarrageSchemaBuilder union = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("O", WireType.denseUnion(String.class, Double.class))
                .putEncoding("O", ColumnEncoding.DICTIONARY_ENCODED_INT32);
        assertThatThrownBy(union::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dictionary encoding does not apply to a Union wire type");

        final BarrageSchemaBuilder map = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("M", WireType.map(String.class, String.class))
                .putEncoding("M", ColumnEncoding.DICTIONARY_ENCODED_INT32);
        assertThatThrownBy(map::build).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDictionaryOnArrayColumnFailsCompatibilityCheck() {
        // an array column's default wire type is a list, which build() rejects a dictionary over
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("A", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column A");
        // a Map column is sent as strings by default; build() needs no table, so only schemaCheckCompatibility sees the
        // Map type
        final BarrageSchemaBuilder map = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("M", ColumnEncoding.DICTIONARY_ENCODED_INT32);
        map.build();
        assertThatThrownBy(() -> checkBuilt(map, DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1 problem")
                .hasMessageContaining("Column M: dictionary encoding does not apply to a Map column");
    }

    @Test
    public void testRunEndEncodingOverUnionAndMapIsAccepted() {
        final Schema built = BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("O", WireType.denseUnion(String.class, Double.class))
                .putEncoding("O", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putColumn("M", WireType.map(String.class, String.class))
                .putEncoding("M", ColumnEncoding.RUN_END_ENCODED_INT32)
                .build();
        assertThat(encodings(built).keySet()).containsExactlyInAnyOrder("O", "M");
    }

    @Test
    public void testUnwritablePairingsFailCompatibilityCheck() {
        // a double column cannot be written as a map
        final TableDefinition doubles = TableDefinition.of(ColumnDefinition.ofDouble("X"));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(doubles)
                .putColumn("X", WireType.map(String.class, String.class)), doubles))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column X")
                .hasMessageContaining("a map needs a column that can hold java.util.Map values");
        // a String column cannot hold a map
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("S", WireType.map(String.class, String.class)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column S")
                .hasMessageContaining("a map needs a column that can hold java.util.Map values");
        // a primitive column has no toString fallback to Utf8
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("I", ArrowType.Utf8.INSTANCE), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column I");
        // a String column cannot be written as an integer
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("S", new ArrowType.Int(32, true)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column S");
        // a union needs an Object column
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("I", WireType.denseUnion(String.class, Double.class)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a union needs an Object column");
        // a list needs an array or vector column
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("S", WireType.of(int[].class)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a list needs an array or Vector column");
        // a registered pair whose writer still rejects the field: a Duration fills no YEAR_MONTH interval
        final TableDefinition durations = TableDefinition.of(ColumnDefinition.fromGenericType("D", Duration.class));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(durations)
                .putColumn("D", new ArrowType.Interval(IntervalUnit.YEAR_MONTH)), durations))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column D")
                .hasMessageContaining("YEAR_MONTH");
        checkBuilt(BarrageSchemaBuilder.from(durations)
                .putColumn("D", new ArrowType.Interval(IntervalUnit.DAY_TIME)), durations);
    }

    @Test
    public void testUnresolvableChildTypeIsReportedWithOtherProblems() {
        // a map value with no Java type is a problem for the column, not an abort of the whole check
        final Field key = new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null);
        final Field value = new Field("value", FieldType.nullable(ArrowType.LargeUtf8.INSTANCE), null);
        final Field entries = new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE),
                List.of(key, value));
        final Field map = new Field("M", FieldType.nullable(new ArrowType.Map(false)), List.of(entries));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putField(map)
                .putColumn("S", new ArrowType.Int(32, true)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("2 problems")
                .hasMessageContaining("Column M: the server has no Java type for LargeUtf8 (value)")
                .hasMessageContaining("Column S");
    }

    @Test
    public void testArrayCheckUsesNarrowedComponentType() {
        // the list writer writes a Number[] column with an Integer component type as Integer elements; seeded with
        // empty() because the default field for such a column (BarrageUtil.arrowFieldFor) requires the array's own
        // component type
        final TableDefinition numbers = TableDefinition.of(
                ColumnDefinition.fromGenericType("A", Number[].class, Integer.class));
        checkBuilt(BarrageSchemaBuilder.empty()
                .putColumn("A", WireType.of(int[].class)), numbers);
        // an element Arrow type the component type has no writer for still fails
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.empty()
                .putColumn("A", WireType.of(Instant[].class)), numbers))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column A");
    }

    @Test
    public void testNestedRunEndEncodingPassesCompatibilityCheck() {
        // a run-end encoded list element is written through the values child, as the element's Java type
        final Field element = BarrageUtil.applyEncoding(WireType.of(String.class).toColumnField(""),
                ColumnEncoding.RUN_END_ENCODED_INT32, new AtomicInteger());
        final Field list = new Field("SA", FieldType.nullable(new ArrowType.List()), List.of(element));
        final TableDefinition strings = TableDefinition.of(ColumnDefinition.fromGenericType("SA", String[].class));
        final Schema built = checkBuilt(BarrageSchemaBuilder.from(strings).putField(list), strings);
        assertThat(built.findField("SA").getChildren().get(0).getType()).isEqualTo(ArrowType.RunEndEncoded.INSTANCE);

        // the values child still has to fit the element type
        final TableDefinition ints = TableDefinition.of(ColumnDefinition.fromGenericType("SA", int[].class));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(ints).putField(list), ints))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column SA");
    }

    @Test
    public void testRunEndEncodedUnionBranchAndMapValueFailCompatibilityCheck() {
        final Field reeString = BarrageUtil.applyEncoding(WireType.of(String.class).toColumnField("s"),
                ColumnEncoding.RUN_END_ENCODED_INT32, new AtomicInteger());
        final Field union = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {0, 1})),
                List.of(reeString, new Field("d", FieldType.nullable(
                        new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null)));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(union), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column O: run-end encoding does not apply to a union branch");

        final Field reeValue = BarrageUtil.applyEncoding(WireType.of(String.class).toColumnField("value"),
                ColumnEncoding.RUN_END_ENCODED_INT32, new AtomicInteger());
        final Field entries = new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null), reeValue));
        final Field map = new Field("M", FieldType.nullable(new ArrowType.Map(false)), List.of(entries));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(map), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column M: run-end encoding does not apply to a union branch or a map key or "
                        + "value (value)");
    }

    @Test
    public void testMalformedNestedFieldsFailCompatibilityCheck() {
        // a map's entries struct without a value
        final Field keyOnly = new Field("M", FieldType.nullable(new ArrowType.Map(false)), List.of(
                new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                        new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null)))));
        // a map whose entries child holds a key and a value but is not a struct; the map writer writes a struct there
        final Field utf8Entries = new Field("N", FieldType.nullable(new ArrowType.Map(false)), List.of(
                new Field("entries", FieldType.notNullable(ArrowType.Utf8.INSTANCE), List.of(
                        new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("value", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)))));
        // a list without an element
        final Field noElement = new Field("A", FieldType.nullable(ArrowType.List.INSTANCE), List.of());
        // a run-end list element without a values child
        final Field noValues = new Field("SA", FieldType.nullable(ArrowType.List.INSTANCE), List.of(
                new Field("item", FieldType.notNullable(ArrowType.RunEndEncoded.INSTANCE), List.of(
                        new Field("run_ends", FieldType.notNullable(new ArrowType.Int(32, true)), null)))));
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.fromGenericType("M", Map.class),
                ColumnDefinition.fromGenericType("N", Map.class),
                ColumnDefinition.of("A", Type.intType().arrayType()),
                ColumnDefinition.fromGenericType("SA", String[].class));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(definition)
                .putField(keyOnly)
                .putField(utf8Entries)
                .putField(noElement)
                .putField(noValues), definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("4 problems")
                .hasMessageContaining("Column M: ")
                .hasMessageContaining("Column N: ")
                .hasMessageContaining("a map needs one entries struct holding exactly a key and a value")
                .hasMessageContaining("a list needs exactly one element child, not 0")
                .hasMessageContaining("a run-end field needs exactly a run_ends and a values child, not 1 children");
    }

    @Test
    public void testUnresolvableNestedShapeIsReportedWithOtherProblems() {
        // a union branch that is a list without an element fails in type resolution, before the list check
        final Field union = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {0, 1})),
                List.of(new Field("s", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("l", FieldType.nullable(ArrowType.List.INSTANCE), List.of())));
        // a run-end list element whose run_ends is not a signed integer
        final Field badRunEnds = new Field("SA", FieldType.nullable(ArrowType.List.INSTANCE), List.of(
                new Field("item", FieldType.notNullable(ArrowType.RunEndEncoded.INSTANCE), List.of(
                        new Field("run_ends", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("values", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)))));
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.fromGenericType("O", Object.class),
                ColumnDefinition.fromGenericType("SA", String[].class),
                ColumnDefinition.ofInt("I"));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(definition)
                .putField(union)
                .putField(badRunEnds)
                .putColumn("I", ArrowType.Utf8.INSTANCE), definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3 problems")
                .hasMessageContaining("Column O: the schema could not be checked")
                .hasMessageContaining("run_ends must be a signed 16, 32, or 64 bit integer")
                .hasMessageContaining("Column I");
    }

    @Test
    public void testTopLevelRunEndsMustBeASignedWideInteger() {
        // a top-level run-end field is decoded into the column's encoding, so the run_ends type is checked there: an
        // unchecked run_ends type used to be replaced by a signed 32 bit one without a word
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.ofInt("U"), ColumnDefinition.ofInt("N"), ColumnDefinition.ofInt("B"));
        final Schema schema = new Schema(List.of(
                topLevelRunEnd("U", ArrowType.Utf8.INSTANCE),
                topLevelRunEnd("N", new ArrowType.Int(32, false)),
                topLevelRunEnd("B", new ArrowType.Int(8, true))));
        assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(schema, definition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3 problems")
                .hasMessageContaining("run_ends must be a signed 16, 32, or 64 bit integer, not Utf8")
                .hasMessageContaining("run_ends must be a signed 16, 32, or 64 bit integer, not Int(32, false)")
                .hasMessageContaining("run_ends must be a signed 16, 32, or 64 bit integer, not Int(8, true)");
        for (final Field field : schema.getFields()) {
            assertThatThrownBy(() -> BarrageSchemaBuilder.from(new Schema(List.of(field))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Run-end encoded field " + field.getName() + ": run_ends must be a signed");
            assertThatThrownBy(() -> BarrageSchemaBuilder.from(definition).putField(field))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("run_ends must be a signed");
            assertThatThrownBy(() -> BarrageUtil.schemaColumnEncoding(new Schema(List.of(field)), field.getName()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("run_ends must be a signed");
        }
        // the writer sends plain run ends, so a dictionary-encoded run_ends child, at the top level or nested, fails
        final Field dictRunEnds = new Field("run_ends", new FieldType(false, new ArrowType.Int(32, true),
                new org.apache.arrow.vector.types.pojo.DictionaryEncoding(0, false, new ArrowType.Int(32, true))),
                null);
        final Field topLevelDictRunEnds = new Field("U", FieldType.nullable(ArrowType.RunEndEncoded.INSTANCE),
                List.of(dictRunEnds, new Field("values", FieldType.nullable(new ArrowType.Int(32, true)), null)));
        assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(new Schema(List.of(topLevelDictRunEnds)),
                TableDefinition.of(ColumnDefinition.ofInt("U"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("run_ends must not be dictionary encoded");
        final Field nestedDictRunEnds = new Field("SA", FieldType.nullable(ArrowType.List.INSTANCE), List.of(
                new Field("item", FieldType.notNullable(ArrowType.RunEndEncoded.INSTANCE), List.of(dictRunEnds,
                        new Field("values", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)))));
        final TableDefinition stringArrays = TableDefinition.of(ColumnDefinition.fromGenericType("SA", String[].class));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(stringArrays).putField(nestedDictRunEnds),
                stringArrays))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("run_ends must not be dictionary encoded");
        // every signed width Arrow allows passes
        for (final int bitWidth : new int[] {16, 32, 64}) {
            final Schema valid = new Schema(List.of(topLevelRunEnd("U", new ArrowType.Int(bitWidth, true))));
            assertThat(BarrageUtil.schemaColumnEncoding(valid, "U").orElseThrow().isRunEndEncoded()).isTrue();
            BarrageUtil.schemaCheckCompatibility(valid, TableDefinition.of(ColumnDefinition.ofInt("U")));
        }
    }

    /**
     * A dictionary on the run-end field itself, rather than on the {@code values} child, would make the column plain
     * indices into a dictionary of run-end encoded values. Deephaven reads a run-end column's dictionary from the
     * {@code values} child only, so the export used to drop such a dictionary without a word; every path now rejects
     * the field and says where the dictionary belongs.
     */
    @Test
    public void testDictionaryOnTheRunEndFieldIsRejected() {
        final DictionaryEncoding dictionary = new DictionaryEncoding(0, false, new ArrowType.Int(32, true));
        final Field runEnds = new Field("run_ends", FieldType.notNullable(new ArrowType.Int(32, true)), null);
        final Field values = new Field("values", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        final Field dictionaryValues =
                new Field("values", new FieldType(true, ArrowType.Utf8.INSTANCE, dictionary), null);
        final Table table = newTable(stringCol("S", "x", "x", "y"));
        for (final Field valuesChild : List.of(values, dictionaryValues)) {
            final Field field = new Field("S", new FieldType(false, ArrowType.RunEndEncoded.INSTANCE, dictionary),
                    List.of(runEnds, valuesChild));
            final Schema schema = new Schema(List.of(field));
            assertThatThrownBy(() -> BarrageUtil.schemaCheckCompatibility(schema, table))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("the dictionary must be on the values child");
            assertThatThrownBy(() -> BarrageSchemaBuilder.from(schema))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("the dictionary must be on the values child");
            assertThatThrownBy(() -> BarrageUtil.schemaColumnEncoding(schema, "S"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("the dictionary must be on the values child");
            // the export fails instead of sending the column without the dictionary
            assertThatThrownBy(() -> BarrageUtil.schemaFromTable(
                    table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("the dictionary must be on the values child");
        }

        // the dictionary on the values child is the run-end and dictionary encoding Deephaven sends
        final Schema valid = new Schema(List.of(new Field("S", FieldType.notNullable(ArrowType.RunEndEncoded.INSTANCE),
                List.of(runEnds, dictionaryValues))));
        BarrageUtil.schemaCheckCompatibility(valid, table);
        assertThat(BarrageUtil.schemaColumnEncoding(BarrageUtil.schemaFromTable(
                table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, valid))), "S"))
                .contains(ColumnEncoding.of(RunEndWidth.INT32, DictWidth.INT32));
    }

    private static Field topLevelRunEnd(final String name, final ArrowType runEndsType) {
        return new Field(name, FieldType.nullable(ArrowType.RunEndEncoded.INSTANCE), List.of(
                new Field("run_ends", FieldType.notNullable(runEndsType), null),
                new Field("values", FieldType.nullable(new ArrowType.Int(32, true)), null)));
    }

    @Test
    public void testRunEndFieldMergesParentAndValuesMetadata() {
        final Field values = new Field("values",
                new FieldType(true, MILLIS, null, Map.of("note", "x", "shared", "values")), null);
        final Field ree = new Field("T", new FieldType(false, ArrowType.RunEndEncoded.INSTANCE, null,
                Map.of(DH_TYPE, Instant.class.getName(), "shared", "parent")),
                List.of(new Field("run_ends", FieldType.notNullable(new ArrowType.Int(32, true)), null), values));
        // decodeField is what putField and from(Schema) run on each field
        final Field wire = BarrageUtil.decodeField(ree).logical;
        assertThat(wire.getType()).isEqualTo(MILLIS);
        assertThat(wire.getMetadata()).isEqualTo(Map.of(
                DH_TYPE, Instant.class.getName(), "note", "x", "shared", "values"));
    }

    @Test
    public void testUnionTypeIdsMustMatchBranches() {
        final Field union = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {0})),
                List.of(new Field("s", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("d", FieldType.nullable(
                                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null)));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(union), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a union needs one type id per branch, but has 1 type ids for 2 branches");
        // a union without type ids, which the builder never makes, gives the writer no id to send for a branch
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(unionWithTypeIds(null)),
                DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a union needs one type id per branch, but has none for 2 branches");
        // both branches would send type id 0, and a reader would read every row as the last branch
        assertUnionTypeIdsRejected(new int[] {0, 0}, "[0, 0]");
        // a type id is a signed byte on the wire
        assertUnionTypeIdsRejected(new int[] {0, 128}, "[0, 128]");
        assertUnionTypeIdsRejected(new int[] {-1, 0}, "[-1, 0]");
        // distinct ids in range, in any order, pass
        checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(unionWithTypeIds(new int[] {5, 2})), DEFINITION);
    }

    private static void assertUnionTypeIdsRejected(final int[] typeIds, final String shown) {
        assertThatThrownBy(
                () -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(unionWithTypeIds(typeIds)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a union needs distinct type ids from 0 to 127, not " + shown);
    }

    private static Field unionWithTypeIds(final int[] typeIds) {
        return new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, typeIds)),
                List.of(new Field("s", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("d", FieldType.nullable(
                                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null)));
    }

    @Test
    public void testUnionNeedsABranchForTheColumnType() {
        // every String value would miss the only branch
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("S", WireType.denseUnion(Double.class)), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column S")
                .hasMessageContaining("no branch accepts a java.lang.String value");
        // a branch for the column's own type, a supertype, or an interface the type may implement passes
        final TableDefinition numbers = TableDefinition.of(
                ColumnDefinition.fromGenericType("N", Number.class),
                ColumnDefinition.fromGenericType("C", CharSequence.class),
                ColumnDefinition.ofString("S"));
        checkBuilt(BarrageSchemaBuilder.from(numbers)
                .putColumn("N", WireType.denseUnion(Double.class, Long.class))
                .putColumn("C", WireType.denseUnion(String.class))
                .putColumn("S", WireType.denseUnion(Integer.class, String.class)), numbers);
    }

    @Test
    public void testEmptyUnionFailsCompatibilityCheck() {
        final Field union = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[0])),
                List.of());
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(union), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column O")
                .hasMessageContaining("a union needs at least one branch");
    }

    @Test
    public void testUnionWithTooManyBranchesFailsCompatibilityCheck() {
        final int[] typeIds = new int[Byte.MAX_VALUE + 1];
        final List<Field> branches = new java.util.ArrayList<>();
        for (int ii = 0; ii < typeIds.length; ++ii) {
            typeIds[ii] = ii;
            branches.add(new Field("b" + ii, FieldType.nullable(ArrowType.Utf8.INSTANCE), null));
        }
        final Field union = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense, typeIds)),
                branches);
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(union), DEFINITION))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a union holds at most 127 branches, not 128");
        // 127 branches still pass
        final Field fits = new Field("O", FieldType.nullable(new ArrowType.Union(UnionMode.Dense,
                java.util.Arrays.copyOf(typeIds, Byte.MAX_VALUE))), branches.subList(0, Byte.MAX_VALUE));
        checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putField(fits), DEFINITION);
    }

    @Test
    public void testDisabledToStringFallbackFailsCompatibilityCheck() throws ReflectiveOperationException {
        final TableDefinition uuids = TableDefinition.of(ColumnDefinition.fromGenericType("U", UUID.class));
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(uuids).putColumn("U", ArrowType.Utf8.INSTANCE);
        checkBuilt(builder, uuids);

        // the factory has no way to turn the fallback back on, so restore the shared instance's flag by reflection
        final java.lang.reflect.Field flag = DefaultChunkWriterFactory.class.getDeclaredField("toStringUnknownTypes");
        flag.setAccessible(true);
        final Object enabled = flag.get(DefaultChunkWriterFactory.INSTANCE);
        DefaultChunkWriterFactory.INSTANCE.disableToStringUnknownTypes();
        try {
            assertThatThrownBy(() -> checkBuilt(builder, uuids))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Column U");
        } finally {
            flag.set(DefaultChunkWriterFactory.INSTANCE, enabled);
        }
    }

    @Test
    public void testWritablePairingsPass() {
        final Schema built = checkBuilt(BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("L", MILLIS)
                .putColumn("T", MILLIS)
                .putColumn("I", new ArrowType.Int(64, true))
                .putColumn("O", ArrowType.Utf8.INSTANCE)
                .putColumn("M", WireType.map(String.class, String.class)), DEFINITION);
        assertThat(built.getFields()).hasSize(DEFINITION.numColumns());
        // an Object column can hold maps, which the map writer sends
        checkBuilt(BarrageSchemaBuilder.from(DEFINITION).putColumn("O", WireType.map(String.class, String.class)),
                DEFINITION);
    }

    /** A class with writers registered for complex wire types; see {@link #testRegisteredWriterOverridesShapeRules}. */
    private static final class RegisteredShape {
    }

    /** A class with no registered writer; see {@link #testRegisteredWriterOverridesShapeRules}. */
    private static final class UnregisteredShape {
    }

    /**
     * The writer factory picks a writer registered for a column's Java type and wire type before the built-in list,
     * map, union, and struct writers, so the compatibility check accepts a wire type the built-in shape rules would
     * reject when a writer is registered for the pair, and still rejects the same wire type for a class without one.
     */
    @Test
    public void testRegisteredWriterOverridesShapeRules() {
        // the check only builds the writer, so a writer that never writes a RegisteredShape value is enough here
        final DefaultChunkWriterFactory.ArrowTypeChunkWriterSupplier supplier =
                typeInfo -> new VarBinaryChunkWriter<RegisteredShape>(typeInfo.arrowField().isNullable(),
                        (out, item) -> {
                        });
        DefaultChunkWriterFactory.INSTANCE.register(ArrowType.ArrowTypeID.Struct, RegisteredShape.class, supplier);
        DefaultChunkWriterFactory.INSTANCE.register(ArrowType.ArrowTypeID.List, RegisteredShape.class, supplier);

        final Field struct = new Field("X", FieldType.nullable(ArrowType.Struct.INSTANCE),
                List.of(Field.nullable("a", ArrowType.Utf8.INSTANCE)));
        final Field list = new Field("Y", FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(Field.nullable("item", ArrowType.Utf8.INSTANCE)));
        final TableDefinition registered = TableDefinition.of(
                ColumnDefinition.fromGenericType("X", RegisteredShape.class),
                ColumnDefinition.fromGenericType("Y", RegisteredShape.class));
        checkBuilt(BarrageSchemaBuilder.empty().putField(struct).putField(list), registered);

        final TableDefinition unregistered = TableDefinition.of(
                ColumnDefinition.fromGenericType("X", UnregisteredShape.class),
                ColumnDefinition.fromGenericType("Y", UnregisteredShape.class));
        assertThatThrownBy(() -> checkBuilt(BarrageSchemaBuilder.empty().putField(struct).putField(list),
                unregistered))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("2 problems")
                .hasMessageContaining("Column X: the server cannot write")
                .hasMessageContaining("the server has no struct writer yet")
                .hasMessageContaining("Column Y: the server cannot write")
                .hasMessageContaining("a list needs an array or Vector column");
    }

    @Test
    public void testTopLevelExplicitPairingRejected() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("L", WireType.of(Instant.class, MILLIS)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("putField with deephaven:type");
    }

    @Test
    public void testTopLevelNameRejected() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(DEFINITION)
                .putColumn("S", WireType.of(String.class).withName("x")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("withName applies to union branches");
    }

    @Test
    public void testComplexArrowTypeNeedsWireType() {
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(DEFINITION).putColumn("M", new ArrowType.Map(false)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs children");
    }

    @Test
    public void testUnsignedDictionaryIndexRejected() {
        final Field unsigned = new Field("A", new FieldType(true, ArrowType.Utf8.INSTANCE,
                new DictionaryEncoding(0, false, new ArrowType.Int(8, false))), null);
        assertThatThrownBy(() -> BarrageSchemaBuilder.empty().putField(unsigned))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsigned dictionary index");
        assertThatThrownBy(() -> BarrageSchemaBuilder.from(new Schema(List.of(unsigned))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testBuildIsRepeatable() {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(DEFINITION)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32);
        assertThat(builder.build()).isEqualTo(builder.build());
    }

    @Test
    public void testBuiltSchemaExportsAsBuilt() {
        final Table table = emptyTable(10).update("S = `s` + (ii % 2)", "L = ii", "X = ii % 3 == 0 ? null : `x`");
        final Schema schema = BarrageSchemaBuilder.from(table)
                .putColumn("L", MILLIS)
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .build();
        final Schema exported = BarrageUtil.schemaFromTable(
                table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema)));
        assertThat(stripMetadata(exported)).isEqualTo(stripMetadata(schema));
        // untouched columns go out unencoded, and the long column keeps its reader-side type
        assertThat(exported.findField("X").getDictionary()).isNull();
        assertThat(exported.findField("L").getMetadata()).containsEntry(DH_TYPE, "long");
    }

    // endregion build

    // region helpers

    private static Field dictionaryField(final String name, final long id) {
        return new Field(name, new FieldType(true, ArrowType.Utf8.INSTANCE,
                new DictionaryEncoding(id, false, new ArrowType.Int(32, true))), null);
    }

    private static Map<String, ColumnEncoding> encodings(final Schema schema) {
        final Map<String, ColumnEncoding> encodings = new HashMap<>();
        for (final Field field : schema.getFields()) {
            final ColumnEncoding encoding = BarrageUtil.decodeField(field).encoding;
            if (encoding != null) {
                encodings.put(field.getName(), encoding);
            }
        }
        return encodings;
    }

    private static List<Field> stripMetadata(final Schema schema) {
        return schema.getFields().stream().map(BarrageSchemaBuilderTest::stripMetadata).collect(Collectors.toList());
    }

    private static Field stripMetadata(final Field field) {
        return new Field(field.getName(),
                new FieldType(field.isNullable(), field.getType(), field.getDictionary(), null),
                field.getChildren().stream().map(BarrageSchemaBuilderTest::stripMetadata).collect(Collectors.toList()));
    }

    // endregion helpers

    /**
     * Builds {@code builder}'s schema and checks the schema against {@code definition}, as a caller attaching the
     * schema to a table does.
     */
    private static Schema checkBuilt(final BarrageSchemaBuilder builder, final TableDefinition definition) {
        final Schema schema = builder.build();
        BarrageUtil.schemaCheckCompatibility(schema, definition);
        return schema;
    }

    private static Schema checkBuilt(final BarrageSchemaBuilder builder, final Table table) {
        final Schema schema = builder.build();
        BarrageUtil.schemaCheckCompatibility(schema, table);
        return schema;
    }
}
