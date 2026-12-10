//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.Test;

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Each {@link WireType} factory must produce the field that {@code docs/groovy/how-to-guides/data-import-export/
 * barrage-schema.md} builds by hand; the expected fields below are those snippets, ported to Java.
 */
public class WireTypeTest {

    private static final String DH_TYPE = BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG;
    private static final ArrowType DOUBLE = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);

    // region the docs' hand-built fields

    @Test
    public void testDocsUnionOfStringAndDouble() {
        final Field stringType = new Field("str_val", new FieldType(true, ArrowType.Utf8.INSTANCE, null), null);
        final Field doubleType = new Field("double_val", new FieldType(true, DOUBLE, null), null);
        final Field expected = new Field("Value",
                new FieldType(true, new ArrowType.Union(UnionMode.Dense, new int[] {0, 1}), null),
                List.of(stringType, doubleType));

        final WireType wireType = WireType.denseUnion(
                WireType.of(String.class).withName("str_val"),
                WireType.of(Double.class).withName("double_val"));

        assertThat(wireType.toColumnField("Value")).isEqualTo(expected);
    }

    @Test
    public void testDocsMapOfStringToString() {
        final Field keyField = new Field("key", new FieldType(false, ArrowType.Utf8.INSTANCE, null), null);
        final Field valueField = new Field("value", new FieldType(true, ArrowType.Utf8.INSTANCE, null), null);
        final Field entries = new Field("entries", new FieldType(false, new ArrowType.Struct(), null),
                List.of(keyField, valueField));
        final Field expected = new Field("Map", new FieldType(true, new ArrowType.Map(false), null),
                List.of(entries));

        assertThat(WireType.map(String.class, String.class).toColumnField("Map")).isEqualTo(expected);
    }

    @Test
    public void testDocsMapOfStringToInteger() {
        final Field value = WireType.map(String.class, Integer.class).toColumnField("Map")
                .getChildren().get(0).getChildren().get(1);
        assertThat(value).isEqualTo(
                new Field("value", new FieldType(true, new ArrowType.Int(32, true), null), null));
    }

    @Test
    public void testDocsMapOfStringToUnion() {
        final Field stringType = new Field("str_val", new FieldType(true, ArrowType.Utf8.INSTANCE, null), null);
        final Field doubleType = new Field("double_val", new FieldType(true, DOUBLE, null), null);
        final Field longType = new Field("long_val", new FieldType(true, new ArrowType.Int(64, true), null), null);
        final Field intType = new Field("int_val", new FieldType(true, new ArrowType.Int(32, true), null), null);
        final Field unionValueField = new Field("value",
                new FieldType(true, new ArrowType.Union(UnionMode.Dense, new int[] {0, 1, 2, 3}), null),
                List.of(stringType, doubleType, longType, intType));
        final Field keyField = new Field("key", new FieldType(false, ArrowType.Utf8.INSTANCE, null), null);
        final Field entries = new Field("entries", new FieldType(false, new ArrowType.Struct(), null),
                List.of(keyField, unionValueField));
        final Field expected = new Field("Map", new FieldType(true, new ArrowType.Map(false), null),
                List.of(entries));

        final WireType wireType = WireType.map(
                WireType.of(String.class),
                WireType.denseUnion(
                        WireType.of(String.class).withName("str_val"),
                        WireType.of(Double.class).withName("double_val"),
                        WireType.of(Long.class).withName("long_val"),
                        WireType.of(Integer.class).withName("int_val")));

        assertThat(wireType.toColumnField("Map")).isEqualTo(expected);
    }

    // endregion the docs' hand-built fields

    // region unions

    @Test
    public void testGeneratedBranchNames() {
        final Field field = WireType.denseUnion(String.class, Double.class, int.class).toColumnField("U");
        assertThat(field.getChildren()).extracting(Field::getName).containsExactly("utf8", "float64", "int32");
    }

    @Test
    public void testGeneratedBranchNamesAreUnique() {
        final Field field = WireType.denseUnion(
                WireType.of(Long.class, new ArrowType.Int(32, true)),
                WireType.of(Integer.class)).toColumnField("U");
        assertThat(field.getChildren()).extracting(Field::getName).containsExactly("int32", "int32_1");
    }

    @Test
    public void testSparseUnion() {
        final Field field = WireType.sparseUnion(String.class, Double.class).toColumnField("U");
        assertThat(((ArrowType.Union) field.getType()).getMode()).isEqualTo(UnionMode.Sparse);
        assertThat(((ArrowType.Union) field.getType()).getTypeIds()).containsExactly(0, 1);
    }

    @Test
    public void testBranchWithDefaultClassHasNoTypeMetadata() {
        final Field field = WireType.denseUnion(String.class, Double.class, Character.class).toColumnField("U");
        assertThat(field.getChildren()).allSatisfy(child -> assertThat(child.getMetadata()).isEmpty());
    }

    @Test
    public void testBranchWithNonDefaultClassHasTypeMetadata() {
        final Field field = WireType.denseUnion(ZonedDateTime.class, UUID.class).toColumnField("U");
        assertThat(field.getChildren().get(0).getMetadata())
                .isEqualTo(Map.of(DH_TYPE, ZonedDateTime.class.getCanonicalName()));
        // a class with no specific mapping is sent as Utf8, and needs the tag to keep the class
        assertThat(field.getChildren().get(1).getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
        assertThat(field.getChildren().get(1).getMetadata()).isEqualTo(Map.of(DH_TYPE, UUID.class.getCanonicalName()));
    }

    @Test
    public void testExplicitPairingAlwaysHasTypeMetadata() {
        final ArrowType millis = new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC");
        final Field field = WireType.denseUnion(
                WireType.of(java.time.Instant.class, millis),
                WireType.of(String.class)).toColumnField("U");
        assertThat(field.getChildren().get(0).getType()).isEqualTo(millis);
        assertThat(field.getChildren().get(0).getMetadata())
                .isEqualTo(Map.of(DH_TYPE, java.time.Instant.class.getCanonicalName()));
    }

    @Test
    public void testUnionNeedsABranch() {
        assertThatThrownBy(() -> WireType.denseUnion(new Class<?>[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one branch");
    }

    @Test
    public void testUnreachableBranchRejected() {
        assertThatThrownBy(() -> WireType.denseUnion(Number.class, Double.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("branch 1 (java.lang.Double) can never be chosen");
        assertThatThrownBy(() -> WireType.denseUnion(Object.class, String.class))
                .isInstanceOf(IllegalArgumentException.class);
        // boxed and primitive forms are the same branch
        assertThatThrownBy(() -> WireType.denseUnion(double.class, Double.class))
                .isInstanceOf(IllegalArgumentException.class);
        // the narrower class first is fine
        assertThat(WireType.denseUnion(Double.class, Number.class).toColumnField("U").getChildren()).hasSize(2);
    }

    @Test
    public void testDuplicateBranchNamesRejected() {
        assertThatThrownBy(() -> WireType.denseUnion(
                WireType.of(String.class).withName("v"),
                WireType.of(Double.class).withName("v")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("named v");
    }

    // endregion unions

    // region maps

    @Test
    public void testSortedKeys() {
        final Field field = WireType.map(String.class, String.class).withSortedKeys().toColumnField("M");
        assertThat(field.getType()).isEqualTo(new ArrowType.Map(true));
    }

    @Test
    public void testMapChildTypeMetadata() {
        final Field entries = WireType.map(String.class, ZonedDateTime.class).toColumnField("M").getChildren().get(0);
        assertThat(entries.getChildren().get(0).getMetadata()).isEmpty();
        assertThat(entries.getChildren().get(1).getMetadata())
                .isEqualTo(Map.of(DH_TYPE, ZonedDateTime.class.getCanonicalName()));
    }

    @Test
    public void testNamedMapChildRejected() {
        assertThatThrownBy(() -> WireType.map(WireType.of(String.class).withName("k"), WireType.of(String.class)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fixed Arrow names");
    }

    @Test
    public void testSortedKeysOnlyForMaps() {
        assertThatThrownBy(() -> WireType.of(String.class).withSortedKeys())
                .isInstanceOf(IllegalStateException.class);
    }

    // endregion maps

    // region leaves

    @Test
    public void testTopLevelFieldHasNoMetadata() {
        assertThat(WireType.of(ZonedDateTime.class).toColumnField("Z").getMetadata()).isEmpty();
        assertThat(WireType.of(String.class).toColumnField("S"))
                .isEqualTo(new Field("S", new FieldType(true, ArrowType.Utf8.INSTANCE, null), null));
    }

    @Test
    public void testClassDefaultMatchesExport() {
        assertThat(WireType.of(int[].class).toColumnField("A")).isEqualTo(
                BarrageUtil.defaultField("A", int[].class, int.class, Map.of()));
        assertThat(WireType.of(java.time.Instant.class).toColumnField("I").getType())
                .isEqualTo(BarrageUtil.NANO_SINCE_EPOCH_TYPE);
    }

    @Test
    public void testComplexArrowTypeRejected() {
        assertThatThrownBy(() -> WireType.of(new ArrowType.List()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs children");
        assertThatThrownBy(() -> WireType.of(String.class, new ArrowType.Map(false)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WireType.of(ArrowType.RunEndEncoded.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("putEncoding");
    }

    @Test
    public void testOfFieldKeepsChildrenAndDropsOwnMetadata() {
        final Field union = WireType.denseUnion(ZonedDateTime.class, String.class).toColumnField("U");
        final Field withMetadata = new Field("Other",
                new FieldType(false, union.getType(), null, Map.of("k", "v")), union.getChildren());
        assertThat(WireType.of(withMetadata).toColumnField("U")).isEqualTo(union);
    }

    @Test
    public void testOfFieldRejectsEncodedField() {
        final Field ree = BarrageUtil.applyEncoding(WireType.of(String.class).toColumnField("S"),
                io.deephaven.extensions.barrage.ColumnEncoding.RUN_END_ENCODED_INT32,
                new java.util.concurrent.atomic.AtomicInteger());
        assertThatThrownBy(() -> WireType.of(ree))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("putField");
    }

    // endregion leaves
}
