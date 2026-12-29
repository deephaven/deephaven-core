//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.common.io.LittleEndianDataInputStream;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.extensions.barrage.chunk.ChunkWriter;
import io.deephaven.extensions.barrage.chunk.DefaultChunkReaderFactory;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.DictionaryReaderRegistry;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistry;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistryImpl;
import io.deephaven.proto.flight.util.SchemaHelper;
import io.deephaven.vector.LongVector;
import io.deephaven.vector.LongVectorDirect;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.IntFunction;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes and reads back columns whose fields come from {@link WireType} and {@link BarrageUtil#applyEncoding}, through
 * the server's chunk writers and the client's chunk readers. The run-end encoded cases are the support matrix behind
 * {@link BarrageSchemaBuilder#build()}: run-end encoding round-trips over a union, a map, an array, and a vector, so
 * the builder accepts each of those pairings. Dictionary encoding over a list, a union, or a map is rejected by the
 * builder without a round trip here.
 */
public class BarrageSchemaBuilderRoundTripTest extends RefreshingTableTestCase {

    private static final int NUM_ROWS = 133;
    private static final BarrageSubscriptionOptions OPTIONS = BarrageSubscriptionOptions.builder().build();

    private static final IntFunction<Object> UNION_VALUES = ii -> {
        if (ii % 11 == 0) {
            return null;
        }
        // runs of five equal values, alternating type
        final int run = ii / 5;
        return run % 2 == 0 ? (Object) ("s" + run) : (Object) (double) run;
    };

    private static final IntFunction<Object> MAP_VALUES = ii -> {
        if (ii % 13 == 0) {
            return null;
        }
        final int run = ii / 4;
        final Map<String, String> map = new LinkedHashMap<>();
        for (int jj = 0; jj <= run % 3; ++jj) {
            map.put("k" + jj, "v" + run);
        }
        return map;
    };

    @Test
    public void testDenseUnion() throws IOException {
        roundTrip(WireType.denseUnion(String.class, Double.class).toColumnField("col"), null,
                Object.class, null, UNION_VALUES, Objects::equals);
    }

    @Test
    public void testSparseUnion() throws IOException {
        roundTrip(WireType.sparseUnion(String.class, Double.class).toColumnField("col"), null,
                Object.class, null, UNION_VALUES, Objects::equals);
    }

    @Test
    public void testUnionWithBooleanBranch() throws IOException {
        roundTrip(WireType.denseUnion(String.class, Boolean.class).toColumnField("col"), null, Object.class, null,
                ii -> ii % 13 == 0 ? null : ii % 2 == 0 ? (Object) ("s" + ii) : (Object) (ii % 3 == 0),
                Objects::equals);
    }

    @Test
    public void testUnionWithOutOfOrderTypeIds() throws IOException {
        // type ids need not be 0 through n - 1: each branch sends the id the union declares for that branch
        final Field union = new Field("col",
                FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {5, 2})),
                List.of(new Field("s", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
                        new Field("d", FieldType.nullable(
                                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null)));
        roundTrip(union, null, Object.class, null, UNION_VALUES, Objects::equals);
    }

    @Test
    public void testMapOfStrings() throws IOException {
        roundTrip(WireType.map(String.class, String.class).toColumnField("col"), null,
                Map.class, null, MAP_VALUES, Objects::equals);
    }

    @Test
    public void testMapOfBooleans() throws IOException {
        final IntFunction<Object> values = ii -> {
            if (ii % 13 == 0) {
                return null;
            }
            final Map<String, Object> map = new LinkedHashMap<>();
            map.put("t", true);
            map.put("f", false);
            map.put("n", null);
            map.put("p", ii % 2 == 0);
            return map;
        };
        roundTrip(WireType.map(String.class, Boolean.class).toColumnField("col"), null,
                Map.class, null, values, Objects::equals);
    }

    @Test
    public void testMapWithBooleanKeys() throws IOException {
        roundTrip(WireType.map(Boolean.class, String.class).toColumnField("col"), null, Map.class, null,
                ii -> ii % 13 == 0 ? null : Map.of(true, "t" + ii, false, "f" + ii), Objects::equals);
    }

    @Test
    public void testMapOfDictionaryEncodedBooleans() throws IOException {
        // a dictionary-encoded Bool key or value is read by a dictionary reader, not the plain Boolean reader
        final IntFunction<Object> values = ii -> {
            if (ii % 13 == 0) {
                return null;
            }
            final Map<Boolean, Object> map = new LinkedHashMap<>();
            map.put(true, ii % 2 == 0);
            map.put(false, ii % 3 == 0 ? null : Boolean.TRUE);
            return map;
        };
        final Field map = WireType.map(Boolean.class, Boolean.class).toColumnField("col");
        final Field entries = map.getChildren().get(0);
        final Field encodedMap = new Field(map.getName(), map.getFieldType(), List.of(new Field(entries.getName(),
                entries.getFieldType(), List.of(
                        withDictionary(entries.getChildren().get(0), 0),
                        withDictionary(entries.getChildren().get(1), 1)))));
        roundTrip(encodedMap, null, Map.class, null, values, Objects::equals);
    }

    @Test
    public void testUnionWithDictionaryEncodedBooleanBranch() throws IOException {
        final Field union = WireType.denseUnion(String.class, Boolean.class).toColumnField("col");
        final Field encodedUnion = new Field(union.getName(), union.getFieldType(),
                List.of(union.getChildren().get(0), withDictionary(union.getChildren().get(1), 0)));
        roundTrip(encodedUnion, null, Object.class, null,
                ii -> ii % 13 == 0 ? null : ii % 2 == 0 ? (Object) ("s" + ii) : (Object) (ii % 3 == 0),
                Objects::equals);
    }

    private static Field withDictionary(final Field field, final long dictId) {
        return new Field(field.getName(), new FieldType(field.isNullable(), field.getType(),
                new DictionaryEncoding(dictId, false, new ArrowType.Int(32, true)), field.getMetadata()),
                field.getChildren());
    }

    @Test
    public void testMapOfInstants() throws IOException {
        roundTrip(WireType.map(String.class, java.time.Instant.class).toColumnField("col"), null, Map.class, null,
                ii -> ii % 13 == 0 ? null : Map.of("a", java.time.Instant.ofEpochSecond(ii)), Objects::equals);
    }

    @Test
    public void testMapOfUnion() throws IOException {
        final IntFunction<Object> values = ii -> {
            if (ii % 13 == 0) {
                return null;
            }
            final Map<String, Object> map = new LinkedHashMap<>();
            map.put("s", "v" + ii);
            map.put("d", (double) ii);
            map.put("n", null);
            return map;
        };
        roundTrip(WireType.map(WireType.of(String.class), WireType.denseUnion(String.class, Double.class))
                .toColumnField("col"), null, Map.class, null, values, Objects::equals);
    }

    @Test
    public void testRunEndEncodedStringArray() throws IOException {
        final IntFunction<Object> values = ii -> ii % 17 == 0 ? null : new String[] {"a" + ii / 5, "b"};
        roundTrip(WireType.of(String[].class).toColumnField("col"), ColumnEncoding.RUN_END_ENCODED_INT32,
                String[].class, String.class, values,
                (expected, actual) -> Arrays.equals((Object[]) expected, (Object[]) actual));
    }

    @Test
    public void testRunEndEncodedLongVector() throws IOException {
        final IntFunction<Object> values = ii -> ii % 17 == 0 ? null : new LongVectorDirect(ii / 5, 7L);
        roundTrip(WireType.of(LongVector.class).toColumnField("col"), ColumnEncoding.RUN_END_ENCODED_INT32,
                LongVector.class, long.class, values, Objects::equals);
    }

    @Test
    public void testRunEndEncodedUnion() throws IOException {
        roundTrip(WireType.denseUnion(String.class, Double.class).toColumnField("col"),
                ColumnEncoding.RUN_END_ENCODED_INT32, Object.class, null, UNION_VALUES, Objects::equals);
    }

    @Test
    public void testRunEndEncodedMap() throws IOException {
        roundTrip(WireType.map(String.class, String.class).toColumnField("col"),
                ColumnEncoding.RUN_END_ENCODED_INT32, Map.class, null, MAP_VALUES, Objects::equals);
    }

    @Test
    public void testRunEndEncodedListElements() throws IOException {
        // run-end encoding below the top level: a String[] column as List<RunEndEncoded<Int32, Utf8>>
        final Field element = BarrageUtil.applyEncoding(WireType.of(String.class).toColumnField(""),
                ColumnEncoding.RUN_END_ENCODED_INT32, new AtomicInteger());
        final Field list = new Field("col", FieldType.nullable(new ArrowType.List()), List.of(element));
        final IntFunction<Object> values = ii -> ii % 17 == 0 ? null : new String[] {"a", "a", "a" + ii / 5, null, "b"};
        roundTrip(list, null, String[].class, String.class, values,
                (expected, actual) -> Arrays.equals((Object[]) expected, (Object[]) actual));
    }

    @Test
    public void testUnionWithListBranch() throws IOException {
        roundTrip(WireType.denseUnion(WireType.of(String.class), WireType.of(long[].class)).toColumnField("col"),
                null, Object.class, null,
                ii -> ii % 7 == 0 ? null : ii % 2 == 0 ? (Object) ("s" + ii) : (Object) new long[] {ii, ii + 1},
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testUnionWithMapBranch() throws IOException {
        roundTrip(WireType.denseUnion(WireType.of(String.class), WireType.map(String.class, String.class))
                .toColumnField("col"), null, Object.class, null,
                ii -> ii % 7 == 0 ? null : ii % 2 == 0 ? (Object) ("s" + ii) : (Object) Map.of("k", "v" + ii),
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testMapOfLists() throws IOException {
        roundTrip(WireType.map(WireType.of(String.class), WireType.of(long[].class)).toColumnField("col"),
                null, Map.class, null,
                ii -> ii % 7 == 0 ? null : Map.of("a", new long[] {ii}, "b", new long[] {1, 2, ii}),
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testMapOfMaps() throws IOException {
        roundTrip(WireType.map(WireType.of(String.class), WireType.map(String.class, String.class))
                .toColumnField("col"), null, Map.class, null,
                ii -> ii % 7 == 0 ? null : Map.of("a", Map.of("x", "v" + ii)),
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testNestedStringArrays() throws IOException {
        roundTrip(WireType.of(String[][].class).toColumnField("col"), null, String[][].class, String[].class,
                ii -> ii % 7 == 0 ? null : new String[][] {{"a" + ii, null}, null, {}},
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testRunEndEncodedUnionWithListBranch() throws IOException {
        roundTrip(WireType.denseUnion(WireType.of(String.class), WireType.of(long[].class)).toColumnField("col"),
                ColumnEncoding.RUN_END_ENCODED_INT32, Object.class, null,
                ii -> ii % 7 == 0 ? null : (ii / 4) % 2 == 0 ? (Object) ("s" + ii / 4) : (Object) new long[] {ii / 4},
                BarrageSchemaBuilderRoundTripTest::deepEqual);
    }

    @Test
    public void testBuilderAcceptsRunEndEncodedUnionAndMap() {
        final Schema schema = new Schema(List.of(
                WireType.denseUnion(String.class, Double.class).toColumnField("U"),
                WireType.map(String.class, String.class).toColumnField("M")));
        final Schema built = BarrageSchemaBuilder.from(schema)
                .putEncoding("U", ColumnEncoding.RUN_END_ENCODED_INT32)
                .putEncoding("M", ColumnEncoding.RUN_END_ENCODED_INT16)
                .build();
        assertThat(built.getFields()).allSatisfy(field -> assertThat(field.getType().getTypeID())
                .isEqualTo(org.apache.arrow.vector.types.pojo.ArrowType.ArrowTypeID.RunEndEncoded));
    }

    /**
     * Writes {@code NUM_ROWS} values of {@code type} as {@code logical} with {@code encoding} applied, reads the bytes
     * back, and compares each value.
     */
    private static void roundTrip(
            final Field logical,
            final ColumnEncoding encoding,
            final Class<?> type,
            final Class<?> componentType,
            final IntFunction<Object> valueAt,
            final BiPredicate<Object, Object> equal) throws IOException {
        final Field field = encoding == null
                ? logical
                : BarrageUtil.applyEncoding(logical, encoding, new AtomicInteger());
        final org.apache.arrow.flatbuf.Field flatbufField = SchemaHelper.flatbufSchema(
                ByteBuffer.wrap(new Schema(List.of(field)).serializeAsMessage())).fields(0);

        final WritableObjectChunk<Object, Values> source = WritableObjectChunk.makeWritableChunk(NUM_ROWS);
        for (int ii = 0; ii < NUM_ROWS; ++ii) {
            source.set(ii, valueAt.apply(ii));
        }

        final ChunkWriter<Chunk<Values>> writer = DefaultChunkWriterFactory.INSTANCE
                .newWriter(BarrageTypeInfo.make(type, componentType, flatbufField));
        // The writer's context owns the chunk it writes and closes the chunk with the context.
        final WritableObjectChunk<Object, Values> data = WritableObjectChunk.makeWritableChunk(NUM_ROWS);
        data.copyFromChunk(source, 0, 0, NUM_ROWS);
        // a nested dictionary's values travel in a DictionaryBatch; hand them from the writer to the reader directly
        final DictionaryWriterRegistry writerRegistry = new DictionaryWriterRegistryImpl();
        try (final ExposedByteArrayOutputStream baos = new ExposedByteArrayOutputStream();
                final DictionaryReaderRegistry readerRegistry = new DictionaryReaderRegistry()) {
            final List<ChunkWriter.FieldNodeInfo> fieldNodes = new ArrayList<>();
            final LongStream.Builder buffers = LongStream.builder();
            try (final ChunkWriter.Context context = writer.makeContext(data, 0);
                    final ChunkWriter.DrainableColumn column =
                            writer.getInputStream(context, null, OPTIONS, writerRegistry)) {
                column.visitFieldNodes((numElements, nullCount) -> fieldNodes
                        .add(new ChunkWriter.FieldNodeInfo(numElements, nullCount)));
                column.visitBuffers(buffers::add);
                column.drainTo(baos);
            }
            for (final DictionaryWriterRegistry.Entry entry : writerRegistry.entries()) {
                try (final WritableChunk<Values> dictionaryValues = entry.state.buildDeltaChunk()) {
                    readerRegistry.update(entry.state.getDictId(), dictionaryValues, false);
                }
            }

            final DataInput input = new LittleEndianDataInputStream(
                    new ByteArrayInputStream(baos.peekBuffer(), 0, baos.size()));
            try (final WritableChunk<Values> read = DefaultChunkReaderFactory.INSTANCE
                    .newReader(BarrageTypeInfo.make(type, componentType, flatbufField), OPTIONS, readerRegistry,
                            null)
                    .readChunk(fieldNodes.iterator(), Arrays.stream(buffers.build().toArray()).iterator(), input,
                            null, 0, NUM_ROWS)) {
                assertThat(read.size()).isEqualTo(NUM_ROWS);
                final WritableObjectChunk<Object, Values> readObjects = read.asWritableObjectChunk();
                for (int ii = 0; ii < NUM_ROWS; ++ii) {
                    final Object expected = source.get(ii);
                    final Object actual = readObjects.get(ii);
                    assertThat(expected == null ? actual == null : equal.test(expected, actual))
                            .as("row %d: expected %s, read %s", ii, expected, actual)
                            .isTrue();
                }
            }
        } finally {
            source.close();
        }
    }

    /** Equality through arrays and map values, for nested values a reader returns as new arrays and maps. */
    private static boolean deepEqual(final Object expected, final Object actual) {
        if (expected instanceof Map && actual instanceof Map) {
            final Map<?, ?> expectedMap = (Map<?, ?>) expected;
            final Map<?, ?> actualMap = (Map<?, ?>) actual;
            return expectedMap.size() == actualMap.size() && expectedMap.entrySet().stream()
                    .allMatch(entry -> actualMap.containsKey(entry.getKey())
                            && deepEqual(entry.getValue(), actualMap.get(entry.getKey())));
        }
        return Objects.deepEquals(expected, actual);
    }
}
