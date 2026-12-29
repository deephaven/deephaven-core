//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import com.google.common.io.LittleEndianDataInputStream;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.pools.ChunkPoolReleaseTracking;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.array.IntArrayExpansionKernel;
import org.assertj.core.api.AbstractThrowableAssert;
import org.assertj.core.api.ThrowableAssert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.deephaven.util.QueryConstants.NULL_BYTE;
import static io.deephaven.util.QueryConstants.NULL_INT;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Hands chunk readers field nodes and buffers whose declared counts, lengths and offsets the buffers cannot satisfy,
 * and checks that each reader rejects them with {@link InvalidWireDataException} before allocating anything sized by
 * the declarations.
 */
public class MalformedChunkTest {

    private static final BarrageOptions OPTIONS = BarrageSubscriptionOptions.builder().build();

    /** A count large enough that allocating for it would exhaust the test heap. */
    private static final int HUGE = 1 << 30;

    private static ChunkWriter.FieldNodeInfo node(final int numElements) {
        return new ChunkWriter.FieldNodeInfo(numElements, 0);
    }

    private static DataInput bodyOf(final int numBytes) {
        return new LittleEndianDataInputStream(new ByteArrayInputStream(new byte[numBytes]));
    }

    private static <T extends WritableChunk<Values>> T read(
            final ChunkReader<T> reader,
            final List<ChunkWriter.FieldNodeInfo> nodes,
            final long[] bufferLengths,
            final DataInput body,
            final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows) throws IOException {
        return reader.readChunk(nodes.iterator(), LongStream.of(bufferLengths).iterator(), body, outChunk, outOffset,
                totalRows);
    }

    private static <T extends WritableChunk<Values>> T read(
            final ChunkReader<T> reader,
            final List<ChunkWriter.FieldNodeInfo> nodes,
            final long... bufferLengths) throws IOException {
        // the body backs the declared buffers only up to a modest size; a reader that checks before it reads never
        // reaches the end of a short body
        final long bodyLength = Math.min(Arrays.stream(bufferLengths).sum(), 1 << 16);
        return read(reader, nodes, bufferLengths, bodyOf((int) bodyLength), null, 0, 0);
    }

    /**
     * Asserts that {@code read} rejects its message, and that every pooled chunk the reader took meanwhile was given
     * back: a rejected column returns no chunk for the caller to release.
     */
    private static AbstractThrowableAssert<?, ? extends Throwable> assertRejectedReleasingChunks(
            final ThrowableAssert.ThrowingCallable read) {
        ChunkPoolReleaseTracking.enableStrict();
        try {
            return assertThatThrownBy(read).isInstanceOf(InvalidWireDataException.class);
        } finally {
            ChunkPoolReleaseTracking.checkAndDisable();
        }
    }

    // region Declared sizes: declared counts must not size an allocation until the buffers are known to hold them

    @Test
    public void fieldNodeRejectsNegativeCounts() {
        assertThatThrownBy(() -> WireValidation.checkFieldNode(-1, 0))
                .isInstanceOf(InvalidWireDataException.class);
        assertThatThrownBy(() -> WireValidation.checkFieldNode(1L << 31, 0))
                .isInstanceOf(InvalidWireDataException.class);
        assertThatThrownBy(() -> WireValidation.checkFieldNode(1, -1))
                .isInstanceOf(InvalidWireDataException.class);
        assertThat(WireValidation.checkFieldNode(5, 2)).isEqualTo(5);
    }

    @Test
    public void primitiveReadersRejectElementsThePayloadCannotHold() {
        final List<ChunkReader<?>> readers = List.of(
                new CharChunkReader(OPTIONS),
                new ByteChunkReader(OPTIONS),
                new ShortChunkReader(OPTIONS),
                new IntChunkReader(OPTIONS),
                new LongChunkReader(OPTIONS),
                new FloatChunkReader(OPTIONS),
                new DoubleChunkReader(OPTIONS));
        for (final ChunkReader<?> reader : readers) {
            assertThatThrownBy(() -> read(reader, List.of(node(HUGE)), 0, 8))
                    .as(reader.getClass().getSimpleName())
                    .isInstanceOf(InvalidWireDataException.class)
                    .hasMessageContaining("payload buffer holds 8 bytes");
        }
    }

    @Test
    public void fixedWidthReaderRejectsElementsThePayloadCannotHold() {
        final FixedWidthChunkReader<Long> reader = new FixedWidthChunkReader<>(8, false, OPTIONS, DataInput::readLong);
        assertThatThrownBy(() -> read(reader, List.of(node(HUGE)), 0, 8))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void booleanReaderRejectsElementsThePayloadCannotHold() {
        assertThatThrownBy(() -> read(new BooleanChunkReader(), List.of(node(HUGE)), 0, 8))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void varBinaryReaderRejectsElementsTheOffsetsCannotHold() {
        final VarBinaryChunkReader<String> reader = new VarBinaryChunkReader<>(
                (buf, offset, length) -> new String(buf, offset, length, StandardCharsets.UTF_8));
        assertThatThrownBy(() -> read(reader, List.of(node(HUGE)), 0, 8, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("offsets buffer holds 8 bytes");
    }

    @Test
    public void listReaderRejectsElementsTheOffsetsCannotHold() {
        final ListChunkReader<int[]> variable = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(variable, List.of(node(HUGE), node(0)), 0, 8, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("offsets buffer holds 8 bytes");

        final ListChunkReader<int[]> view = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(view, List.of(node(HUGE), node(0)), 0, (long) HUGE * 4, 8, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("sizes buffer holds 8 bytes");
    }

    @Test
    public void offsetReadersRejectAnElementCountThatOverflowsTheOffsetCount() {
        // Integer.MAX_VALUE elements need Integer.MAX_VALUE + 1 offsets; an int count would wrap negative and let an
        // empty offsets buffer pass
        final ListChunkReader<int[]> list = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(list, List.of(node(Integer.MAX_VALUE), node(0)), 0, 0, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("offsets buffer holds 0 bytes");

        final MapChunkReader<Object> map =
                new MapChunkReader<>(new IntChunkReader(OPTIONS), new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(map, List.of(node(Integer.MAX_VALUE), node(0)), 0, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("offsets buffer holds 0 bytes");
    }

    // endregion Declared sizes

    // region Uncovered rows: rows the wire data does not cover must not expose a pooled chunk's earlier contents

    private static DataInput intsOf(final int... values) {
        final byte[] bytes = new byte[values.length * Integer.BYTES];
        for (int ii = 0; ii < values.length; ++ii) {
            for (int bb = 0; bb < Integer.BYTES; ++bb) {
                bytes[ii * Integer.BYTES + bb] = (byte) (values[ii] >>> (8 * bb));
            }
        }
        return new LittleEndianDataInputStream(new ByteArrayInputStream(bytes));
    }

    /** Returns a chunk of {@code size} to the pool with every row set to {@code value}. */
    private static void poisonPool(final int size, final int value) {
        try (final WritableIntChunk<Values> dirty = WritableIntChunk.makeWritableChunk(size)) {
            dirty.fillWithValue(0, size, value);
        }
    }

    @Test
    public void rowsPastTheWireDataAreNullInANewChunk() throws IOException {
        poisonPool(8, 42);
        try (final WritableIntChunk<Values> chunk = read(new IntChunkReader(OPTIONS), List.of(node(2)),
                new long[] {0, 8}, intsOf(1, 2), null, 0, 8)) {
            assertThat(chunk.size()).isEqualTo(8);
            assertThat(chunk.get(0)).isEqualTo(1);
            assertThat(chunk.get(1)).isEqualTo(2);
            for (int ii = 2; ii < 8; ++ii) {
                assertThat(chunk.get(ii)).as("row " + ii).isEqualTo(NULL_INT);
            }
        }
    }

    @Test
    public void rowsOfAnEmptyColumnAreNullInTheCallersChunk() throws IOException {
        // the writer sends an empty column for a column the view leaves out; the reader appends the batch's rows
        try (final WritableIntChunk<Values> out = WritableIntChunk.makeWritableChunk(10)) {
            out.fillWithValue(0, 10, 42);
            out.setSize(3);
            read(new IntChunkReader(OPTIONS), List.of(node(0)), new long[] {0, 0}, bodyOf(0), out, 3, 4);
            assertThat(out.size()).isEqualTo(7);
            for (int ii = 0; ii < 3; ++ii) {
                assertThat(out.get(ii)).as("row " + ii).isEqualTo(42);
            }
            for (int ii = 3; ii < 7; ++ii) {
                assertThat(out.get(ii)).as("row " + ii).isEqualTo(NULL_INT);
            }
        }
    }

    @Test
    public void rowsPastTheWireDataAreNullForObjectColumns() throws IOException {
        final VarBinaryChunkReader<String> strings = new VarBinaryChunkReader<>(
                (buf, offset, length) -> new String(buf, offset, length, StandardCharsets.UTF_8));
        try (final WritableObjectChunk<String, Values> out = WritableObjectChunk.makeWritableChunk(4)) {
            out.fillWithValue(0, 4, "stale");
            out.setSize(0);
            read(strings, List.of(node(0)), new long[] {0, 0, 0}, bodyOf(0), out, 0, 4);
            for (int ii = 0; ii < 4; ++ii) {
                assertThat(out.get(ii)).as("row " + ii).isNull();
            }
        }

        final ListChunkReader<int[]> lists = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        try (final WritableObjectChunk<int[], Values> out = WritableObjectChunk.makeWritableChunk(4)) {
            out.fillWithValue(0, 4, new int[] {42});
            out.setSize(0);
            read(lists, List.of(node(0), node(0)), new long[] {0, 0, 0, 0}, bodyOf(0), out, 0, 4);
            for (int ii = 0; ii < 4; ++ii) {
                assertThat(out.get(ii)).as("row " + ii).isNull();
            }
        }
    }

    @Test
    public void readersRejectMoreElementsThanTheMessageHasRows() {
        assertThatThrownBy(() -> read(new IntChunkReader(OPTIONS), List.of(node(4)), new long[] {0, 16},
                intsOf(1, 2, 3, 4), null, 0, 2))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("carries 4 elements, but the message has 2 rows");
    }

    @Test
    public void nullReaderWritesAtTheCallersOffset() throws IOException {
        try (final WritableIntChunk<Values> out = WritableIntChunk.makeWritableChunk(10)) {
            out.fillWithValue(0, 10, 42);
            out.setSize(3);
            read(new NullChunkReader<>(int.class), List.of(node(2)), new long[0], bodyOf(0), out, 3, 2);
            assertThat(out.size()).isEqualTo(5);
            for (int ii = 0; ii < 3; ++ii) {
                assertThat(out.get(ii)).as("row " + ii).isEqualTo(42);
            }
            assertThat(out.get(3)).isEqualTo(NULL_INT);
            assertThat(out.get(4)).isEqualTo(NULL_INT);
        }
    }

    // endregion Uncovered rows

    // region Run ends: run ends must cover every row exactly once

    private static final RunEndEncodedChunkReader INT_RUNS = new RunEndEncodedChunkReader(
            new IntChunkReader(OPTIONS), new IntChunkReader(OPTIONS), ChunkType.Int);

    /** Reads a run-end-encoded int column of {@code numRows} rows with Int32 run ends. */
    private static WritableChunk<Values> readIntRuns(final int numRows, final int[] runEnds, final int[] values)
            throws IOException {
        final int[] body = new int[runEnds.length + values.length];
        System.arraycopy(runEnds, 0, body, 0, runEnds.length);
        System.arraycopy(values, 0, body, runEnds.length, values.length);
        return read(INT_RUNS, List.of(node(numRows), node(runEnds.length), node(values.length)),
                new long[] {0, runEnds.length * 4L, 0, values.length * 4L}, intsOf(body), null, 0, 0);
    }

    @Test
    public void runEndEncodedReaderExpandsValidRuns() throws IOException {
        try (final WritableChunk<Values> chunk = readIntRuns(5, new int[] {2, 5}, new int[] {10, 20})) {
            assertThat(chunk.size()).isEqualTo(5);
            for (int ii = 0; ii < 5; ++ii) {
                assertThat(chunk.asIntChunk().get(ii)).as("row " + ii).isEqualTo(ii < 2 ? 10 : 20);
            }
        }
    }

    @Test
    public void runEndEncodedReaderRejectsRunsThatStopShort() {
        // the runs end at row 3 of 5, which would leave rows 3 and 4 unwritten
        assertThatThrownBy(() -> readIntRuns(5, new int[] {2, 3}, new int[] {10, 20}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("runs end at row 3, but the column has 5 rows");
    }

    @Test
    public void runEndEncodedReaderRejectsRunEndsThatDoNotIncrease() {
        assertThatThrownBy(() -> readIntRuns(5, new int[] {3, 2, 5}, new int[] {10, 20, 30}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("does not follow the previous run end 3");
        assertThatThrownBy(() -> readIntRuns(5, new int[] {0, 5}, new int[] {10, 20}))
                .isInstanceOf(InvalidWireDataException.class);
        // a null run end is the int null sentinel, which is negative
        assertThatThrownBy(() -> readIntRuns(5, new int[] {NULL_INT, 5}, new int[] {10, 20}))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void runEndEncodedReaderRejectsRunEndsThatDoNotMatchTheValues() {
        assertThatThrownBy(() -> readIntRuns(5, new int[] {2, 5}, new int[] {10}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("2 run ends but 1 run values");
    }

    private static final RunEndEncodedChunkReader NULL_RUNS = new RunEndEncodedChunkReader(
            new IntChunkReader(OPTIONS), new NullChunkReader<>(int.class), ChunkType.Int);

    @Test
    public void runEndEncodedReaderChecksNullValuesAgainstTheRunCountBeforeAllocating() {
        // the Null values child has no buffers, and declares a billion values for the one run; a chunk of a billion
        // nulls would exhaust the test heap
        assertRejectedReleasingChunks(() -> read(NULL_RUNS, List.of(node(3), node(1), node(HUGE)),
                new long[] {0, 4}, intsOf(3), null, 0, 0))
                .hasMessageContaining("1 run ends but " + HUGE + " run values");
    }

    @Test
    public void runEndEncodedReaderExpandsRunsOfNullValues() throws IOException {
        try (final WritableChunk<Values> chunk = read(NULL_RUNS, List.of(node(5), node(2), node(2)),
                new long[] {0, 8}, intsOf(2, 5), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(5);
            for (int ii = 0; ii < 5; ++ii) {
                assertThat(chunk.asIntChunk().get(ii)).as("row " + ii).isEqualTo(NULL_INT);
            }
        }
    }

    @Test
    public void runEndEncodedReaderChecksLongRunEndsBeforeNarrowingThem() {
        // 2^32 + 5 narrows to 5, which would match the row count
        final RunEndEncodedChunkReader longRuns = new RunEndEncodedChunkReader(
                new LongChunkReader(OPTIONS), new IntChunkReader(OPTIONS), ChunkType.Int);
        final byte[] body = new byte[12];
        final long runEnd = (1L << 32) + 5;
        for (int bb = 0; bb < Long.BYTES; ++bb) {
            body[bb] = (byte) (runEnd >>> (8 * bb));
        }
        body[8] = 10;
        assertThatThrownBy(() -> read(longRuns, List.of(node(5), node(1), node(1)), new long[] {0, 8, 0, 4},
                new LittleEndianDataInputStream(new ByteArrayInputStream(body)), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("runs end at row 4294967301");
    }

    // endregion Run ends

    // region Dictionary indices: dictionary indices must refer to a value of the dictionary

    private static final long DICT_ID = 7;

    /** A registry whose dictionary {@link #DICT_ID} holds 100, 200 and 300. */
    private static DictionaryReaderRegistry registryOf100To300() {
        final DictionaryReaderRegistry registry = new DictionaryReaderRegistry();
        registry.update(DICT_ID, WritableIntChunk.writableChunkWrap(new int[] {100, 200, 300}), false);
        return registry;
    }

    private static WritableChunk<Values> readIndices(
            final DictionaryReaderRegistry registry,
            final int... indices) throws IOException {
        final DictionaryChunkReader reader =
                new DictionaryChunkReader(DICT_ID, new IntChunkReader(OPTIONS), ChunkType.Int, registry);
        return read(reader, List.of(node(indices.length)), new long[] {0, indices.length * 4L}, intsOf(indices),
                null, 0, 0);
    }

    @Test
    public void dictionaryReaderExpandsIndicesInRange() throws IOException {
        try (final DictionaryReaderRegistry registry = registryOf100To300();
                final WritableChunk<Values> chunk = readIndices(registry, 2, NULL_INT, 0)) {
            assertThat(chunk.asIntChunk().get(0)).isEqualTo(300);
            assertThat(chunk.asIntChunk().get(1)).isEqualTo(NULL_INT);
            assertThat(chunk.asIntChunk().get(2)).isEqualTo(100);
        }
    }

    @Test
    public void dictionaryReaderRejectsIndicesOutOfRange() {
        try (final DictionaryReaderRegistry registry = registryOf100To300()) {
            // the dictionary's storage has spare pooled capacity past its three values
            assertRejectedReleasingChunks(() -> readIndices(registry, 0, 3))
                    .hasMessageContaining("row 1 refers to dictionary index 3, but the dictionary has 3 values");
            assertRejectedReleasingChunks(() -> readIndices(registry, -1));
        }
    }

    @Test
    public void dictionaryReaderChecksLongIndicesBeforeNarrowingThem() {
        try (final DictionaryReaderRegistry registry = registryOf100To300()) {
            // 2^32 + 1 narrows to 1, which is in range
            final DictionaryChunkReader reader =
                    new DictionaryChunkReader(DICT_ID, new LongChunkReader(OPTIONS), ChunkType.Int, registry);
            final byte[] body = new byte[8];
            body[0] = 1;
            body[4] = 1;
            assertRejectedReleasingChunks(() -> read(reader, List.of(node(1)), new long[] {0, 8},
                    new LittleEndianDataInputStream(new ByteArrayInputStream(body)), null, 0, 0))
                    .hasMessageContaining("dictionary index 4294967297");
        }
    }

    @Test
    public void dictionaryReaderChecksByteIndicesAfterWideningThem() throws IOException {
        try (final DictionaryReaderRegistry registry = registryOf100To300()) {
            final DictionaryChunkReader reader =
                    new DictionaryChunkReader(DICT_ID, new ByteChunkReader(OPTIONS), ChunkType.Int, registry);
            // a negative byte index widens to a negative int index
            assertRejectedReleasingChunks(() -> read(reader, List.of(node(2)), new long[] {0, 2},
                    new LittleEndianDataInputStream(new ByteArrayInputStream(new byte[] {2, -1})), null, 0, 0))
                    .hasMessageContaining("row 1 refers to dictionary index -1, but the dictionary has 3 values");
            // the byte null sentinel is a null index, not an index to check
            try (final WritableChunk<Values> chunk = read(reader, List.of(node(2)), new long[] {0, 2},
                    new LittleEndianDataInputStream(new ByteArrayInputStream(new byte[] {1, NULL_BYTE})),
                    null, 0, 0)) {
                assertThat(chunk.asIntChunk().get(0)).isEqualTo(200);
                assertThat(chunk.asIntChunk().get(1)).isEqualTo(NULL_INT);
            }
        }
    }

    @Test
    public void dictionaryReaderLeavesTheCallersChunkOpenOnRejection() {
        // strict tracking fails the test if a chunk is released twice, as the caller's chunk would be if the reader
        // released the chunk on rejection
        ChunkPoolReleaseTracking.enableStrict();
        try {
            try (final DictionaryReaderRegistry registry = registryOf100To300();
                    final WritableIntChunk<Values> callersChunk = WritableIntChunk.makeWritableChunk(2)) {
                final DictionaryChunkReader reader =
                        new DictionaryChunkReader(DICT_ID, new IntChunkReader(OPTIONS), ChunkType.Int, registry);
                assertThatThrownBy(() -> read(reader, List.of(node(2)), new long[] {0, 8}, intsOf(0, 3),
                        callersChunk, 0, 2))
                        .isInstanceOf(InvalidWireDataException.class)
                        .hasMessageContaining("row 1 refers to dictionary index 3");
            }
        } finally {
            ChunkPoolReleaseTracking.checkAndDisable();
        }
    }

    // endregion Dictionary indices

    // region List offsets: list offsets and sizes must lie within the child

    private static int[] concat(final int[]... arrays) {
        return Arrays.stream(arrays).flatMapToInt(Arrays::stream).toArray();
    }

    /** Reads an int list column of variable-length lists. */
    private static WritableObjectChunk<int[], Values> readLists(final int[] offsets, final int[] child)
            throws IOException {
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        return read(reader, List.of(node(offsets.length - 1), node(child.length)),
                new long[] {0, offsets.length * 4L, 0, child.length * 4L}, intsOf(concat(offsets, child)), null, 0,
                0);
    }

    @Test
    public void listReaderContractsValidOffsets() throws IOException {
        try (final WritableObjectChunk<int[], Values> chunk = readLists(new int[] {0, 1, 3}, new int[] {7, 8, 9})) {
            assertThat(chunk.get(0)).containsExactly(7);
            assertThat(chunk.get(1)).containsExactly(8, 9);
        }
    }

    @Test
    public void listReaderRejectsOffsetsOutsideTheChild() {
        assertThatThrownBy(() -> readLists(new int[] {0, 1, 5}, new int[] {7, 8}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("last offset 5 passes the end of the child, which has 2 elements");
        assertThatThrownBy(() -> readLists(new int[] {0, 2, 1}, new int[] {7, 8}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("ends before the row starts");
        assertThatThrownBy(() -> readLists(new int[] {-1, 0, 1}, new int[] {7, 8}))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("first offset -1 is negative");
    }

    @Test
    public void listViewReaderRejectsViewsOutsideTheChild() {
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(reader, List.of(node(2), node(2)), new long[] {0, 8, 8, 0, 8},
                intsOf(0, 1, 1, 5, 7, 8), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("list view row 1 (offset 1, size 5) does not lie within the child");
        assertThatThrownBy(() -> read(reader, List.of(node(1), node(2)), new long[] {0, 4, 4, 0, 8},
                intsOf(1, -1, 7, 8), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class);
    }

    /** More rows than one bulk-read window of offsets holds, so that a check made while decoding spans windows. */
    private static final int MANY_ROWS = 3000;

    @Test
    public void listReaderChecksOffsetsAcrossDecodeWindows() throws IOException {
        // one element per row, so offset ii is ii
        final int[] offsets = IntStream.rangeClosed(0, MANY_ROWS).toArray();
        final int[] child = new int[MANY_ROWS];
        try (final WritableObjectChunk<int[], Values> chunk = readLists(offsets, child)) {
            assertThat(chunk.size()).isEqualTo(MANY_ROWS);
        }
        // a default window holds 1024 offsets: a decrease at the end of a window, at the start of the next window,
        // just inside the next window, and at the last offset
        for (final int bad : new int[] {1023, 1024, 1025, MANY_ROWS}) {
            final int[] decreasing = offsets.clone();
            decreasing[bad] = bad - 2;
            assertThatThrownBy(() -> readLists(decreasing, child))
                    .as("offset " + bad)
                    .isInstanceOf(InvalidWireDataException.class)
                    .hasMessageContaining("offset " + (bad - 2) + " of row " + (bad - 1)
                            + " ends before the row starts at " + (bad - 1));
        }
    }

    @Test
    public void listViewReaderChecksViewsAcrossDecodeWindows() throws IOException {
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        final List<ChunkWriter.FieldNodeInfo> nodes = List.of(node(MANY_ROWS), node(2));
        final long[] buffers = {0, MANY_ROWS * 4L, MANY_ROWS * 4L, 0, 8};
        // every row views one of the child's two elements
        final int[] offsets = IntStream.range(0, MANY_ROWS).map(ii -> ii % 2).toArray();
        final int[] sizes = IntStream.range(0, MANY_ROWS).map(ii -> 1).toArray();
        final int[] child = {7, 8};
        try (final WritableObjectChunk<int[], Values> chunk =
                read(reader, nodes, buffers, intsOf(concat(offsets, sizes, child)), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(MANY_ROWS);
            assertThat(chunk.get(MANY_ROWS - 1)).containsExactly(8);
        }
        // a view past the child, at the start of the second window of sizes
        final int[] tooLong = sizes.clone();
        tooLong[1024] = 3;
        assertThatThrownBy(() -> read(reader, nodes, buffers, intsOf(concat(offsets, tooLong, child)), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("list view row 1024 (offset 0, size 3) does not lie within the child");
        // a negative offset whose view still ends inside the child, at the end of the second window
        final int[] negative = offsets.clone();
        negative[2047] = -1;
        assertThatThrownBy(() -> read(reader, nodes, buffers, intsOf(concat(negative, sizes, child)), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("list view row 2047 (offset -1, size 1) does not lie within the child");
    }

    @Test
    public void fixedSizeListReaderRejectsAChildOfTheWrongSize() {
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.FIXED, 3,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(reader, List.of(node(2), node(4)), new long[] {0, 0, 16},
                intsOf(1, 2, 3, 4), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("fixed-size list of 2 rows of 3 elements has a child of 4 elements");

        final ListChunkReader<int[]> zero = new ListChunkReader<>(ListChunkReader.Mode.FIXED, 0,
                IntArrayExpansionKernel.INSTANCE, new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(zero, List.of(node(2), node(0)), new long[] {0, 0, 0}, bodyOf(0), null, 0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("list size of 0");
    }

    @Test
    public void varBinaryReaderRejectsOffsetsOutsideThePayload() {
        final VarBinaryChunkReader<String> reader = new VarBinaryChunkReader<>(
                (buf, offset, length) -> new String(buf, offset, length, StandardCharsets.UTF_8));
        // three offsets, then a payload of four bytes
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(2)), new long[] {0, 12, 4},
                intsOf(0, 3, 2, 0), null, 0, 0));
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1)), new long[] {0, 8, 4}, intsOf(0, 9, 0),
                null, 0, 0))
                .hasMessageContaining("row 0 runs from byte 0 to byte 9, outside the 4-byte payload");
    }

    /**
     * Reads three var-binary rows, the middle one null, over the payload {@code "abcd"}, with {@code offsets} (four of
     * them).
     */
    private static WritableObjectChunk<String, Values> readVarBinaryAroundANull(final int... offsets)
            throws IOException {
        final VarBinaryChunkReader<String> reader = new VarBinaryChunkReader<>(
                (buf, offset, length) -> new String(buf, offset, length, StandardCharsets.UTF_8));
        final ByteBuffer body = ByteBuffer.allocate(8 + 16 + 4).order(ByteOrder.LITTLE_ENDIAN).putLong(0b101);
        for (final int offset : offsets) {
            body.putInt(offset);
        }
        body.put("abcd".getBytes(StandardCharsets.UTF_8));
        return read(reader, List.of(node(3)), new long[] {8, 16, 4},
                new LittleEndianDataInputStream(new ByteArrayInputStream(body.array())), null, 0, 0);
    }

    @Test
    public void varBinaryReaderReadsRowsAroundANull() throws IOException {
        try (final WritableObjectChunk<String, Values> chunk = readVarBinaryAroundANull(0, 2, 2, 4)) {
            assertThat(chunk.size()).isEqualTo(3);
            assertThat(chunk.get(0)).isEqualTo("ab");
            assertThat(chunk.get(1)).isNull();
            assertThat(chunk.get(2)).isEqualTo("cd");
        }
    }

    @Test
    public void varBinaryReaderRejectsRowsThatOverlapAcrossANull() {
        // both non-null rows read the whole payload; the null row between them lets the offsets step back, so
        // checking each row's own offsets would let every other row repeat the payload
        assertRejectedReleasingChunks(() -> readVarBinaryAroundANull(0, 4, 0, 4))
                .hasMessageContaining("row 2 starts at byte 0, before the previous non-null row ends at byte 4");
    }

    @Test
    public void mapReaderRejectsOffsetsOutsideTheEntries() {
        final MapChunkReader<Object> reader =
                new MapChunkReader<>(new IntChunkReader(OPTIONS), new IntChunkReader(OPTIONS));
        // one map whose offsets claim three entries, then one key and one value
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1), node(1), node(1), node(1)),
                new long[] {0, 8, 0, 0, 4, 0, 4}, intsOf(0, 3, 7, 8), null, 0, 0))
                .hasMessageContaining("passes the end of the child, which has 1");
    }

    @Test
    public void mapReaderReadsNullValuesOnlyForTheKeysItHolds() {
        // one map whose offsets claim a billion entries, with no keys and a billion Null values: the values must not
        // be read past the keys, which no bytes back
        final MapChunkReader<Object> reader =
                new MapChunkReader<>(new IntChunkReader(OPTIONS), new NullChunkReader<>(Object.class));
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1), node(1), node(0), node(HUGE)),
                new long[] {0, 8, 0, 0, 0}, intsOf(0, HUGE), null, 0, 0))
                .hasMessageContaining("passes the end of the child, which has 0");
    }

    @Test
    public void unionReaderRejectsOffsetsOutsideTheChild() {
        final UnionChunkReader<Object> reader = new UnionChunkReader<>(UnionChunkReader.Mode.Dense,
                List.of(new IntChunkReader(OPTIONS)), Map.of((byte) 0, 0));
        // one row of type 0 at offset 5, then a child of one int
        final ByteBuffer body =
                ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN).put((byte) 0).putInt(5).putInt(42);
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1), node(1)), new long[] {1, 4, 0, 4},
                new LittleEndianDataInputStream(new ByteArrayInputStream(body.array())), null, 0, 0))
                .hasMessageContaining("union row 0 refers to element 5 of child 0, which has 1 elements");
    }

    @Test
    public void listReaderReadsOnlyTheNullsItsRowsHold() throws IOException {
        // one row of two nulls, which starts a billion elements into a Null child: the unused span must not be
        // allocated, since no buffer backs it
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(reader, List.of(node(1), node(HUGE + 2)),
                new long[] {0, 8}, intsOf(HUGE, HUGE + 2), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(1);
            assertThat(chunk.get(0)).containsExactly(NULL_INT, NULL_INT);
        }
        // the rows must still lie within the length that the Null child declares
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1), node(HUGE + 1)),
                new long[] {0, 8}, intsOf(HUGE, HUGE + 2), null, 0, 0))
                .hasMessageContaining("passes the end of the child");
    }

    @Test
    public void listViewReaderReadsOnlyTheNullsItsRowsHold() throws IOException {
        // two views of a Null child, one of two nulls a billion elements in and one of a single null at the start
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(reader, List.of(node(2), node(HUGE + 2)),
                new long[] {0, 8, 8}, intsOf(HUGE, 0, 2, 1), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(2);
            assertThat(chunk.get(0)).containsExactly(NULL_INT, NULL_INT);
            assertThat(chunk.get(1)).containsExactly(NULL_INT);
        }
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(2), node(HUGE + 1)),
                new long[] {0, 8, 8}, intsOf(HUGE, 0, 2, 1), null, 0, 0))
                .hasMessageContaining("does not lie within the child");
    }

    /** A body of one validity word, {@code validity}, followed by {@code ints}. */
    private static DataInput validityAndInts(final long validity, final int... ints) {
        final ByteBuffer body = ByteBuffer.allocate(8 + ints.length * 4).order(ByteOrder.LITTLE_ENDIAN);
        body.putLong(validity);
        IntStream.of(ints).forEach(body::putInt);
        return new LittleEndianDataInputStream(new ByteArrayInputStream(body.array()));
    }

    @Test
    public void listReaderReadsNoNullsForANullRow() throws IOException {
        // a null row spanning a billion elements of a Null child, then a valid row of two: the null row's result is
        // null, so its span must not be allocated
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(reader, List.of(node(2), node(HUGE + 2)),
                new long[] {8, 12}, validityAndInts(0b10, 0, HUGE, HUGE + 2), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(2);
            assertThat(chunk.get(0)).isNull();
            assertThat(chunk.get(1)).containsExactly(NULL_INT, NULL_INT);
        }
        // the null row's span must still lie within the length that the Null child declares
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(2), node(HUGE + 1)),
                new long[] {8, 12}, validityAndInts(0b10, 0, HUGE, HUGE + 2), null, 0, 0))
                .hasMessageContaining("passes the end of the child");
    }

    @Test
    public void listViewReaderReadsNoNullsForANullRow() throws IOException {
        // a null view of a billion elements of a Null child, then a valid view of one
        final ListChunkReader<int[]> reader = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(reader, List.of(node(2), node(HUGE + 1)),
                new long[] {8, 8, 8}, validityAndInts(0b10, 0, HUGE, HUGE, 1), null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(2);
            assertThat(chunk.get(0)).isNull();
            assertThat(chunk.get(1)).containsExactly(NULL_INT);
        }
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(2), node(HUGE - 1)),
                new long[] {8, 8, 8}, validityAndInts(0b10, 0, HUGE, HUGE, 1), null, 0, 0))
                .hasMessageContaining("does not lie within the child");
    }

    @Test
    public void listReadersReadNoNullsForANullRowOfAOneByteValidityBuffer() throws IOException {
        // the null row's validity bit is in a one-byte buffer, which must not be skipped as a short buffer
        final ListChunkReader<int[]> list = new ListChunkReader<>(ListChunkReader.Mode.VARIABLE, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(list, List.of(node(1), node(HUGE)),
                new long[] {1, 8}, validityByteAndInts(0, 0, HUGE), null, 0, 0)) {
            assertThat(chunk.get(0)).isNull();
        }
        final ListChunkReader<int[]> view = new ListChunkReader<>(ListChunkReader.Mode.VIEW, 0,
                IntArrayExpansionKernel.INSTANCE, new NullChunkReader<>(int.class));
        try (final WritableObjectChunk<int[], Values> chunk = read(view, List.of(node(1), node(HUGE)),
                new long[] {1, 4, 4}, validityByteAndInts(0, 0, HUGE), null, 0, 0)) {
            assertThat(chunk.get(0)).isNull();
        }
    }

    /** Reads one dense union row of type 0 at {@code offset}, whose only child is a Null child of {@code length}. */
    private static WritableObjectChunk<Object, Values> readDenseUnionOfNull(final int offset, final int length)
            throws IOException {
        final UnionChunkReader<Object> reader = new UnionChunkReader<>(UnionChunkReader.Mode.Dense,
                List.of(new NullChunkReader<>(Object.class)), Map.of((byte) 0, 0));
        final ByteBuffer body = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN).put((byte) 0).putInt(offset);
        return read(reader, List.of(node(1), node(length)), new long[] {1, 4},
                new LittleEndianDataInputStream(new ByteArrayInputStream(body.array())), null, 0, 0);
    }

    @Test
    public void unionReaderReadsANullChildAtTheRowsOffset() throws IOException {
        // a dense union's offsets reach as far as the child's length, not the union's row count; a row that selects
        // the Null child is null, without a chunk of nulls as long as the offset reaches
        for (final int offset : new int[] {2, HUGE}) {
            try (final WritableObjectChunk<Object, Values> chunk = readDenseUnionOfNull(offset, offset + 1)) {
                assertThat(chunk.size()).isEqualTo(1);
                assertThat(chunk.get(0)).isNull();
            }
        }
        assertRejectedReleasingChunks(() -> readDenseUnionOfNull(3, 3).close())
                .hasMessageContaining("union row 0 refers to element 3 of child 0, which has 3 elements");
    }

    @Test
    public void unionReaderRejectsATypeIdTheSchemaDoesNotDeclare() {
        final UnionChunkReader<Object> reader = new UnionChunkReader<>(UnionChunkReader.Mode.Sparse,
                List.of(new IntChunkReader(OPTIONS)), Map.of((byte) 0, 0));
        // one row of type 3, then a child of one int
        final ByteBuffer body = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN).put((byte) 3).putInt(42);
        assertRejectedReleasingChunks(() -> read(reader, List.of(node(1), node(1)), new long[] {1, 0, 4},
                new LittleEndianDataInputStream(new ByteArrayInputStream(body.array())), null, 0, 0))
                .hasMessageContaining("union row 0 has type id 3, which the union's schema does not declare");
    }

    // endregion List offsets

    // region Decoder details

    @Test
    public void fixedWidthReaderReadsTheValidityOfAColumnWithoutDeephavenNulls() throws IOException {
        // the options ask for Deephaven nulls, but the column has no null sentinel, so its nulls are in the validity
        // buffer, which the reader must read
        final BarrageOptions dhNulls = BarrageSubscriptionOptions.builder().useDeephavenNulls(true).build();
        final FixedWidthChunkReader<Integer> reader =
                new FixedWidthChunkReader<>(Integer.BYTES, false, dhNulls, DataInput::readInt);
        final ByteBuffer body = ByteBuffer.allocate(8 + 12).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(0b101).putInt(7).putInt(8).putInt(9);
        try (final WritableObjectChunk<Integer, Values> chunk = read(reader,
                List.of(new ChunkWriter.FieldNodeInfo(3, 1)),
                new long[] {8, 12}, new LittleEndianDataInputStream(new ByteArrayInputStream(body.array())), null, 0,
                0)) {
            assertThat(chunk.size()).isEqualTo(3);
            assertThat(chunk.get(0)).isEqualTo(7);
            assertThat(chunk.get(1)).isNull();
            assertThat(chunk.get(2)).isEqualTo(9);
        }
    }

    /** A body of a one-byte validity buffer, {@code validity}, followed by {@code ints}. */
    private static DataInput validityByteAndInts(final int validity, final int... ints) {
        final ByteBuffer body = ByteBuffer.allocate(1 + ints.length * 4).order(ByteOrder.LITTLE_ENDIAN);
        body.put((byte) validity);
        IntStream.of(ints).forEach(body::putInt);
        return new LittleEndianDataInputStream(new ByteArrayInputStream(body.array()));
    }

    @Test
    public void readersReadAValidityBufferThatEndsPartwayThroughAWord() throws IOException {
        // three ints whose one-byte validity buffer marks the middle row null; the byte must not be skipped as a
        // short buffer, which would leave the null row valid
        try (final WritableChunk<Values> chunk = read(new IntChunkReader(OPTIONS), List.of(node(3)),
                new long[] {1, 12}, validityByteAndInts(0b101, 7, 8, 9), null, 0, 0)) {
            assertThat(chunk.asIntChunk().get(0)).isEqualTo(7);
            assertThat(chunk.asIntChunk().get(1)).isEqualTo(NULL_INT);
            assertThat(chunk.asIntChunk().get(2)).isEqualTo(9);
        }
        final FixedWidthChunkReader<Integer> boxed =
                new FixedWidthChunkReader<>(Integer.BYTES, false, OPTIONS, DataInput::readInt);
        try (final WritableObjectChunk<Integer, Values> chunk = read(boxed, List.of(node(3)),
                new long[] {1, 12}, validityByteAndInts(0b101, 7, 8, 9), null, 0, 0)) {
            assertThat(chunk.get(0)).isEqualTo(7);
            assertThat(chunk.get(1)).isNull();
            assertThat(chunk.get(2)).isEqualTo(9);
        }
        // three strings over the payload "ab", with the same one-byte validity buffer
        final VarBinaryChunkReader<String> strings = new VarBinaryChunkReader<>(
                (buf, offset, length) -> new String(buf, offset, length, StandardCharsets.UTF_8));
        final ByteBuffer stringBody = ByteBuffer.allocate(1 + 16 + 2).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 0b101).putInt(0).putInt(1).putInt(1).putInt(2).put("ab".getBytes(StandardCharsets.UTF_8));
        try (final WritableObjectChunk<String, Values> chunk = read(strings, List.of(node(3)), new long[] {1, 16, 2},
                new LittleEndianDataInputStream(new ByteArrayInputStream(stringBody.array())), null, 0, 0)) {
            assertThat(chunk.get(0)).isEqualTo("a");
            assertThat(chunk.get(1)).isNull();
            assertThat(chunk.get(2)).isEqualTo("b");
        }
    }

    /**
     * Reads {@code numElements} booleans, all valid, whose payload is {@code payload} exactly, with no padding after
     * it, followed by the marker int 42 that the next column would start with.
     */
    private static void assertBooleansReadExactlyTheirPayload(final int numElements, final byte... payload)
            throws IOException {
        final ByteBuffer body = ByteBuffer.allocate(payload.length + 4).order(ByteOrder.LITTLE_ENDIAN)
                .put(payload).putInt(42);
        final DataInput is = new LittleEndianDataInputStream(new ByteArrayInputStream(body.array()));
        try (final WritableChunk<Values> chunk = read(new BooleanChunkReader(), List.of(node(numElements)),
                new long[] {0, payload.length}, is, null, 0, 0)) {
            assertThat(chunk.size()).isEqualTo(numElements);
            for (int ii = 0; ii < numElements; ++ii) {
                final boolean expected = ((payload[ii / 8] >> (ii % 8)) & 1) == 1;
                assertThat(chunk.asByteChunk().get(ii)).as("row " + ii)
                        .isEqualTo(expected ? (byte) 1 : (byte) 0);
            }
        }
        assertThat(is.readInt()).as("the next column's first bytes").isEqualTo(42);
    }

    @Test
    public void booleanReaderReadsAPayloadThatIsNotPaddedToAWord() throws IOException {
        // the reader checks for one byte per eight elements, so it must read no more than that
        assertBooleansReadExactlyTheirPayload(3, (byte) 0b101);
        assertBooleansReadExactlyTheirPayload(70, (byte) 0x0F, (byte) 0xF0, (byte) 0x55, (byte) 0xAA, (byte) 0x01,
                (byte) 0x80, (byte) 0xFF, (byte) 0x00, (byte) 0b10_0101);
    }

    @Test
    public void dictionaryCannotGrowPastTheLargestIndex() throws ReflectiveOperationException {
        try (final DictionaryReaderValues values = new DictionaryReaderValues(ChunkType.Int);
                final WritableIntChunk<Values> delta = WritableIntChunk.makeWritableChunk(2)) {
            // a stream of delta batches that has already appended all but one value an index can address
            final java.lang.reflect.Field size = DictionaryReaderValues.class.getDeclaredField("size");
            size.setAccessible(true);
            size.setInt(values, Integer.MAX_VALUE - 1);
            assertThatThrownBy(() -> values.append(delta))
                    .isInstanceOf(InvalidWireDataException.class)
                    .hasMessageContaining("dictionary would grow past the limit");
            assertThat(values.size()).isEqualTo(Integer.MAX_VALUE - 1);
            size.setInt(values, 0);
        }
    }

    // endregion Decoder details

    // region Columns-as-list header: the columns-as-list header's row count must match the column it wraps

    /** Reads an int column wrapped in a columns-as-list header whose list runs from {@code start} to {@code end}. */
    private static WritableChunk<Values> readListWrapped(
            final int numLists,
            final int start,
            final int end,
            final int... values) throws IOException {
        final SingleElementListHeaderReader<WritableIntChunk<Values>> reader =
                new SingleElementListHeaderReader<>(new IntChunkReader(OPTIONS));
        return read(reader, List.of(node(numLists), node(values.length)),
                new long[] {0, 8, 0, values.length * 4L}, intsOf(concat(new int[] {start, end}, values)), null, 0,
                0);
    }

    @Test
    public void listHeaderReaderReadsTheWrappedColumn() throws IOException {
        try (final WritableChunk<Values> chunk = readListWrapped(1, 0, 2, 5, 6)) {
            assertThat(chunk.size()).isEqualTo(2);
            assertThat(chunk.asIntChunk().get(0)).isEqualTo(5);
            assertThat(chunk.asIntChunk().get(1)).isEqualTo(6);
        }
    }

    @Test
    public void listHeaderReaderRejectsARowCountTheColumnDoesNotHave() {
        // the header declares a billion rows for a column of two; the header's count must not size the chunk
        assertThatThrownBy(() -> readListWrapped(1, 0, HUGE, 5, 6))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("the header declares " + HUGE + " rows, but the column declares 2");
        assertThatThrownBy(() -> readListWrapped(1, 0, 3, 5, 6))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void listHeaderReaderRejectsAMalformedHeader() {
        assertThatThrownBy(() -> readListWrapped(1, 2, 0, 5, 6))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("runs from offset 2 to offset 0");
        assertThatThrownBy(() -> readListWrapped(1, -2, 0, 5, 6))
                .isInstanceOf(InvalidWireDataException.class);
        // the component is read whole, so a list that starts past the component's first row cannot be honored
        assertThatThrownBy(() -> readListWrapped(1, 1, 3, 5, 6))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("runs from offset 1 to offset 3");
        assertThatThrownBy(() -> readListWrapped(2, 0, 2, 5, 6))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("declares 2 lists instead of one");

        // the writer always sends both offsets, so a header without them is malformed, not an unwrapped column
        final SingleElementListHeaderReader<WritableIntChunk<Values>> reader =
                new SingleElementListHeaderReader<>(new IntChunkReader(OPTIONS));
        assertThatThrownBy(() -> read(reader, List.of(node(2), node(2)), new long[] {0, 0, 0, 8}, intsOf(5, 6), null,
                0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("declares 2 lists instead of one");
        assertThatThrownBy(() -> read(reader, List.of(node(1), node(2)), new long[] {0, 0, 0, 8}, intsOf(5, 6), null,
                0, 0))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("offsets buffer holds 0 bytes");
    }

    // endregion Columns-as-list header
}
