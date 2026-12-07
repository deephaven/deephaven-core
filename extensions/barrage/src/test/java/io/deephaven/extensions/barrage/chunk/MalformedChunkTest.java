//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import com.google.common.io.LittleEndianDataInputStream;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.array.IntArrayExpansionKernel;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;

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

    // region WIRE-1: declared counts must not size an allocation until the buffers are known to hold them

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

    // endregion WIRE-1
}
