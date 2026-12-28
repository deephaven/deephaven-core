//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.configuration.Configuration;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import org.jetbrains.annotations.NotNull;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;
import java.util.function.Function;
import java.util.function.IntFunction;

public abstract class BaseChunkReader<READ_CHUNK_TYPE extends WritableChunk<Values>>
        implements ChunkReader<READ_CHUNK_TYPE> {

    /**
     * Upper bound (in bytes) on a single bulk payload read shared by the fixed-width primitive readers. Wide columns
     * are decoded in windows of this size rather than materializing the entire payload at once. Configure once here
     * (rather than per type) via {@code BaseChunkReader.bulkReadBufferBytes}.
     */
    protected static final int BULK_READ_BUFFER_BYTES = Configuration.getInstance()
            .getIntegerForClassWithDefault(BaseChunkReader.class, "bulkReadBufferBytes", 4096);

    /** Number of {@code int}s decoded per bulk-read window (see {@link #BULK_READ_BUFFER_BYTES}). */
    private static final int BULK_READ_INTS = Math.max(1, BULK_READ_BUFFER_BYTES / Integer.BYTES);

    /**
     * Read {@code numElements} little-endian {@code int}s — an Arrow offsets or lengths buffer — into {@code dest},
     * pulling the payload in bounded windows into a reused buffer rather than making one {@link DataInput} call, i.e.
     * four individual byte reads, per value.
     *
     * @param is the input to read from
     * @param dest the chunk to populate, starting at position zero
     * @param numElements the number of values to read
     */
    protected static void readIntBuffer(
            @NotNull final DataInput is,
            @NotNull final WritableIntChunk<?> dest,
            final int numElements) throws IOException {
        final byte[] buffer = new byte[Math.min(numElements, BULK_READ_INTS) * Integer.BYTES];
        for (int ei = 0; ei < numElements;) {
            final int n = Math.min(BULK_READ_INTS, numElements - ei);
            is.readFully(buffer, 0, n * Integer.BYTES);
            for (int jj = 0; jj < n; ++jj) {
                dest.set(ei + jj, LittleEndianCodec.getInt(buffer, jj * Integer.BYTES));
            }
            ei += n;
        }
    }

    /**
     * Reads {@code numOffsets} little-endian offsets, the offsets buffer of a list or map column, into {@code dest}, as
     * {@link #readIntBuffer} does, and checks the order of the offsets while decoding them, so that the check costs no
     * second pass over the offsets. The caller hands the result to {@link WireValidation#checkOffsets} once the child
     * has been read.
     *
     * @param is the input to read from
     * @param dest the chunk to populate, starting at position zero
     * @param numOffsets the number of offsets to read
     * @return the last offset, or -1 if any offset is negative or less than the offset before it
     */
    protected static int readOffsetBuffer(
            @NotNull final DataInput is,
            @NotNull final WritableIntChunk<?> dest,
            final int numOffsets) throws IOException {
        final byte[] buffer = new byte[Math.min(numOffsets, BULK_READ_INTS) * Integer.BYTES];
        // The decode ORs together every offset and every difference between consecutive offsets, so the result is
        // negative only if an offset is negative or decreases. A difference can overflow only when an offset is
        // negative, which already sets the sign.
        int signs = 0;
        int previous = 0;
        for (int ei = 0; ei < numOffsets;) {
            final int n = Math.min(BULK_READ_INTS, numOffsets - ei);
            is.readFully(buffer, 0, n * Integer.BYTES);
            for (int jj = 0; jj < n; ++jj) {
                final int offset = LittleEndianCodec.getInt(buffer, jj * Integer.BYTES);
                dest.set(ei + jj, offset);
                signs |= offset | (offset - previous);
                previous = offset;
            }
            ei += n;
        }
        return signs < 0 ? -1 : previous;
    }

    /**
     * Reads {@code numElements} little-endian sizes, the sizes buffer of a list-view column, into {@code dest}, as
     * {@link #readIntBuffer} does, and finds where the rows end within the child while decoding the sizes, so that the
     * check costs no second pass over the offsets and sizes. The caller hands the result to
     * {@link WireValidation#checkListViews} once the child has been read.
     *
     * @param is the input to read from
     * @param offsets the offsets already read, one per row
     * @param dest the chunk to populate with the sizes, starting at position zero
     * @param numElements the number of rows
     * @return the largest row end, which is the largest sum of a row's offset and size, or -1 if any offset or size is
     *         negative
     */
    protected static long readListViewSizeBuffer(
            @NotNull final DataInput is,
            @NotNull final IntChunk<?> offsets,
            @NotNull final WritableIntChunk<?> dest,
            final int numElements) throws IOException {
        final byte[] buffer = new byte[Math.min(numElements, BULK_READ_INTS) * Integer.BYTES];
        int signs = 0;
        // the sums are taken in long arithmetic, so no sum overflows
        long maxEnd = 0;
        for (int ei = 0; ei < numElements;) {
            final int n = Math.min(BULK_READ_INTS, numElements - ei);
            is.readFully(buffer, 0, n * Integer.BYTES);
            for (int jj = 0; jj < n; ++jj) {
                final int size = LittleEndianCodec.getInt(buffer, jj * Integer.BYTES);
                final int offset = offsets.get(ei + jj);
                dest.set(ei + jj, size);
                signs |= offset | size;
                maxEnd = Math.max(maxEnd, (long) offset + size);
            }
            ei += n;
        }
        return signs < 0 ? -1 : maxEnd;
    }

    @FunctionalInterface
    public interface ChunkTransformer<READ_CHUNK_TYPE extends Chunk<Values>, DEST_CHUNK_TYPE extends WritableChunk<Values>> {
        void transform(READ_CHUNK_TYPE source, DEST_CHUNK_TYPE dest, int destOffset);
    }

    public static <ATTR extends Any, T extends WritableChunk<ATTR>> T castOrCreateChunk(
            final WritableChunk<ATTR> outChunk,
            final int outOffset,
            final int numRows,
            final IntFunction<T> chunkFactory,
            final Function<WritableChunk<ATTR>, T> castFunction) {
        if (outChunk != null) {
            T castChunk = castFunction.apply(outChunk);
            if (castChunk.size() < outOffset + numRows) {
                castChunk.setSize(outOffset + numRows);
            }
            return castChunk;
        }
        // note this returns an appropriately sized chunk with capacity >= size
        return chunkFactory.apply(numRows);
    }

    /**
     * Returns the chunk to read {@code numElements} wire elements into, starting at {@code outOffset}: {@code outChunk}
     * if the caller supplied one, and otherwise a new chunk. The chunk holds at least
     * {@code max(numElements, totalRows)} rows from {@code outOffset}. The rows from {@code numElements} up to
     * {@code totalRows}, which no wire data covers, are filled with nulls, so that a pooled chunk never exposes its
     * earlier contents.
     *
     * @param outChunk the caller's chunk, or {@code null} to create one
     * @param outOffset the position in the chunk of the first element
     * @param numElements the elements the wire data carries
     * @param totalRows the rows the caller expects, or 0 if the caller expects as many as the wire data carries
     * @param chunkFactory creates a chunk of a given size
     * @param castFunction casts the caller's chunk to the result type
     * @return the chunk to read into
     * @throws InvalidWireDataException if the wire data carries more elements than the caller expects
     */
    public static <ATTR extends Any, T extends WritableChunk<ATTR>> T castOrCreateChunk(
            final WritableChunk<ATTR> outChunk,
            final int outOffset,
            final int numElements,
            final int totalRows,
            final IntFunction<T> chunkFactory,
            final Function<WritableChunk<ATTR>, T> castFunction) {
        if (totalRows > 0 && numElements > totalRows) {
            throw new InvalidWireDataException("column carries " + numElements + " elements, but the message has "
                    + totalRows + " rows");
        }
        final T chunk = castOrCreateChunk(outChunk, outOffset, Math.max(numElements, totalRows), chunkFactory,
                castFunction);
        if (totalRows > numElements) {
            chunk.fillWithNullValue(outOffset + numElements, totalRows - numElements);
        }
        return chunk;
    }

    public static ChunkType getChunkTypeFor(final Class<?> dest) {
        if (dest == boolean.class || dest == Boolean.class) {
            // Note: Internally booleans are passed around as bytes, but the wire format is packed bits.
            return ChunkType.Byte;
        } else if (dest != null && !dest.isPrimitive()) {
            return ChunkType.Object;
        }
        return ChunkType.fromElementType(dest);
    }

    /**
     * Reads the child of a nested column, of which the parent uses at most {@code maxElements} elements. A child of the
     * Arrow Null type has no buffers, so nothing in the message bounds the element count that its field node declares:
     * such a child is read at no more than the length the parent uses, and the parent's own checks then find a child
     * too short for the parent's offsets. Any other child is read at its own length, which its buffers bound.
     *
     * @param child the child's reader
     * @param fieldNodeIter the field nodes, positioned at the child's
     * @param bufferInfoIter the buffer lengths, positioned at the child's
     * @param is the message body, positioned at the child's buffers
     * @param maxElements the most elements of the child that the parent uses
     * @return the child's elements
     */
    static WritableChunk<Values> readChildChunk(
            @NotNull final ChunkReader<? extends WritableChunk<Values>> child,
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            final long maxElements) throws IOException {
        if (child instanceof NullChunkReader) {
            // a Null child has no buffers, so only the child's field node is read
            final int declared = fieldNodeIter.next().numElements;
            return ((NullChunkReader<?>) child).makeNullChunk((int) Math.min(declared, Math.max(0, maxElements)));
        }
        return child.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0);
    }

    protected static void readValidityBuffer(
            @NotNull final DataInput is,
            final int numValidityLongs,
            final long validityBufferLength,
            @NotNull final WritableLongChunk<Values> isValid,
            @NotNull final String DEBUG_NAME) throws IOException {
        // Read validity buffer:
        int jj = 0;
        for (; jj < Math.min(numValidityLongs, validityBufferLength / 8); ++jj) {
            isValid.set(jj, is.readLong());
        }
        long valBufRead = jj * 8L;
        // a buffer that ends partway through a word still holds the word's low bytes, which must not be skipped: a
        // skipped word would leave its null rows valid
        if (jj < numValidityLongs && valBufRead < validityBufferLength) {
            final int numBytes = (int) (validityBufferLength - valBufRead);
            isValid.set(jj++, readPartialValidityWord(is, numBytes));
            valBufRead += numBytes;
        }
        if (valBufRead < validityBufferLength) {
            is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, validityBufferLength - valBufRead));
        }
        // we support short validity buffers
        for (; jj < numValidityLongs; ++jj) {
            isValid.set(jj, -1); // -1 is bit-wise representation of all ones
        }
    }

    /**
     * Reads the last word of a validity buffer that ends partway through the word. The buffer holds the word's low
     * {@code numBytes} bytes, from 1 to 7, and the rows past the buffer are valid, as the rows past a short validity
     * buffer are.
     */
    private static long readPartialValidityWord(@NotNull final DataInput is, final int numBytes) throws IOException {
        long word = -1L << (numBytes * 8);
        for (int bb = 0; bb < numBytes; ++bb) {
            word |= (is.readByte() & 0xFFL) << (bb * 8);
        }
        return word;
    }
}
