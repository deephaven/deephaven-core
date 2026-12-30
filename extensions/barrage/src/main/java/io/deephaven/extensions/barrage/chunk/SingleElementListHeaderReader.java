//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

/**
 * The {@code SingleElementListHeaderReader} is a specialized {@link BaseChunkReader} used to handle singleton
 * list-wrapped columns in Apache Arrow record batches. This implementation ensures compatibility with Apache Arrow's
 * requirement that top-level column vectors must have the same number of rows, even when some columns in a record batch
 * contain varying numbers of modified rows.
 * <p>
 * This reader works by skipping the validity and offset buffers for the singleton list and delegating the reading of
 * the underlying data to a {@link ChunkReader} for the wrapped component type. This approach ensures that Arrow
 * payloads remain compatible with official Arrow implementations while supporting Deephaven's semantics for record
 * batches with varying column modifications.
 * <p>
 * This is used only when {@link BarrageOptions#columnsAsList()} is enabled.
 *
 * @param <READ_CHUNK_TYPE> The type of chunk being read, extending {@link WritableChunk} with {@link Values}.
 */
public class SingleElementListHeaderReader<READ_CHUNK_TYPE extends WritableChunk<Values>>
        extends BaseChunkReader<READ_CHUNK_TYPE> {
    private static final String DEBUG_NAME = "SingleElementListHeaderReader";

    private final ChunkReader<READ_CHUNK_TYPE> componentReader;

    public SingleElementListHeaderReader(
            final ChunkReader<READ_CHUNK_TYPE> componentReader) {
        this.componentReader = componentReader;
    }

    @Override
    public READ_CHUNK_TYPE readChunk(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            @Nullable final WritableChunk<Values> outChunk,
            final int outOffset,
            int totalRows) throws IOException {
        totalRows = readHeader(fieldNodeIter, bufferInfoIter, is);
        if (outChunk != null && outChunk.capacity() - outChunk.size() < totalRows) {
            throw new IllegalStateException("outChunk is not large enough (capacity: " + outChunk.capacity()
                    + " existing size: " + outChunk.size() + " numRowsToAppend: " + totalRows + ")");
        }

        // No buffer bounds the header's row count, so the component's own field node, which its buffers do bound,
        // must declare the same count before the component sizes its chunk.
        final Iterator<ChunkWriter.FieldNodeInfo> componentNodeIter =
                new RowCountCheckingIterator(fieldNodeIter, totalRows);

        // note that the out chunk already accounts for columns-as-a-list single-element list headers
        return componentReader.readChunk(componentNodeIter, bufferInfoIter, is, outChunk, outOffset, totalRows);
    }

    /**
     * Reads the header of a column whose values are of the Arrow Null type, and returns the row count that the header
     * declares. A Null column has no buffers, so the count is checked against the column's own field node, and no value
     * is decoded: every value is null, and nothing in the message backs a chunk of nulls as long as the count.
     */
    public int readRowCountOfNullColumn(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is) throws IOException {
        final int numRows = readHeader(fieldNodeIter, bufferInfoIter, is);
        new RowCountCheckingIterator(fieldNodeIter, numRows).next();
        return numRows;
    }

    /**
     * Reads the single-element list header, leaving {@code is} at the component's buffers, and returns the header's row
     * count.
     */
    private static int readHeader(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is) throws IOException {
        final ChunkWriter.FieldNodeInfo nodeInfo = fieldNodeIter.next();
        final long validityBufferLength = bufferInfoIter.nextLong();
        long offsetsBufferLength = bufferInfoIter.nextLong();

        // skip validity buffer:
        if (validityBufferLength > 0) {
            is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, validityBufferLength));
        }

        // offsets: the header is a list of exactly one element, which Arrow encodes with two offsets; the writer always
        // sends both, even for an empty component
        if (nodeInfo.numElements != 1) {
            throw new InvalidWireDataException(
                    DEBUG_NAME + ": the header declares " + nodeInfo.numElements + " lists instead of one");
        }
        WireValidation.checkBufferLength(DEBUG_NAME, "offsets", offsetsBufferLength, Integer.BYTES * 2);
        final int startOffset = is.readInt(); // read the first offset; must be zero
        final int endOffset = is.readInt(); // read the second offset; the number of rows
        offsetsBufferLength -= Integer.BYTES * 2;
        // The component is read whole, so the header's list must start at the component's first row; the writer
        // always sends a start offset of zero.
        if (startOffset != 0 || endOffset < 0) {
            throw new InvalidWireDataException(DEBUG_NAME + ": the header's list runs from offset " + startOffset
                    + " to offset " + endOffset);
        }

        // skip any remaining buffer
        if (offsetsBufferLength > 0) {
            is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, offsetsBufferLength));
        }
        return endOffset;
    }

    /**
     * Passes field nodes through, after checking that the first one, the component's own node, declares the row count
     * the header declares.
     */
    private static final class RowCountCheckingIterator implements Iterator<ChunkWriter.FieldNodeInfo> {
        private final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter;
        private final int expectedRows;
        private boolean checked;

        private RowCountCheckingIterator(
                final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
                final int expectedRows) {
            this.fieldNodeIter = fieldNodeIter;
            this.expectedRows = expectedRows;
        }

        @Override
        public boolean hasNext() {
            return fieldNodeIter.hasNext();
        }

        @Override
        public ChunkWriter.FieldNodeInfo next() {
            final ChunkWriter.FieldNodeInfo nodeInfo = fieldNodeIter.next();
            if (!checked) {
                checked = true;
                if (nodeInfo.numElements != expectedRows) {
                    throw new InvalidWireDataException(DEBUG_NAME + ": the header declares " + expectedRows
                            + " rows, but the column declares " + nodeInfo.numElements);
                }
            }
            return nodeInfo;
        }
    }
}
