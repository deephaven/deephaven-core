//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

public class VarBinaryChunkReader<T> extends BaseChunkReader<WritableObjectChunk<T, Values>> {
    private static final String DEBUG_NAME = "VarBinaryChunkReader";

    public interface Mapper<T> {
        T constructFrom(byte[] buf, int offset, int length) throws IOException;
    }

    private final Mapper<T> mapper;

    public VarBinaryChunkReader(final Mapper<T> mapper) {
        this.mapper = mapper;
    }

    @Override
    public WritableObjectChunk<T, Values> readChunk(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            @Nullable final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows) throws IOException {
        final ChunkWriter.FieldNodeInfo nodeInfo = fieldNodeIter.next();
        final long validityBuffer = bufferInfoIter.nextLong();
        final long offsetsBuffer = bufferInfoIter.nextLong();
        final long payloadBuffer = bufferInfoIter.nextLong();

        final int numElements = nodeInfo.numElements;
        // the offsets must cover every declared element before the element count sizes any allocation
        final long offBufRead = numElements == 0 ? 0 : (numElements + 1L) * Integer.BYTES;
        WireValidation.checkBufferLength(DEBUG_NAME, "offsets", offsetsBuffer, offBufRead);

        final WritableObjectChunk<T, Values> chunk = castOrCreateChunk(
                outChunk,
                outOffset,
                nodeInfo.numElements,
                totalRows,
                WritableObjectChunk::makeWritableChunk,
                WritableChunk::asWritableObjectChunk);

        try {
            if (numElements == 0) {
                return chunk;
            }

            final int numValidityWords = (numElements + 63) / 64;
            try (final WritableLongChunk<Values> isValid = WritableLongChunk.makeWritableChunk(numValidityWords);
                    final WritableIntChunk<Values> offsets = WritableIntChunk.makeWritableChunk(numElements + 1)) {
                // Read validity buffer:
                int jj = 0;
                for (; jj < Math.min(numValidityWords, validityBuffer / 8); ++jj) {
                    isValid.set(jj, is.readLong());
                }
                final long valBufRead = jj * 8L;
                if (valBufRead < validityBuffer) {
                    is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, validityBuffer - valBufRead));
                }
                // we support short validity buffers
                for (; jj < numValidityWords; ++jj) {
                    isValid.set(jj, -1); // -1 is bit-wise representation of all ones
                }

                // Read offsets:
                readIntBuffer(is, offsets, numElements + 1);
                if (offBufRead < offsetsBuffer) {
                    is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, offsetsBuffer - offBufRead));
                }

                // Read data:
                final int bytesRead = LongSizedDataStructure.intSize(DEBUG_NAME, payloadBuffer);
                final byte[] serializedData = new byte[bytesRead];
                is.readFully(serializedData);

                // Deserialize:
                int ei = 0;
                int pendingSkips = 0;
                // where the previous non-null row ends; no row may start before it, so that the rows read never
                // overlap and together read no more than the payload, however the null rows' offsets are set
                int previousEnd = 0;

                for (int vi = 0; vi < numValidityWords; ++vi) {
                    int bitsLeftInThisWord = Math.min(64, numElements - vi * 64);
                    long validityWord = isValid.get(vi);
                    do {
                        if ((validityWord & 1) == 1) {
                            if (pendingSkips > 0) {
                                chunk.fillWithNullValue(outOffset + ei, pendingSkips);
                                ei += pendingSkips;
                                pendingSkips = 0;
                            }
                            // every element read must lie within the payload, after the previous non-null element;
                            // checked here, in the decode loop, rather than in a separate pass, since a null row's
                            // offsets are never read
                            final int offset = offsets.get(ei);
                            final int end = offsets.get(ei + 1);
                            if (offset < previousEnd || end < offset || end > serializedData.length) {
                                throw invalidRow(ei, offset, end, previousEnd, serializedData.length);
                            }
                            previousEnd = end;
                            chunk.set(outOffset + ei++, mapper.constructFrom(serializedData, offset, end - offset));
                            validityWord >>= 1;
                            bitsLeftInThisWord--;
                        } else {
                            final int skips = Math.min(Long.numberOfTrailingZeros(validityWord), bitsLeftInThisWord);
                            pendingSkips += skips;
                            validityWord >>= skips;
                            bitsLeftInThisWord -= skips;
                        }
                    } while (bitsLeftInThisWord > 0);
                }

                if (pendingSkips > 0) {
                    chunk.fillWithNullValue(outOffset + ei, pendingSkips);
                }
            }

            return chunk;
        } catch (final Throwable t) {
            // a rejected column returns no chunk, so release the output if this reader allocated it
            if (outChunk == null) {
                chunk.close();
            }
            throw t;
        }
    }

    private static InvalidWireDataException invalidRow(
            final int row,
            final int offset,
            final int end,
            final int previousEnd,
            final int payloadLength) {
        if (offset >= 0 && offset < previousEnd) {
            return new InvalidWireDataException(DEBUG_NAME + ": row " + row + " starts at byte " + offset
                    + ", before the previous non-null row ends at byte " + previousEnd);
        }
        return new InvalidWireDataException(DEBUG_NAME + ": row " + row + " runs from byte " + offset + " to byte "
                + end + ", outside the " + payloadLength + "-byte payload");
    }
}
