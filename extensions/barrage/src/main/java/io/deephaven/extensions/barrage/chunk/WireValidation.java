//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.ByteChunk;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.ShortChunk;
import io.deephaven.util.QueryConstants;

/**
 * Checks the counts, lengths and offsets that an Arrow or Barrage message declares, before a reader allocates or copies
 * anything sized by them. Every check throws {@link InvalidWireDataException}.
 * <p>
 * A reader trusts a declared element count only once the buffers that carry those elements are known to be long enough,
 * and a buffer length only once the message body is known to hold it; the body check belongs to the code that frames
 * the message, such as {@code BarrageProtoUtil#extractBufferInfo}.
 */
public final class WireValidation {

    private WireValidation() {}

    /**
     * Checks a field node's element count and null count.
     *
     * @param length the element count the field node declares
     * @param nullCount the null count the field node declares
     * @return {@code length} as an {@code int}
     */
    public static int checkFieldNode(final long length, final long nullCount) {
        if (length < 0 || length > Integer.MAX_VALUE) {
            throw new InvalidWireDataException("field node declares an invalid length of " + length + " elements");
        }
        if (nullCount < 0 || nullCount > Integer.MAX_VALUE) {
            throw new InvalidWireDataException("field node declares an invalid null count of " + nullCount);
        }
        return (int) length;
    }

    /**
     * Checks a run-end-encoded column's run ends, so that the runs cover every row exactly once: there must be one run
     * end per run value, each run end must be greater than the one before it (and the first greater than zero), and the
     * last must equal the row count. A null run end fails the check, since every null sentinel is negative.
     *
     * @param runEnds the run ends as read from the wire: a {@code Short}, {@code Int} or {@code Long} chunk, checked
     *        before any narrowing cast
     * @param numRunValues the number of run values
     * @param numRows the row count the run-end-encoded field node declares
     */
    public static void checkRunEnds(final Chunk<?> runEnds, final int numRunValues, final int numRows) {
        if (runEnds.size() != numRunValues) {
            throw new InvalidWireDataException("run-end-encoded column has " + runEnds.size() + " run ends but "
                    + numRunValues + " run values");
        }
        // dispatch on the chunk type once, outside the per-run loop
        final int size = runEnds.size();
        long previous = 0;
        switch (runEnds.getChunkType()) {
            case Short: {
                final ShortChunk<?> typed = runEnds.asShortChunk();
                for (int ii = 0; ii < size; ++ii) {
                    previous = checkRunEnd(typed.get(ii), previous, ii);
                }
                break;
            }
            case Int: {
                final IntChunk<?> typed = runEnds.asIntChunk();
                for (int ii = 0; ii < size; ++ii) {
                    previous = checkRunEnd(typed.get(ii), previous, ii);
                }
                break;
            }
            case Long: {
                final LongChunk<?> typed = runEnds.asLongChunk();
                for (int ii = 0; ii < size; ++ii) {
                    previous = checkRunEnd(typed.get(ii), previous, ii);
                }
                break;
            }
            default:
                throw new InvalidWireDataException(
                        "run ends must be 16, 32 or 64 bit integers, not " + runEnds.getChunkType());
        }
        if (previous != numRows) {
            throw new InvalidWireDataException("run-end-encoded column's runs end at row " + previous + ", but the "
                    + "column has " + numRows + " rows");
        }
    }

    /**
     * Checks that a run end follows the run end before it, and returns the run end.
     */
    private static long checkRunEnd(final long runEnd, final long previous, final int run) {
        if (runEnd <= previous) {
            throw new InvalidWireDataException("run-end-encoded column has run end " + runEnd + " at run " + run
                    + ", which does not follow the previous run end " + previous);
        }
        return runEnd;
    }

    /**
     * Checks that every non-null dictionary index refers to a value of the dictionary.
     *
     * @param indices the indices as read from the wire: a {@code Byte}, {@code Short}, {@code Int} or {@code Long}
     *        chunk, checked before any narrowing cast; a null index is the chunk type's null sentinel
     * @param dictionarySize the number of values in the dictionary
     */
    public static void checkDictionaryIndices(final Chunk<?> indices, final int dictionarySize) {
        final int size = indices.size();
        switch (indices.getChunkType()) {
            case Byte: {
                final ByteChunk<?> typed = indices.asByteChunk();
                for (int ii = 0; ii < size; ++ii) {
                    final byte index = typed.get(ii);
                    if (index != QueryConstants.NULL_BYTE && (index < 0 || index >= dictionarySize)) {
                        throw invalidDictionaryIndex(ii, index, dictionarySize);
                    }
                }
                break;
            }
            case Short: {
                final ShortChunk<?> typed = indices.asShortChunk();
                for (int ii = 0; ii < size; ++ii) {
                    final short index = typed.get(ii);
                    if (index != QueryConstants.NULL_SHORT && (index < 0 || index >= dictionarySize)) {
                        throw invalidDictionaryIndex(ii, index, dictionarySize);
                    }
                }
                break;
            }
            case Int: {
                final IntChunk<?> typed = indices.asIntChunk();
                for (int ii = 0; ii < size; ++ii) {
                    final int index = typed.get(ii);
                    if (index != QueryConstants.NULL_INT && (index < 0 || index >= dictionarySize)) {
                        throw invalidDictionaryIndex(ii, index, dictionarySize);
                    }
                }
                break;
            }
            case Long: {
                final LongChunk<?> typed = indices.asLongChunk();
                for (int ii = 0; ii < size; ++ii) {
                    final long index = typed.get(ii);
                    if (index != QueryConstants.NULL_LONG && (index < 0 || index >= dictionarySize)) {
                        throw invalidDictionaryIndex(ii, index, dictionarySize);
                    }
                }
                break;
            }
            default:
                throw new InvalidWireDataException(
                        "dictionary indices must be 8, 16, 32 or 64 bit integers, not " + indices.getChunkType());
        }
    }

    private static InvalidWireDataException invalidDictionaryIndex(
            final int row,
            final long index,
            final int dictionarySize) {
        return new InvalidWireDataException("row " + row + " refers to dictionary index " + index
                + ", but the dictionary has " + dictionarySize + " values");
    }

    /**
     * Checks that a buffer is long enough for the elements its field node declares.
     *
     * @param readerName the reader, for the message
     * @param bufferName the buffer, for the message
     * @param bufferLength the buffer length the message declares
     * @param bytesNeeded the bytes the declared elements occupy
     */
    public static void checkBufferHolds(
            final String readerName,
            final String bufferName,
            final long bufferLength,
            final long bytesNeeded) {
        if (bufferLength < bytesNeeded) {
            throw new InvalidWireDataException(readerName + ": the " + bufferName + " buffer holds " + bufferLength
                    + " bytes, but the declared elements need " + bytesNeeded);
        }
    }
}
