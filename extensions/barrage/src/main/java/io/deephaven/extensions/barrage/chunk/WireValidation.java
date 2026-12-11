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
     * Checks the offsets of a variable-length column (a list or a map): the first offset must not be negative, each
     * offset must be at least the one before it, and the last must not pass the end of the child, so that every row's
     * elements lie within the child.
     * <p>
     * The reader checks the order of the offsets while decoding them, in {@link BaseChunkReader#readOffsetBuffer}, so
     * the check costs no second pass over the offsets. Only a failed check walks the offsets, to name the bad row.
     *
     * @param offsets the offsets, {@code numElements + 1} of them
     * @param numElements the number of rows
     * @param childSize the number of elements in the child
     * @param lastOffset the value {@link BaseChunkReader#readOffsetBuffer} returned for {@code offsets}: the last
     *        offset, or -1 if an offset is negative or less than the offset before it
     */
    public static void checkOffsets(
            final IntChunk<?> offsets,
            final int numElements,
            final int childSize,
            final int lastOffset) {
        if (lastOffset < 0 || lastOffset > childSize) {
            throw invalidOffsets(offsets, numElements, childSize);
        }
    }

    private static InvalidWireDataException invalidOffsets(
            final IntChunk<?> offsets,
            final int numElements,
            final int childSize) {
        int previous = offsets.get(0);
        if (previous < 0) {
            return new InvalidWireDataException("first offset " + previous + " is negative");
        }
        for (int ii = 1; ii <= numElements; ++ii) {
            final int offset = offsets.get(ii);
            if (offset < previous) {
                return new InvalidWireDataException("offset " + offset + " of row " + (ii - 1)
                        + " ends before the row starts at " + previous);
            }
            previous = offset;
        }
        // the offsets are in order, so the failed check is the last offset against the child
        return new InvalidWireDataException("last offset " + previous + " passes the end of the child, which has "
                + childSize + " elements");
    }

    /**
     * Checks the offsets and sizes of a list-view column, so that every row's elements lie within the child. Every row
     * is checked, null or not, since the expansion kernels copy every row before nulls are applied.
     * <p>
     * The reader finds where the rows end while decoding the sizes, in {@link BaseChunkReader#readListViewSizeBuffer},
     * so the check costs no second pass over the offsets and sizes. Only a failed check walks the rows, to name the bad
     * row.
     *
     * @param offsets the offsets, one per row
     * @param sizes the sizes, one per row
     * @param numElements the number of rows
     * @param childSize the number of elements in the child
     * @param maxEnd the value {@link BaseChunkReader#readListViewSizeBuffer} returned for {@code offsets} and
     *        {@code sizes}: the largest row end, or -1 if an offset or size is negative
     */
    public static void checkListViews(
            final IntChunk<?> offsets,
            final IntChunk<?> sizes,
            final int numElements,
            final int childSize,
            final long maxEnd) {
        if (maxEnd < 0 || maxEnd > childSize) {
            throw invalidListViews(offsets, sizes, numElements, childSize);
        }
    }

    private static InvalidWireDataException invalidListViews(
            final IntChunk<?> offsets,
            final IntChunk<?> sizes,
            final int numElements,
            final int childSize) {
        for (int ii = 0; ii < numElements; ++ii) {
            final int offset = offsets.get(ii);
            final int size = sizes.get(ii);
            if (offset < 0 || size < 0 || (long) offset + size > childSize) {
                return new InvalidWireDataException("list view row " + ii + " (offset " + offset + ", size " + size
                        + ") does not lie within the child, which has " + childSize + " elements");
            }
        }
        // unreachable when maxEnd describes these offsets and sizes; a failed check must still reject the column
        return new InvalidWireDataException("list view rows do not lie within the child, which has " + childSize
                + " elements");
    }

    /**
     * Checks a fixed-size list column: the list size must be positive and the child must hold exactly the elements the
     * rows need, since the expansion kernels compute the row count from the child's size.
     *
     * @param listSize the list size the schema declares
     * @param numElements the number of rows
     * @param childSize the number of elements in the child
     */
    public static void checkFixedSizeList(final int listSize, final int numElements, final int childSize) {
        if (listSize <= 0) {
            throw new InvalidWireDataException("fixed-size list declares a list size of " + listSize);
        }
        if ((long) numElements * listSize != childSize) {
            throw new InvalidWireDataException("fixed-size list of " + numElements + " rows of " + listSize
                    + " elements has a child of " + childSize + " elements");
        }
    }

    /**
     * Checks that a buffer is long enough for the elements its field node declares.
     *
     * @param readerName the reader, for the message
     * @param bufferName the buffer, for the message
     * @param bufferLength the buffer length the message declares
     * @param bytesNeeded the bytes the declared elements occupy
     */
    public static void checkBufferLength(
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
