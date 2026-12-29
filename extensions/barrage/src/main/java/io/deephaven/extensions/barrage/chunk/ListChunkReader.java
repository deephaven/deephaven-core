//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

public class ListChunkReader<T> extends BaseChunkReader<WritableObjectChunk<T, Values>> {
    public enum Mode {
        FIXED, VARIABLE, VIEW
    }

    private static final String DEBUG_NAME = "ListChunkReader";

    private final Mode mode;
    private final int fixedSizeLength;
    private final ExpansionKernel<?> kernel;
    private final ChunkReader<? extends WritableChunk<Values>> componentReader;

    public ListChunkReader(
            final Mode mode,
            final int fixedSizeLength,
            final ExpansionKernel<?> kernel,
            final ChunkReader<? extends WritableChunk<Values>> componentReader) {
        this.mode = mode;
        this.fixedSizeLength = fixedSizeLength;
        this.componentReader = componentReader;
        this.kernel = kernel;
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
        final long validityBufferLength = bufferInfoIter.nextLong();
        // have an offsets buffer if not every element is the same length
        final long offsetsBufferLength = mode == Mode.FIXED ? 0 : bufferInfoIter.nextLong();
        // have a lengths buffer if ListView instead of List
        final long lengthsBufferLength = mode != Mode.VIEW ? 0 : bufferInfoIter.nextLong();

        if (nodeInfo.numElements == 0) {
            // must consume any advertised inner payload even though there "aren't any rows"
            is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME,
                    validityBufferLength + offsetsBufferLength + lengthsBufferLength));
            try (final WritableChunk<Values> ignored =
                    readChildChunk(componentReader, fieldNodeIter, bufferInfoIter, is, 0)) {
                return BaseChunkReader.castOrCreateChunk(
                        outChunk,
                        outOffset,
                        0,
                        totalRows,
                        WritableObjectChunk::makeWritableChunk,
                        WritableChunk::asWritableObjectChunk);
            }
        }

        // the offsets and lengths must cover every declared element before the element count sizes any allocation
        final int numValidityLongs = (nodeInfo.numElements + 63) / 64;
        // a short validity buffer leaves the rows past its end valid, so only the words that the buffer holds,
        // including a final partial word, are stored; a fixed-size list has no offsets to bound its row count, and its
        // child is read only later
        final int numStoredValidityLongs =
                (int) Math.min(numValidityLongs, (validityBufferLength + Long.BYTES - 1) / Long.BYTES);
        // count in long arithmetic: an element count of Integer.MAX_VALUE would overflow an int offset count
        final long offsetCount = nodeInfo.numElements + (mode == Mode.VARIABLE ? 1L : 0L);
        final long offBufRead = offsetCount * Integer.BYTES;
        final long lenBufRead = ((long) nodeInfo.numElements) * Integer.BYTES;
        if (mode != Mode.FIXED) {
            WireValidation.checkBufferLength(DEBUG_NAME, "offsets", offsetsBufferLength, offBufRead);
        }
        if (mode == Mode.VIEW) {
            WireValidation.checkBufferLength(DEBUG_NAME, "sizes", lengthsBufferLength, lenBufRead);
        }
        final int numOffsets = LongSizedDataStructure.intSize(DEBUG_NAME, offsetCount);
        try (final WritableLongChunk<Values> isValid = WritableLongChunk.makeWritableChunk(numStoredValidityLongs);
                final WritableIntChunk<ChunkPositions> offsets = mode == Mode.FIXED
                        ? null
                        : WritableIntChunk.makeWritableChunk(numOffsets);
                final WritableIntChunk<ChunkLengths> lengths = mode != Mode.VIEW
                        ? null
                        : WritableIntChunk.makeWritableChunk(nodeInfo.numElements)) {

            readValidityBuffer(is, numStoredValidityLongs, validityBufferLength, isValid, DEBUG_NAME);

            // Read offsets; a list's offsets are checked for order while they are decoded, and a list view's
            // offsets have no order to check
            int lastOffset = 0;
            if (offsets != null) {
                if (mode == Mode.VARIABLE) {
                    lastOffset = readOffsetBuffer(is, offsets, numOffsets);
                } else {
                    readIntBuffer(is, offsets, numOffsets);
                }
                if (offBufRead < offsetsBufferLength) {
                    is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, offsetsBufferLength - offBufRead));
                }
            }

            // Read lengths, finding where the list views end within the child while decoding them:
            long maxViewEnd = 0;
            if (lengths != null) {
                maxViewEnd = readListViewSizeBuffer(is, offsets, lengths, nodeInfo.numElements);
                if (lenBufRead < lengthsBufferLength) {
                    is.skipBytes(LongSizedDataStructure.intSize(DEBUG_NAME, lengthsBufferLength - lenBufRead));
                }
            }

            final WritableChunk<Values> innerChunk;
            if (mode != Mode.FIXED && componentReader instanceof NullChunkReader) {
                // A Null child sends no buffers, so no bytes back the element count in the child's field node; reading
                // the child at that count would let a tiny message allocate up to 2^31-1 nulls. Every element is null,
                // so the rows are rewritten to need only the nulls that valid rows return, and only those are made.
                final int childLength = fieldNodeIter.next().numElements;
                if (mode == Mode.VARIABLE) {
                    // reject offsets past the declared child, as for any other child
                    WireValidation.checkOffsets(offsets, nodeInfo.numElements, childLength, lastOffset);
                    // repack the offsets from 0: a valid row keeps its length, and a null row gets length 0, so that
                    // neither gaps between rows nor null rows' spans need any nulls
                    int rowStart = offsets.get(0);
                    int numHeld = 0; // the nulls that the valid rows before row ii hold
                    offsets.set(0, 0);
                    for (int ii = 0; ii < nodeInfo.numElements; ++ii) {
                        final int rowEnd = offsets.get(ii + 1);
                        if (isValidRow(isValid, numStoredValidityLongs, ii)) {
                            numHeld += rowEnd - rowStart;
                        }
                        rowStart = rowEnd;
                        offsets.set(ii + 1, numHeld);
                    }
                    lastOffset = numHeld;
                    innerChunk = ((NullChunkReader<?>) componentReader).makeNullChunk(numHeld);
                } else {
                    // reject rows past the declared child, as for any other child
                    WireValidation.checkListViews(offsets, lengths, nodeInfo.numElements, childLength, maxViewEnd);
                    // a list view's rows may overlap, so repacking does not apply: every row starts at offset 0 of one
                    // chunk of nulls as long as the longest valid row, and a null row gets length 0
                    int longestView = 0;
                    for (int ii = 0; ii < nodeInfo.numElements; ++ii) {
                        offsets.set(ii, 0);
                        if (!isValidRow(isValid, numStoredValidityLongs, ii)) {
                            lengths.set(ii, 0);
                        }
                        longestView = Math.max(longestView, lengths.get(ii));
                    }
                    maxViewEnd = longestView;
                    innerChunk = ((NullChunkReader<?>) componentReader).makeNullChunk(longestView);
                }
            } else {
                innerChunk = componentReader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0);
            }
            try (final WritableChunk<Values> inner = innerChunk) {
                // every row's elements must lie within the child before the kernel copies them out of it
                if (mode == Mode.FIXED) {
                    WireValidation.checkFixedSizeList(fixedSizeLength, nodeInfo.numElements, inner.size());
                } else if (mode == Mode.VARIABLE) {
                    WireValidation.checkOffsets(offsets, nodeInfo.numElements, inner.size(), lastOffset);
                } else {
                    WireValidation.checkListViews(offsets, lengths, nodeInfo.numElements, inner.size(),
                            maxViewEnd);
                }

                // the kernel allocates the result, if the caller supplied none, once the child bounds the row count
                // noinspection unchecked
                final WritableObjectChunk<T, Values> chunk = (WritableObjectChunk<T, Values>) kernel.contract(
                        inner, fixedSizeLength, offsets, lengths, outChunk, outOffset, totalRows);
                if (outChunk != null) {
                    // expect our kernel to have returned the same chunk
                    Assert.eq(chunk, "chunk", outChunk, "outChunk");
                }

                long nextValid = 0;
                // the rows past the stored validity words are valid
                final int numRowsWithValidity = (int) Math.min(nodeInfo.numElements, numStoredValidityLongs * 64L);
                for (int ii = 0; ii < numRowsWithValidity;) {
                    if ((ii % 64) == 0) {
                        nextValid = ~isValid.get(ii / 64);
                    }
                    if ((nextValid & 0x1) == 0x1) {
                        chunk.set(outOffset + ii, null);
                    }
                    final int numToSkip = Math.min(
                            Long.numberOfTrailingZeros(nextValid & (~0x1)),
                            64 - (ii % 64));
                    nextValid >>= numToSkip;
                    ii += numToSkip;
                }
                return chunk;
            }
        }
    }

    /**
     * Returns whether {@code row} is valid: its bit in the stored validity words is set, or the row lies past the
     * stored words, which leaves the row valid.
     */
    private static boolean isValidRow(
            @NotNull final LongChunk<Values> isValid,
            final int numStoredValidityLongs,
            final int row) {
        return row >= numStoredValidityLongs * 64L || ((isValid.get(row / 64) >>> (row % 64)) & 1L) != 0;
    }
}
