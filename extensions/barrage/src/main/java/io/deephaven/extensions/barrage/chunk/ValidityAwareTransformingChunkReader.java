//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;
import java.util.function.Function;
import java.util.function.IntFunction;

/**
 * A {@link ChunkReader} that converts wire values into a different chunk type, and sets the null rows from the validity
 * buffer only after the conversion. Unlike a {@link TransformingChunkReader}, whose transformer sees each null row as
 * the null value of the wire type, a wire value whose bits equal that null value is converted like any other value.
 *
 * @param <WIRE_CHUNK_TYPE> the chunk type of the wire values
 * @param <DEST_CHUNK_TYPE> the chunk type of the converted values
 */
class ValidityAwareTransformingChunkReader<WIRE_CHUNK_TYPE extends WritableChunk<Values>, DEST_CHUNK_TYPE extends WritableChunk<Values>>
        extends BaseChunkReader<DEST_CHUNK_TYPE> {

    /**
     * Converts a range of wire values. The conversion does no null handling.
     */
    @FunctionalInterface
    interface Transformer<WIRE_CHUNK_TYPE, DEST_CHUNK_TYPE> {
        void transform(WIRE_CHUNK_TYPE src, int srcOffset, DEST_CHUNK_TYPE dst, int dstOffset, int length);
    }

    private final WireValueReader<WIRE_CHUNK_TYPE> wireReader;
    private final IntFunction<DEST_CHUNK_TYPE> chunkFactory;
    private final Function<WritableChunk<Values>, DEST_CHUNK_TYPE> castFunction;
    private final boolean transformNullRows;
    private final Transformer<WIRE_CHUNK_TYPE, DEST_CHUNK_TYPE> transformer;

    /**
     * @param transformNullRows whether the transformer may be given the unspecified values of null rows. Converting a
     *        whole chunk with one call is fastest for a cheap conversion that accepts every value; otherwise, the
     *        transformer is called once per run of non-null rows.
     */
    ValidityAwareTransformingChunkReader(
            @NotNull final WireValueReader<WIRE_CHUNK_TYPE> wireReader,
            @NotNull final IntFunction<DEST_CHUNK_TYPE> chunkFactory,
            @NotNull final Function<WritableChunk<Values>, DEST_CHUNK_TYPE> castFunction,
            final boolean transformNullRows,
            @NotNull final Transformer<WIRE_CHUNK_TYPE, DEST_CHUNK_TYPE> transformer) {
        this.wireReader = wireReader;
        this.chunkFactory = chunkFactory;
        this.castFunction = castFunction;
        this.transformNullRows = transformNullRows;
        this.transformer = transformer;
    }

    @Override
    public DEST_CHUNK_TYPE readChunk(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            @Nullable final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows) throws IOException {
        return wireReader.readWireValues(fieldNodeIter, bufferInfoIter, is, (wireValues, isValid) -> {
            final DEST_CHUNK_TYPE chunk = castOrCreateChunk(
                    outChunk, outOffset, wireValues.size(), totalRows, chunkFactory, castFunction);
            transform(wireValues, isValid, chunk, outOffset);
            return chunk;
        });
    }

    private void transform(
            final WIRE_CHUNK_TYPE wireValues,
            final LongChunk<Values> isValid,
            final DEST_CHUNK_TYPE chunk,
            final int outOffset) {
        final int numElements = wireValues.size();
        if (transformNullRows) {
            transformer.transform(wireValues, 0, chunk, outOffset, numElements);
        }
        // the start of the run of non-null rows that ends at ei
        int validStart = 0;
        for (int ei = 0; ei < numElements;) {
            final int bit = ei & 63;
            final int bitsLeftInThisWord = Math.min(64 - bit, numElements - ei);
            final long validityWord = isValid.get(ei >> 6) >>> bit;
            if ((validityWord & 1) == 1) {
                ei += Math.min(Long.numberOfTrailingZeros(~validityWord), bitsLeftInThisWord);
                continue;
            }
            if (!transformNullRows && validStart < ei) {
                transformer.transform(wireValues, validStart, chunk, outOffset + validStart, ei - validStart);
            }
            final int nulls = Math.min(Long.numberOfTrailingZeros(validityWord), bitsLeftInThisWord);
            chunk.fillWithNullValue(outOffset + ei, nulls);
            ei += nulls;
            validStart = ei;
        }
        if (!transformNullRows && validStart < numElements) {
            transformer.transform(wireValues, validStart, chunk, outOffset + validStart, numElements - validStart);
        }
    }
}
