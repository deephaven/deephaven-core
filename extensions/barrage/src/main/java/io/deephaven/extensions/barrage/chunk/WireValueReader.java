//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import org.jetbrains.annotations.NotNull;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

/**
 * Reads a column's wire values together with the rows that are null, rather than marking a null row with the Deephaven
 * null value of the wire type as {@link ChunkReader#readChunk} does. A value whose bits happen to equal that null value
 * stays distinct from a null row, so that a reader can convert the value to a type that has room for the value: the
 * {@code uint8} 128 has the bits of {@code NULL_BYTE}.
 *
 * @param <WIRE_CHUNK_TYPE> the chunk type of the wire values
 */
interface WireValueReader<WIRE_CHUNK_TYPE extends WritableChunk<Values>> {

    /**
     * Builds a result from the wire values and the null rows. The reader releases both once this returns, so the result
     * must not refer to them.
     */
    @FunctionalInterface
    interface ResultBuilder<WIRE_CHUNK_TYPE extends WritableChunk<Values>, RESULT> {
        /**
         * @param wireValues one value per element; the value of a null element is unspecified
         * @param isValid a bitmap of 64 elements per word, with the bit of each non-null element set; bits past the
         *        last element are unspecified
         * @return the result to return from {@link WireValueReader#readWireValues}
         */
        RESULT build(@NotNull WIRE_CHUNK_TYPE wireValues, @NotNull LongChunk<Values> isValid);
    }

    /**
     * Reads the column's wire values and hands them to {@code resultBuilder}. If the options ask for Deephaven nulls,
     * then the null value of the wire type is the only mark of a null row, so each such value is reported as null.
     *
     * @param fieldNodeIter the field nodes, positioned at the column's
     * @param bufferInfoIter the buffer lengths, positioned at the column's
     * @param is the message body, positioned at the column's buffers
     * @param resultBuilder builds the result from the values
     * @return the result that {@code resultBuilder} builds
     */
    <RESULT> RESULT readWireValues(
            @NotNull Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull DataInput is,
            @NotNull ResultBuilder<WIRE_CHUNK_TYPE, RESULT> resultBuilder) throws IOException;
}
