//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.hashing.ToIntegerCast;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

/**
 * Reads an Arrow Run-End Encoded (REE) column from the wire into a flat Deephaven chunk.
 *
 * <p>
 * The REE parent array has logical length {@code numRows}, null_count 0, and <em>zero</em> buffers. The reader consumes
 * one parent {@link ChunkWriter.FieldNodeInfo} (no parent buffers), then reads the two children:
 * <ol>
 * <li>{@code run_ends} — non-nullable Int16/Int32/Int64, {@code numRuns} cumulative 1-based end indices (last ==
 * numRows)</li>
 * <li>{@code values} — the encoded value type, one value per run</li>
 * </ol>
 * The expanded flat output chunk has length {@code numRows} and the same element type as the values child.
 */
public class RunEndEncodedChunkReader extends BaseChunkReader<WritableChunk<Values>> {
    private final ChunkReader<? extends WritableChunk<Values>> runEndsReader;
    private final ChunkReader<? extends WritableChunk<Values>> valuesReader;
    private final ChunkType valuesChunkType;

    public RunEndEncodedChunkReader(
            @NotNull final ChunkReader<? extends WritableChunk<Values>> runEndsReader,
            @NotNull final ChunkReader<? extends WritableChunk<Values>> valuesReader,
            @NotNull final ChunkType valuesChunkType) {
        this.runEndsReader = runEndsReader;
        this.valuesReader = valuesReader;
        this.valuesChunkType = valuesChunkType;
    }

    @Override
    public WritableChunk<Values> readChunk(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            @Nullable final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows) throws IOException {

        // Consume the parent REE field node (logical length numRows, null_count 0).
        final ChunkWriter.FieldNodeInfo nodeInfo = fieldNodeIter.next();
        // REE parent has ZERO buffers — do NOT consume any entries from bufferInfoIter here.
        final int numRows = nodeInfo.numElements;

        // Read the run_ends (numRuns entries, cumulative end indices) and values (numRuns entries, one per run). The
        // parent has no buffers to bound numRows, so the children are read and checked before numRows sizes anything.
        try (final WritableChunk<Values> rawRunEnds =
                runEndsReader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0);
                final WritableChunk<Values> runValues =
                        readRunValues(fieldNodeIter, bufferInfoIter, is, rawRunEnds.size())) {
            if (numRows == 0) {
                return BaseChunkReader.castOrCreateChunk(
                        outChunk, outOffset, 0, totalRows, valuesChunkType::makeWritableChunk, c -> c);
            }

            // every row must fall in exactly one run before the kernel fills the chunk by run
            WireValidation.checkRunEnds(rawRunEnds, runValues.size(), numRows);

            final WritableChunk<Values> chunk = BaseChunkReader.castOrCreateChunk(
                    outChunk, outOffset, numRows, totalRows, valuesChunkType::makeWritableChunk, c -> c);
            final BarrageRunKernel kernel = BarrageRunKernel.makeBarrageRunKernel(valuesChunkType);
            final IntChunk<Values> intRunEnds = maybeCastToInt(rawRunEnds);
            try {
                kernel.decodeRunEnds(intRunEnds, runValues, chunk, outOffset);
            } finally {
                // Close only if a new chunk was allocated (for non-Int types)
                if (rawRunEnds.getChunkType() != ChunkType.Int) {
                    ((WritableIntChunk<Values>) intRunEnds).close();
                }
            }
            return chunk;
        }
    }

    /**
     * Reads the values child, which holds one value per run. A values child of the Arrow Null type has no buffers, so
     * no bytes back the element count that the child's field node declares: the count is checked against the run count,
     * which the run ends' buffers bound, before a chunk of nulls is made. Any other values child is read at the child's
     * own length, which the child's buffers bound.
     *
     * @param numRuns the number of run ends read
     * @return the run values
     * @throws InvalidWireDataException if a Null values child does not declare one value per run
     */
    private WritableChunk<Values> readRunValues(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            final int numRuns) throws IOException {
        if (!(valuesReader instanceof NullChunkReader)) {
            return valuesReader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0);
        }
        // a Null child has no buffers, so only the child's field node is read
        final int numRunValues = fieldNodeIter.next().numElements;
        WireValidation.checkRunCount(numRuns, numRunValues);
        return ((NullChunkReader<?>) valuesReader).makeNullChunk(numRunValues);
    }

    /**
     * Returns an {@link IntChunk} view of {@code runEnds}. For {@code Int} chunks, returns the chunk itself as an
     * IntChunk (no copy). For other integral types, allocates and returns a new {@link WritableIntChunk}; the caller is
     * responsible for closing it. Run-end values are chunk offsets and are never null.
     */
    private static IntChunk<Values> maybeCastToInt(final WritableChunk<Values> runEnds) {
        if (runEnds.getChunkType() == ChunkType.Int) {
            // No need to allocate a new chunk.
            return runEnds.asWritableIntChunk();
        }
        // WireValidation#checkRunEnds has bounded every run end by the row count, so none overflows an int
        final WritableIntChunk<Values> dst = WritableIntChunk.makeWritableChunk(runEnds.size());
        ToIntegerCast.castInto(runEnds, dst);
        return dst;
    }
}
