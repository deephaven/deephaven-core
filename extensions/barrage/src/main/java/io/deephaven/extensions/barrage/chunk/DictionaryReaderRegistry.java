//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.util.SafeCloseable;
import java.io.DataInput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.PrimitiveIterator;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Per-stream registry that maps Arrow dictionary ids to their decoded value chunks.
 *
 * <p>
 * When the barrage/Arrow reader encounters a {@link org.apache.arrow.flatbuf.DictionaryBatch} message, the reader calls
 * {@link #readAndUpdate} with the reader of the dictionary's values, which decodes the single-column body into a
 * {@code WritableChunk<Values>} and calls {@link #update(long, Chunk, boolean)} to install or append values.
 * {@link DictionaryChunkReader}s hold a reference to the registry and look up their id during {@code readChunk} to
 * expand index values to their logical type.
 *
 * <p>
 * Thread-safety: not thread-safe; single-threaded stream reading is assumed.
 */
public final class DictionaryReaderRegistry implements SafeCloseable {

    // GWT-friendly maps (vs. Long2ObjectOpenHashMap)
    private final Map<Long, DictionaryReaderValues> dictValues = new HashMap<>();

    /**
     * Installs or updates the dictionary for {@code dictId}.
     *
     * @param dictId the Arrow dictionary id
     * @param valuesChunk the decoded values for this batch; the values are copied into internal storage, and the caller
     *        retains ownership of the chunk
     * @param isDelta {@code false} to replace the whole dictionary; {@code true} to append
     */
    public void update(final long dictId, @NotNull final Chunk<Values> valuesChunk, final boolean isDelta) {
        if (isDelta) {
            dictValues.computeIfAbsent(dictId, id -> new DictionaryReaderValues(valuesChunk.getChunkType()))
                    .append(valuesChunk);
        } else {
            DictionaryReaderValues values = dictValues.get(dictId);
            if (values == null) {
                values = new DictionaryReaderValues(valuesChunk.getChunkType());
                dictValues.put(dictId, values);
            }
            values.replace(valuesChunk);
        }
    }

    /**
     * Reads the values of one dictionary batch, and installs or updates the dictionary for {@code dictId} with the
     * values.
     * <p>
     * Values of the Arrow Null type have no buffers, so no bytes back the value count that the batch declares. Every
     * such value is null, so the values are not decoded: the dictionary keeps only the count of the values, and
     * {@link DictionaryChunkReader} checks each index against that count. A batch of a few bytes then cannot make the
     * registry allocate a null for each value that the batch declares.
     *
     * @param dictId the Arrow dictionary id
     * @param valuesReader the reader of the dictionary's values
     * @param fieldNodeIter the field nodes of the dictionary batch
     * @param bufferInfoIter the buffer lengths of the dictionary batch
     * @param is the body of the dictionary batch
     * @param isDelta {@code false} to replace the whole dictionary; {@code true} to append
     * @throws InvalidWireDataException if the batch's declared sizes are invalid, or the batch would grow the
     *         dictionary past {@link Integer#MAX_VALUE} values
     */
    public void readAndUpdate(
            final long dictId,
            @NotNull final ChunkReader<? extends WritableChunk<Values>> valuesReader,
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            final boolean isDelta) throws IOException {
        if (valuesReader instanceof NullChunkReader) {
            // a Null node has no buffers, so only the node is read
            final int numValues = fieldNodeIter.next().numElements;
            final DictionaryReaderValues values =
                    dictValues.computeIfAbsent(dictId, id -> DictionaryReaderValues.ofNulls());
            if (isDelta) {
                values.appendNulls(numValues);
            } else {
                values.replaceWithNulls(numValues);
            }
            return;
        }
        try (final WritableChunk<Values> valuesChunk =
                valuesReader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0)) {
            update(dictId, valuesChunk, isDelta);
        }
    }

    /**
     * Returns the ordered dictionary values for {@code dictId}, or {@code null} if no dictionary has been received for
     * that id yet.
     */
    @Nullable
    public DictionaryReaderValues get(final long dictId) {
        return dictValues.get(dictId);
    }

    /** Releases all retained value chunks. */
    @Override
    public void close() {
        dictValues.values().forEach(DictionaryReaderValues::close);
        dictValues.clear();
    }
}
