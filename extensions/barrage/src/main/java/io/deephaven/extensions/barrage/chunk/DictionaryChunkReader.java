//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableByteChunk;
import io.deephaven.chunk.WritableCharChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableDoubleChunk;
import io.deephaven.chunk.WritableFloatChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.WritableShortChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.hashing.ToIntegerCast;
import io.deephaven.util.QueryConstants;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.DataInput;
import java.io.IOException;
import java.util.Iterator;
import java.util.PrimitiveIterator;

/**
 * Reads an Arrow Dictionary-Encoded column from the wire into a flat Deephaven chunk.
 *
 * <p>
 * The RecordBatch column contains an integer-index array (Int16/Int32/Int64) mapping each row to a position in the
 * dictionary. The dictionary values were received in earlier {@link org.apache.arrow.flatbuf.DictionaryBatch} messages
 * and are tracked in the {@link DictionaryReaderRegistry}.
 *
 * <p>
 * This reader consumes one {@link ChunkWriter.FieldNodeInfo} (the index column's node) and the corresponding buffers
 * (validity + index values), then expands the indices to the logical value type using the registry.
 */
public class DictionaryChunkReader extends BaseChunkReader<WritableChunk<Values>> {

    private final long dictId;
    private final ChunkReader<? extends WritableChunk<Values>> indexReader;
    private final ChunkType valuesChunkType;
    private final DictionaryReaderRegistry registry;

    public DictionaryChunkReader(
            final long dictId,
            @NotNull final ChunkReader<? extends WritableChunk<Values>> indexReader,
            @NotNull final ChunkType valuesChunkType,
            @NotNull final DictionaryReaderRegistry registry) {
        this.dictId = dictId;
        this.indexReader = indexReader;
        this.valuesChunkType = valuesChunkType;
        this.registry = registry;
    }

    @Override
    public WritableChunk<Values> readChunk(
            @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
            @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
            @NotNull final DataInput is,
            @Nullable final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows) throws IOException {

        // Read the raw index column (validity + index values).
        try (final WritableChunk<Values> rawIndices =
                indexReader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0)) {

            final int numRows = rawIndices.size();
            final DictionaryReaderValues dict;
            if (numRows == 0) {
                dict = null;
            } else {
                dict = registry.get(dictId);
                if (dict == null) {
                    throw new IOException("No DictionaryBatch received for dictionary id " + dictId
                            + " before RecordBatch that references it");
                }
            }

            final WritableChunk<Values> out = BaseChunkReader.castOrCreateChunk(
                    outChunk,
                    outOffset,
                    numRows,
                    totalRows,
                    valuesChunkType::makeWritableChunk,
                    c -> c);

            if (numRows == 0) {
                return out;
            }

            try {
                // An index past the dictionary's size would read the dictionary's spare pooled capacity. Each index is
                // checked where the index is used, rather than in a separate pass over the indices: a long index while
                // maybeCastToInt narrows the index, and every index while expandIndices looks the value up.
                final int dictSize = dict.size();
                final IntChunk<Values> intIndices = maybeCastToInt(rawIndices, dictSize);
                try {
                    if (dict.holdsOnlyNulls()) {
                        // A dictionary of Null values keeps only the count of the values, so no value is looked up:
                        // every row is null, once each index is known to refer to a value that the dictionary holds.
                        checkIndices(intIndices, dictSize);
                        out.fillWithNullValue(outOffset, numRows);
                    } else {
                        expandIndices(intIndices, dict, dictSize, out, outOffset, valuesChunkType);
                    }
                } finally {
                    // Only close if we allocated a new chunk (non-Int types)
                    if (intIndices != rawIndices) {
                        ((WritableIntChunk<Values>) intIndices).close();
                    }
                }

                return out;
            } catch (final Throwable t) {
                // a rejected column returns no chunk, so release the output if this reader allocated it
                if (outChunk == null) {
                    out.close();
                }
                throw t;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Index normalization
    // -------------------------------------------------------------------------

    /**
     * Returns an {@link IntChunk} view of {@code indices}. For {@code Int} chunks, returns the chunk itself (no copy).
     * For other integral types, allocates a new {@code WritableIntChunk} with null sentinels preserved; the caller must
     * close it (via cast to WritableIntChunk) when it differs from the argument.
     * <p>
     * A {@code long} index is checked against the dictionary here, because narrowing can turn an index outside the
     * dictionary into an index inside the dictionary. The narrower index types widen without loss, so
     * {@link #expandIndices} checks those indices.
     *
     * @throws InvalidWireDataException if a non-null {@code long} index does not refer to a value of the dictionary
     */
    private static IntChunk<Values> maybeCastToInt(final WritableChunk<Values> indices, final int dictSize) {
        if (indices.getChunkType() == ChunkType.Int) {
            // No need to allocate a new chunk.
            return indices.asWritableIntChunk();
        }
        final int size = indices.size();
        final WritableIntChunk<Values> dst = WritableIntChunk.makeWritableChunk(size);
        try {
            if (indices.getChunkType() == ChunkType.Long) {
                final LongChunk<Values> longIndices = indices.asLongChunk();
                for (int ii = 0; ii < size; ++ii) {
                    final long idx = longIndices.get(ii);
                    dst.set(ii, idx == QueryConstants.NULL_LONG
                            ? QueryConstants.NULL_INT
                            : WireValidation.checkDictionaryIndex(ii, idx, dictSize));
                }
            } else {
                ToIntegerCast.castIntoNullAware(indices, dst);
            }
        } catch (final Throwable t) {
            dst.close();
            throw t;
        }
        return dst;
    }

    /**
     * Checks that every non-null index refers to a value of a dictionary of {@code dictSize} values.
     *
     * @throws InvalidWireDataException if an index does not
     */
    private static void checkIndices(@NotNull final IntChunk<Values> indices, final int dictSize) {
        final int n = indices.size();
        for (int ii = 0; ii < n; ++ii) {
            final int idx = indices.get(ii);
            if (idx != QueryConstants.NULL_INT) {
                WireValidation.checkDictionaryIndex(ii, idx, dictSize);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Index expansion to values
    // -------------------------------------------------------------------------

    private static void expandIndices(
            @NotNull final IntChunk<Values> indices,
            @NotNull final DictionaryReaderValues dict,
            final int dictSize,
            @NotNull final WritableChunk<Values> out,
            final int outOffset,
            @NotNull final ChunkType valuesChunkType) {
        final int n = indices.size();
        switch (valuesChunkType) {
            case Byte: {
                final WritableByteChunk<Values> typedOut = out.asWritableByteChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_BYTE
                                    : dict.getByte(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Char: {
                final WritableCharChunk<Values> typedOut = out.asWritableCharChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_CHAR
                                    : dict.getChar(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Short: {
                final WritableShortChunk<Values> typedOut = out.asWritableShortChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_SHORT
                                    : dict.getShort(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Int: {
                final WritableIntChunk<Values> typedOut = out.asWritableIntChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_INT
                                    : dict.getInt(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Long: {
                final WritableLongChunk<Values> typedOut = out.asWritableLongChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_LONG
                                    : dict.getLong(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Float: {
                final WritableFloatChunk<Values> typedOut = out.asWritableFloatChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_FLOAT
                                    : dict.getFloat(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Double: {
                final WritableDoubleChunk<Values> typedOut = out.asWritableDoubleChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i,
                            idx == QueryConstants.NULL_INT ? QueryConstants.NULL_DOUBLE
                                    : dict.getDouble(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            case Object: {
                final WritableObjectChunk<Object, Values> typedOut = out.asWritableObjectChunk();
                for (int i = 0; i < n; ++i) {
                    final int idx = indices.get(i);
                    typedOut.set(outOffset + i, idx == QueryConstants.NULL_INT ? null
                            : dict.getObject(WireValidation.checkDictionaryIndex(i, idx, dictSize)));
                }
                break;
            }
            default:
                throw new IllegalStateException("Unexpected valuesChunkType: " + valuesChunkType);
        }
    }
}
