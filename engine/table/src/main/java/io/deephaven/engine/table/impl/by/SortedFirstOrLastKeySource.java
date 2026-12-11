//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.table.ChunkSource;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.SharedContext;
import io.deephaven.engine.table.impl.DefaultChunkSource;
import io.deephaven.engine.table.impl.chunkboxer.ChunkBoxer;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.compare.DoubleComparisons;
import io.deephaven.util.compare.FloatComparisons;
import io.deephaven.util.compare.ObjectComparisons;
import io.deephaven.util.type.TypeUtils;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

/**
 * The sort key of a SortedFirst or SortedLast aggregation over many sort columns: a {@link ChunkSource} of {@link Key
 * Keys}, each holding one row's boxed sort column values, that order rows as a table sort orders them. A primitive
 * float or double column compares as the sort compares it, with -0.0 equal to 0.0 and NaN after every other value;
 * every other column compares as {@link ObjectComparisons#compare(Object, Object)}.
 */
final class SortedFirstOrLastKeySource implements DefaultChunkSource.WithPrev<Values> {

    private final ColumnSource<?>[] columnSources;
    /** The chunk type of each sort column, which selects how its values compare; shared by every key. */
    private final ChunkType[] chunkTypes;

    /**
     * @param columnSources the sort columns, in sort order; the array must not change after this call
     */
    SortedFirstOrLastKeySource(@NotNull final ColumnSource<?>[] columnSources) {
        this.columnSources = columnSources;
        this.chunkTypes = Arrays.stream(columnSources).map(ColumnSource::getChunkType).toArray(ChunkType[]::new);
    }

    /**
     * One row's sort column values, ordered column by column. Keys are compared, never hashed; {@code compareTo} is not
     * consistent with {@code equals}, which is identity.
     */
    static final class Key implements Comparable<Key> {
        private final ChunkType[] chunkTypes;
        private final Object[] values;

        private Key(@NotNull final ChunkType[] chunkTypes, @NotNull final Object[] values) {
            this.chunkTypes = chunkTypes;
            this.values = values;
        }

        @Override
        public int compareTo(@NotNull final Key other) {
            for (int ci = 0; ci < values.length; ++ci) {
                final Object lhs = values[ci];
                final Object rhs = other.values[ci];
                final int comparison;
                switch (chunkTypes[ci]) {
                    case Float:
                        comparison =
                                FloatComparisons.compare(TypeUtils.unbox((Float) lhs), TypeUtils.unbox((Float) rhs));
                        break;
                    case Double:
                        comparison =
                                DoubleComparisons.compare(TypeUtils.unbox((Double) lhs), TypeUtils.unbox((Double) rhs));
                        break;
                    default:
                        comparison = ObjectComparisons.compare(lhs, rhs);
                        break;
                }
                if (comparison != 0) {
                    return comparison;
                }
            }
            return 0;
        }

        @Override
        public String toString() {
            return Arrays.toString(values);
        }
    }

    @Override
    public ChunkType getChunkType() {
        return ChunkType.Object;
    }

    @Override
    public void fillChunk(@NotNull final ChunkSource.FillContext context,
            @NotNull final WritableChunk<? super Values> destination, @NotNull final RowSequence rowSequence) {
        fill((FillContext) context, destination.asWritableObjectChunk(), rowSequence, false);
    }

    @Override
    public void fillPrevChunk(@NotNull final ChunkSource.FillContext context,
            @NotNull final WritableChunk<? super Values> destination, @NotNull final RowSequence rowSequence) {
        fill((FillContext) context, destination.asWritableObjectChunk(), rowSequence, true);
    }

    private void fill(@NotNull final FillContext context,
            @NotNull final WritableObjectChunk<Object, ? super Values> destination,
            @NotNull final RowSequence rowSequence,
            final boolean usePrev) {
        final int numColumns = columnSources.length;
        final ObjectChunk<?, ? extends Values>[] boxedValues = context.boxedValues;
        for (int ci = 0; ci < numColumns; ++ci) {
            final Chunk<? extends Values> columnValues = usePrev
                    ? columnSources[ci].getPrevChunk(context.columnContexts[ci], rowSequence)
                    : columnSources[ci].getChunk(context.columnContexts[ci], rowSequence);
            boxedValues[ci] = context.boxers[ci].box(columnValues);
        }
        final int size = rowSequence.intSize();
        destination.setSize(size);
        for (int ii = 0; ii < size; ++ii) {
            final Object[] rowValues = new Object[numColumns];
            for (int ci = 0; ci < numColumns; ++ci) {
                rowValues[ci] = boxedValues[ci].get(ii);
            }
            destination.set(ii, new Key(chunkTypes, rowValues));
        }
    }

    private static final class FillContext implements ChunkSource.FillContext {
        private final ChunkSource.GetContext[] columnContexts;
        private final ChunkBoxer.BoxerKernel[] boxers;
        /** Each column's boxed values for the fill in progress; the keys hold their own copies. */
        private final ObjectChunk<?, ? extends Values>[] boxedValues;

        private FillContext(final int chunkCapacity, @NotNull final ColumnSource<?>[] columnSources) {
            columnContexts = Arrays.stream(columnSources).map(cs -> cs.makeGetContext(chunkCapacity))
                    .toArray(ChunkSource.GetContext[]::new);
            boxers = Arrays.stream(columnSources).map(cs -> ChunkBoxer.getBoxer(cs.getChunkType(), chunkCapacity))
                    .toArray(ChunkBoxer.BoxerKernel[]::new);
            // noinspection unchecked
            boxedValues = new ObjectChunk[columnSources.length];
        }

        @Override
        public void close() {
            SafeCloseable.closeAll(columnContexts);
            SafeCloseable.closeAll(boxers);
        }
    }

    @Override
    public ChunkSource.FillContext makeFillContext(final int chunkCapacity, final SharedContext sharedContext) {
        return new FillContext(chunkCapacity, columnSources);
    }
}
