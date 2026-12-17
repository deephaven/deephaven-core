//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.impl.snapshot.SnapshotUtils;
import io.deephaven.engine.table.impl.sources.*;
import io.deephaven.chunk.*;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.util.QueryConstants;
import org.jetbrains.annotations.NotNull;

import javax.annotation.OverridingMethodsMustInvokeSuper;
import java.lang.ref.SoftReference;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Base class with shared boilerplate for {@link BlinkFirstChunkedOperator} and {@link BlinkLastChunkedOperator}.
 */
public abstract class BaseBlinkFirstOrLastChunkedOperator
        extends NoopStateChangeRecorder // We can never empty or reincarnate states since we ignore removes
        implements IterativeChunkedAggregationOperator {

    protected static final int COPY_CHUNK_SIZE = ArrayBackedColumnSource.BLOCK_SIZE;

    /**
     * The number of result columns. This is the size of {@link #resultColumns} and the length of {@link #inputColumns}
     * and {@link #outputColumns}.
     */
    protected final int numResultColumns;
    /**
     * Result columns, parallel to {@link #inputColumns} and {@link #outputColumns}.
     */
    private final Map<String, WritableColumnSource<?>> resultColumns;
    /**
     * <p>
     * Input columns, parallel to {@link #outputColumns} and {@link #resultColumns}.
     * <p>
     * These are the source columns from the upstream table, reinterpreted to primitives where applicable.
     */
    protected final ChunkSource.WithPrev<?>[] inputColumns;
    /**
     * <p>
     * Output columns, parallel to {@link #inputColumns} and {@link #resultColumns}.
     * <p>
     * These are the result columns, reinterpreted to primitives where applicable.
     */
    protected final WritableColumnSource<?>[] outputColumns;
    /**
     * Cached pointer to the most-recently allocated {@link #redirections}.
     */
    private SoftReference<LongArraySource> cachedRedirections;
    /**
     * Map from destination slot to first key. Only used during a step to keep track of the appropriate rows to copy
     * into the output columns.
     */
    protected LongArraySource redirections;
    /**
     * The number of destinations that existed when the current step began; destinations at or after this one were
     * created during the step. Zero during initialization.
     */
    protected int destinationsAtStepStart;
    /**
     * Destinations that had no value at the end of initialization and have not received one since, or {@code null} if
     * there are none. Every destination created after initialization receives a row in the step that creates it, so
     * this set only shrinks.
     */
    private BitSet emptyDestinations;
    /**
     * The number of destinations in {@link #emptyDestinations}.
     */
    private int emptyDestinationsCount;

    protected BaseBlinkFirstOrLastChunkedOperator(
            @NotNull final MatchPair[] resultPairs,
            @NotNull final Table blinkTable) {
        numResultColumns = resultPairs.length;
        inputColumns = new ChunkSource.WithPrev[numResultColumns];
        outputColumns = new WritableColumnSource[numResultColumns];
        final Map<String, WritableColumnSource<?>> resultColumnsMutable = new LinkedHashMap<>(numResultColumns);
        for (int ci = 0; ci < numResultColumns; ++ci) {
            final MatchPair resultPair = resultPairs[ci];
            final ColumnSource<?> streamSource = blinkTable.getColumnSource(resultPair.rightColumn());
            final WritableColumnSource<?> resultSource = ArrayBackedColumnSource.getMemoryColumnSource(0,
                    streamSource.getType(), streamSource.getComponentType());
            resultColumnsMutable.put(resultPair.leftColumn(), resultSource);
            inputColumns[ci] = SnapshotUtils.maybeWrapVector(ReinterpretUtils.maybeConvertToPrimitive(streamSource));
            // Note that ArrayBackedColumnSources implementations reinterpret very efficiently where applicable.
            outputColumns[ci] = (WritableColumnSource<?>) ReinterpretUtils.maybeConvertToPrimitive(resultSource);
            Assert.eq(inputColumns[ci].getChunkType(), "inputColumns[ci].getChunkType()",
                    outputColumns[ci].getChunkType(), "outputColumns[ci].getChunkType()");
        }
        resultColumns = Collections.unmodifiableMap(resultColumnsMutable);
        cachedRedirections = new SoftReference<>(redirections = new LongArraySource());
    }

    @Override
    public final Map<String, ? extends ColumnSource<?>> getResultColumns() {
        return resultColumns;
    }

    @Override
    public final boolean requiresRowKeys() {
        return true;
    }

    @Override
    @OverridingMethodsMustInvokeSuper
    public boolean resetForStep(@NotNull final TableUpdate upstream, final int startingDestinationsCount) {
        destinationsAtStepStart = startingDestinationsCount;
        if ((redirections = cachedRedirections.get()) == null) {
            cachedRedirections = new SoftReference<>(redirections = new LongArraySource());
            ensureCapacity(startingDestinationsCount);
        }
        return false;
    }

    /**
     * Record which destinations have no value at the end of initialization, and give the output columns null values for
     * them.
     *
     * @param destinationsCount The number of destinations created during initialization
     * @param initialRedirections The source row key for each destination, or {@link QueryConstants#NULL_LONG} if the
     *        destination received no rows
     * @return The destinations that received rows during initialization
     */
    protected final RowSet initializeEmptyDestinations(
            final int destinationsCount,
            @NotNull final LongArraySource initialRedirections) {
        final RowSetBuilderSequential filledBuilder = RowSetFactory.builderSequential();
        for (int destination = 0; destination < destinationsCount; ++destination) {
            if (initialRedirections.getUnsafe(destination) == QueryConstants.NULL_LONG) {
                if (emptyDestinations == null) {
                    emptyDestinations = new BitSet(destinationsCount);
                }
                emptyDestinations.set(destination);
                ++emptyDestinationsCount;
            } else {
                filledBuilder.appendKey(destination);
            }
        }
        if (emptyDestinations != null) {
            for (final WritableColumnSource<?> outputColumn : outputColumns) {
                outputColumn.ensureCapacity(destinationsCount, true);
            }
        }
        return filledBuilder.build();
    }

    /**
     * Whether any destination that had no value at the end of initialization still has none.
     *
     * @return Whether any destination is still empty
     */
    protected final boolean hasEmptyDestinations() {
        return emptyDestinations != null;
    }

    /**
     * Take a destination that had no value at the end of initialization and has not received one since. The caller is
     * about to give it a value, so it is no longer empty afterward.
     *
     * @param destination A destination that existed when the current step began
     * @return Whether {@code destination} was empty
     */
    protected final boolean takeEmptyDestination(final long destination) {
        if (emptyDestinations == null || !emptyDestinations.get((int) destination)) {
            return false;
        }
        emptyDestinations.clear((int) destination);
        if (--emptyDestinationsCount == 0) {
            emptyDestinations = null;
        }
        return true;
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Unsupported / illegal operations
    // -----------------------------------------------------------------------------------------------------------------

    @Override
    public final void removeChunk(BucketedContext bucketedContext, Chunk<? extends Values> values,
            LongChunk<? extends RowKeys> inputRowKeys, IntChunk<RowKeys> destinations,
            IntChunk<ChunkPositions> startPositions, IntChunk<ChunkLengths> length,
            WritableBooleanChunk<Values> stateModified) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final void modifyChunk(BucketedContext bucketedContext, Chunk<? extends Values> previousValues,
            Chunk<? extends Values> newValues, LongChunk<? extends RowKeys> postShiftRowKeys,
            IntChunk<RowKeys> destinations, IntChunk<ChunkPositions> startPositions,
            IntChunk<ChunkLengths> length, WritableBooleanChunk<Values> stateModified) {
        throw new IllegalStateException();
    }

    @Override
    public final void shiftChunk(BucketedContext bucketedContext, Chunk<? extends Values> previousValues,
            Chunk<? extends Values> newValues, LongChunk<? extends RowKeys> preShiftRowKeys,
            LongChunk<? extends RowKeys> postShiftRowKeys, IntChunk<RowKeys> destinations,
            IntChunk<ChunkPositions> startPositions, IntChunk<ChunkLengths> length,
            WritableBooleanChunk<Values> stateModified) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final void modifyRowKeys(BucketedContext context, LongChunk<? extends RowKeys> inputRowKeys,
            IntChunk<RowKeys> destinations, IntChunk<ChunkPositions> startPositions,
            IntChunk<ChunkLengths> length, WritableBooleanChunk<Values> stateModified) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final boolean removeChunk(SingletonContext singletonContext, int chunkSize,
            Chunk<? extends Values> values, LongChunk<? extends RowKeys> inputRowKeys,
            long destination) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final boolean modifyChunk(SingletonContext singletonContext, int chunkSize,
            Chunk<? extends Values> previousValues, Chunk<? extends Values> newValues,
            LongChunk<? extends RowKeys> postShiftRowKeys, long destination) {
        throw new IllegalStateException();
    }

    @Override
    public final boolean shiftChunk(SingletonContext singletonContext,
            Chunk<? extends Values> previousValues, Chunk<? extends Values> newValues,
            LongChunk<? extends RowKeys> preShiftRowKeys,
            LongChunk<? extends RowKeys> postShiftRowKeys, long destination) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final boolean modifyRowKeys(SingletonContext context, LongChunk<? extends RowKeys> rowKeys,
            long destination) {
        throw new UnsupportedOperationException();
    }
}
