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
import io.deephaven.engine.table.impl.sort.permute.PermuteKernel;
import io.deephaven.engine.table.impl.sort.timsort.LongIntTimsortKernel;
import io.deephaven.engine.table.impl.util.ChunkUtils;
import io.deephaven.engine.table.impl.sources.*;
import io.deephaven.chunk.*;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSequenceFactory;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseableArray;
import io.deephaven.util.annotations.TestUseOnly;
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
        // We never empty a state since we ignore removes, but a state that was empty at initialization is reincarnated
        // when it receives its first row
        extends BasicStateChangeRecorder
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
     * Permute kernels, parallel to {@link #outputColumns}.
     */
    private final PermuteKernel[] permuteKernels;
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
    /**
     * Whether the destinations that were empty at the end of initialization are in the result row set, as they are when
     * the aggregation preserves empty groups. Otherwise they are added to the result when they receive their first row.
     */
    private boolean emptyDestinationsInResult;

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
        permuteKernels = new PermuteKernel[numResultColumns];
        for (int ci = 0; ci < numResultColumns; ++ci) {
            permuteKernels[ci] = PermuteKernel.makePermuteKernel(outputColumns[ci].getChunkType());
        }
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
     * Clear the soft references this operator holds, as the garbage collector may between steps.
     */
    @TestUseOnly
    @OverridingMethodsMustInvokeSuper
    void clearSoftReferences() {
        cachedRedirections.clear();
    }

    /**
     * Record which destinations have no value at the end of initialization. If they are in the result row set, give the
     * output columns null values for them.
     *
     * @param resultRowSet The row set of the result table
     * @param destinationsCount The number of destinations created during initialization
     * @param initialRedirections The source row key for each destination, or {@link QueryConstants#NULL_LONG} if the
     *        destination received no rows
     * @return The destinations that received rows during initialization
     */
    protected final RowSet initializeEmptyDestinations(
            @NotNull final RowSet resultRowSet,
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
        // The result holds either every empty destination or none of them, so one of them decides for all
        emptyDestinationsInResult =
                emptyDestinations != null && resultRowSet.find(emptyDestinations.nextSetBit(0)) >= 0;
        if (emptyDestinationsInResult) {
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
     * Whether the destinations that were empty at the end of initialization are in the result row set, so that giving
     * one a value modifies a row of the result rather than adding one.
     *
     * @return Whether the empty destinations are in the result row set
     */
    protected final boolean emptyDestinationsInResult() {
        return emptyDestinationsInResult;
    }

    /**
     * One more than the greatest destination that had no value at the end of initialization and has not received one
     * since.
     *
     * @return The end of the range that holds every empty destination, or zero if none remain
     */
    protected final int emptyDestinationsEnd() {
        return emptyDestinations == null ? 0 : emptyDestinations.length();
    }

    /**
     * Take a destination that had no value at the end of initialization and has not received one since. The caller is
     * about to give it a value, so it is no longer empty afterward, and it is recorded as reincarnated.
     *
     * @param destination A destination; only one that existed at the end of initialization can be empty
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
        onReincarnated(destination);
        return true;
    }

    /**
     * <p>
     * For each destination slot, map to a source row key and copy source values to destination slots for all result
     * columns. The source row keys need not be in the same order as the destinations.
     *
     * <p>
     * This implementation proceeds chunk-wise in the following manner:
     * <ol>
     * <li>Get a chunk of destination slots</li>
     * <li>Fill a chunk of source indices</li>
     * <li>Sort the chunk of source indices</li>
     * <lI>For each input column: get a chunk of input values, permute it into a chunk of destination values, and then
     * fill the output column</lI>
     * </ol>
     *
     * @param sourceRedirections The source row key for each destination slot
     * @param destinations The destination slots to copy as an {@link RowSequence}
     */
    protected final void copyPermutedToResult(
            @NotNull final LongArraySource sourceRedirections,
            @NotNull final RowSequence destinations) {
        if (destinations.isEmpty()) {
            return;
        }
        final int chunkSize = (int) Math.min(COPY_CHUNK_SIZE, destinations.size());
        final ChunkSource.GetContext[] inputContexts = new ChunkSource.GetContext[numResultColumns];
        final ChunkSink.FillFromContext[] outputContexts = new ChunkSink.FillFromContext[numResultColumns];
        // noinspection unchecked
        final WritableChunk<Values>[] outputChunks = new WritableChunk[numResultColumns];
        try (final RowSequence.Iterator destinationsIterator = destinations.getRowSequenceIterator();
                final ChunkSource.FillContext redirectionsContext = sourceRedirections.makeFillContext(chunkSize);
                final WritableLongChunk<RowKeys> sourceIndices = WritableLongChunk.makeWritableChunk(chunkSize);
                final WritableIntChunk<ChunkPositions> sourceIndicesOrder =
                        WritableIntChunk.makeWritableChunk(chunkSize);
                final LongIntTimsortKernel.LongIntSortKernelContext<RowKeys, ChunkPositions> sortKernelContext =
                        LongIntTimsortKernel.createContext(chunkSize);
                final SharedContext inputSharedContext = SharedContext.makeSharedContext();
                final SafeCloseableArray<ChunkSource.GetContext> ignored1 = new SafeCloseableArray<>(inputContexts);
                final SafeCloseableArray<ChunkSink.FillFromContext> ignored2 =
                        new SafeCloseableArray<>(outputContexts);
                final SafeCloseableArray<WritableChunk<Values>> ignored3 = new SafeCloseableArray<>(outputChunks)) {
            for (int ci = 0; ci < numResultColumns; ++ci) {
                inputContexts[ci] = inputColumns[ci].makeGetContext(chunkSize, inputSharedContext);
                final WritableColumnSource<?> outputColumn = outputColumns[ci];
                outputContexts[ci] = outputColumn.makeFillFromContext(chunkSize);
                outputChunks[ci] = outputColumn.getChunkType().makeWritableChunk(chunkSize);
                outputColumn.ensureCapacity(destinations.lastRowKey() + 1, false);
            }

            while (destinationsIterator.hasMore()) {
                final RowSequence sliceDestinations =
                        destinationsIterator.getNextRowSequenceWithLength(chunkSize);
                sourceRedirections.fillChunk(redirectionsContext, WritableLongChunk.upcast(sourceIndices),
                        sliceDestinations);
                sourceIndicesOrder.setSize(sourceIndices.size());
                ChunkUtils.fillInOrder(sourceIndicesOrder);
                LongIntTimsortKernel.sort(sortKernelContext, sourceIndicesOrder, sourceIndices);

                try (final RowSequence sliceSources =
                        RowSequenceFactory.wrapRowKeysChunkAsRowSequence(WritableLongChunk.downcast(sourceIndices))) {
                    for (int ci = 0; ci < numResultColumns; ++ci) {
                        final Chunk inputChunk =
                                inputColumns[ci].getChunk(inputContexts[ci], sliceSources);
                        permuteKernels[ci].permute(inputChunk, sourceIndicesOrder, outputChunks[ci]);
                        outputColumns[ci].fillFromChunk(outputContexts[ci], outputChunks[ci], sliceDestinations);
                    }
                    inputSharedContext.reset();
                }
            }
        }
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
