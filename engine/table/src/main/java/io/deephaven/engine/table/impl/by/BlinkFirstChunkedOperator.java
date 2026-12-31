//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.table.*;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderRandom;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSequenceFactory;
import io.deephaven.engine.rowset.impl.ShiftedRowSequence;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.ChunkSink;
import io.deephaven.chunk.*;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseableArray;
import io.deephaven.util.annotations.TestUseOnly;
import org.jetbrains.annotations.NotNull;

import java.lang.ref.SoftReference;
import java.util.Arrays;

/**
 * A firstBy aggregation operator for blink tables.
 *
 * @see Table#BLINK_TABLE_ATTRIBUTE
 */
public class BlinkFirstChunkedOperator extends BaseBlinkFirstOrLastChunkedOperator {

    /**
     * <p>
     * The next destination slot that we expect to be used.
     * <p>
     * Any destination less than this one can safely be ignored while processing adds since the first row can never
     * change once a destination has been created given that we ignore removes.
     */
    private long nextDestination;

    /**
     * <p>
     * The first destination that we used on the current step (if we used any). At the very beginning of a step, this is
     * equivalent to {@link #nextDestination} and also the result table's size.
     * <p>
     * We use this as an offset shift for {@code redirections}, so that {@code redirections} only needs to hold first
     * source keys for newly-added destinations, rather than the entire space.
     * <p>
     * At the end of a step, this is updated to prepare for the next step.
     */
    private long firstDestinationThisStep;

    /**
     * Whether initialization is complete. During initialization, destinations need not be created in order or receive
     * rows when they are created, so {@link #redirections} is indexed by destination and holds
     * {@link QueryConstants#NULL_LONG} for each destination that has no row yet.
     */
    private boolean initialized;

    /**
     * Cached pointer to the most-recently allocated {@link #emptyRedirections}.
     */
    private SoftReference<LongArraySource> cachedEmptyRedirections;

    /**
     * Map from a destination that was empty when the step began to its first source row key, indexed by destination.
     * Only used during a step in which such a destination receives its first row.
     */
    private LongArraySource emptyRedirections;

    /**
     * The destinations that were empty when the step began and received their first row during it, or {@code null} if
     * there are none.
     */
    private RowSetBuilderRandom filledEmptyDestinationsBuilder;

    BlinkFirstChunkedOperator(@NotNull final MatchPair[] resultPairs, @NotNull final Table blinkTable) {
        super(resultPairs, blinkTable);
    }

    @Override
    public final boolean unchunkedRowSet() {
        return true;
    }

    @Override
    public final void startTrackingPrevValues() {
        // Since there are no removes, the value at a key in outputColumns changes only when a destination that was
        // empty at the end of initialization receives its first row. That modifies a row of the result only if the
        // empty destinations are in it; otherwise the destination is added.
        if (emptyDestinationsInResult()) {
            Arrays.stream(outputColumns).forEach(ColumnSource::startTrackingPrevValues);
        }
    }

    @Override
    public void ensureCapacity(final long tableSize) {
        redirections.ensureCapacity(tableSize - firstDestinationThisStep, !initialized);
    }

    @Override
    public void addChunk(final BucketedContext bucketedContext,
            final Chunk<? extends Values> values, // Unused
            @NotNull final LongChunk<? extends RowKeys> inputRowKeys,
            @NotNull final IntChunk<RowKeys> destinations,
            @NotNull final IntChunk<ChunkPositions> startPositions,
            final IntChunk<ChunkLengths> length, // Unused
            @NotNull final WritableBooleanChunk<Values> stateModified) {

        if (!initialized) {
            for (int ii = 0; ii < startPositions.size(); ++ii) {
                final int startPosition = startPositions.get(ii);
                assignInitialFirst(destinations.get(startPosition), inputRowKeys.get(startPosition));
            }
            return;
        }

        final StreamFirstBucketedContext context = (StreamFirstBucketedContext) bucketedContext;

        long maxDestination = nextDestination - 1;

        // we can essentially do a radix sort; anything less than nextDestination is not of interest; everything else
        // must fall between nextDestination and our chunk size
        context.rowKeyToInsert.fillWithValue(0, startPositions.size(), Long.MAX_VALUE);
        for (int ii = 0; ii < startPositions.size(); ++ii) {
            final int startPosition = startPositions.get(ii);
            final int destination = destinations.get(startPosition);
            if (destination >= nextDestination) {
                Assert.lt(destination, "destination", nextDestination + startPositions.size(),
                        "nextDestination + startPositions.size()");
                maxDestination = Math.max(destination, maxDestination);

                final long inputRowKey = inputRowKeys.get(startPosition);
                final int index = (int) (destination - nextDestination);

                context.destinationsToInsert.set(index, destination);
                context.rowKeyToInsert.set(index, Math.min(context.rowKeyToInsert.get(index), inputRowKey));
            } else if (takeEmptyDestination(destination)) {
                // Rows arrive in row key order, so the first run for a destination holds its first row.
                assignEmptyFirst(destination, inputRowKeys.get(startPosition));
                stateModified.set(ii, true);
            }
        }
        context.destinationsToInsert.setSize((int) (maxDestination - nextDestination + 1));
        context.rowKeyToInsert.setSize((int) (maxDestination - nextDestination + 1));

        for (int ii = 0; ii < context.destinationsToInsert.size(); ++ii) {
            final int destination = context.destinationsToInsert.get(ii);
            final long rowKey = context.rowKeyToInsert.get(ii);
            redirections.set(destination - firstDestinationThisStep, rowKey);
        }

        nextDestination = maxDestination + 1;
    }

    @Override
    public boolean addChunk(final SingletonContext context, // Unused
            final int chunkSize,
            final Chunk<? extends Values> values, // Unused
            @NotNull final LongChunk<? extends RowKeys> inputRowKeys,
            final long destination) {
        if (chunkSize == 0) {
            return false;
        }
        return maybeAssignFirst(destination, inputRowKeys.get(0));
    }

    @Override
    public boolean addRowSet(final SingletonContext context,
            @NotNull final RowSet rowSet,
            final long destination) {
        if (rowSet.isEmpty()) {
            return false;
        }
        return maybeAssignFirst(destination, rowSet.firstRowKey());
    }

    private boolean maybeAssignFirst(final long destination, final long sourceIndexKey) {
        if (!initialized) {
            return assignInitialFirst(destination, sourceIndexKey);
        }
        if (destination < nextDestination) {
            // Skip anything that already has a first key, it cannot change
            if (!takeEmptyDestination(destination)) {
                return false;
            }
            assignEmptyFirst(destination, sourceIndexKey);
            return true;
        }
        if (destination == nextDestination) {
            redirections.set(nextDestination++ - firstDestinationThisStep, sourceIndexKey);
        } else {
            // noinspection ThrowableNotThrown
            Assert.statementNeverExecuted(
                    "Destination " + destination + " greater than next destination " + nextDestination);
        }
        return true;
    }

    @Override
    @TestUseOnly
    void clearSoftReferences() {
        super.clearSoftReferences();
        if (cachedEmptyRedirections != null) {
            cachedEmptyRedirections.clear();
        }
    }

    /**
     * During initialization, record the first source row key for {@code destination} unless it already has one. Rows
     * arrive in row key order, so the first row seen for a destination is its first row.
     */
    private boolean assignInitialFirst(final long destination, final long sourceIndexKey) {
        if (redirections.getUnsafe(destination) != QueryConstants.NULL_LONG) {
            return false;
        }
        redirections.set(destination, sourceIndexKey);
        return true;
    }

    /**
     * Record the first source row key for {@code destination}, which was empty when the step began.
     */
    private void assignEmptyFirst(final long destination, final long sourceIndexKey) {
        if (emptyRedirections == null) {
            if (cachedEmptyRedirections == null || (emptyRedirections = cachedEmptyRedirections.get()) == null) {
                cachedEmptyRedirections = new SoftReference<>(emptyRedirections = new LongArraySource());
            }
            // Every destination that can be filled later in this step is below the end of the empty destinations.
            emptyRedirections.ensureCapacity(Math.max(emptyDestinationsEnd(), destination + 1), false);
        }
        emptyRedirections.set(destination, sourceIndexKey);
        if (filledEmptyDestinationsBuilder == null) {
            filledEmptyDestinationsBuilder = RowSetFactory.builderRandom();
        }
        filledEmptyDestinationsBuilder.addKey(destination);
    }

    @Override
    public void propagateInitialState(@NotNull final QueryTable resultTable, int startingDestinationsCount) {
        try (final RowSet filledDestinations = initializeEmptyDestinations(
                resultTable.getRowSet(), startingDestinationsCount, redirections)) {
            copyPermutedToResult(redirections, filledDestinations);
        }
        redirections = null;
        initialized = true;
        firstDestinationThisStep = nextDestination = startingDestinationsCount;
    }

    @Override
    public void propagateUpdates(@NotNull final TableUpdate downstream,
            @NotNull final RowSet newDestinations) {
        // NB: We cannot assert no modifies; other operators in the same aggregation might modify columns not in our
        // result set.
        Assert.assertion(downstream.removed().isEmpty() && downstream.shifted().empty(),
                "downstream.removed.empty() && downstream.shifted.empty()");
        if (nextDestination > firstDestinationThisStep) {
            try (final RowSet createdDestinations =
                    RowSetFactory.fromRange(firstDestinationThisStep, nextDestination - 1)) {
                copyStreamToResult(createdDestinations);
            }
            firstDestinationThisStep = nextDestination;
        }
        redirections = null;
        if (filledEmptyDestinationsBuilder != null) {
            try (final RowSet filledDestinations = filledEmptyDestinationsBuilder.build()) {
                copyPermutedToResult(emptyRedirections, filledDestinations);
            }
            filledEmptyDestinationsBuilder = null;
        }
        emptyRedirections = null;
        if (!hasEmptyDestinations()) {
            cachedEmptyRedirections = null;
        }
    }

    /**
     * <p>
     * For each destination slot, map to the (first) source row key and copy source values to destination slots for all
     * result columns.
     *
     * <p>
     * This implementation proceeds chunk-wise in the following manner:
     * <ol>
     * <li>Get a chunk of destination slots</l1>
     * <li>Get a chunk of source indices</li>
     * <lI>For each input column: get a chunk of input values and then fill the output column</li>
     * </ol>
     *
     * @param destinations The added destination slots as an {@link RowSequence}
     */
    private void copyStreamToResult(@NotNull final RowSequence destinations) {
        if (destinations.isEmpty()) {
            return;
        }
        final int chunkSize = (int) Math.min(COPY_CHUNK_SIZE, destinations.size());
        final ChunkSource.GetContext[] inputContexts = new ChunkSource.GetContext[numResultColumns];
        final ChunkSink.FillFromContext[] outputContexts = new ChunkSink.FillFromContext[numResultColumns];
        try (final RowSequence.Iterator destinationsIterator = destinations.getRowSequenceIterator();
                final ShiftedRowSequence shiftedSliceDestinations = new ShiftedRowSequence();
                final ChunkSource.GetContext redirectionsContext = redirections.makeGetContext(chunkSize);
                final SharedContext inputSharedContext = SharedContext.makeSharedContext();
                final SafeCloseableArray<ChunkSource.GetContext> ignored1 = new SafeCloseableArray<>(inputContexts);
                final SafeCloseableArray<ChunkSink.FillFromContext> ignored2 =
                        new SafeCloseableArray<>(outputContexts)) {
            for (int ci = 0; ci < numResultColumns; ++ci) {
                inputContexts[ci] = inputColumns[ci].makeGetContext(chunkSize, inputSharedContext);
                final WritableColumnSource<?> outputColumn = outputColumns[ci];
                outputContexts[ci] = outputColumn.makeFillFromContext(chunkSize);
                outputColumn.ensureCapacity(destinations.lastRowKey() + 1, false);
            }

            while (destinationsIterator.hasMore()) {
                final RowSequence sliceDestinations =
                        destinationsIterator.getNextRowSequenceWithLength(chunkSize);
                shiftedSliceDestinations.reset(sliceDestinations, -firstDestinationThisStep);
                final LongChunk<OrderedRowKeys> sourceIndices = Chunk.<Values, OrderedRowKeys>downcast(
                        redirections.getChunk(redirectionsContext, shiftedSliceDestinations)).asLongChunk();

                try (final RowSequence sliceSources = RowSequenceFactory.wrapRowKeysChunkAsRowSequence(sourceIndices)) {
                    for (int ci = 0; ci < numResultColumns; ++ci) {
                        final Chunk inputChunk =
                                inputColumns[ci].getChunk(inputContexts[ci], sliceSources);
                        outputColumns[ci].fillFromChunk(outputContexts[ci], inputChunk, sliceDestinations);
                    }
                    inputSharedContext.reset();
                }
            }
        }
    }

    private static class StreamFirstBucketedContext implements BucketedContext {
        final WritableIntChunk<RowKeys> destinationsToInsert;
        final WritableLongChunk<RowKeys> rowKeyToInsert;

        public StreamFirstBucketedContext(int size) {
            destinationsToInsert = WritableIntChunk.makeWritableChunk(size);
            rowKeyToInsert = WritableLongChunk.makeWritableChunk(size);
        }

        @Override
        public void close() {
            destinationsToInsert.close();
            rowKeyToInsert.close();
        }
    }

    @Override
    public BucketedContext makeBucketedContext(int size) {
        return new StreamFirstBucketedContext(size);
    }
}
