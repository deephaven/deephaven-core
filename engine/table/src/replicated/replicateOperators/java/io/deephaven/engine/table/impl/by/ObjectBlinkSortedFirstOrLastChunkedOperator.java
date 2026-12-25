//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
// ****** AUTO-GENERATED CLASS - DO NOT EDIT MANUALLY
// ****** Edit CharBlinkSortedFirstOrLastChunkedOperator and run "./gradlew replicateOperators" to regenerate
//
// @formatter:off
package io.deephaven.engine.table.impl.by;

import io.deephaven.base.verify.Assert;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.compare.ObjectComparisons;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.sources.ObjectArraySource;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.*;
import io.deephaven.engine.rowset.RowSetBuilderRandom;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import org.jetbrains.annotations.NotNull;

/**
 * Chunked aggregation operator for sorted first/last-by using a Object sort-column on blink tables.
 */
public class ObjectBlinkSortedFirstOrLastChunkedOperator extends BaseBlinkFirstOrLastChunkedOperator {

    private final boolean isFirst;
    private final boolean isCombo;
    private final ObjectArraySource sortColumnValues;

    private RowSetBuilderRandom changedDestinationsBuilder;

    ObjectBlinkSortedFirstOrLastChunkedOperator(
            final boolean isFirst,
            final boolean isCombo,
            @NotNull final MatchPair[] resultPairs,
            @NotNull final Table originalTable) {
        super(resultPairs, originalTable);
        this.isFirst = isFirst;
        this.isCombo = isCombo;
        // region sortColumnValues initialization
        sortColumnValues = new ObjectArraySource<>(Object.class);
        // endregion sortColumnValues initialization
    }

    @Override
    public void ensureCapacity(final long tableSize) {
        // A destination that has never received a row reads as NULL_LONG in redirections.
        redirections.ensureCapacity(tableSize, true);
        sortColumnValues.ensureCapacity(tableSize, false);
    }

    @Override
    public final void startTrackingPrevValues() {
        // A row that sorts before (for first) or after (for last) a destination's current row replaces it, so the value
        // at a key in outputColumns can change.
        for (final WritableColumnSource<?> outputColumn : outputColumns) {
            outputColumn.startTrackingPrevValues();
        }
    }

    @Override
    public boolean resetForStep(@NotNull final TableUpdate upstream, final int startingDestinationsCount) {
        final boolean modified = super.resetForStep(upstream, startingDestinationsCount);
        if (isCombo) {
            changedDestinationsBuilder = RowSetFactory.builderRandom();
        }
        return modified;
    }

    @Override
    public void addChunk(final BucketedContext bucketedContext, // Unused
            @NotNull final Chunk<? extends Values> values,
            @NotNull final LongChunk<? extends RowKeys> inputRowKeys,
            @NotNull final IntChunk<RowKeys> destinations,
            @NotNull final IntChunk<ChunkPositions> startPositions,
            @NotNull final IntChunk<ChunkLengths> length,
            @NotNull final WritableBooleanChunk<Values> stateModified) {
        final ObjectChunk<Object, ? extends Values> typedValues = values.asObjectChunk();
        for (int ii = 0; ii < startPositions.size(); ++ii) {
            final int startPosition = startPositions.get(ii);
            final int runLength = length.get(ii);
            final long destination = destinations.get(startPosition);
            stateModified.set(ii, addChunk(typedValues, inputRowKeys, startPosition, runLength, destination));
        }
    }

    @Override
    public boolean addChunk(final SingletonContext singletonContext, // Unused
            final int chunkSize,
            @NotNull final Chunk<? extends Values> values,
            @NotNull final LongChunk<? extends RowKeys> inputRowKeys,
            final long destination) {
        return addChunk(values.asObjectChunk(), inputRowKeys, 0, inputRowKeys.size(), destination);
    }

    private boolean addChunk(@NotNull final ObjectChunk<Object, ? extends Values> values,
            @NotNull final LongChunk<? extends RowKeys> indices,
            final int start,
            final int length,
            final long destination) {
        if (length == 0) {
            return false;
        }
        // A destination created during this step has a stored value only once an earlier run of this step gave it
        // one. An older destination has one unless it was empty at the end of initialization and has not been filled.
        final boolean newDestination = destination >= destinationsAtStepStart
                ? redirections.getUnsafe(destination) == QueryConstants.NULL_LONG
                : takeEmptyDestination(destination);

        int bestChunkPos;
        Object bestValue;
        if (newDestination) {
            bestChunkPos = start;
            bestValue = values.get(start);
        } else {
            bestChunkPos = -1;
            bestValue = sortColumnValues.getUnsafe(destination);
        }

        for (int ii = newDestination ? 1 : 0; ii < length; ++ii) {
            final int chunkPos = start + ii;
            final Object value = values.get(chunkPos);
            // No need to compare relative row keys. A stream's logical row set is always monotonically increasing.
            final boolean better = isFirst
                    ? ObjectComparisons.lt(value, bestValue)
                    : ObjectComparisons.geq(value, bestValue);
            if (better) {
                bestChunkPos = chunkPos;
                bestValue = value;
            }
        }
        if (bestChunkPos == -1) {
            return false;
        }
        if (changedDestinationsBuilder != null) {
            changedDestinationsBuilder.addKey(destination);
        }
        redirections.set(destination, indices.get(bestChunkPos));
        sortColumnValues.set(destination, bestValue);
        return true;
    }

    @Override
    public void propagateInitialState(@NotNull final QueryTable resultTable, int startingDestinationsCount) {
        try (final RowSet filledDestinations = initializeEmptyDestinations(
                resultTable.getRowSet(), startingDestinationsCount, redirections)) {
            copyPermutedToResult(redirections, filledDestinations);
        }
        redirections = null;
    }

    @Override
    public void propagateUpdates(@NotNull TableUpdate downstream, @NotNull RowSet newDestinations) {
        Assert.assertion(downstream.removed().isEmpty() && downstream.shifted().empty(),
                "downstream.removed.empty() && downstream.shifted.empty()");
        // In a combo-agg, we may get modifications from other operators that we didn't record as modifications in
        // our redirections, so we separately track updated destinations.
        try (final RowSequence changedDestinations =
                isCombo ? changedDestinationsBuilder.build() : downstream.modified().union(downstream.added())) {
            copyPermutedToResult(redirections, changedDestinations);
        }
        redirections = null;
        changedDestinationsBuilder = null;
    }
}
