//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.rowset.RowSequence;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;

/**
 * Base-class for stream first/last-by chunked operators that need to copy data from source columns to result columns
 * with a permutation on the redirected indices.
 */
public abstract class CopyingPermutedBlinkFirstOrLastChunkedOperator extends BaseBlinkFirstOrLastChunkedOperator {
    public CopyingPermutedBlinkFirstOrLastChunkedOperator(
            @NotNull final MatchPair[] resultPairs,
            @NotNull final Table blinkTable) {
        super(resultPairs, blinkTable);
    }

    @Override
    public void ensureCapacity(final long tableSize) {
        redirections.ensureCapacity(tableSize, true);
    }

    @Override
    public final void startTrackingPrevValues() {
        Arrays.stream(outputColumns).forEach(ColumnSource::startTrackingPrevValues);
    }

    /**
     * Copy source values to the output columns for {@code destinations}, using the source row keys in
     * {@link #redirections}.
     *
     * @param destinations The changed (added or modified) destination slots as an {@link RowSequence}
     */
    protected void copyStreamToResult(@NotNull final RowSequence destinations) {
        copyPermutedToResult(redirections, destinations);
    }
}
