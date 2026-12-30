//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.rowset.impl.singlerange;

import io.deephaven.engine.rowset.impl.RowSetUtils;
import io.deephaven.engine.rowset.RowSequenceFactory;
import io.deephaven.util.datastructures.LongAbortableConsumer;
import io.deephaven.util.datastructures.LongRangeAbortableConsumer;
import io.deephaven.engine.rowset.RowSequence;

/**
 * This interface is really a mixin to avoid code duplication in the classes that implement it.
 */
public interface SingleRangeMixin extends RowSequence {
    default boolean forEachRowKey(final LongAbortableConsumer lc) {
        return RowSetUtils.forEachRowKeyInRange(rangeStart(), rangeEnd(), lc);
    }

    default boolean forEachRowKeyRange(final LongRangeAbortableConsumer larc) {
        return larc.accept(rangeStart(), rangeEnd());
    }

    default RowSequence getRowSequenceByPosition(final long startPositionInclusiveIn, final long lengthIn) {
        if (lengthIn <= 0) {
            return RowSequenceFactory.EMPTY;
        }
        final long startPositionInclusive = Math.max(startPositionInclusiveIn, 0);
        final long length = startPositionInclusiveIn < 0 ? startPositionInclusiveIn + lengthIn : lengthIn;
        // A length of zero or less asks for nothing. Falling through with a negative one would build a row sequence
        // whose end lies before its start, reporting a negative size rather than an empty one.
        if (startPositionInclusive >= size() || length <= 0) {
            return RowSequenceFactory.EMPTY;
        }
        final long s = rangeStart() + startPositionInclusive;
        final long remaining = size() - startPositionInclusive;
        final long e = s + Math.min(length, remaining) - 1;
        return new SingleRangeRowSequence(s, e);
    }

    default RowSequence getRowSequenceByKeyRange(final long startRowKeyInclusive, final long endRowKeyInclusive) {
        if (startRowKeyInclusive > rangeEnd() ||
                endRowKeyInclusive < rangeStart() ||
                endRowKeyInclusive < startRowKeyInclusive) {
            return RowSequenceFactory.EMPTY;
        }
        return new SingleRangeRowSequence(
                Math.max(startRowKeyInclusive, rangeStart()),
                Math.min(endRowKeyInclusive, rangeEnd()));
    }

    default Iterator getRowSequenceIterator() {
        return new SingleRangeRowSequence.Iterator(rangeStart(), rangeEnd());
    }

    default long rangesCountUpperBound() {
        return 1;
    }

    default long getAverageRunLengthEstimate() {
        return size();
    }

    default boolean isContiguous() {
        return true;
    }

    long size();

    long rangeStart();

    long rangeEnd();
}
