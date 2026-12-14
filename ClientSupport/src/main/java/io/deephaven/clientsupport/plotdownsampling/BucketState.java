//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.clientsupport.plotdownsampling;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.util.QueryConstants;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.LongChunk;

import java.util.Arrays;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Represents a given "pixel" in the downsampled output - the first and last value within that pixel, and the max/min
 * value of each column we're interested in within that pixel.
 *
 * The arrays of values for a given downsampled table are shared between all states, so each BucketState instance tracks
 * its own offset in those arrays.
 */
public class BucketState {
    private static final Logger log = LoggerFactory.getLogger(BucketState.class);

    private final WritableRowSet rowSet = RowSetFactory.empty();

    private RowSet cachedRowSet;

    /** the key used in the map */
    private final long key;

    /** the offset within the arraysources used to track values and their indexes */
    private final int offset;

    private final ValueTracker[] values;

    private final boolean trackNulls;
    private final WritableRowSet[] nulls;

    public BucketState(final long key, final int offset, final ValueTracker[] valueTrackers, boolean trackNulls) {
        Assert.eqTrue(trackNulls || offset == 0 || offset == 1, "trackNulls || offset == 0 || offset == 1");
        this.key = key;
        this.offset = offset;
        this.values = valueTrackers;
        this.trackNulls = trackNulls;
        // the slot may have belonged to a bucket that has since been released
        resetValues();
        if (trackNulls) {
            this.nulls = IntStream.range(0, valueTrackers.length).mapToObj(ignore -> RowSetFactory.empty())
                    .toArray(WritableRowSet[]::new);
        } else {
            this.nulls = null;
        }
    }

    /**
     * Forgets the minimum and maximum of every column, as for a bucket with no rows. Must only be called while the
     * bucket is empty.
     */
    public void resetValues() {
        Assert.assertion(rowSet.isEmpty(), "rowSet.isEmpty()");
        for (final ValueTracker tracker : values) {
            tracker.reset(offset);
        }
    }

    /**
     * Releases the bucket's row sets. The bucket must not be used afterward.
     */
    public void close() {
        rowSet.close();
        if (nulls != null) {
            for (final WritableRowSet nullRows : nulls) {
                nullRows.close();
            }
        }
        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public RowSet getRowSet() {
        return rowSet;
    }

    public long getKey() {
        return key;
    }

    public long getOffset() {
        return offset;
    }

    public void append(final long rowIndex, final Chunk<? extends Values>[] valueChunks,
            final int chunkIndex) {
        rowSet.insert(rowIndex);
        for (int i = 0; i < values.length; i++) {
            values[i].append(offset, rowIndex, valueChunks[i], chunkIndex, trackNulls ? nulls[i] : null);
        }
        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public void remove(final long rowIndex) {
        rowSet.remove(rowIndex);
        for (int i = 0; i < values.length; i++) {
            if (trackNulls) {
                nulls[i].remove(rowIndex);
            }
            values[i].remove(offset, rowIndex);
        }
        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public void update(final long rowIndex, final Chunk<? extends Values>[] valueChunks,
            final int chunkIndex) {
        for (int i = 0; i < values.length; i++) {
            final Chunk<? extends Values> valueChunk = valueChunks[i];
            if (valueChunk == null) {
                continue;// skip, already decided to be unnecessary
            }
            values[i].update(offset, rowIndex, valueChunk, chunkIndex, trackNulls ? nulls[i] : null);
        }
        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public void shift(final RowSetShiftData shiftData) {
        // update the bucket's RowSet
        shiftData.apply(rowSet);

        if (trackNulls) {
            // if we're tracking nulls, update those arrays
            for (final WritableRowSet nullValues : nulls) {
                shiftData.apply(nullValues);
            }
        }

        // move the max and min indexes, if needed
        for (final ValueTracker tracker : values) {
            tracker.shiftMaxIndex(offset, shiftData);
            tracker.shiftMinIndex(offset, shiftData);
        }

        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public void rescanIfNeeded(final DownsampleChunkContext context) {
        final long indexSize = rowSet.size();

        // this was already checked before this method was called, but let's make sure so that the null logic works
        Assert.gt(indexSize, "indexSize", 0);

        final int[] cols = IntStream.range(0, values.length)
                .filter(i -> {
                    if (trackNulls) {
                        // if all items are null, don't look for max/min - we can't be sure of this without null
                        // tracking
                        if (nulls[i].size() == indexSize) {
                            // all items are null, so we can mark this as valid
                            values[i].maxValueValid(offset, true);
                            values[i].minValueValid(offset, true);
                            // for sanity's sake, also mark the max and min index to be null
                            values[i].setMaxIndex(offset, QueryConstants.NULL_LONG);
                            values[i].setMinIndex(offset, QueryConstants.NULL_LONG);
                            return false;
                        }
                    }
                    return !values[i].maxValueValid(offset) || !values[i].minValueValid(offset);
                })
                .toArray();

        if (cols.length == 0) {
            return;
        }

        // a removal alone can invalidate a minimum or maximum, so the context may not have read these columns yet
        context.addYColumnsOfInterest(cols);

        // As this is a complete rescan, we first pretend that this bucket has never seen any values, and mark all
        // positions as "null". We must have at least one value in the given context, so we know it will be marked
        // as valid again when we're done.
        for (final int columnIndex : cols) {
            if (trackNulls) {
                nulls[columnIndex].clear();
            }
            values[columnIndex].setMaxIndex(offset, QueryConstants.NULL_LONG);
            values[columnIndex].setMinIndex(offset, QueryConstants.NULL_LONG);
        }

        try (final RowSequence.Iterator it = rowSet.getRowSequenceIterator()) {
            while (it.hasMore()) {
                final RowSequence next = it.getNextRowSequenceWithLength(RunChartDownsample.CHUNK_SIZE);
                // LongChunk<Values> dateChunk = context.getXValues(next, false);
                final LongChunk<OrderedRowKeys> keyChunk = next.asRowKeyChunk();
                final Chunk<? extends Values>[] valueChunks = context.getYValues(cols, next, false);

                // find the max in this chunk, compare with existing, loop.
                // this loop uses the prepared "which columns actually need testing" array
                for (int indexInChunk = 0; indexInChunk < keyChunk.size(); indexInChunk++) {
                    for (final int columnIndex : cols) {
                        values[columnIndex].append(offset, keyChunk.get(indexInChunk), valueChunks[columnIndex],
                                indexInChunk, trackNulls ? nulls[columnIndex] : null);
                    }
                }
            }
        }

        // the scan found the minimum and maximum of each column, or that it holds only nulls
        for (final int columnIndex : cols) {
            values[columnIndex].maxValueValid(offset, true);
            values[columnIndex].minValueValid(offset, true);
        }
        if (cachedRowSet != null) {
            cachedRowSet.close();
            cachedRowSet = null;
        }
    }

    public RowSet makeRowSet() {
        if (cachedRowSet != null) {
            return cachedRowSet;
        }
        final RowSetBuilderRandom build = RowSetFactory.builderRandom();
        Assert.eqFalse(rowSet.isEmpty(), "rowSet.empty()");
        build.addKey(rowSet.firstRowKey());
        build.addKey(rowSet.lastRowKey());
        if (trackNulls) {
            long indexSize = rowSet.size();
            for (int i = 0; i < values.length; i++) {
                if (nulls[i].size() != indexSize) {
                    ValueTracker tracker = values[i];
                    // No need to null check these, since we already know at least one real value is in here, as we
                    // were tracking nulls
                    build.addKey(tracker.maxIndex(offset));
                    build.addKey(tracker.minIndex(offset));
                } // Else nothing to do, entire bucket is null, and we already included first+last, more than needed
            }

            // a bucket is drawn within one pixel, where one gap looks the same as several, so only the rows around
            // the first run of missing values in each column are kept; the first and last rows keep any gap at the
            // bucket's edges
            for (final RowSet nullsForCol : nulls) {
                if (nullsForCol.isEmpty() || nullsForCol.size() == indexSize) {
                    continue;
                }
                addFirstGapEdges(build, nullsForCol);
            }
        } else {
            for (final ValueTracker tracker : values) {
                // Nulls are not being tracked, so instead we will ask each column if it has only null values. If
                // so, skip max/min in the constructed RowSet for this column, the first/last (and other column
                // values) are sufficient for this column. If either max or min index is null, the other must be as
                // well.

                final long max = tracker.maxIndex(offset);
                final long min = tracker.minIndex(offset);
                if (max != QueryConstants.NULL_LONG || min != QueryConstants.NULL_LONG) {
                    Assert.neq(max, "max", QueryConstants.NULL_LONG);
                    Assert.neq(min, "min", QueryConstants.NULL_LONG);
                    build.addKey(max);
                    build.addKey(min);
                } else {
                    // if one is null, both must be
                    Assert.eq(max, "max", QueryConstants.NULL_LONG);
                    Assert.eq(min, "min", QueryConstants.NULL_LONG);
                }
            }
        }

        cachedRowSet = build.build();
        return cachedRowSet;
    }

    /**
     * Adds the rows on both sides of each edge of the first run of {@code missing} rows, which are some but not all of
     * the bucket's rows, to {@code build}. The missing rows are a subset of the bucket's, so the run goes on from one
     * range of the bucket's row keys to the next while a range of missing rows ends the one and another starts the
     * next.
     */
    private void addFirstGapEdges(final RowSetBuilderRandom build, final RowSet missing) {
        final long runStart = missing.firstRowKey();
        if (runStart != rowSet.firstRowKey()) {
            try (final RowSet.SearchIterator before = rowSet.reverseIterator()) {
                before.advance(runStart - 1);
                build.addKey(before.currentValue());
            }
            build.addKey(runStart);
        }
        try (final RowSet.RangeIterator rows = rowSet.rangeIterator();
                final RowSet.RangeIterator missingRanges = missing.rangeIterator()) {
            rows.advance(runStart);
            missingRanges.next();
            while (true) {
                final long runEnd = missingRanges.currentRangeEnd();
                if (runEnd < rows.currentRangeEnd()) {
                    // the run ends inside this range of row keys
                    build.addKey(runEnd);
                    build.addKey(runEnd + 1);
                    return;
                }
                if (!rows.hasNext()) {
                    // the run ends at the bucket's last row
                    return;
                }
                rows.next();
                if (!missingRanges.hasNext()) {
                    build.addKey(runEnd);
                    build.addKey(rows.currentRangeStart());
                    return;
                }
                missingRanges.next();
                if (missingRanges.currentRangeStart() != rows.currentRangeStart()) {
                    // the next range of row keys starts with a value
                    build.addKey(runEnd);
                    build.addKey(rows.currentRangeStart());
                    return;
                }
            }
        }
    }

    @Override
    public String toString() {
        return "BucketState{" +
                "key=" + key +
                ", offset=" + offset +
                ", values=" + Arrays.stream(values).map(vt -> vt.toString(offset)).collect(Collectors.joining(", ")) +
                '}';
    }

    public void validate(final boolean usePrev, final DownsampleChunkContext context, int[] allYColumnIndexes) {
        // an update that needed no Y values, or only some, has not created every column's context
        context.addYColumnsOfInterest(allYColumnIndexes);
        try (final RowSequence.Iterator it = rowSet.getRowSequenceIterator()) {
            while (it.hasMore()) {
                final RowSequence next = it.getNextRowSequenceWithLength(RunChartDownsample.CHUNK_SIZE);
                final LongChunk<OrderedRowKeys> keyChunk = next.asRowKeyChunk();
                final Chunk<? extends Values>[] valueChunks =
                        context.getYValues(allYColumnIndexes, next, usePrev);


                for (int indexInChunk = 0; indexInChunk < keyChunk.size(); indexInChunk++) {
                    for (final int columnIndex : allYColumnIndexes) {
                        try {
                            if (trackNulls) {
                                if (nulls[columnIndex].size() == rowSet.size()) {
                                    // all entries are null
                                    Assert.eq(values[columnIndex].maxIndex(offset),
                                            "values[" + columnIndex + "].maxIndex(" + offset + ")",
                                            QueryConstants.NULL_LONG);
                                    Assert.eq(values[columnIndex].minIndex(offset),
                                            "values[" + columnIndex + "].minIndex(" + offset + ")",
                                            QueryConstants.NULL_LONG);
                                } else {
                                    // must have non-null max and min
                                    Assert.neq(values[columnIndex].maxIndex(offset),
                                            "values[" + columnIndex + "].maxIndex(" + offset + ")",
                                            QueryConstants.NULL_LONG);
                                    Assert.neq(values[columnIndex].minIndex(offset),
                                            "values[" + columnIndex + "].minIndex(" + offset + ")",
                                            QueryConstants.NULL_LONG);
                                }
                            } // else we really can't assert anything specific
                            values[columnIndex].validate(offset, keyChunk.get(indexInChunk), valueChunks[columnIndex],
                                    indexInChunk, trackNulls ? nulls[columnIndex] : null);
                        } catch (final RuntimeException e) {
                            final String msg =
                                    "Bad data! indexInChunk=" + indexInChunk + ", col=" + columnIndex + ", usePrev="
                                            + usePrev + ", offset=" + offset + ", indexInChunk="
                                            + keyChunk.get(indexInChunk);
                            log.error().append(msg).append(", rowSet=").append(rowSet).endl();
                            throw new IllegalStateException(msg, e);
                        }
                    }
                }
            }
        }
        Assert.eqTrue(makeRowSet().subsetOf(rowSet), "makeRowSet().subsetOf(rowSet)");
    }
}
