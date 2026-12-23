//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.clientsupport.plotdownsampling;

import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.hash.KeyedLongObjectHash;
import io.deephaven.hash.KeyedLongObjectHashMap;
import io.deephaven.hash.KeyedLongObjectKey;
import io.deephaven.base.verify.Assert;
import io.deephaven.configuration.Configuration;
import io.deephaven.io.logger.Logger;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.LongChunk;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.Nullable;

import java.time.Instant;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Downsamples a table whose contents will be rendered in a run chart. The rows whose X is not null must be sorted in
 * ascending order of X: a table that is not is rejected, and the result fails if an update breaks the order. A chart
 * draws a row with a null X as a gap between the rows on either side of it, so the result keeps such a gap as it keeps
 * a gap in a Y column. Multiple Y columns can be specified, as can a range of values for the X value (providing a
 * "zoom" feature, with high resolution data in that range, and low resolution data outside of it).
 */
public class RunChartDownsample implements Function<Table, Table> {
    private static final Logger log = LoggerFactory.getLogger(RunChartDownsample.class);

    public static final int CHUNK_SIZE = Configuration.getInstance().getIntegerWithDefault("chunkSize", 1 << 14);

    /** Enable this to add additional checks at runtime. */
    @VisibleForTesting
    static boolean VALIDATE =
            Configuration.getInstance().getBooleanForClassWithDefault(RunChartDownsample.class, "validate", false);
    private static final String BUCKET_SIZES_KEY = RunChartDownsample.class.getSimpleName() + ".bucketsizes";
    /**
     * Specifies the bucket sizes to round up to when a client specifies some number of pixels. If empty, each user will
     * get exactly the size output table that they asked for, but this likely will not be memoized
     */
    private static final int[] BUCKET_SIZES = Configuration.getInstance().hasProperty(BUCKET_SIZES_KEY)
            ? Configuration.getInstance().getIntegerArray(BUCKET_SIZES_KEY)
            : new int[] {500, 1000, 2000, 4000};

    /**
     * The largest pixel count a downsample accepts. Memory for the buckets is allocated up front, in proportion to the
     * pixel count and the number of Y columns.
     */
    public static final int MAX_PIXEL_COUNT =
            Configuration.getInstance().getIntegerForClassWithDefault(RunChartDownsample.class, "maxPixelCount",
                    1 << 15);

    private final int pxCount;
    private final long[] zoomRange;
    private final String xColumnName;
    private final String[] yColumnNames;

    public RunChartDownsample(final int pxCount, @Nullable final long[] zoomRange, final String xColumnName,
            final String[] yColumnNames) {
        // copied before checking, so that a caller changing its array cannot change this downsample or its
        // memoization key
        this.zoomRange = zoomRange == null ? null : zoomRange.clone();
        if (pxCount <= 0 || pxCount > MAX_PIXEL_COUNT) {
            throw new IllegalArgumentException(
                    "Pixel count must be between 1 and " + MAX_PIXEL_COUNT + ", was " + pxCount);
        }
        if (xColumnName == null || xColumnName.isEmpty()) {
            throw new IllegalArgumentException("No X column specified");
        }
        if (yColumnNames == null || yColumnNames.length == 0) {
            throw new IllegalArgumentException("No Y columns specified");
        }
        // a Y column named more than once is downsampled once, in the place it is first named; the result holds every
        // column of the source either way
        final Set<String> distinctYColumnNames = new LinkedHashSet<>();
        for (final String yColumnName : yColumnNames) {
            if (yColumnName == null || yColumnName.isEmpty()) {
                throw new IllegalArgumentException("Empty Y column name");
            }
            distinctYColumnNames.add(yColumnName);
        }
        this.yColumnNames = distinctYColumnNames.toArray(String[]::new);
        if (this.zoomRange != null) {
            if (this.zoomRange.length != 2) {
                throw new IllegalArgumentException(
                        "Zoom range must have a start and an end, but has length " + this.zoomRange.length);
            }
            if (this.zoomRange[0] >= this.zoomRange[1]) {
                throw new IllegalArgumentException("Zoom range start " + this.zoomRange[0]
                        + " must be less than its end " + this.zoomRange[1]);
            }
        }
        this.pxCount = pxCount;
        this.xColumnName = xColumnName;
    }

    @Override
    public Table apply(final Table wholeTable) {
        return apply(wholeTable, null);
    }

    /**
     * The state of a downsampled result, for tests to observe.
     */
    @VisibleForTesting
    interface DownsampleState {
        /** The current bin width. */
        long binWidth();

        /** The number of bucket slots allocated so far, including released ones. */
        int slotCount();
    }

    /**
     * Downsamples {@code wholeTable}, reporting the state of a newly created result to {@code stateObserver}.
     *
     * @param wholeTable the table to downsample
     * @param stateObserver if non-null and a new result is created, receives its state
     * @return the downsampled table
     */
    @VisibleForTesting
    Table apply(final Table wholeTable, @Nullable final Consumer<DownsampleState> stateObserver) {
        final int minBins = findMatchingBinSize(pxCount);

        final Table coalesced = wholeTable.coalesce();
        if (coalesced instanceof QueryTable) {
            validateColumns(coalesced);

            final QueryTable wholeQueryTable = (QueryTable) coalesced;

            return QueryPerformanceRecorder.withNugget(
                    "downsample(" + minBins + ", " + xColumnName + " {" + Arrays.toString(yColumnNames) + "})",
                    wholeQueryTable.sizeForInstrumentation(), () -> {
                        final DownsampleKey memoKey = new DownsampleKey(minBins, xColumnName, yColumnNames, zoomRange);
                        return wholeQueryTable.memoizeResult(memoKey,
                                () -> makeDownsampledQueryTable(wholeQueryTable, memoKey, stateObserver));
                    });
        }

        throw new IllegalArgumentException("Can't downsample table of type " + coalesced.getClass());
    }

    private static Table makeDownsampledQueryTable(final QueryTable wholeQueryTable, final DownsampleKey memoKey,
            @Nullable final Consumer<DownsampleState> stateObserver) {
        final OperationSnapshotControl snapshotControl =
                wholeQueryTable.createSnapshotControlIfRefreshing(OperationSnapshotControl::new);

        final Mutable<Table> result = new MutableObject<>();

        BaseTable.initializeWithSnapshot("downsample", snapshotControl, (prevRequested, beforeClock) -> {
            final boolean usePrev = prevRequested && wholeQueryTable.isRefreshing();

            final DownsamplerListener downsampleListener = DownsamplerListener.of(wholeQueryTable, memoKey);
            downsampleListener.init(usePrev);
            result.setValue(downsampleListener.resultTable);
            if (stateObserver != null) {
                stateObserver.accept(downsampleListener);
            }

            if (snapshotControl != null) {
                snapshotControl.setListenerAndResult(downsampleListener, downsampleListener.resultTable);
                downsampleListener.resultTable.addParentReference(downsampleListener);
            }

            return true;
        });

        return result.get();
    }

    private final static class DownsampleKey extends MemoizedOperationKey {
        private final int bins;
        private final String xColumnName;
        private final String[] yColumnNames;
        private final long[] zoomRange;

        private DownsampleKey(final int bins, final String xColumnName, final String[] yColumnNames,
                final long[] zoomRange) {
            this.bins = bins;
            this.xColumnName = xColumnName;
            this.yColumnNames = yColumnNames;
            this.zoomRange = zoomRange;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o)
                return true;
            if (!(o instanceof DownsampleKey))
                return false;

            final DownsampleKey that = (DownsampleKey) o;

            if (bins != that.bins)
                return false;
            if (!xColumnName.equals(that.xColumnName))
                return false;
            if (!Arrays.equals(yColumnNames, that.yColumnNames))
                return false;
            return zoomRange != null ? Arrays.equals(zoomRange, that.zoomRange) : that.zoomRange == null;
        }

        @Override
        public int hashCode() {
            int result = bins;
            result = 31 * result + xColumnName.hashCode();
            result = 31 * result + Arrays.hashCode(yColumnNames);
            result = 31 * result + (zoomRange != null ? Arrays.hashCode(zoomRange) : 0);
            return result;
        }

        @Override
        public String toString() {
            return "DownsampleKey{" +
                    "bins=" + bins +
                    ", xColumnName='" + xColumnName + '\'' +
                    ", yColumnNames=" + Arrays.toString(yColumnNames) +
                    ", zoomRange=" + Arrays.toString(zoomRange) +
                    '}';
        }
    }

    /**
     * Checks that {@code table} has the X and Y columns, of types that can be downsampled.
     */
    private void validateColumns(final Table table) {
        xSourceAsLong(table.getColumnSource(xColumnName), xColumnName);
        for (final String yColumnName : yColumnNames) {
            final ColumnSource<?> ySource = table.getColumnSource(yColumnName);
            final ChunkType chunkType = ySource.getChunkType();
            if (chunkType == ChunkType.Boolean
                    || (chunkType == ChunkType.Object && !Comparable.class.isAssignableFrom(ySource.getType()))) {
                throw new IllegalArgumentException(
                        "Cannot downsample Y column " + yColumnName + " of type " + ySource.getType().getName());
            }
        }
    }

    /**
     * Views the X column as nanoseconds or other long values.
     */
    @SuppressWarnings("unchecked")
    private static ColumnSource<Long> xSourceAsLong(final ColumnSource<?> xSource, final String xColumnName) {
        if (xSource.getType() == Instant.class) {
            return ReinterpretUtils.instantToLongSource((ColumnSource<Instant>) xSource);
        }
        if (xSource.getType() == long.class) {
            return (ColumnSource<Long>) xSource;
        }
        if (xSource.allowsReinterpret(long.class)) {
            return xSource.reinterpret(long.class);
        }
        throw new IllegalArgumentException(
                "Cannot use non-Instant, non-long x column " + xColumnName + " in downsample");
    }

    private static int findMatchingBinSize(final int minBins) {
        return IntStream.of(BUCKET_SIZES)
                .filter(bin -> bin >= minBins)
                .findFirst()
                .orElse(minBins);
    }

    private static class DownsamplerListener extends BaseTable.ListenerImpl implements DownsampleState {

        private enum RangeMode {
            ZOOM, AUTO
        }

        public static DownsamplerListener of(final QueryTable sourceTable, final DownsampleKey key) {
            final TrackingRowSet rowSet = RowSetFactory.empty().toTracking();
            final QueryTable resultTable = sourceTable.getSubTable(rowSet);
            return new DownsamplerListener(sourceTable, resultTable, key);
        }

        private final QueryTable sourceTable;
        private final TrackingWritableRowSet rowSet;
        private final QueryTable resultTable;
        private final DownsampleKey key;
        private final RangeMode rangeMode;

        private long nanosPerPx;

        /**
         * In {@link RangeMode#AUTO}, the number of bins the source's X range may span before the bins are widened to
         * fit it, so that appends do not grow the result without bound.
         */
        private final int maxBuckets;

        /**
         * In {@link RangeMode#AUTO}, the number of buckets below which the bins are narrowed to fit the source, so that
         * a source whose range shrinks regains its resolution.
         */
        private final int minBuckets;

        private BucketState head;
        private BucketState tail;

        private final List<ColumnSource<?>> valueColumnSources;
        private final ColumnSource<Long> xColumnSource;

        private final ValueTracker[] values;
        private final WritableRowSet availableSlots = RowSetFactory.builderSequential().build();
        private int nextSlot;

        /** The source rows whose X is null, which are in no bucket. */
        private final WritableRowSet nullXRows = RowSetFactory.empty();

        private final int[] allYColumnIndexes;

        /** Selects the X column in the source's modified column sets. */
        private final ModifiedColumnSet xColumnModified;

        /** Selects each Y column, by index, in the source's modified column sets. */
        private final ModifiedColumnSet[] yColumnsModified;

        private final KeyedLongObjectHashMap<BucketState> states =
                new KeyedLongObjectHashMap<>(new KeyedLongObjectKey.BasicLax<BucketState>() {
                    @Override
                    public long getLongKey(final BucketState bucketState) {
                        return bucketState.getKey();
                    }
                });

        private final KeyedLongObjectHash.ValueFactory<BucketState> bucketStateFactory =
                new KeyedLongObjectHash.ValueFactory<BucketState>() {
                    @Override
                    public BucketState newValue(final long key) {
                        return new BucketState(key, nextPosition(), values, true);
                    }

                    @Override
                    public BucketState newValue(final Long key) {
                        return newValue((long) key);
                    }
                };

        private DownsamplerListener(
                final QueryTable sourceTable,
                final QueryTable resultTable,
                final DownsampleKey key) {
            super("downsample listener", sourceTable, resultTable);
            this.sourceTable = sourceTable;
            this.rowSet = resultTable.getRowSet().writableCast();
            this.resultTable = resultTable;
            this.key = key;

            this.xColumnSource = xSourceAsLong(sourceTable.getColumnSource(key.xColumnName), key.xColumnName);

            this.valueColumnSources = Arrays.stream(this.key.yColumnNames)
                    .map(colName -> (ColumnSource<?>) this.sourceTable.getColumnSource(colName))
                    .collect(Collectors.toList());

            // pre-size the array sources, indicate that these indexes are available as bucketstates are created
            // always leave 0, 1 for head/tail, we start counting at 2
            nextSlot = key.bins + 2;
            this.values = ValueTracker.of(valueColumnSources, nextSlot);
            availableSlots.insertRange(2, nextSlot - 1);

            if (key.zoomRange != null) {
                rangeMode = RangeMode.ZOOM;

                head = new BucketState(-1, 0, values, false);
                tail = new BucketState(-1, 1, values, false);
            } else {
                rangeMode = RangeMode.AUTO;
            }
            allYColumnIndexes = IntStream.range(0, key.yColumnNames.length).toArray();
            xColumnModified = sourceTable.newModifiedColumnSet(key.xColumnName);
            yColumnsModified = Arrays.stream(key.yColumnNames).map(sourceTable::newModifiedColumnSet)
                    .toArray(ModifiedColumnSet[]::new);
            maxBuckets = key.bins + key.bins / 2 + 2;
            minBuckets = key.bins / 4;
        }

        @Override
        public void onUpdate(final TableUpdate upstream) {
            try (final DownsampleChunkContext context =
                    new DownsampleChunkContext(xColumnSource, valueColumnSources, CHUNK_SIZE)) {
                // the rows whose X is null are brought up to date before the X range is read: the order check below
                // reads the X of every changed row and adds those that are null
                final boolean xModified = upstream.modifiedColumnSet().containsAny(xColumnModified);
                nullXRows.remove(upstream.removed());
                upstream.shifted().apply(nullXRows);
                if (xModified) {
                    nullXRows.remove(upstream.modified());
                }

                // removals and shifts keep the rows in order, so only added rows and rows whose X changed are checked
                if (xModified) {
                    try (final RowSet changed = upstream.added().union(upstream.modified())) {
                        checkXOrderAround(context, changed);
                    }
                } else {
                    checkXOrderAround(context, upstream.added());
                }

                if (rangeMode == RangeMode.AUTO && spansTooManyBins()) {
                    // bucketing the update at the current width would first make a bucket for every bin it covers,
                    // so rebuild every bucket at a width that fits the source instead
                    rerange(false);
                    rebuild(context);
                } else {
                    handleRemoved(context, upstream.removed());

                    handleShifts(upstream.shifted());

                    handleAdded(context, upstream.added());

                    handleModified(context, upstream);

                    performRescans(context);

                    if (rangeMode == RangeMode.AUTO && states.size() < minBuckets) {
                        maybeNarrow(context);
                    }
                }

                notifyResultTable(upstream);

                if (VALIDATE) {
                    if (rangeMode == RangeMode.ZOOM) {
                        // the head and tail buckets may be empty
                        for (final BucketState bucket : new BucketState[] {head, tail}) {
                            if (bucket.getRowSet().isNonempty()) {
                                bucket.validate(false, context, allYColumnIndexes);
                            }
                        }
                    }
                    states.values().forEach(state -> state.validate(false, context, allYColumnIndexes));
                    if (!nullXRows.subsetOf(sourceTable.getRowSet())) {
                        throw new IllegalStateException("nullXRows.subsetOf(sourceTable.getRowSet()) is false, extra "
                                + "items= " + nullXRows.minus(sourceTable.getRowSet()));
                    }
                    if (!rowSet.subsetOf(sourceTable.getRowSet())) {
                        throw new IllegalStateException("rowSet.subsetOf(sourceTable.build()) is false, extra items= "
                                + rowSet.minus(sourceTable.getRowSet()));
                    }
                }

            }

        }

        public void init(final boolean usePrev) {
            try (final DownsampleChunkContext context =
                    new DownsampleChunkContext(xColumnSource, valueColumnSources, CHUNK_SIZE)) {
                final RowSetBuilderSequential nullRows = RowSetFactory.builderSequential();
                checkXOrder(context, usePrev ? sourceTable.getRowSet().prev() : sourceTable.getRowSet(), usePrev,
                        nullRows);
                try (final WritableRowSet nullRowSet = nullRows.build()) {
                    nullXRows.subsume(nullRowSet);
                }
                rerange(usePrev);
                handleAdded(context, usePrev, sourceTable.getRowSet());
                if (VALIDATE) {
                    Consumer<BucketState> validate = state -> {
                        // the head and tail buckets may be empty
                        if (state.getRowSet().isEmpty()) {
                            return;
                        }
                        // prebuild the RowSet so we can log details
                        state.makeRowSet();

                        // check that the state is sane
                        state.validate(usePrev, context, allYColumnIndexes);
                    };
                    states.values().forEach(validate);
                    if (rangeMode == RangeMode.ZOOM) {
                        validate.accept(head);
                        validate.accept(tail);
                    }
                }
            }

            Assert.assertion(rowSet.isEmpty(), "this.rowSet.empty()");
            try (final WritableRowSet initialRowSet = indexFromStates()) {
                rowSet.subsume(initialRowSet);
            }
            // a result created mid-cycle from previous values must also report them as its previous rows
            rowSet.initializePreviousValue();
        }

        /**
         * Checks that the X values of the rows of {@code changed} that are not null do not decrease from each to the
         * next and from the nearest rows before and after them whose X is not null, in the source's current row order,
         * and adds the rows of {@code changed} whose X is null to {@link #nullXRows}, which must hold every other row
         * of the source whose X is null and none of {@code changed}.
         */
        private void checkXOrderAround(final DownsampleChunkContext context, final RowSet changed) {
            if (changed.isEmpty()) {
                return;
            }
            final RowSet sourceRows = sourceTable.getRowSet();
            // Each range of changed positions is checked with its neighbors, the nearest rows before and after it
            // outside nullXRows, found by counting rather than by reading the null X values between. A changed row
            // whose X is null may stand in for a neighbor, as it is not yet in nullXRows; the check skips it, and the
            // neighbors of its own range are in the checked sequence, so each X is still compared with the nearest X
            // before and after it.
            final long rowsWithX = sourceRows.size() - nullXRows.size();
            final RowSetBuilderSequential neighborhoods = RowSetFactory.builderSequential();
            try (final RowSet positions = sourceRows.invert(changed);
                    final RowSet.RangeIterator ranges = positions.rangeIterator()) {
                // the neighbors of consecutive ranges may be the same row, or a row of the other range
                long nextPosition = 0;
                while (ranges.hasNext()) {
                    ranges.next();
                    final long start = ranges.currentRangeStart();
                    final long end = ranges.currentRangeEnd();
                    if (start > 0) {
                        final long withXBefore = rowsWithXThrough(sourceRows, start - 1);
                        if (withXBefore > 0) {
                            final long before = positionWithX(sourceRows, withXBefore);
                            if (before >= nextPosition) {
                                neighborhoods.appendKey(before);
                            }
                        }
                    }
                    if (Math.max(start, nextPosition) <= end) {
                        neighborhoods.appendRange(Math.max(start, nextPosition), end);
                        nextPosition = end + 1;
                    }
                    final long withXThroughEnd = rowsWithXThrough(sourceRows, end);
                    if (withXThroughEnd < rowsWithX) {
                        // nextPosition is at most end + 1, as the previous range's neighbor after it is at most this
                        // range's start
                        final long after = positionWithX(sourceRows, withXThroughEnd + 1);
                        neighborhoods.appendKey(after);
                        nextPosition = after + 1;
                    }
                }
            }
            // The rows between two neighborhoods are unchanged, so they are still in order and the last X of one
            // neighborhood is at most the first X of the next: checking the neighborhoods as one sequence finds the
            // same violations as checking each alone.
            final RowSetBuilderSequential nullRows = RowSetFactory.builderSequential();
            try (final RowSet neighborhoodPositions = neighborhoods.build();
                    final RowSet rows = sourceRows.subSetForPositions(neighborhoodPositions)) {
                checkXOrder(context, rows, false, nullRows);
            }
            try (final WritableRowSet nullRowSet = nullRows.build()) {
                nullXRows.subsume(nullRowSet);
            }
        }

        /**
         * Checks that the X values of {@code rows} that are not null do not decrease from row to row.
         *
         * @param nullRows receives the rows whose X is null
         * @throws IllegalArgumentException if X decreases
         */
        private void checkXOrder(final DownsampleChunkContext context, final RowSet rows, final boolean usePrev,
                final RowSetBuilderSequential nullRows) {
            long previousX = Long.MIN_VALUE;
            try (final RowSequence.Iterator it = rows.getRowSequenceIterator()) {
                while (it.hasMore()) {
                    final RowSequence next = it.getNextRowSequenceWithLength(CHUNK_SIZE);
                    final LongChunk<Values> xChunk = context.getXValues(next, usePrev);
                    for (int ii = 0; ii < xChunk.size(); ++ii) {
                        final long x = xChunk.get(ii);
                        if (x == QueryConstants.NULL_LONG) {
                            nullRows.appendKey(next.asRowKeyChunk().get(ii));
                            continue;
                        }
                        if (x < previousX) {
                            throw new IllegalArgumentException("Downsampled X column " + key.xColumnName
                                    + " must be sorted in ascending order, but row key " + next.asRowKeyChunk().get(ii)
                                    + " has X=" + x + " after X=" + previousX);
                        }
                        previousX = x;
                    }
                }
            }
        }

        private int nextPosition() {
            if (availableSlots.isEmpty()) {
                int nextPosition = nextSlot++;
                for (ValueTracker tracker : values) {
                    tracker.ensureCapacity(nextSlot);
                }
                return nextPosition;
            }
            final int reused = (int) availableSlots.firstRowKey();
            availableSlots.remove(reused);
            return reused;
        }

        private void releasePosition(final long position) {
            availableSlots.insert(position);
        }

        @Override
        public long binWidth() {
            return nanosPerPx;
        }

        @Override
        public int slotCount() {
            return nextSlot;
        }

        /**
         * Whether the source's X range spans more bins of the current width than the result allows. The X values that
         * are not null are sorted, so the range runs from the first of them to the last.
         */
        private boolean spansTooManyBins() {
            final RowSet rows = sourceTable.getRowSet();
            if (rows.size() == nullXRows.size()) {
                // no row has an X
                return false;
            }
            final double span = span(edgeX(rows, false, false), edgeX(rows, false, true));
            // a range overlaps at most span / nanosPerPx + 2 bins
            return span / nanosPerPx + 2 > maxBuckets;
        }

        /**
         * The first X of {@code rows} that is not null, or the last if {@code last}. {@link #nullXRows} must hold the
         * rows of {@code rows} whose X is null, and must not hold all of them.
         */
        private long edgeX(final RowSet rows, final boolean usePrev, final boolean last) {
            final long edgeRow = edgeRowWithX(rows, last);
            return usePrev ? xColumnSource.getPrevLong(edgeRow) : xColumnSource.getLong(edgeRow);
        }

        /**
         * The first row of {@code rows} whose X is not null, or the last if {@code last}. {@link #nullXRows} must hold
         * the rows of {@code rows} whose X is null, and must not hold all of them.
         */
        private long edgeRowWithX(final RowSet rows, final boolean last) {
            final long edgeRow = last ? rows.lastRowKey() : rows.firstRowKey();
            if (nullXRows.find(edgeRow) < 0) {
                return edgeRow;
            }
            return rows.get(positionWithX(rows, last ? rows.size() - nullXRows.size() : 1));
        }

        /**
         * The position in {@code rows}, which holds all of {@link #nullXRows}, of the {@code count}th row counting from
         * 1 that is not in {@link #nullXRows}; {@code rows} must have at least {@code count} such rows. The position is
         * found by a binary search, which counts the rows in {@link #nullXRows} before a position by its place in
         * {@link #nullXRows}, so a long run of null X values is not read.
         */
        private long positionWithX(final RowSet rows, final long count) {
            // at least count - 1 rows precede it, and at most every row in nullXRows besides
            long low = count - 1;
            long high = Math.min(rows.size() - 1, count - 1 + nullXRows.size());
            while (low < high) {
                final long mid = (low + high) >>> 1;
                if (rowsWithXThrough(rows, mid) < count) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            return low;
        }

        /**
         * The number of rows not in {@link #nullXRows} at positions up to and including {@code position} in
         * {@code rows}, which holds all of {@link #nullXRows}.
         */
        private long rowsWithXThrough(final RowSet rows, final long position) {
            if (nullXRows.isEmpty()) {
                return position + 1;
            }
            final long found = nullXRows.find(rows.get(position));
            final long nullsThrough = found >= 0 ? found + 1 : -found - 1;
            return position + 1 - nullsThrough;
        }

        /**
         * Recomputes the bin width from the source's current X range and rebuilds every bucket if the bins are at most
         * half as wide; a source whose rows cluster within its range keeps few buckets at any width.
         */
        private void maybeNarrow(final DownsampleChunkContext context) {
            final long oldNanosPerPx = nanosPerPx;
            rerange(false);
            if (nanosPerPx > oldNanosPerPx / 2) {
                nanosPerPx = oldNanosPerPx;
                return;
            }
            rebuild(context);
        }

        /**
         * Releases every bucket and buckets the whole source again at the current width.
         */
        private void rebuild(final DownsampleChunkContext context) {
            log.debug().append("Rebucketing ").append(key.toString()).append(" with ").append(states.size())
                    .append(" buckets, nanosPerPx ").append(nanosPerPx).endl();
            for (final BucketState bucket : states.values()) {
                releasePosition(bucket.getOffset());
                bucket.close();
            }
            states.clear();
            handleAdded(context, sourceTable.getRowSet());
        }

        private void rerange(final boolean usePrev) {
            // read the first and last X value in the source table, and work out our new nanosPerPx value
            final long first;
            final long last;
            if (rangeMode == RangeMode.ZOOM) {
                first = key.zoomRange[0];
                last = key.zoomRange[1];
            } else {
                final RowSet rowSet = usePrev ? sourceTable.getRowSet().prev() : sourceTable.getRowSet();
                if (rowSet.size() == nullXRows.size()) {
                    // no row has an X
                    first = last = 0;
                } else {
                    first = edgeX(rowSet, usePrev, false);
                    last = edgeX(rowSet, usePrev, true);
                }
            }

            // divide the span by the requested number of bins, and add 10% so we can lose some without reranging right
            // away; rounding up keeps the number of buckets within the requested bins
            nanosPerPx = Math.max(1, (long) Math.ceil(1.1 * span(first, last) / key.bins));
        }

        /**
         * The difference between {@code first} and {@code last}, exact unless it overflows a long, when it is taken in
         * floating point instead.
         */
        private static double span(final long first, final long last) {
            final long exactSpan = last - first;
            final boolean overflowed = ((last ^ first) & (last ^ exactSpan)) < 0;
            return overflowed ? (double) last - (double) first : exactSpan;
        }

        private void handleAdded(final DownsampleChunkContext context, final boolean usePrev,
                final RowSet addedRowSet) {
            final RowSet rowSet = usePrev ? addedRowSet.trackingCast().prev() : addedRowSet;
            if (rowSet.isEmpty()) {
                return;
            }

            // since we're adding values, we need all contexts
            final int[] all = this.allYColumnIndexes;
            context.addYColumnsOfInterest(all);

            try (final RowSequence.Iterator it = rowSet.getRowSequenceIterator()) {
                while (it.hasMore()) {
                    final RowSequence next = it.getNextRowSequenceWithLength(CHUNK_SIZE);
                    final LongChunk<Values> xValueChunk = context.getXValues(next, usePrev);
                    final LongChunk<OrderedRowKeys> keyChunk = next.asRowKeyChunk();
                    final Chunk<? extends Values>[] valueChunks = context.getYValues(all, next, usePrev);

                    long lastBin = 0;
                    BucketState bucket = null;
                    for (int indexInChunk = 0; indexInChunk < xValueChunk.size(); indexInChunk++) {
                        final long xValue = xValueChunk.get(indexInChunk);
                        if (xValue == QueryConstants.NULL_LONG) {
                            // in no bucket
                            continue;
                        }
                        final long bin = binOf(xValue);

                        if (lastBin != bin || bucket == null) {
                            bucket = getOrCreateBucket(bin);
                            lastBin = bin;
                        }
                        bucket.append(keyChunk.get(indexInChunk), valueChunks, indexInChunk);
                    }
                }
            }
        }

        private void handleAdded(final DownsampleChunkContext context, final RowSet addedRowSet) {
            handleAdded(context, false, addedRowSet);
        }

        private void handleRemoved(final DownsampleChunkContext context, final RowSet removed) {
            if (removed.isEmpty()) {
                return;
            }

            try (final RowSequence.Iterator it = removed.getRowSequenceIterator()) {
                while (it.hasMore()) {
                    final RowSequence next = it.getNextRowSequenceWithLength(CHUNK_SIZE);
                    final LongChunk<Values> dateChunk = context.getXValues(next, true);
                    final LongChunk<OrderedRowKeys> keyChunk = next.asRowKeyChunk();

                    long lastBin = 0;
                    BucketState bucket = null;
                    for (int i = 0; i < dateChunk.size(); i++) {
                        final long x = dateChunk.get(i);
                        if (x == QueryConstants.NULL_LONG) {
                            // in no bucket
                            continue;
                        }
                        final long bin = binOf(x);

                        if (lastBin != bin || bucket == null) {
                            bucket = getBucket(bin);
                            lastBin = bin;
                        }
                        bucket.remove(keyChunk.get(i));
                    }
                }
            }

        }

        private void handleModified(final DownsampleChunkContext context, final TableUpdate upstream) {
            final RowSet modified = upstream.modified();
            if (modified.isEmpty()) {
                return;
            }

            // a row whose X changed may move to another bucket, and appending it there needs every Y value; otherwise
            // only the changed Y columns are read
            final ModifiedColumnSet modifiedColumns = upstream.modifiedColumnSet();
            final boolean xModified = modifiedColumns.containsAny(xColumnModified);
            final int[] yColIndexes = xModified ? allYColumnIndexes
                    : IntStream.range(0, yColumnsModified.length)
                            .filter(yi -> modifiedColumns.containsAny(yColumnsModified[yi])).toArray();
            if (!xModified && yColIndexes.length == 0) {
                return;
            }

            // build the chunk GetContexts, if needed
            context.addYColumnsOfInterest(yColIndexes);

            // buckets have already been shifted, so they hold post-shift keys; previous values are read at the
            // pre-shift keys
            final RowSet modifiedPreShift = upstream.getModifiedPreShift();
            try (final RowSequence.Iterator it = modified.getRowSequenceIterator();
                    final RowSequence.Iterator preShiftIt = modifiedPreShift.getRowSequenceIterator()) {
                while (it.hasMore()) {
                    final RowSequence next = it.getNextRowSequenceWithLength(CHUNK_SIZE);
                    final RowSequence nextPreShift = preShiftIt.getNextRowSequenceWithLength(CHUNK_SIZE);
                    final LongChunk<Values> newDateChunk = context.getXValues(next, false);
                    final LongChunk<Values> oldDateChunk =
                            xModified ? context.getXValues(nextPreShift, true) : newDateChunk;
                    final LongChunk<OrderedRowKeys> keyChunk = next.asRowKeyChunk();
                    final Chunk<? extends Values>[] valueChunks = context.getYValues(yColIndexes, next, false);

                    long lastBin = 0;
                    BucketState bucket = null;
                    for (int indexInChunk = 0; indexInChunk < oldDateChunk.size(); indexInChunk++) {
                        final long oldX = oldDateChunk.get(indexInChunk);
                        final long newX = newDateChunk.get(indexInChunk);
                        final long rowIndex = keyChunk.get(indexInChunk);
                        if (oldX == QueryConstants.NULL_LONG) {
                            // the row was in no bucket
                            if (newX != QueryConstants.NULL_LONG) {
                                getOrCreateBucket(binOf(newX)).append(rowIndex, valueChunks, indexInChunk);
                            }
                            continue;
                        }
                        final long bin = binOf(oldX);

                        if (lastBin != bin || bucket == null) {
                            bucket = getBucket(bin);
                            lastBin = bin;
                        }
                        if (newX == QueryConstants.NULL_LONG) {
                            bucket.remove(rowIndex);
                            continue;
                        }
                        final long newBin = binOf(newX);
                        if (bin != newBin) {
                            // item moved between buckets
                            bucket.remove(rowIndex);
                            getOrCreateBucket(newBin).append(rowIndex, valueChunks, indexInChunk);
                        } else {
                            bucket.update(rowIndex, valueChunks, indexInChunk);
                        }
                    }
                }
            }
        }

        /**
         * The index of the bin holding {@code x}: bin {@code i} starts at {@code i * nanosPerPx}. Near the ends of the
         * long range that start may not fit in a long, so bins are identified by index.
         */
        private long binOf(final long x) {
            return Math.floorDiv(x, nanosPerPx);
        }

        /**
         * In {@link RangeMode#ZOOM}, the head bucket for a bin that ends before the zoom range, or the tail bucket for
         * a bin that starts after it; otherwise null.
         */
        @Nullable
        private BucketState zoomBucket(final long bin) {
            if (rangeMode != RangeMode.ZOOM) {
                return null;
            }
            // the bin ends before the zoom range when (bin + 1) * nanosPerPx < zoomRange[0]; with zoomRange[0] in bin
            // zoomStartBin, that is any earlier bin, unless zoomRange[0] starts its bin
            final long zoomStartBin = binOf(key.zoomRange[0]);
            final boolean zoomStartsBin = Math.floorMod(key.zoomRange[0], nanosPerPx) == 0;
            if (bin < zoomStartBin && (!zoomStartsBin || bin < zoomStartBin - 1)) {
                return head;
            }
            // the bin starts after the zoom range when bin * nanosPerPx > zoomRange[1]
            if (bin > binOf(key.zoomRange[1])) {
                return tail;
            }
            return null;
        }

        private BucketState getOrCreateBucket(final long bin) {
            final BucketState zoomBucket = zoomBucket(bin);
            return zoomBucket != null ? zoomBucket : states.putIfAbsent(bin, bucketStateFactory);
        }

        private BucketState getBucket(final long bin) {
            final BucketState zoomBucket = zoomBucket(bin);
            if (zoomBucket != null) {
                return zoomBucket;
            }
            final BucketState bucket = states.get(bin);
            if (bucket == null) {
                throw new IllegalStateException("Failed to find state for bucket " + bin);
            }
            return bucket;
        }

        private void handleShifts(final RowSetShiftData shiftData) {
            if (shiftData.empty()) {
                return;
            }
            for (final BucketState bucketState : states.values()) {
                bucketState.shift(shiftData);
            }
            if (rangeMode == RangeMode.ZOOM) {
                head.shift(shiftData);
                tail.shift(shiftData);
            }
        }

        private void performRescans(final DownsampleChunkContext context) {
            // check each group to see if any needs a rescan
            for (final Iterator<BucketState> iterator = states.values().iterator(); iterator.hasNext();) {
                final BucketState bucket = iterator.next();
                if (bucket.getRowSet().isEmpty()) {
                    // if it has no keys at all, remove it so we quit checking it
                    iterator.remove();
                    releasePosition(bucket.getOffset());
                    bucket.close();
                } else {
                    bucket.rescanIfNeeded(context);
                }
            }
            if (rangeMode == RangeMode.ZOOM) {
                // the head and tail buckets are kept even when empty
                for (final BucketState bucket : new BucketState[] {head, tail}) {
                    if (bucket.getRowSet().isEmpty()) {
                        bucket.resetValues();
                    } else {
                        bucket.rescanIfNeeded(context);
                    }
                }
            }
        }

        /**
         * Brings the result row set up to date with the buckets, and notifies the result table of the difference.
         *
         * @param upstream the change that happened upstream
         */
        private void notifyResultTable(final TableUpdate upstream) {
            try (final WritableRowSet newRowSet = indexFromStates();
                    final WritableRowSet survivors = rowSet.minus(upstream.removed())) {
                // the result keeps upstream's shifts, which are valid for any subset of the upstream rows; rows
                // that survive upstream's removals may still leave the result
                upstream.shifted().apply(survivors);
                final WritableRowSet removed = survivors.minus(newRowSet);
                upstream.shifted().unapply(removed);
                try (final WritableRowSet removedUpstream = rowSet.intersect(upstream.removed())) {
                    removed.subsume(removedUpstream);
                }
                final WritableRowSet added = newRowSet.minus(survivors);
                final WritableRowSet modified = newRowSet.intersect(survivors);
                modified.retain(upstream.modified());

                rowSet.resetTo(newRowSet);

                resultTable.notifyListeners(new TableUpdateImpl(added, removed, modified, upstream.shifted(),
                        upstream.modifiedColumnSet()));
            }
        }

        /**
         * The rows the result holds: those each bucket keeps, and those that keep the gaps drawn for rows with a null
         * X.
         */
        private WritableRowSet indexFromStates() {
            // TODO this couldnt be uglier if i tried
            final RowSetBuilderRandom result;
            if (rangeMode == RangeMode.ZOOM) {
                result = Stream.concat(
                        Stream.of(head, tail).filter(s -> !s.getRowSet().isEmpty()), // note: we only filter these two,
                                                                                     // since states shouldn't contain
                                                                                     // empty indexes anyway
                        states.values().stream())
                        .reduce(RowSetFactory.builderRandom(), (builder, state) -> {
                            builder.addRowSet(state.makeRowSet());
                            return builder;
                        }, (b1, b2) -> {
                            b1.addRowSet(b2.build());
                            return b1;
                        });
            } else {
                result = states.values().stream().reduce(RowSetFactory.builderRandom(), (builder, state) -> {
                    builder.addRowSet(state.makeRowSet());
                    return builder;
                }, (b1, b2) -> {
                    b1.addRowSet(b2.build());
                    return b1;
                });
            }
            addNullXGaps(result);
            return result.build();
        }

        /**
         * Adds to {@code builder} the rows that draw the gaps of the rows with a null X: for each run of them, the row
         * before it, its first row and the row after it. The X values that are not null are sorted, so each bucket's
         * rows are all the rows with an X from its first row to its last, and only rows with a null X lie between one
         * bucket's last row and the next bucket's first. Each run between two buckets is kept, since the line between
         * them may cross any part of the chart. A bucket other than the head and tail is drawn within one pixel, where
         * one gap looks the same as several, so only the first run within it is kept; runs within the head and tail are
         * drawn outside the zoom range. A run before the first row with an X, or after the last, is not drawn between
         * two rows and adds nothing.
         */
        private void addNullXGaps(final RowSetBuilderRandom builder) {
            if (nullXRows.isEmpty()) {
                return;
            }
            final boolean withHead = rangeMode == RangeMode.ZOOM && head.getRowSet().isNonempty();
            final boolean withTail = rangeMode == RangeMode.ZOOM && tail.getRowSet().isNonempty();
            final BucketState[] buckets = new BucketState[states.size() + (withHead ? 1 : 0) + (withTail ? 1 : 0)];
            int bucketCount = 0;
            if (withHead) {
                buckets[bucketCount++] = head;
            }
            for (final BucketState bucket : states.values()) {
                buckets[bucketCount++] = bucket;
            }
            Arrays.sort(buckets, withHead ? 1 : 0, bucketCount,
                    Comparator.comparingLong((final BucketState bucket) -> bucket.getRowSet().firstRowKey()));
            if (withTail) {
                buckets[bucketCount++] = tail;
            }

            try (final RowSet.RangeIterator nullRanges = nullXRows.rangeIterator()) {
                for (int bi = 0; bi < bucketCount; ++bi) {
                    final RowSet bucketRows = buckets[bi].getRowSet();
                    // the bucket's first and last rows have an X, so each range found starts after them
                    if (!nullRanges.advance(bucketRows.firstRowKey())) {
                        return;
                    }
                    final long last = bucketRows.lastRowKey();
                    if (nullRanges.currentRangeStart() < last && buckets[bi] != head && buckets[bi] != tail) {
                        final long runStart = nullRanges.currentRangeStart();
                        // the bucket's rows before and after the run, as the run is in no bucket
                        final long afterPosition = -bucketRows.find(runStart) - 1;
                        builder.addKey(bucketRows.get(afterPosition - 1));
                        builder.addKey(runStart);
                        builder.addKey(bucketRows.get(afterPosition));
                    }
                    if (bi + 1 == bucketCount) {
                        return;
                    }
                    if (!nullRanges.advance(last)) {
                        return;
                    }
                    final long nextFirst = buckets[bi + 1].getRowSet().firstRowKey();
                    if (nullRanges.currentRangeStart() < nextFirst) {
                        builder.addKey(last);
                        builder.addKey(nullRanges.currentRangeStart());
                        builder.addKey(nextFirst);
                    }
                }
            }
        }
    }

}
