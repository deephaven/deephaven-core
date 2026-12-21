//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.base.ringbuffer.LongRingBuffer;
import io.deephaven.base.verify.Assert;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.RowSequenceFactory;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.*;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMap;
import io.deephaven.engine.table.impl.sort.LongSortKernel;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.engine.table.impl.util.*;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import io.deephaven.util.type.ArrayTypeUtils;

import java.util.*;

import static io.deephaven.engine.table.impl.SortHelpers.AllowSymbolTable.DISALLOW_SYMBOL_TABLE;

public class SortListener extends BaseTable.ListenerImpl {
    // Do I get my own logger?
    private static final Logger log = LoggerFactory.getLogger(SortListener.class);

    // Refreshing sorts center their initial layout on this key, leaving room to grow in both directions. The default
    // initial layout puts 896 rows in every 16384 keys, so 2^31 rows span about 2^35.2 keys and fit centered here.
    public static final long REBALANCE_MIDPOINT =
            Configuration.getInstance().getLongWithDefault("QueryTable.intradaySort.rebalance.midpoint", 1L << 35);
    public static final int REBALANCE_RANGE_SIZE =
            Configuration.getInstance().getIntegerWithDefault("QueryTable.intradaySort.rebalance.rangeSize", 64);
    public static final int REBALANCE_GAP_SIZE =
            Configuration.getInstance().getIntegerWithDefault("QueryTable.intradaySort.rebalance.gapSize", 64);
    /**
     * When true, spread mode inserts gaps within the window that started it, and past the window skips each gap while
     * the free keys ahead can hold its backlog and the rows still to add near it, checking again at each later gap.
     * When false, spread mode inserts gaps until its pass ends.
     * <p>
     * Setting this to false does not by itself bring back the behavior from before bounded spread mode existed. To get
     * the old behavior back, change three settings together:
     * <ul>
     * <li>this one to false</li>
     * <li>{@link #REBALANCE_SPREAD_WINDOW} to 0</li>
     * <li>{@link SortOperation#INITIAL_LAYOUT_RUN_SIZE} to 0</li>
     * </ul>
     * With only this one set to false, spread mode keeps its 128-key window, and so starts far more often than it did
     * with the old square root window.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    static boolean REBALANCE_BOUNDED_SPREAD = Configuration.getInstance()
            .getBooleanWithDefault("QueryTable.intradaySort.rebalance.boundedSpread", true);
    /**
     * The keys of the window that starts spread mode when positive; otherwise the square root of the result's size,
     * which was the only behavior before bounded spread mode existed.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    static int REBALANCE_SPREAD_WINDOW = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.rebalance.spreadWindow", 128);
    /**
     * Past the window that started spread mode, a gap is skipped while the backlog fits in the free keys of this many
     * windows.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    static int REBALANCE_SPREAD_LOOKAHEAD_WINDOWS = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.rebalance.spreadLookaheadWindows", 1);
    /**
     * When true, after placing a key the placement loop gallops over the following keys against the result row after
     * the placement, giving every key that sorts before that row the same placement without searching the row set.
     * Either setting places every key at the same row; only the number of comparisons differs.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    static boolean PLACE_RUNS_BEFORE_NEXT_ROW = Configuration.getInstance()
            .getBooleanWithDefault("QueryTable.intradaySort.placeRunsBeforeNextRow", true);
    /**
     * When true, every refreshing sort logs a summary of its recent work at info level after each pass of the
     * interleave that adds rows: the rows written (added rows plus existing rows moved) and the rows added, summed over
     * its last 100 such passes, and their ratio. A ratio near 1 means added rows mostly landed on free keys; each unit
     * above 1 is one existing row moved per added row. A diagnostic, off by default.
     */
    public static final boolean REBALANCE_EFFORT_TRACKER_ENABLED = Configuration.getInstance()
            .getBooleanWithDefault("QueryTable.intradaySort.rebalance.effortTracker.enabled", false);

    /**
     * Bounded spread mode looks this many keys ahead for each row it still has to place. The rows to place are the
     * backlog (rows it has displaced so far) plus the rows still to be added nearby.
     * <p>
     * Example with 4: 100 rows to place means looking at the next 400 keys. The 100 rows fit if at most 300 of those
     * keys already hold a row, that is, if the stretch ahead is no more than three quarters full. While they fit, no
     * gap is needed; see {@link #gapIsDue}.
     */
    private static final int SPREAD_LOOKAHEAD_MULTIPLE = 4;

    private final Table parent;
    private final QueryTable result;
    private final NullableLongLongMap reverseLookup;
    private final ColumnSource<Comparable<?>>[] originalColumnsToSortBy;
    private final ColumnSource<Comparable<?>>[] columnsToSortBy;
    private final WritableRowSet resultRowSet;
    private final SortingOrder[] order;
    // optioanl comparators for Objects
    private final Comparator[] comparators;
    private final boolean[] comparatorsRespectEquality;
    private final WritableRowRedirection sortMapping;
    private final EffortTracker effortTracker;

    private final TargetComparator targetComparator;

    private final ModifiedColumnSet.Transformer mcsTransformer;
    private final ModifiedColumnSet sortColumnSet;

    public SortListener(
            final Table parent,
            final QueryTable result,
            final NullableLongLongMap reverseLookup,
            final ColumnSource<Comparable<?>>[] originalColumnsToSortBy,
            final ColumnSource<Comparable<?>>[] columnsToSortBy,
            final SortingOrder[] order,
            final Comparator[] comparators,
            final boolean[] comparatorsRespectEquality,
            final WritableRowRedirection sortMapping,
            final ModifiedColumnSet.Transformer mcsTransformer,
            final ModifiedColumnSet sortColumnSet) {
        super("sortInternal", parent, result);
        this.parent = parent;
        this.result = result;
        this.reverseLookup = reverseLookup;
        this.originalColumnsToSortBy = originalColumnsToSortBy;
        this.columnsToSortBy = columnsToSortBy;
        this.resultRowSet = result.getRowSet().writableCast();
        this.order = order;
        this.comparators = comparators;
        this.comparatorsRespectEquality = comparatorsRespectEquality;
        this.sortMapping = sortMapping;
        this.effortTracker = REBALANCE_EFFORT_TRACKER_ENABLED ? new EffortTracker(100) : null;

        // We create these comparators here to avoid building new ones on every call to doUpdate().
        this.targetComparator = new TargetComparator();

        this.mcsTransformer = mcsTransformer;
        this.sortColumnSet = sortColumnSet;
    }

    // The new "onUpdate" algorithm.
    //
    // First a note about terminology: we refer to the table we are mapping as the "input" table; our sorted
    // representation of that is called the "output" table.
    //
    // Next a note about the "modified" argument. Our algorithm computes which subset of modifies need to be reordered.
    // These reordered modifies propagate downstream as removes plus adds. Thus, the set of modifies that propagate are
    // the subset of upstream modifies that were not reordered (but may have been shifted).
    //
    // == Initialization for the removed set ==
    //
    // Allocate an array of size (removed.size() + modified.size()) and fill it with indexes (in the output
    // coordinate space) of the 'removed' and 'reordered-modified' sets. We obtain these indexes by doing a reverse
    // mapping lookup. Call this array 'removedOutputKeys'. Note that we must also maintain our row redirection
    // states.
    //
    // == Initialization for the added set ==
    //
    // Allocate an array of size (added.size() + modified.size()) and fill it with the key indexes (in the input
    // coordinate space) of the 'added' and 'reordered-modified' sets.
    //
    // Sort this array by key value, "ascending" (but in the sense of what the comparator thinks is ascending),
    // breaking ties by comparing input key indices ascending (actual ascending, as in Long.compare). This secondary
    // comparison keeps key ordering stable.
    //
    // Make a parallel array to 'addedInputKeys'; call it 'addedOutputKeys'. The entries in this array indicate the
    // row key in the "output" space _at_ which we want to insert an element. The calculation used is sensitive to
    // whether we are operating in the forward or backward direction. The calculation used is:
    //
    // Scanning forward, find the rightmost key value in the table that is <= the key value being added. If we are
    // operating in the reverse direction, the row key of the found key is the exact row key to use. On the other
    // hand, if we are moving in the forward direction, we adjust it by adding 1 to that row key.
    //
    // For output row keys >= the median, we want to operate in the forward direction. For output row keys < median,
    // we want to operate in the reverse direction.
    //
    // Example of existing table:
    // output row keys : 10 20 21 40 50 51 52
    // input values: C E I I I O U
    //
    // Note that the median of this table is 40.
    //
    // Values to add (note these have already been sorted thanks to the code above):
    // B: highest <= key doesn't exist (start of table is a special case), so at-key-rowKey is 9 and direction is
    // reverse
    // (this will occupy an empty slot at 9)
    // C: highest <= key is C at 10, before the median, so at-key-rowKey is 10 and dir is reverse (this will push the
    // existing C to the left)
    // D: highest <= key is C at 10, before median, at-key-rowKey 10, reverse, pushes C to the left
    // E: highest <= key is E at 20, before median, at-key-rowKey 20, reverse, pushes E to the left
    // I: highest <= key is I at 50, after median, at-key-rowKey 51 (recall the +1 rule), forward, pushes O to the right
    // J: highest <= key is I at 50, after median, at-key-rowKey 51, forward, pushes O to the right
    // O: highest <= key is O at 51, after median, at-key-rowKey 52, forward, pushes U to the right
    // Z: highest <= key is U at 52, after median, at-key-rowKey 53, forward, occupies an empty slot at 53.
    //
    // (End example)
    //
    // == Split the work between the 'forward' and 'reverse' direction, by splitting at the median ==
    //
    // For the sake of efficiency we divide our work between some items we want to insert in the "forward" direction
    // (moving elements to the right), and other items we want to insert in the "reverse" direction (moving elements
    // to the left).
    //
    // Then we apply the below algorithm to each part. First, we process the "reverse" elements in the reverse
    // direction. Then we process the "forward" elements in the forward direction. After both sides are done, we
    // apply the changes to the output set and notify our downstream listeners.
    //
    // == Processing the elements (in a given direction) ===
    //
    // We work through the added queue. We take turns between writing as many added/modified rows as possible and then
    // removing as many things off of the backlog as possible. The backlog is "virtual", in that we use the resultRowSet
    // to remember that we have a mapping already at a particular row.
    //
    // The destination for these merged queue items is 'destinationSlot', which starts at the configured start point
    // (probably the median) and marches "ahead" (in the direction we're operating in). Furthermore,
    // 'destinationSlot' is never "before" 'desiredSlot', so it skips "ahead" as needed (again, the notion of
    // "before" and "ahead" depend on the direction we are operating in).
    //
    // The operation repeats the following steps until all rows were inserted.
    //
    // There is one final piece to the logic. Threaded throughout the loop there is code that has to do with
    // "spreading" elements when they get overcrowded. The general approach is to watch for a run greater than
    // "maximumRunLength", a value defined below. (A run is a contiguous sequence in the RowSet where we have had to
    // move every key. For example, if there are 300 contiguous keys and we inserted a single key at the beginning,
    // this would be a run of 300 even though the backlog never got larger than size 1). We compute up front whether or
    // not we will have a large run, and if so, we start spreading as soon as we start placing elements. Additionally,
    // we always spread when we append to either end of the table.
    @Override
    public void onUpdate(final TableUpdate upstream) {
        try (final SafeCloseableList closer = new SafeCloseableList()) {
            final TableUpdateImpl downstream = new TableUpdateImpl();
            final boolean modifiedNeedsSorting =
                    upstream.modifiedColumnSet().containsAny(sortColumnSet) && upstream.modified().isNonempty();
            final long REVERSE_LOOKUP_NO_ENTRY_VALUE = reverseLookup.defaultReturnValue();
            SortHelpers.checkTickingSortSize(parent.getRowSet().size());

            // We use these in enough places that we might as well just grab them (and check their sizes) here.
            upstream.added().intSize("validating added elements");
            final int removedSize = upstream.removed().intSize("allocating removed elements");
            final int modifiedSize =
                    modifiedNeedsSorting ? upstream.modified().intSize("allocating modified elements") : 0;

            Assert.assertion((long) removedSize + (long) modifiedSize <= Integer.MAX_VALUE,
                    "(long)removedSize + (long)modifiedSize <= Integer.MAX_VALUE");
            int numRemovedKeys = removedSize;
            // The output-space keys this update removes: the removed rows' slots first, then the slots the reordered
            // modifications vacate, appended by the loop below. Like the other per-cycle key buffers, a chunk from the
            // thread's pool, given back when the update is done. Ordered once sorted; every read of it as row keys
            // follows a sort.
            final WritableLongChunk<OrderedRowKeys> removedOutputKeys =
                    closer.add(WritableLongChunk.<OrderedRowKeys>makeWritableChunk(removedSize + modifiedSize));

            // handle upstream removes immediately (lest state gets trashed by upstream shifts)
            if (numRemovedKeys > 0) {
                try (final WritableLongChunk<OrderedRowKeys> removedInputKeys =
                        WritableLongChunk.makeWritableChunk(removedSize)) {
                    upstream.removed().fillRowKeyChunk(removedInputKeys);
                    // Into the first removedSize slots; the slice leaves the buffer's own size alone for the appends.
                    reverseLookup.remove(removedInputKeys, removedOutputKeys.slice(0, removedSize));
                }
                removedOutputKeys.sort(0, numRemovedKeys);
                try (final RowSequence wrappedKeyChunk = RowSequenceFactory
                        .wrapRowKeysChunkAsRowSequence(removedOutputKeys.slice(0, numRemovedKeys))) {
                    sortMapping.removeAll(wrappedKeyChunk);
                }
                try (final RowSet rmKeyRowSet = sortedKeysToRowSet(removedOutputKeys, 0, numRemovedKeys)) {
                    resultRowSet.remove(rmKeyRowSet);
                }
            }

            // handle upstream shifts; note these never effect the sorted output keyspace
            final SortMappingAggregator mappingChanges = closer.add(new SortMappingAggregator());
            try (final RowSet prevRowSet = parent.getRowSet().copyPrev()) {
                final NullableLongLongMap.ScalarAccess reverseLookupAccess =
                        new NullableLongLongMap.ScalarAccess(reverseLookup);
                upstream.shifted().forAllInRowSet(prevRowSet, (key, delta) -> {
                    final long dst = reverseLookupAccess.remove(key);
                    if (dst != REVERSE_LOOKUP_NO_ENTRY_VALUE) {
                        mappingChanges.append(dst, key + delta);
                    }
                });
                mappingChanges.flush();
            }

            final long indexKeyForLeftmostInsert =
                    resultRowSet.isEmpty() ? REBALANCE_MIDPOINT : resultRowSet.firstRowKey() - 1;
            if (indexKeyForLeftmostInsert <= 0) {
                // Actually we "could", but we "don't" (yet).
                throw new IllegalStateException("Table has filled to key rowSet 0; need to rebalance but cannot.");
            }

            // Identify the location where each key needs to be inserted.
            int numAddedKeys = 0;
            int numPropagatedModdedKeys = 0;
            final RowSet addedAndModified =
                    modifiedNeedsSorting ? closer.add(upstream.added().union(upstream.modified())) : upstream.added();
            final long[] addedInputKeys = SortHelpers.getSortedKeys(order, originalColumnsToSortBy, columnsToSortBy,
                    comparators, comparatorsRespectEquality, null, addedAndModified, false, DISALLOW_SYMBOL_TABLE)
                    .getArrayMapping();
            final long[] addedOutputKeys = new long[addedInputKeys.length];
            // Batch the reverse lookups for the loop below up front. This is value-identical to looking each key up
            // at its own iteration: the in-place compaction only writes addedInputKeys[j] for j <= ii, and only after
            // addedInputKeys[ii] has been read; and reverseLookup is not mutated anywhere in the loop.
            final WritableLongChunk<RowKeys> currentOutputKeys;
            if (modifiedNeedsSorting) {
                currentOutputKeys = closer.add(WritableLongChunk.<RowKeys>makeWritableChunk(addedInputKeys.length));
                reverseLookup.get(LongChunk.chunkWrap(addedInputKeys), currentOutputKeys);
            } else {
                currentOutputKeys = null;
            }
            final long[] propagatedModOutputKeys = modifiedNeedsSorting ? new long[upstream.modified().intSize()]
                    : ArrayTypeUtils.EMPTY_LONG_ARRAY;

            try (final RowSet.SearchIterator ait = resultRowSet.searchIterator()) {
                long after = -1;
                // The keys [ii, sameAfterEnd) all follow after: none sorts at or above the row after it.
                int sameAfterEnd = 0;
                for (int ii = 0; ii < addedInputKeys.length; ++ii) {
                    if (ii >= sameAfterEnd) {
                        targetComparator.setTarget(addedInputKeys[ii]);
                        after = ait.binarySearchValue(targetComparator, SortingOrder.Ascending.direction);
                        sameAfterEnd = PLACE_RUNS_BEFORE_NEXT_ROW ? endBeforeNextRow(ait, after, addedInputKeys, ii + 1)
                                : ii + 1;
                    }
                    final long outputKey = after == -1 ? indexKeyForLeftmostInsert : after;
                    final long curr =
                            modifiedNeedsSorting ? currentOutputKeys.get(ii) : REVERSE_LOOKUP_NO_ENTRY_VALUE;

                    // check if new location differs from current location or if the previous row needs to slot here
                    if (curr != outputKey || (numAddedKeys > 0 && addedOutputKeys[numAddedKeys - 1] == curr)) {
                        // true for all adds and reordered mods
                        addedInputKeys[numAddedKeys] = addedInputKeys[ii];
                        addedOutputKeys[numAddedKeys] = outputKey;
                        ++numAddedKeys;

                        // check if we need to remove an existing mapping
                        if (curr != REVERSE_LOOKUP_NO_ENTRY_VALUE) {
                            removedOutputKeys.set(numRemovedKeys++, curr);
                        }
                    } else {
                        // thus this is a non-reordering mod
                        propagatedModOutputKeys[numPropagatedModdedKeys++] = outputKey;
                    }
                }
            }

            // Process downstream removed keys. Note that sortMapping cannot be modified until after the above loop
            // completes
            // otherwise the algorithm will not be able to break ties by upstream keyspace.
            if (numRemovedKeys > removedSize) {
                final int numReorderedKeys = numRemovedKeys - removedSize;
                removedOutputKeys.sort(removedSize, numReorderedKeys);
                try (final RowSequence wrappedKeyChunk = RowSequenceFactory
                        .wrapRowKeysChunkAsRowSequence(removedOutputKeys.slice(removedSize, numReorderedKeys))) {
                    sortMapping.removeAll(wrappedKeyChunk);
                }
                try (final RowSet rmKeyRowSet = sortedKeysToRowSet(removedOutputKeys, removedSize, numReorderedKeys)) {
                    resultRowSet.remove(rmKeyRowSet);
                }
                removedOutputKeys.sort(0, numRemovedKeys);
            }
            downstream.removed = sortedKeysToRowSet(removedOutputKeys, 0, numRemovedKeys);

            final long medianOutputKey =
                    resultRowSet.isEmpty() ? REBALANCE_MIDPOINT : resultRowSet.get(resultRowSet.size() / 2);

            int addedStart = findKeyStart(addedOutputKeys, medianOutputKey, numAddedKeys);

            // The forward items in the add queue need to be adjusted by +1 for the logic to be right.
            for (int ii = addedStart; ii < numAddedKeys; ++ii) {
                addedOutputKeys[ii]++;
            }

            // Queues going in the reverse direction
            final QueueState rqs = new QueueState(-1, addedOutputKeys, addedInputKeys,
                    addedStart - 1, -1);
            // Queues going in the forward direction
            final QueueState fqs = new QueueState(1, addedOutputKeys, addedInputKeys,
                    addedStart, numAddedKeys);

            final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
            final RowSetBuilderSequential addedBuilder = RowSetFactory.builderSequential();

            performUpdatesInDirection(addedBuilder, shiftBuilder, medianOutputKey - 1, rqs, mappingChanges);
            performUpdatesInDirection(addedBuilder, shiftBuilder, medianOutputKey, fqs, mappingChanges);
            downstream.added = addedBuilder.build();
            downstream.shifted = shiftBuilder.build();
            mappingChanges.flush();

            // Compute modified set in post-shift space.
            if (modifiedNeedsSorting && numPropagatedModdedKeys == 0 || upstream.modified().isEmpty()
                    || upstream.modifiedColumnSet().empty()) {
                downstream.modified = RowSetFactory.empty();
            } else if (modifiedNeedsSorting) {
                Arrays.sort(propagatedModOutputKeys, 0, numPropagatedModdedKeys);

                int ii, si;
                final RowSetBuilderSequential modifiedBuilder = RowSetFactory.builderSequential();
                for (ii = 0, si = 0; ii < numPropagatedModdedKeys && si < downstream.shifted().size(); ++si) {
                    final long beginRange = downstream.shifted().getBeginRange(si);
                    final long endRange = downstream.shifted().getEndRange(si);
                    final long shiftDelta = downstream.shifted().getShiftDelta(si);

                    // before the shifted range
                    for (; ii < numPropagatedModdedKeys && propagatedModOutputKeys[ii] < beginRange; ++ii) {
                        modifiedBuilder.appendKey(propagatedModOutputKeys[ii]);
                    }
                    // the shifted range
                    for (; ii < numPropagatedModdedKeys && propagatedModOutputKeys[ii] <= endRange; ++ii) {
                        modifiedBuilder.appendKey(propagatedModOutputKeys[ii] + shiftDelta);
                    }
                }

                // everything past the last shift
                for (; ii < numPropagatedModdedKeys; ++ii) {
                    modifiedBuilder.appendKey(propagatedModOutputKeys[ii]);
                }

                downstream.modified = modifiedBuilder.build();
            } else {
                final int numModifiedKeys = upstream.modified().intSize();
                try (final WritableLongChunk<OrderedRowKeys> modifiedInputKeys =
                        WritableLongChunk.makeWritableChunk(numModifiedKeys);
                        final WritableLongChunk<OrderedRowKeys> modifiedOutputKeys =
                                WritableLongChunk.makeWritableChunk(numModifiedKeys)) {
                    upstream.modified().fillRowKeyChunk(modifiedInputKeys);
                    reverseLookup.get(modifiedInputKeys, modifiedOutputKeys);
                    modifiedOutputKeys.sort();
                    downstream.modified = sortedKeysToRowSet(modifiedOutputKeys, 0, modifiedOutputKeys.size());
                }
            }

            // Calculate downstream MCS.
            if (downstream.modified().isEmpty()) {
                downstream.modifiedColumnSet = ModifiedColumnSet.EMPTY;
            } else {
                downstream.modifiedColumnSet = result.getModifiedColumnSetForUpdates();
                mcsTransformer.clearAndTransform(upstream.modifiedColumnSet(), downstream.modifiedColumnSet);
            }

            // Update the final result RowSet.
            resultRowSet.insert(downstream.added());

            sortMapping.releaseVacatedStorage(downstream.removed(), downstream.shifted(), result.getRowSet());

            result.notifyListeners(downstream);
        }
    }

    private static RowSet sortedKeysToRowSet(final LongChunk<OrderedRowKeys> keys, final int offset,
            final int length) {
        final RowSetBuilderSequential builder = RowSetFactory.builderSequential();
        builder.appendOrderedRowKeysChunk(keys, offset, length);
        return builder.build();
    }

    /**
     * @param added The resulting added RowSet
     * @param shifted The resulting shift data
     * @param start Start position
     * @param qs Queue state -- containing the view on the various keys arrays, directions, etc.
     */
    private void performUpdatesInDirection(final RowSetBuilderSequential added, final RowSetShiftData.Builder shifted,
            final long start, final QueueState qs, final SortMappingAggregator mappingChanges) {
        final long numRequestedAdds = (qs.addedEnd - qs.addedCurrent) * (long) qs.direction;

        if (numRequestedAdds == 0) {
            return;
        }

        long numWrites = 0;
        final DirectionalResettableBuilderSequential resultAdded =
                new DirectionalResettableBuilderSequential(qs.direction);
        final DirectionalResettableIndexShiftDataBuilder resultShifted =
                new DirectionalResettableIndexShiftDataBuilder(qs.direction);

        final DirectionalResettableBuilderSequential modRemoved =
                new DirectionalResettableBuilderSequential(qs.direction);
        final DirectionalResettableBuilderSequential modAdded =
                new DirectionalResettableBuilderSequential(qs.direction);

        // When we notice that there is a long run length of contiguous mapping, we enter into spread mode which leaves
        // gaps for future incremental updates to use.

        // We use the sqrt of the resultRowSet.size(), but we pick a reasonable minimum size. By the way,
        // integer overflow on cast-to-int wouldn't be a problem until
        // resultRowSet.size() >= Integer.MAX_VALUE^2, which we won't reach because we'll run out of memory long
        // before.
        final int minimumRunLength = REBALANCE_RANGE_SIZE + REBALANCE_GAP_SIZE;
        final int maximumRunLength = REBALANCE_SPREAD_WINDOW > 0 ? Math.max(minimumRunLength, REBALANCE_SPREAD_WINDOW)
                : Math.max(minimumRunLength, (int) Math.sqrt(resultRowSet.size()));

        try (final RowSet.SearchIterator gapEvictionIter =
                (qs.direction == -1) ? resultRowSet.reverseIterator() : resultRowSet.searchIterator();
                final RowSet.SearchIterator backlogIter =
                        (qs.direction == -1) ? resultRowSet.reverseIterator() : resultRowSet.searchIterator()) {

            long destKey = qs.addedOutputKeys[qs.addedCurrent];
            while (qs.hasMoreToAdd()) {
                // precondition: backlog starts empty
                long desiredOutputKey = qs.addedOutputKeys[qs.addedCurrent];
                boolean tableEmpty = !backlogIter.advance(desiredOutputKey);

                if (qs.isBefore(destKey, desiredOutputKey)) {
                    destKey = desiredOutputKey;
                }

                if (tableEmpty) {
                    // finish this update; backlog will forever be empty
                    long writesUntilGap = Math.max(1, REBALANCE_RANGE_SIZE / 2);

                    do {
                        // insert extra space at the end of the table; because it's the right thing to do
                        if (--writesUntilGap == 0) {
                            destKey = insertAGap(destKey, qs, modRemoved, mappingChanges, null);
                            writesUntilGap = REBALANCE_RANGE_SIZE;
                        }

                        checkDestinationSlotOk(destKey);
                        resultAdded.appendKey(destKey);
                        mappingChanges.append(destKey, qs.addedInputKeys[qs.addedCurrent]);
                        destKey += qs.direction;
                        qs.addedCurrent += qs.direction;
                    } while (qs.hasMoreToAdd());

                    break;
                }

                // determine if we must be in spreading mode
                final long maxRunKey = desiredOutputKey + maximumRunLength * (long) qs.direction;

                // note: this is an (over) approximation of cardinality since binarySearch will give any index if exists
                long addedMaxIdx;
                if (qs.direction == -1) {
                    addedMaxIdx = qs.twiddleIfNegative(
                            Arrays.binarySearch(qs.addedOutputKeys, 0, qs.addedCurrent, maxRunKey));
                } else {
                    addedMaxIdx = qs.twiddleIfNegative(
                            Arrays.binarySearch(qs.addedOutputKeys, qs.addedCurrent, qs.addedEnd, maxRunKey));
                }

                // note: if RowSet.SearchIterator had an O(1) method to get pos we should prefer that over RowSet#find,
                // turn maxRunKey into an advancing iterator (similar to gapEvictionIter), and also use that method to
                // compute sizeToShift
                final long backMaxIdx = qs.twiddleIfNegative(resultRowSet.find(maxRunKey));

                long sizeToAdd = qs.direction * (addedMaxIdx - qs.addedCurrent);
                long sizeToShift = qs.direction * (backMaxIdx - resultRowSet.find(backlogIter.currentValue()));

                final boolean spreadMode = sizeToAdd + sizeToShift >= maximumRunLength;

                long writesUntilGap = REBALANCE_RANGE_SIZE;
                boolean backlogged = false;

                // stay in this loop until we might need to enable spreading; don't leave this loop while backlog is
                // non-empty
                while (!tableEmpty && (backlogged || sizeToAdd > 0
                        && (spreadMode || (sizeToAdd + sizeToShift) <= qs.direction * (maxRunKey - destKey)))) {
                    // Add anything prior to the next possible backlog item.
                    while (qs.hasMoreToAdd()
                            && qs.isBefore(desiredOutputKey, backlogIter.currentValue() + qs.direction)) {
                        if (spreadMode && --writesUntilGap == 0) {
                            if (gapIsDue(qs, destKey, maxRunKey, backlogIter.currentValue(), maximumRunLength)) {
                                destKey = insertAGap(destKey, qs, modRemoved, mappingChanges, gapEvictionIter);
                            }
                            writesUntilGap = REBALANCE_RANGE_SIZE;
                        }

                        checkDestinationSlotOk(destKey);
                        mappingChanges.append(destKey, qs.addedInputKeys[qs.addedCurrent]);
                        resultAdded.appendKey(destKey);

                        ++numWrites;
                        --sizeToAdd;
                        destKey += qs.direction;
                        qs.addedCurrent += qs.direction;

                        if (qs.hasMoreToAdd()) {
                            desiredOutputKey = qs.addedOutputKeys[qs.addedCurrent];
                        }
                    }

                    // Either, all items have been added, or next item comes after the backlog item(s) is(are)
                    // processed.
                    long backlogKey = backlogIter.currentValue();
                    final boolean writesPending = qs.hasMoreToAdd();
                    while (((!writesPending || qs.isBefore(backlogKey, desiredOutputKey))
                            && qs.isBefore(backlogKey, destKey))) {
                        if (spreadMode && --writesUntilGap == 0) {
                            if (gapIsDue(qs, destKey, maxRunKey, backlogIter.currentValue(), maximumRunLength)) {
                                destKey = insertAGap(destKey, qs, modRemoved, mappingChanges, gapEvictionIter);
                            }
                            writesUntilGap = REBALANCE_RANGE_SIZE;
                        }

                        // insert this item
                        checkDestinationSlotOk(destKey);
                        modAdded.appendKey(destKey);
                        mappingChanges.append(destKey, sortMapping.get(backlogKey));
                        resultShifted.noteRequiredShift(backlogKey, destKey - backlogKey);

                        ++numWrites;
                        --sizeToShift;
                        destKey += qs.direction;

                        if (tableEmpty = !backlogIter.hasNext()) {
                            break; // done inserting from backlog
                        }
                        backlogKey = backlogIter.nextLong();
                    }

                    // must disable shift coalescing if any keys between last shift and next shift are not shifted
                    backlogged = (writesPending && qs.isBefore(desiredOutputKey, destKey)) ||
                            (!tableEmpty && qs.isBefore(backlogIter.currentValue(), destKey));
                    if (!backlogged) {
                        // note that we don't bother counting the number of shifted rows we're skipping
                        resultShifted.noteBacklogNowEmpty();
                        tableEmpty = !writesPending || !backlogIter.advance(desiredOutputKey);
                        if (qs.isBefore(destKey, desiredOutputKey)) {
                            destKey = desiredOutputKey;
                        }
                    }
                }
            }
        }

        if (effortTracker != null) {
            effortTracker.add(numWrites, numRequestedAdds);
            log.info().append(effortTracker.summarize()).endl();
        }

        resultAdded.appendToBuilder(added);
        resultShifted.appendToBuilder(shifted);

        // Note: modRemoved.intersect(modAdded) is not guaranteed to be empty
        resultRowSet.remove(modRemoved.build());
        resultRowSet.insert(modAdded.build());
    }

    /**
     * Whether spread mode leaves a gap at destKey, now that a gap is due. Unbounded spread mode always does. Bounded
     * spread mode always does inside the window that started it, which ends at maxRunKey. Past that window it does only
     * while the backlog and the adds near it do not fit in the free keys ahead.
     *
     * @param qs the queue state
     * @param destKey where the next row would be written
     * @param maxRunKey the end of the window that started spread mode
     * @param backlogKey the first row of the backlog, or the next result row when the backlog is empty
     * @param maximumRunLength the keys of the window that starts spread mode
     * @return whether to leave a gap at destKey
     */
    private boolean gapIsDue(final QueueState qs, final long destKey, final long maxRunKey, final long backlogKey,
            final int maximumRunLength) {
        return !REBALANCE_BOUNDED_SPREAD || qs.isBefore(destKey, maxRunKey) || !backlogFitsAhead(qs, destKey,
                backlogKey, (long) REBALANCE_SPREAD_LOOKAHEAD_WINDOWS * maximumRunLength);
    }

    /**
     * Whether the backlog and the adds fit in the free keys of the lookahead window.
     * <ul>
     * <li>The backlog is the rows that spread mode's writes have displaced so far. They lie from backlogKey up to
     * destKey.</li>
     * <li>The near adds are the rows still to add whose output keys are within minimumLookahead keys of destKey.</li>
     * <li>The lookahead is the window's length: the larger of minimumLookahead and {@link #SPREAD_LOOKAHEAD_MULTIPLE}
     * times the sum of the backlog and the near adds. The window starts at destKey.</li>
     * <li>The adds are the rows still to add whose output keys are inside the window.</li>
     * <li>The rows ahead are the rows of resultRowSet inside the window. The window's other keys are free.</li>
     * </ul>
     * The checks at later gaps count adds beyond the window.
     */
    private boolean backlogFitsAhead(final QueueState qs, final long destKey, final long backlogKey,
            final long minimumLookahead) {
        final long backlog = qs.isBefore(backlogKey, destKey)
                ? (qs.direction == 1 ? rowsInKeyRange(backlogKey, destKey - 1)
                        : rowsInKeyRange(destKey + 1, backlogKey))
                : 0;
        final long nearAdds = addsBefore(qs, destKey + minimumLookahead * qs.direction);
        final long lookahead = Math.max(minimumLookahead, SPREAD_LOOKAHEAD_MULTIPLE * (backlog + nearAdds));
        final long lookaheadEnd = destKey + lookahead * qs.direction;
        final long adds = lookahead == minimumLookahead ? nearAdds : addsBefore(qs, lookaheadEnd);
        final long rowsAhead = qs.direction == 1 ? rowsInKeyRange(destKey, lookaheadEnd - 1)
                : rowsInKeyRange(lookaheadEnd + 1, destKey);
        return backlog + adds <= lookahead - rowsAhead;
    }

    /** The number of rows still to add whose output keys are before endKey, in the queue's direction. */
    private static long addsBefore(final QueueState qs, final long endKey) {
        if (!qs.hasMoreToAdd()) {
            return 0;
        }
        final long endIdx;
        if (qs.direction == -1) {
            endIdx = qs.twiddleIfNegative(Arrays.binarySearch(qs.addedOutputKeys, 0, qs.addedCurrent, endKey));
        } else {
            endIdx = qs.twiddleIfNegative(
                    Arrays.binarySearch(qs.addedOutputKeys, qs.addedCurrent, qs.addedEnd, endKey));
        }
        return Math.max(0, qs.direction * (endIdx - qs.addedCurrent));
    }

    /** The number of rows of resultRowSet whose keys are in [firstKey, lastKey]. */
    private long rowsInKeyRange(final long firstKey, final long lastKey) {
        if (firstKey > lastKey) {
            return 0;
        }
        final long first = resultRowSet.find(firstKey);
        final long last = resultRowSet.find(lastKey);
        final long firstPosition = first < 0 ? -first - 1 : first;
        final long endPosition = last < 0 ? -last - 1 : last + 1;
        return endPosition - firstPosition;
    }

    /**
     * Leave a gap of REBALANCE_GAP_SIZE keys starting at destinationSlot, extending in the queue's direction, and
     * return the key after the gap, where writing resumes.
     * <p>
     * The gap's keys go into modRemoved, which the pass removes from resultRowSet when it ends. A row whose key is in
     * the gap has its slot cleared in mappingChanges. Once destKey moves past the gap, that row is behind destKey, so
     * it joins the backlog and is written beyond the gap.
     *
     * @param destinationSlot the first key of the gap
     * @param qs the queue state; its direction sets which way the gap extends
     * @param modRemoved the keys the pass removes from resultRowSet
     * @param mappingChanges the pending mapping writes
     * @param gapEvictionIter an iterator over resultRowSet in the queue's direction, which advances monotonically
     *        across calls in a pass; null when no rows lie ahead of destinationSlot
     * @return the key after the gap
     */
    private long insertAGap(final long destinationSlot, final QueueState qs,
            final DirectionalResettableBuilderSequential modRemoved,
            final SortMappingAggregator mappingChanges,
            final RowSet.SearchIterator gapEvictionIter) {
        final long gapEnd = destinationSlot + REBALANCE_GAP_SIZE * (long) qs.direction; // exclusive

        checkDestinationSlotOk(gapEnd);
        modRemoved.appendRange(destinationSlot, gapEnd - qs.direction);

        // evict any existing rows in the gap
        if (gapEvictionIter != null && gapEvictionIter.advance(destinationSlot)) {
            while (qs.isBefore(gapEvictionIter.currentValue(), gapEnd)) {
                mappingChanges.append(gapEvictionIter.currentValue(), RowSequence.NULL_ROW_KEY);
                if (gapEvictionIter.hasNext()) {
                    gapEvictionIter.nextLong();
                } else {
                    break;
                }
            }
        }

        return gapEnd;
    }

    /**
     * Find the end of the run of keys, starting at {@code from}, that sort before the result row following
     * {@code after}, leaving {@code ait} on that row. The key at {@code from - 1} was placed at {@code after}, so it
     * sorts before that row.
     *
     * @param ait the search iterator, positioned on {@code after} unless after is -1
     * @param after the result row the key at {@code from - 1} follows, or -1 when it precedes every row
     * @param keys the keys to place, in sorted order
     * @param from the first key to test
     * @return one past the last key that sorts before the result row following after
     */
    private int endBeforeNextRow(final RowSet.SearchIterator ait, final long after, final long[] keys,
            final int from) {
        final long nextRow;
        if (after == -1) {
            if (resultRowSet.isEmpty()) {
                return keys.length;
            }
            nextRow = resultRowSet.firstRowKey();
        } else {
            if (!ait.hasNext()) {
                return keys.length;
            }
            nextRow = ait.nextLong();
        }
        // keys[low] sorts before nextRow; keys[high] does not, or high is keys.length.
        int low = from - 1;
        int high = keys.length;
        int step = 1;
        while (step < high - low) {
            final int probe = low + step;
            if (sortsBefore(keys[probe], nextRow)) {
                low = probe;
                step <<= 1;
            } else {
                high = probe;
                break;
            }
        }
        while (high - low > 1) {
            final int mid = (low + high) >>> 1;
            if (sortsBefore(keys[mid], nextRow)) {
                low = mid;
            } else {
                high = mid;
            }
        }
        return low + 1;
    }

    private boolean sortsBefore(final long inputKey, final long resultRow) {
        targetComparator.setTarget(inputKey);
        return targetComparator.compareTargetTo(resultRow, SortingOrder.Ascending.direction) < 0;
    }

    /**
     * The following may clarify what we are doing: lKey (the "target") is in input coordinates rKey (the "probe") is in
     * output coordinates. Each probe looks up the previous input key of rKey once, and then compares the previous
     * values of the input columns at that key, which are the previous values of the sorted columns at rKey. Each
     * column's comparator holds the target's current value, read by the first probe that compares that column, so one
     * placement reads each of the target's values at most once.
     */
    private class TargetComparator implements RowSet.TargetComparator {
        private long lKey;
        // The comparators of columns [0, numTargetColumnsHeld) hold lKey's current values.
        private int numTargetColumnsHeld;
        private final ColumnComparatorFactory.HeldTargetComparator[] comparators;

        TargetComparator() {
            this.comparators = new ColumnComparatorFactory.HeldTargetComparator[columnsToSortBy.length];
            for (int ii = 0; ii < columnsToSortBy.length; ii++) {
                comparators[ii] = ColumnComparatorFactory.createHeldTargetComparatorCurrToPrev(columnsToSortBy[ii],
                        SortListener.this.comparators[ii]);
            }
            setTarget(-1);
        }

        public void setTarget(final long lKey) {
            this.lKey = lKey;
            numTargetColumnsHeld = 0;
        }

        @Override
        public int compareTargetTo(final long rKey, final int dir) {
            final long rInputKey = sortMapping.getPrev(rKey);
            for (int ii = 0; ii < comparators.length; ++ii) {
                if (ii == numTargetColumnsHeld) {
                    comparators[ii].setTarget(lKey);
                    ++numTargetColumnsHeld;
                }
                final int difference = comparators[ii].compareTargetToPrev(rInputKey);
                if (difference != 0) {
                    return difference * order[ii].direction * dir;
                }
            }
            final long inputKey = sortMapping.get(rKey);
            return Long.compare(lKey, inputKey);
        }
    }

    private class SortMappingAggregator implements SafeCloseable {
        private final int chunkSize;
        private final LongArrayList keys;
        private final LongArrayList values;
        @SuppressWarnings("rawtypes")
        private final WritableLongChunk valuesChunk;
        private final WritableLongChunk<OrderedRowKeys> keysChunk;
        private final ChunkSink.FillFromContext fillFromContext;
        @SuppressWarnings("rawtypes")
        private final LongSortKernel sortKernel;

        SortMappingAggregator() {
            keys = new LongArrayList();
            values = new LongArrayList();
            chunkSize = 4096;
            keysChunk = WritableLongChunk.makeWritableChunk(chunkSize);
            valuesChunk = WritableLongChunk.makeWritableChunk(chunkSize);
            fillFromContext = sortMapping.makeFillFromContext(chunkSize);
            sortKernel = LongSortKernel.makeContext(ChunkType.Long, SortingOrder.Ascending, chunkSize, true);
        }

        @Override
        public void close() {
            valuesChunk.close();
            keysChunk.close();
            fillFromContext.close();
            sortKernel.close();
        }

        public void flush() {
            if (keys.isEmpty()) {
                return;
            }

            final int size = keys.size();
            for (int ii = 0; ii < size; ii += chunkSize) {
                final int thisSize = Math.min(chunkSize, size - ii);
                keysChunk.copyFromArray(keys.elements(), ii, 0, thisSize);
                valuesChunk.copyFromArray(values.elements(), ii, 0, thisSize);
                keysChunk.setSize(thisSize);
                valuesChunk.setSize(thisSize);

                // noinspection unchecked
                sortKernel.sort(valuesChunk, keysChunk);

                try (final RowSequence rowSequence = RowSequenceFactory.wrapRowKeysChunkAsRowSequence(keysChunk)) {
                    // noinspection unchecked
                    sortMapping.fillFromChunk(fillFromContext, valuesChunk, rowSequence);
                }

                // The sort ordered the chunk by slot, so the vacated slots, those whose inner key is NULL_ROW_KEY, sit
                // wherever their slots fall among the kept ones. They have nothing to do in the reverse lookup, whose
                // keys are inner row keys (a removed row's entry went in onUpdate, a moved row's is overwritten by its
                // new slot here): compact the kept pairs to the front, in place, and put them in one call, previous
                // values unreported.
                int kept = 0;
                for (int jj = 0; jj < thisSize; ++jj) {
                    final long index = valuesChunk.get(jj);
                    if (index != RowSequence.NULL_ROW_KEY) {
                        valuesChunk.set(kept, index);
                        keysChunk.set(kept, keysChunk.get(jj));
                        ++kept;
                    }
                }
                if (kept > 0) {
                    valuesChunk.setSize(kept);
                    keysChunk.setSize(kept);
                    reverseLookup.put(valuesChunk, keysChunk);
                }
            }

            keys.clear();
            values.clear();
        }

        public void append(long key, long index) {
            keys.add(key);
            values.add(index);
        }

        public int checkpoint() {
            return keys.size();
        }
    }

    private static int findKeyStart(long[] array, long key, int arrayLen) {
        int index = Arrays.binarySearch(array, 0, arrayLen, key);
        if (index < 0) {
            // If the key was not found, then return the hypothetical insertion point (the first element > key)
            return -index - 1;
        }

        // If the key was found, then there might be multiple keys with the same value. If so, walk backwards to the
        // first such key.
        while (index > 0 && array[index - 1] == key) {
            --index;
        }
        return index;
    }

    private static class EffortTracker {
        private final LongRingBuffer writes;
        private final LongRingBuffer requestedAdds;
        private long totalNumWrites;
        private long totalNumRequestedAdds;

        EffortTracker(int windowSize) {
            this.writes = new LongRingBuffer(windowSize, false);
            this.requestedAdds = new LongRingBuffer(windowSize, false);
            this.totalNumWrites = 0;
            this.totalNumRequestedAdds = 0;
        }

        public void add(long numWrites, long numRequestedAdds) {
            if (writes.isFull()) {
                totalNumWrites -= writes.remove();
                totalNumRequestedAdds -= requestedAdds.remove();
            }

            totalNumWrites += numWrites;
            totalNumRequestedAdds += numRequestedAdds;

            // assert that the buffers are not overwritten
            Assert.eqTrue(writes.offer(numWrites), "writes.offer(numWrites)");
            Assert.eqTrue(requestedAdds.offer(numRequestedAdds), "requestedAdds.offer(numRequestedAdds)");
        }

        String summarize() {
            final double workRatio =
                    totalNumRequestedAdds == 0 ? 0 : (double) totalNumWrites / (double) totalNumRequestedAdds;
            return String.format("Sort Effort Summary: samples=%d, writes=%d, requested=%d, ratio=%g",
                    writes.size(), totalNumWrites, totalNumRequestedAdds, workRatio);
        }
    }

    private static class DirectionalResettableBuilderSequential implements RowSetBuilderSequential {
        private final int direction;
        private final LongArrayList firsts;
        private final LongArrayList lasts;

        private DirectionalResettableBuilderSequential(int direction, long[] initialItems) {
            this(direction, initialItems, direction > 0 ? 0 : initialItems.length - 1,
                    direction > 0 ? initialItems.length : -1);
        }

        private DirectionalResettableBuilderSequential(int direction, long[] initialItems, int begin, int end) {
            this(direction);
            while (begin != end) {
                appendKey(initialItems[begin]);
                begin += direction;
            }
        }

        private DirectionalResettableBuilderSequential(int direction) {
            Assert.assertion(direction == -1 || direction == 1, "invalid direction");
            this.direction = direction;
            this.firsts = new LongArrayList();
            this.lasts = new LongArrayList();
        }

        @Override
        public void accept(final long first, final long last) {
            appendRange(first, last);
        }

        @Override
        public void appendKey(long rowKey) {
            appendRange(rowKey, rowKey);
        }

        @Override
        public void appendRange(long rangeFirstRowKey, long rangeLastRowKey) {
            // if direction == 1, then lastRowKey must be >= firstRowKey
            // if direction == -1, then lastRowKey must be <= firstRowKey
            final int rangeDirection = -Long.compare(rangeFirstRowKey, rangeLastRowKey);
            if (rangeDirection * direction < 0) {
                Assert.assertion(rangeDirection * direction >= 0, "Range must be compatible with direction",
                        (Object) rangeFirstRowKey, "firstRowKey", (Object) rangeLastRowKey, "lastRowKey", direction,
                        "direction");
            }

            final int lSize = lasts.size();
            if (lSize > 0) {
                final long lastLast = lasts.getLong(lSize - 1);

                Assert.assertion(Long.compare(rangeLastRowKey, lastLast) * direction > 0,
                        "Long.compare(lastRowKey, lastLast) * direction > 0",
                        "New key not being added in the right direction");
                if (lastLast + direction == rangeFirstRowKey) {
                    lasts.set(lSize - 1, rangeLastRowKey);
                    return;
                }
            }
            firsts.add(rangeFirstRowKey);
            lasts.add(rangeLastRowKey);
        }

        @Override
        public WritableRowSet build() {
            RowSetBuilderSequential builder = RowSetFactory.builderSequential();
            appendToBuilder(builder);
            return builder.build();
        }

        private void appendToBuilder(RowSetBuilderSequential builder) {
            int nr = firsts.size();
            if (direction == -1) {
                for (int ii = nr - 1; ii >= 0; --ii) {
                    builder.appendRange(lasts.getLong(ii), firsts.getLong(ii));
                }
            } else {
                for (int ii = 0; ii < nr; ++ii) {
                    builder.appendRange(firsts.getLong(ii), lasts.getLong(ii));
                }
            }
        }
    }

    private static class DirectionalResettableIndexShiftDataBuilder {
        private final int direction;

        private boolean allowedToCoalesce = false;
        private final LongArrayList firsts;
        private final LongArrayList lasts;
        private final LongArrayList deltas;

        private DirectionalResettableIndexShiftDataBuilder(int direction) {
            Assert.assertion(direction == -1 || direction == 1, "invalid direction");
            this.direction = direction;
            this.firsts = new LongArrayList();
            this.lasts = new LongArrayList();
            this.deltas = new LongArrayList();
        }

        private void noteRequiredShift(final long key, final long delta) {
            if (delta * direction <= 0) {
                Assert.assertion(delta * direction > 0, "Shift delta must be compatible with direction",
                        (Object) key, "key", (Object) delta, "delta", direction, "direction");
            }

            final int lSize = lasts.size();
            if (lSize > 0 && allowedToCoalesce) {
                final long lastDelta = deltas.getLong(lSize - 1);
                if (lastDelta == delta) { // we can coalesce this shift
                    lasts.set(lSize - 1, key);
                    return;
                }
            } else {
                allowedToCoalesce = true;
            }

            firsts.add(key);
            lasts.add(key);
            deltas.add(delta);
        }

        private void noteBacklogNowEmpty() {
            // disable coalescing as there might be other keys that are not being shifted right now
            allowedToCoalesce = false;
        }

        private void appendToBuilder(final RowSetShiftData.Builder builder) {
            int nr = firsts.size();
            if (direction < 0) {
                for (int ii = nr - 1; ii >= 0; --ii) {
                    builder.shiftRange(lasts.getLong(ii), firsts.getLong(ii), deltas.getLong(ii));
                }
            } else {
                for (int ii = 0; ii < nr; ++ii) {
                    builder.shiftRange(firsts.getLong(ii), lasts.getLong(ii), deltas.getLong(ii));
                }
            }
        }
    }

    private static class QueueState {
        // +1 or -1
        final int direction;
        // We provide a view on these various arrays
        final long[] addedOutputKeys;
        final long[] addedInputKeys;
        // The row key for the current element of added(Input,Output)Keys
        int addedCurrent;
        // The exclusive end row key for the added(Input,Output)Keys
        final int addedEnd;

        QueueState(int direction, long[] addedOutputKeys, long[] addedInputKeys, int addedCurrent, int addedEnd) {
            this.direction = direction;
            this.addedOutputKeys = addedOutputKeys;
            this.addedInputKeys = addedInputKeys;
            this.addedCurrent = addedCurrent;
            this.addedEnd = addedEnd;
        }

        private boolean hasMoreToAdd() {
            return addedCurrent != addedEnd;
        }

        private boolean isBefore(long a, long b) {
            if (direction == -1) {
                return b < a;
            }
            return a < b;
        }

        // This manipulates binarySearch results to yield the exclusive index.
        private long twiddleIfNegative(long a) {
            if (direction == -1) {
                return (a < 0) ? (~a) - 1 : a;
            }
            return (a < 0) ? ~a : a;
        }
    }

    private static void checkDestinationSlotOk(long destinationSlot) {
        if (destinationSlot <= 0 || destinationSlot == Long.MAX_VALUE) {
            throw new IllegalStateException(
                    String.format("While updating rowSet, the destination slot %d reached its limit",
                            destinationSlot));
        }
    }

    private static void showGaps(RowSet rowSet) {
        long freeStart = 0;
        try (final RowSet.RangeIterator rit = rowSet.rangeIterator()) {
            while (rit.hasNext()) {
                rit.next();
                long freeEnd = rit.currentRangeStart() - 1;
                long freeSize = freeEnd - freeStart + 1;

                long usedStart = rit.currentRangeStart();
                long usedEnd = rit.currentRangeEnd();

                long usedSize = usedEnd - usedStart + 1;
                System.out.printf(
                        "free %14d [%14d..%14d] [0x%10x..0x%10x]  used %14d [%14d..%14d] [0x%10x..0x%10x]%n",
                        freeSize, freeStart, freeEnd, freeStart, freeEnd,
                        usedSize, usedStart, usedEnd, usedStart, usedEnd);
                freeStart = usedEnd + 1;
            }
        }
    }
}
