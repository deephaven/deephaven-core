//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.base.verify.Require;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.exceptions.UncheckedTableException;
import io.deephaven.engine.liveness.LivenessReferent;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.*;
import io.deephaven.engine.updategraph.NotificationQueue;
import io.deephaven.engine.liveness.LivenessArtifact;
import io.deephaven.engine.table.impl.filter.ExtractReindexingFilters;
import io.deephaven.engine.table.impl.select.MatchFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterDelegating;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableList;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

/**
 * A table operation similar to {@link Table#where(String...)} except that instead of filtering the rows in the table,
 * it appends new columns containing the result of the filter evaluation on each row of the table. It will re-evaluate
 * cell values if any of the underlying filters are dynamic, and change.
 */
public class WouldMatchOperation implements QueryTable.MemoizableOperation<QueryTable> {

    private static final RowSet EMPTY_INDEX = RowSetFactory.empty();

    private final QueryTable parent;
    private final List<ColumnHolder> matchColumns;
    private final WhereFilter[] whereFilters;

    private QueryTable resultTable;
    private ModifiedColumnSet.Transformer transformer;

    /**
     * Just a little helper to keep column stuff together.
     */
    private static class ColumnHolder {

        private final WouldMatchPair wouldMatchPair;
        private final WhereFilter filter;

        private IndexWrapperColumnSource column;

        private ColumnHolder(WouldMatchPair pair) {
            this.wouldMatchPair = pair;
            filter = WhereFilter.of(wouldMatchPair.getFilter());
        }

        private String getColumnName() {
            return wouldMatchPair.getColumnName();
        }

        private WhereFilter getFilter() {
            return filter;
        }
    }

    WouldMatchOperation(QueryTable parent, WouldMatchPair... filters) {
        this.parent = parent;
        matchColumns = Arrays.stream(filters).map(ColumnHolder::new).collect(Collectors.toList());
        whereFilters = matchColumns.stream().map(ColumnHolder::getFilter).toArray(WhereFilter[]::new);

        final List<String> parentColumns = parent.getDefinition().getColumnNames();
        final List<String> collidingColumns = matchColumns.stream()
                .map(ColumnHolder::getColumnName)
                .filter(parentColumns::contains)
                .collect(Collectors.toList());
        if (!collidingColumns.isEmpty()) {
            throw new UncheckedTableException(
                    "The table already contains the following columns: " + String.join(", ", collidingColumns));
        }
    }

    @Override
    public String getDescription() {
        return "match(" + makeDescription() + ")";
    }

    @Override
    public String getLogPrefix() {
        return "match";
    }

    @Override
    public SafeCloseable beginOperation(@NotNull final QueryTable parent) {
        // Ensure we gather the correct dependencies when building a snapshot control.
        return WhereFilter.beginOperations(parent, whereFilters);
    }

    /**
     * Initialize the filters.
     *
     * <p>
     * We must initialize our filters before the wouldMatch operation's call to QueryTable's getResult method, so that
     * memoization processing can correctly compare them. MatchFilters do not properly implement memoization before
     * initialization, and they are the most common filter to memoize.
     * </p>
     *
     * @param parent the parent table to have wouldMatch applied
     */
    void initializeFilters(@NotNull QueryTable parent) {
        final QueryCompilerRequestProcessor.BatchProcessor compilationProcessor = QueryCompilerRequestProcessor.batch();
        Arrays.stream(whereFilters).forEach(filter -> filter.init(parent.getDefinition(), compilationProcessor));

        // a filter's result for an unchanged row may change when other rows change, but only changed rows are
        // refiltered
        final List<WhereFilter> crossRowFilters =
                Arrays.stream(whereFilters).filter(WhereFilter::hasCrossRowDependencies).collect(Collectors.toList());
        if (!crossRowFilters.isEmpty()) {
            throw new UncheckedTableException("wouldMatch filters cannot use cross-row dependencies (virtual row "
                    + "variables or column arrays): " + crossRowFilters);
        }

        // a reindexing filter releases rows into the table it filters, which here is the parent
        final List<WhereFilter> reindexingFilters = Arrays.stream(whereFilters)
                .filter(filter -> !ExtractReindexingFilters.of(filter).isEmpty()).collect(Collectors.toList());
        if (!reindexingFilters.isEmpty()) {
            throw new UncheckedTableException("wouldMatch filters cannot be reindexing filters, such as clock "
                    + "filters: " + reindexingFilters);
        }

        compilationProcessor.compile();
    }

    @Override
    public boolean snapshotNeeded(@NotNull final QueryTable parent) {
        // Snapshot control is needed if the parent is refreshing or any filter has refreshing dependencies.
        return parent.isRefreshing() || !WhereListener.extractDependencies(whereFilters).isEmpty();
    }

    @Override
    public OperationSnapshotControl newSnapshotControl(@NotNull final QueryTable queryTable) {
        final List<NotificationQueue.Dependency> dependencies = WhereListener.extractDependencies(whereFilters);
        if (dependencies.isEmpty()) {
            return QueryTable.MemoizableOperation.super.newSnapshotControl(queryTable);
        }
        return new OperationSnapshotControlEx(queryTable, dependencies.toArray(NotificationQueue.Dependency[]::new));
    }

    @Override
    public Result<QueryTable> initialize(final boolean usePrev, final long beforeClock) {
        MutableBoolean anyRefreshing = new MutableBoolean(false);

        try (final SafeCloseableList closer = new SafeCloseableList()) {
            final RowSet fullRowSet = usePrev ? closer.add(parent.getRowSet().copyPrev()) : parent.getRowSet();
            final Map<String, ColumnSource<?>> newColumns = new LinkedHashMap<>(parent.getColumnSourceMap());

            matchColumns.forEach(holder -> {
                final WhereFilter filter = holder.getFilter();
                final WritableRowSet result = filter.filter(fullRowSet, fullRowSet, parent, usePrev);
                holder.column = new IndexWrapperColumnSource(
                        holder.getColumnName(), parent, result.toTracking(), filter);

                if (newColumns.put(holder.getColumnName(), holder.column) != null) {
                    // This should never happen or the check in the constructor has failed.
                    throw new UncheckedTableException(
                            "In match(), column " + holder.getColumnName() + " already exists in the table.");
                }

                if (filter.isRefreshing()) {
                    anyRefreshing.setTrue();
                }
            });

            resultTable = new QueryTable(parent.getRowSet(), newColumns);
            transformer =
                    parent.newModifiedColumnSetTransformer(resultTable, parent.getDefinition().getColumnNamesArray());

            matchColumns.forEach(mc -> {
                if (mc.getFilter() instanceof LivenessReferent) {
                    resultTable.manage((LivenessArtifact) mc.getFilter());
                }
                mc.column.setResultTable(resultTable);
            });

            TableUpdateListener eventualListener = null;
            MergedListener eventualMergedListener = null;
            if (parent.isRefreshing()) {
                // If we're refreshing, our final listener needs to handle upstream updates from a recorder.
                final ListenerRecorder recorder =
                        new ListenerRecorder("where(" + makeDescription() + ")", parent, resultTable);
                final Listener listener = new Listener(recorder, WhereListener.extractDependencies(whereFilters));
                recorder.setMergedListener(listener);

                eventualMergedListener = listener;
                eventualListener = recorder;
            } else if (anyRefreshing.isTrue()) {
                // If not, then we still need to update if any of our filters request updates. We'll use the
                // merge listener to handle that. Note that the filters themselves should set the table to
                // refreshing.
                eventualMergedListener = new StaticListener(WhereListener.extractDependencies(whereFilters));
            }

            if (eventualMergedListener != null) {
                final MergedListener finalMergedListener = eventualMergedListener;
                resultTable.addParentReference(eventualMergedListener);
                matchColumns.forEach(h -> h.column.setMergedListener(finalMergedListener));
            }

            // Set up the column to be a listener for recomputes. This must come last: a refreshing filter's inputs
            // can tick as soon as it has its recompute listener, and the resulting request has nothing to notify
            // until the merged listener above is installed.
            matchColumns.forEach(mc -> mc.getFilter().setRecomputeListener(mc.column));

            return new Result<>(resultTable, eventualListener);
        }
    }

    @Override
    public MemoizedOperationKey getMemoizedOperationKey() {
        return MemoizedOperationKey.wouldMatch(
                matchColumns.stream().map(ColumnHolder::getColumnName).toArray(String[]::new), whereFilters);
    }

    /**
     * This attempt's match columns, in {@link #matchColumns} order.
     * <p>
     * A listener captures these, and every other piece of its attempt's state, rather than reading the operation's
     * fields, which {@link #initialize} reassigns on every attempt. A notification queued for a rejected attempt can
     * run after a retry has replaced those fields, and a listener that followed them would act on the committed
     * attempt's result.
     */
    private List<IndexWrapperColumnSource> captureMatchColumns() {
        return matchColumns.stream().map(holder -> holder.column).collect(Collectors.toUnmodifiableList());
    }

    /**
     * A {@link MergedListener} implementation for {@link Table#wouldMatch(WouldMatchPair...)} when the parent table is
     * ticking.
     */
    private final class Listener extends GuardedMergedListener {
        private final ListenerRecorder recorder;
        private final List<IndexWrapperColumnSource> columns;
        private final ModifiedColumnSet.Transformer transformer;

        Listener(@NotNull ListenerRecorder recorder,
                @NotNull List<NotificationQueue.Dependency> dependencies) {
            super(Collections.singletonList(recorder), dependencies, "merge(" + makeDescription() + ")", resultTable);
            this.recorder = recorder;
            this.columns = captureMatchColumns();
            this.transformer = WouldMatchOperation.this.transformer;
        }

        @Override
        protected void processRetained() {
            final TableUpdate downstream = new TableUpdateImpl(
                    recorder.getAdded().copy(),
                    recorder.getRemoved().copy(),
                    recorder.getModified().copy(),
                    recorder.getShifted(),
                    result.getModifiedColumnSetForUpdates());

            transformer.clearAndTransform(recorder.getModifiedColumnSet(), downstream.modifiedColumnSet());

            // Propagate the updates to each column, inserting any additional modified rows post-shift that were
            // produced
            // by each column (ie. if a filter required a recompute
            try (final RowSetUnionBatcher recomputed = new RowSetUnionBatcher(columns.size())) {
                columns.stream()
                        .map(column -> column.update(recorder.getAdded(),
                                recorder.getRemoved(),
                                recorder.getModified(),
                                recorder.getModifiedPreShift(),
                                recorder.getShifted(),
                                recorder.getModifiedColumnSet(),
                                downstream.modifiedColumnSet(),
                                parent))
                        .filter(Objects::nonNull)
                        .forEach(recomputed::add);
                try (final WritableRowSet additionalModified = recomputed.build()) {
                    downstream.modified().writableCast().subsume(additionalModified);
                }
            }


            result.notifyListeners(downstream);
        }
    }

    /**
     * A {@link MergedListener} implementation for {@link Table#wouldMatch(WouldMatchPair...)} when * the parent table
     * is static (not ticking).
     */
    private final class StaticListener extends GuardedMergedListener {
        /** This attempt's state; see {@link #captureMatchColumns()} for why it is not read through the operation. */
        private final List<IndexWrapperColumnSource> columns;

        StaticListener(@NotNull List<NotificationQueue.Dependency> dependencies) {
            super(Collections.emptyList(), dependencies, "wouldMatch(" + makeDescription() + ")", resultTable);
            this.columns = captureMatchColumns();
        }

        @Override
        protected void processRetained() {
            TableUpdate downstream = null;
            try (final RowSetUnionBatcher recomputed = new RowSetUnionBatcher(columns.size())) {
                for (final IndexWrapperColumnSource column : columns) {
                    if (column.recomputeRequested()) {
                        if (downstream == null) {
                            downstream =
                                    new TableUpdateImpl(RowSetFactory.empty(),
                                            RowSetFactory.empty(),
                                            RowSetFactory.empty(),
                                            RowSetShiftData.EMPTY,
                                            result.getModifiedColumnSetForUpdates());
                        }

                        downstream.modifiedColumnSet().setAll(column.name);
                        recomputed.add(column.recompute(parent, EMPTY_INDEX));
                    }
                }
                if (downstream != null) {
                    try (final WritableRowSet modified = recomputed.build()) {
                        downstream.modified().writableCast().subsume(modified);
                    }
                }
            }

            if (downstream != null) {
                result.notifyListeners(downstream);
            }
        }
    }

    private String makeDescription() {
        final StringBuilder sb = new StringBuilder();
        matchColumns.forEach(v -> {
            if (sb.length() > 0) {
                sb.append(", ");
            }
            sb.append('[').append(v.getColumnName()).append('=').append(v.getFilter()).append(']');
        });

        return sb.toString();
    }

    private static class IndexWrapperColumnSource extends AbstractColumnSource<Boolean>
            implements MutableColumnSourceGetDefaults.ForBoolean, WhereFilter.RecomputeListener {
        private final TrackingWritableRowSet source;
        private final WhereFilter filter;
        private boolean doRecompute = false;
        private QueryTable resultTable;
        private MergedListener mergedListener;
        private final String name;
        private final ModifiedColumnSet possibleUpstreamModified;

        IndexWrapperColumnSource(String name, QueryTable parent, TrackingWritableRowSet sourceRowSet,
                WhereFilter filter) {
            super(Boolean.class);
            this.source = sourceRowSet;
            this.filter = filter;
            this.name = name;
            this.possibleUpstreamModified =
                    parent.newModifiedColumnSet(filter.getColumns().toArray(String[]::new));
        }

        @Override
        public Boolean get(long rowKey) {
            return source.find(rowKey) >= 0;
        }

        @Override
        public Boolean getPrev(long rowKey) {
            return source.findPrev(rowKey) >= 0;
        }

        @Override
        public void fillChunk(@NotNull FillContext context,
                @NotNull WritableChunk<? super Values> destination, @NotNull RowSequence rowSequence) {
            try (final RowSet keysToCheck = rowSequence.asRowSet();
                    final RowSet intersection = keysToCheck.intersect(source)) {
                fillChunkInternal(keysToCheck, intersection, rowSequence.intSize(), destination);
            }
        }

        @Override
        public void fillPrevChunk(@NotNull FillContext context,
                @NotNull WritableChunk<? super Values> destination, @NotNull RowSequence rowSequence) {
            try (final RowSet keysToCheck = rowSequence.asRowSet();
                    final RowSet sourcePrev = source.copyPrev();
                    final RowSet intersection = keysToCheck.intersect(sourcePrev)) {
                fillChunkInternal(keysToCheck, intersection, rowSequence.intSize(), destination);
            }
        }

        @Override
        public void estimatePushdownFilterCost(
                final WhereFilter filter,
                final RowSet selection,
                final boolean usePrev,
                final PushdownFilterContext context,
                final JobScheduler jobScheduler,
                final LongConsumer onComplete,
                final Consumer<Exception> onError) {
            final boolean supported =
                    MatchFilter.extractMatchFilter(WhereFilterDelegating.maybeUnwrapFilter(filter)).isPresent();
            final long cost = supported ? PushdownResult.TABLE_ROW_SET_COST : PushdownResult.UNSUPPORTED_ACTION_COST;
            onComplete.accept(cost);
        }

        /**
         * Answer a match filter from {@link #source}, without reading the column a chunk at a time.
         */
        @Override
        public void pushdownFilter(
                final WhereFilter filter,
                final RowSet selection,
                final boolean usePrev,
                final PushdownFilterContext context,
                final long costCeiling,
                final JobScheduler jobScheduler,
                final Consumer<PushdownResult> onComplete,
                final Consumer<Exception> onError) {
            if (costCeiling < PushdownResult.TABLE_ROW_SET_COST) {
                onComplete.accept(PushdownResult.allMaybeMatch(selection));
                return;
            }
            final MatchFilter matchFilter =
                    MatchFilter.extractMatchFilter(WhereFilterDelegating.maybeUnwrapFilter(filter)).orElse(null);
            if (matchFilter != null) {
                onComplete.accept(pushdownMatchFilter(matchFilter, selection, usePrev));
                return;
            }
            onComplete.accept(PushdownResult.allMaybeMatch(selection));
        }

        /**
         * The rows of {@code selection} that {@code matchFilter} selects, from {@link #source} or its previous value.
         */
        @NotNull
        private PushdownResult pushdownMatchFilter(
                @NotNull final MatchFilter matchFilter,
                @NotNull final RowSet selection,
                final boolean usePrev) {
            // A row's value is true exactly when the source row set contains the row, and is never null, so a null
            // value matches no row.
            boolean hasFalse = false;
            boolean hasTrue = false;
            for (final Object value : matchFilter.getValues()) {
                if (value instanceof Boolean) {
                    if ((Boolean) value) {
                        hasTrue = true;
                    } else {
                        hasFalse = true;
                    }
                }
            }

            final boolean inverted = matchFilter.getMatchOptions().inverted();
            if (hasTrue && hasFalse) {
                return inverted ? PushdownResult.noneMatch(selection) : PushdownResult.allMatch(selection);
            } else if (!hasTrue && !hasFalse) {
                return inverted ? PushdownResult.allMatch(selection) : PushdownResult.noneMatch(selection);
            }

            try (final SafeCloseableList closer = new SafeCloseableList()) {
                // the previous row set is read only for this one intersection, during the updating phase
                final WritableRowSet intersection = closer.add(selection.intersect(usePrev ? source.prev() : source));
                final RowSet matching = inverted ^ hasFalse ? closer.add(selection.minus(intersection)) : intersection;
                return PushdownResult.exactMatch(selection, matching);
            }
        }

        /**
         * Fill a chunk by walking the set of requested keys and the intersection of these keys together.
         *
         * @param keysToCheck the requested set of keys for the chunk
         * @param intersection the intersection of keys to check with the current source
         * @param RowSequenceSize the total number of keys requested
         * @param destination the destination chunk
         */
        private void fillChunkInternal(RowSet keysToCheck, RowSet intersection, int RowSequenceSize,
                @NotNull WritableChunk<? super Values> destination) {
            final WritableObjectChunk<Boolean, ? super Values> writeable =
                    destination.asWritableObjectChunk();
            writeable.setSize(RowSequenceSize);
            if (intersection.isEmpty()) {
                writeable.fillWithValue(0, RowSequenceSize, false);
                return;
            } else if (intersection.size() == RowSequenceSize) {
                writeable.fillWithValue(0, RowSequenceSize, true);
                return;
            }

            final RowSet.Iterator keysIterator = keysToCheck.iterator();
            final RowSet.Iterator intersectionIterator = intersection.iterator();

            long currentIntersectionKey = intersectionIterator.nextLong();

            int chunkIndex = 0;
            while (keysIterator.hasNext()) {
                final long inputKey = keysIterator.nextLong();
                final boolean equalsKey = inputKey == currentIntersectionKey;

                writeable.set(chunkIndex++, equalsKey);

                if (equalsKey) {
                    if (!intersectionIterator.hasNext()) {
                        break;
                    }
                    currentIntersectionKey = intersectionIterator.nextLong();
                }
            }

            // If this is true, we've bailed out of the lockstep iteration because there are no more intersections,
            // so we can fill the rest with false.
            if (keysIterator.hasNext()) {
                writeable.fillWithValue(chunkIndex, RowSequenceSize - chunkIndex, false);
            }

            destination.setSize(RowSequenceSize);
        }

        @Override
        public void requestRecompute() {
            doRecompute = true;
            Require.neqNull(mergedListener, "mergedListener").notifyChanges();
        }

        @Override
        public void requestRecomputeUnmatched() {
            // TODO: No need to recompute matched rows (https://github.com/deephaven/deephaven-core/issues/6083)
            doRecompute = true;
            Require.neqNull(mergedListener, "mergedListener").notifyChanges();
        }

        @Override
        public void requestRecomputeMatched() {
            // TODO: No need to recompute unmatched rows (https://github.com/deephaven/deephaven-core/issues/6083)
            doRecompute = true;
            Require.neqNull(mergedListener, "mergedListener").notifyChanges();
        }

        @Override
        public void requestRecompute(RowSet rowSet) {
            // TODO: No need to recompute the remaining rows (https://github.com/deephaven/deephaven-core/issues/6083)
            doRecompute = true;
            Require.neqNull(mergedListener, "mergedListener").notifyChanges();
        }

        @Override
        public void requestFailure(
                @NotNull final Throwable error,
                @Nullable final TableListener.Entry sourceEntry) {
            // Fail through the listener rather than directly: it fails the result exactly once, from inside its own
            // notification, where it cannot collide with the update it might otherwise deliver for this step.
            Require.neqNull(mergedListener, "mergedListener").notifyOnUpstreamError(error, sourceEntry);
        }

        @NotNull
        @Override
        public QueryTable getTable() {
            return resultTable;
        }

        @Override
        public void setIsRefreshing(boolean refreshing) {
            resultTable.setRefreshing(refreshing);
        }

        /**
         * Update the internal RowSet with the upstream {@link TableUpdateImpl}. If the column was recomputed, return
         * the rows that were modified, and otherwise {@code null}.
         *
         * @param added the set of added rows in the update
         * @param removed the set of removed rows in the update
         * @param modified the set of modified rows in the update
         * @param modPreShift the set of pre-shift modified rows in the update
         * @param shift the shifts included in the update
         * @param upstreamModified the modified parent columns
         * @param downstreamModified the modified set for the downstream notification
         * @param table the table to apply filters to
         *
         * @return The rows to add to the downstream update's modified set, or {@code null} when this column produced
         *         none
         */
        @Nullable
        private WritableRowSet update(RowSet added, RowSet removed, RowSet modified,
                RowSet modPreShift, RowSetShiftData shift,
                ModifiedColumnSet upstreamModified, ModifiedColumnSet downstreamModified,
                QueryTable table) {
            final boolean affected = upstreamModified != null && upstreamModified.containsAny(possibleUpstreamModified);

            // Remove the removed keys, and pre-shift modifieds
            source.remove(removed);

            // If this column is affected, removed the modifieds pre-shift. We will refilter and add back
            // ones that match. If not, just leave them, the shift will preserve them.
            if (affected) {
                source.remove(modPreShift);
            }

            // Shift the RowSet
            shift.apply(source);

            if (doRecompute) {
                downstreamModified.setAll(name);
                return recompute(table, added);
            }

            try (final SafeCloseableList toClose = new SafeCloseableList()) {
                // Filter and add addeds
                final WritableRowSet filteredAdded = toClose.add(filter.filter(added, table.getRowSet(), table, false));
                RowSet keysToRemove = EMPTY_INDEX;

                // If we were affected, recompute mods and re-add the ones that pass.
                if (affected) {
                    downstreamModified.setAll(name);
                    final RowSet filteredModified =
                            toClose.add(filter.filter(modified, table.getRowSet(), table, false));

                    // Now apply the additions and remove any non-matching modifieds
                    filteredAdded.insert(filteredModified);
                    keysToRemove = toClose.add(modified.minus(filteredModified));
                }

                source.update(filteredAdded, keysToRemove);
            }
            return null;
        }

        private WritableRowSet recompute(QueryTable table, RowSet upstreamAdded) {
            doRecompute = false;
            final WritableRowSet rowsChanged;
            try (final SafeCloseableList toClose = new SafeCloseableList()) {
                final WritableRowSet refiltered =
                        toClose.add(filter.filter(table.getRowSet().copy(), table.getRowSet(), table, false));

                // This is just Xor, but there is no RowSet op for that
                final RowSet newlySet = toClose.add(refiltered.minus(source));
                final RowSet justCleared = toClose.add(source.minus(refiltered));
                rowsChanged = toClose.add(newlySet.union(justCleared))
                        .minus(upstreamAdded);

                source.update(newlySet, justCleared);
            }
            return rowsChanged;
        }

        boolean recomputeRequested() {
            return doRecompute;
        }

        public void setResultTable(QueryTable resultTable) {
            this.resultTable = resultTable;
        }

        void setMergedListener(MergedListener listener) {
            this.mergedListener = listener;
        }
    }
}
