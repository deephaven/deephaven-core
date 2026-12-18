//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.base.ArrayUtil;
import io.deephaven.base.log.LogOutput;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.*;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.primitive.iterator.CloseableIterator;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.perf.PerformanceEntry;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.util.TypedHasherUtil.BuildOrProbeContext.ProbeContext;
import io.deephaven.engine.table.iterators.ChunkedColumnIterator;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableArray;
import io.deephaven.util.annotations.ReferentialIntegrity;
import io.deephaven.util.annotations.VisibleForTesting;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static io.deephaven.engine.table.impl.util.TypedHasherUtil.getKeyChunks;
import static io.deephaven.engine.table.impl.util.TypedHasherUtil.getPrevKeyChunks;

/**
 * A where filter that extracts a set of inclusion or exclusion keys from a set table.
 * <p>
 * Each time the set table ticks, the entire where filter is recalculated.
 */
public class DynamicWhereFilter extends WhereFilterLivenessArtifactImpl
        implements NotificationAwareDependency, HasParentPerformanceIds {

    private static final int CHUNK_SIZE = 1 << 16;

    private final MatchPair[] sourceToSetColumnNamePairs;
    private final boolean inclusion;

    /**
     * The set table, kernel and update listener, shared with every copy of this filter. See {@link SharedSetKernel}.
     */
    private final SharedSetKernel sharedSet;

    private ColumnSource<?>[] sourceKeyColumns;
    /** The source key columns, reinterpreted to primitives as the set's keys are. */
    private ColumnSource<?>[] reinterpretedSourceKeyColumns;
    /**
     * The optimal data index for this filter.
     */
    private @Nullable DataIndex sourceDataIndex;
    /**
     * A lookup of {@link #sourceDataIndex}, created on first use, through which {@link #lastStateChangeStep()} reads
     * the step on which the index last began changing. A lookup reports that step whenever it is asked, so one serves
     * every call; threads that race to create it create equivalent lookups.
     */
    private volatile DataIndex.RowKeyLookup sourceIndexChangeLookup;
    /**
     * The position among this filter's key columns of each of {@link #sourceDataIndex}'s key columns, in the index's
     * order, which projects a set key onto the index's lookup key.
     */
    private int @Nullable [] indexKeyColumns;

    private volatile RecomputeListener listener;

    /**
     * Construct a DynamicWhereFilter with key values from given set table. The set table may be static or refreshing.
     *
     * @param setTable the table containing the inclusion or exclusion keys
     * @param inclusion when true, rows matching the values in the set table are included in the results. When false,
     *        matching rows are excluded.
     * @param sourceToSetColumnNamePairs the mapping of source table column names to set table column names for the keys
     */
    public DynamicWhereFilter(
            @NotNull final Table setTable,
            final boolean inclusion,
            final MatchPair... sourceToSetColumnNamePairs) {
        this(SharedSetKernel.create(setTable, sourceToSetColumnNamePairs), inclusion, sourceToSetColumnNamePairs);
    }

    /**
     * "Copy constructor", sharing the set table, kernel and update listener of the filter being copied. A filter is
     * copied for each operation that uses it, and once per constituent table by a {@code PartitionedTable} proxy, so
     * rebuilding the set for each copy would repeat that work and leave a listener per copy on the set table.
     */
    private DynamicWhereFilter(
            @NotNull final SharedSetKernel sharedSet,
            final boolean inclusion,
            final MatchPair... sourceToSetColumnNamePairs) {
        this.sourceToSetColumnNamePairs = sourceToSetColumnNamePairs;
        this.inclusion = inclusion;
        this.sharedSet = sharedSet;
        manage(sharedSet);
    }

    @Override
    public UpdateGraph getUpdateGraph() {
        return updateGraph;
    }

    @Override
    public SafeCloseable beginOperation(@NotNull final Table sourceTable) {
        if (reinterpretedSourceKeyColumns != null) {
            throw new IllegalStateException("Inputs already initialized, use copy() instead of re-using a WhereFilter");
        }
        // The set may have failed, in which case no result built here could ever follow it. Refuse before any
        // snapshot begins, so that the caller is told plainly rather than through a rejected snapshot attempt.
        sharedSet.throwIfFailed();
        getUpdateGraph(this, sourceTable);
        final String[] keyColumnNames = MatchPair.getLeftColumns(sourceToSetColumnNamePairs);
        sourceKeyColumns = Arrays.stream(sourceToSetColumnNamePairs)
                .map(mp -> sourceTable.getColumnSource(mp.leftColumn())).toArray(ColumnSource[]::new);
        try (final SafeCloseable ignored = sourceTable.isRefreshing() ? LivenessScopeStack.open() : null) {
            sourceDataIndex = optimalIndex(sourceTable, keyColumnNames);
            if (sourceDataIndex != null) {
                if (sourceDataIndex.isRefreshing()) {
                    manage(sourceDataIndex);
                    // satisfied() reads the index table, and may be called before any filter() call
                    sourceDataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE);
                }
                computeIndexKeyColumns();
            }
        }

        reinterpretedSourceKeyColumns = Arrays.stream(sourceKeyColumns)
                .map(ReinterpretUtils::maybeConvertToPrimitive)
                .toArray(ColumnSource[]::new);
        final Class<?>[] setKeyTypes = sharedSet.setKeyTypes();
        for (int ki = 0; ki < setKeyTypes.length; ++ki) {
            if (setKeyTypes[ki] != reinterpretedSourceKeyColumns[ki].getType()) {
                throw new IllegalArgumentException(String.format(
                        "Reinterpreted key type mismatch: (set key type) %s != %s (source key type)",
                        setKeyTypes[ki], reinterpretedSourceKeyColumns[ki].getType()));
            }
        }
        return () -> {
        };
    }

    /**
     * Returns the optimal data index for the supplied table, or null if no index is available. The ideal index would
     * contain all key columns but a partial match is also acceptable.
     */
    @Nullable
    private static DataIndex optimalIndex(final Table inputTable, final String[] keyColumnNames) {
        final DataIndexer indexer = DataIndexer.existingOf(inputTable.getRowSet());
        if (indexer == null) {
            return null;
        }

        final Set<ColumnSource<?>> columnSources = Arrays.stream(keyColumnNames)
                .map(inputTable::getColumnSource)
                .collect(Collectors.toCollection(LinkedHashSet::new));

        // Find a full index if one exists
        final DataIndex fullIndex = indexer.getDataIndex(columnSources);
        if (fullIndex != null) {
            return fullIndex;
        }

        return LivenessScopeStack.computeEnclosed(() -> {
            final List<DataIndex> partialIndexes = indexer.dataIndexes(true).stream()
                    .filter(dataIndex -> {
                        final Set<ColumnSource<?>> indexed = dataIndex.keyColumnNamesByIndexedColumn().keySet();
                        return indexed.size() < columnSources.size() && columnSources.containsAll(indexed);
                    })
                    .collect(Collectors.toList());
            // Of the indexes whose tables are computed, the largest table distinguishes the most keys. Failing that,
            // the index with the most key columns can only distinguish more keys than one with a subset of them, and
            // its table is the only one computed.
            return partialIndexes.stream()
                    .filter(DataIndex::tableIsCached)
                    .max(Comparator.comparingLong(
                            dataIndex -> dataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).size()))
                    .orElseGet(() -> partialIndexes.stream()
                            .max(Comparator.comparingInt(
                                    dataIndex -> dataIndex.keyColumnNamesByIndexedColumn().size()))
                            .orElse(null));
        }, inputTable.isRefreshing(), (final DataIndex result) -> result != null && result.isRefreshing());
    }

    /**
     * Find, for each key column of {@link #sourceDataIndex} in the index's order, the position of the same column among
     * this filter's key columns.
     */
    private void computeIndexKeyColumns() {
        assert sourceDataIndex != null;
        final ColumnSource<?>[] indexedColumns = sourceDataIndex.keyColumnNamesByIndexedColumn().keySet()
                .toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        final int[] positions = new int[indexedColumns.length];
        for (int ii = 0; ii < indexedColumns.length; ++ii) {
            int position = -1;
            for (int jj = 0; jj < sourceKeyColumns.length; ++jj) {
                if (sourceKeyColumns[jj] == indexedColumns[ii]) {
                    position = jj;
                    break;
                }
            }
            Assert.geqZero(position, "position");
            positions[ii] = position;
        }
        indexKeyColumns = positions;
    }

    @Override
    public List<String> getColumns() {
        return Arrays.asList(MatchPair.getLeftColumns(sourceToSetColumnNamePairs));
    }

    @Override
    public List<String> getColumnArrays() {
        return Collections.emptyList();
    }

    @Override
    public void init(@NotNull final TableDefinition tableDefinition) {}

    @NotNull
    @Override
    public WritableRowSet filter(
            @NotNull final RowSet selection,
            @NotNull final RowSet fullSet,
            @NotNull final Table table,
            final boolean usePrev) {
        if (sourceDataIndex != null) {
            // Use previous size when filtering with previous values, so the heuristic is consistent with the data
            // we are about to read.
            final long indexTableSize = usePrev
                    ? sourceDataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).getRowSet().sizePrev()
                    : sourceDataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).getRowSet().size();
            final long threshold = (long) (indexTableSize / QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD);
            if (selection.size() <= threshold) {
                return filterLinear(selection, inclusion, usePrev);
            }
            // Does our index contain every key column?
            if (sourceDataIndex.keyColumnNames().size() == sourceKeyColumns.length) {
                return filterFullIndex(selection, usePrev);
            }
            return filterPartialIndex(selection, usePrev);
        }
        return filterLinear(selection, inclusion, usePrev);
    }

    /**
     * Look up each set key, projected onto the index's key columns, in the data index, and gather the matching index
     * row keys. The keys are exported from the kernel and looked up a chunk at a time, and the enclosing snapshot
     * attempt is abandoned if the set changes underneath us; see {@link SharedSetKernel#kernel()}. The check is made
     * once per chunk, the same granularity as the linear path's, and once more at the end, so that an empty set is
     * checked too.
     * <p>
     * The index row keys arrive in the order of the set's keys, and a projected key can find the same index row as
     * another, so they are sorted before they are built into a row set, which reads them in order once.
     * <p>
     * This is the first of two phases: gathering the index row keys up front lets
     * {@link #forEachIndexRowSet(RowSet, ColumnSource, boolean, Consumer)} read the index row sets a chunk at a time,
     * in row key order, rather than one row at a time in set key order.
     *
     * @param kernelGeneration The value {@link SharedSetKernel#beginRead()} returned before the kernel was read
     * @param rowKeyLookup The source data index row key lookup
     * @param usePrev Whether to use previous values
     * @return The matching index row keys; the caller must close this
     */
    @NotNull
    private RowSet lookupIndexRowKeys(
            final long kernelGeneration,
            @NotNull final DataIndex.RowKeyLookup rowKeyLookup,
            final boolean usePrev) {
        Assert.neqNull(indexKeyColumns, "indexKeyColumns");
        final int[] columns = indexKeyColumns;
        final SetKernel kernel = sharedSet.kernel();
        final long setSize = kernel.size();
        final int chunkSize = (int) Math.max(1, Math.min(setSize, CHUNK_SIZE));
        // noinspection unchecked
        final WritableChunk<Values>[] keyChunks = new WritableChunk[columns.length];
        // Each set key finds at most one index row, so the distinct matches are no more than the smaller of the set and
        // the index. The buffer starts there, and grows for the rows a partial index finds more than once, or for a set
        // that changes under a concurrent read. It holds at most one row key per exported set key, and a kernel's map
        // holds fewer than 2^30 keys, even mid-mutation, so it never needs more than ArrayUtil.MAX_ARRAY_SIZE.
        Assert.neqNull(sourceDataIndex, "sourceDataIndex");
        final TrackingRowSet indexTableRows = sourceDataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).getRowSet();
        final long indexSize = usePrev ? indexTableRows.sizePrev() : indexTableRows.size();
        long[] indexRowKeys =
                new long[Math.toIntExact(Math.min(Math.min(setSize, indexSize), ArrayUtil.MAX_ARRAY_SIZE))];
        int indexRowKeyCount = 0;
        // @formatter:off
        try (final SafeCloseableArray<WritableChunk<Values>> ignored = new SafeCloseableArray<>(keyChunks);
             final WritableLongChunk<RowKeys> lookedUp = WritableLongChunk.makeWritableChunk(chunkSize);
             final SetKernel.ExportContext exportContext = kernel.makeExportContext(columns)) {
            // @formatter:on
            for (int ci = 0; ci < columns.length; ++ci) {
                keyChunks[ci] = reinterpretedSourceKeyColumns[columns[ci]].getChunkType().makeWritableChunk(chunkSize);
            }
            while (kernel.exportKeys(exportContext, keyChunks)) {
                rowKeyLookup.apply(keyChunks, lookedUp, usePrev);
                final int lookedUpSize = lookedUp.size();
                if (indexRowKeyCount + lookedUpSize > indexRowKeys.length) {
                    indexRowKeys = Arrays.copyOf(indexRowKeys, Math.toIntExact(Math.min(ArrayUtil.MAX_ARRAY_SIZE,
                            Math.max(2L * indexRowKeys.length, (long) indexRowKeyCount + lookedUpSize))));
                }
                for (int ii = 0; ii < lookedUpSize; ++ii) {
                    final long indexRowKey = lookedUp.get(ii);
                    if (indexRowKey != RowSequence.NULL_ROW_KEY) {
                        indexRowKeys[indexRowKeyCount++] = indexRowKey;
                    }
                }
                sharedSet.failIfChangedSince(kernelGeneration);
            }
        }
        sharedSet.failIfChangedSince(kernelGeneration);

        Arrays.sort(indexRowKeys, 0, indexRowKeyCount);
        final RowSetBuilderSequential builder = RowSetFactory.builderSequential();
        long lastIndexRowKey = RowSequence.NULL_ROW_KEY;
        for (int ii = 0; ii < indexRowKeyCount; ++ii) {
            final long indexRowKey = indexRowKeys[ii];
            if (indexRowKey != lastIndexRowKey) {
                builder.appendKey(indexRowKey);
                lastIndexRowKey = indexRowKey;
            }
        }
        return builder.build();
    }

    /**
     * {@link #lookupIndexRowKeys(long, DataIndex.RowKeyLookup, boolean) Look up} the index row keys, abandoning this
     * snapshot attempt if a change to the index overlapped the lookups; see
     * {@link DataIndex.RowKeyLookup#lastStateChangeStep()}. The snapshot control retries the attempt because it judges
     * it inconsistent: an attempt that read previous values finds that {@link #lastStateChangeStep()}, which includes
     * the index's change step, equals its step, and an attempt that read current values finds that the clock moved.
     *
     * @param kernelGeneration The value {@link SharedSetKernel#beginRead()} returned before the kernel was read
     * @param rowKeyLookup The source data index row key lookup
     * @param usePrev Whether to use previous values
     * @param step The step whose state the lookups read, read from the clock before the lookups
     * @return The matching index row keys, which the caller must close
     */
    @NotNull
    private RowSet lookupIndexRowKeys(
            final long kernelGeneration,
            @NotNull final DataIndex.RowKeyLookup rowKeyLookup,
            final boolean usePrev,
            final long step) {
        final RowSet indexRowKeys;
        try {
            indexRowKeys = lookupIndexRowKeys(kernelGeneration, rowKeyLookup, usePrev);
        } catch (final ConstructSnapshot.SnapshotInconsistentException e) {
            throw e;
        } catch (final RuntimeException e) {
            if (lookupsValid(rowKeyLookup, usePrev, step)) {
                throw e;
            }
            // a change to the index during the lookups tore their reads
            throw abandonedIndexLookups();
        }
        if (!lookupsValid(rowKeyLookup, usePrev, step)) {
            indexRowKeys.close();
            throw abandonedIndexLookups();
        }
        return indexRowKeys;
    }

    /**
     * Whether the index held its state at {@code step}, in {@code usePrev} space, throughout the lookups made through
     * {@code rowKeyLookup} since {@code step} was read. Current values are read only once the index is satisfied at
     * {@code step}, since {@link #satisfied(long)} requires it.
     */
    private static boolean lookupsValid(
            @NotNull final DataIndex.RowKeyLookup rowKeyLookup,
            final boolean usePrev,
            final long step) {
        final long changeStep = rowKeyLookup.lastStateChangeStep();
        return usePrev ? changeStep < step : changeStep <= step;
    }

    private ConstructSnapshot.SnapshotInconsistentException abandonedIndexLookups() {
        // Only a concurrent snapshot attempt can race the index's update; a reader on the update graph thread runs
        // after it, so a change observed there would be a bug.
        Assert.eqFalse(getUpdateGraph().currentThreadProcessesUpdates(),
                "getUpdateGraph().currentThreadProcessesUpdates()");
        return new ConstructSnapshot.SnapshotInconsistentException();
    }

    /**
     * Apply {@code action} to the index row set at each of {@code indexRowKeys}, reading them in chunks. The second of
     * the two phases described by {@link #lookupIndexRowKeys(long, DataIndex.RowKeyLookup, boolean)}; it reads only the
     * index, which is stable for the duration of this snapshot attempt, so it needs no further kernel generation
     * checks.
     *
     * @param indexRowKeys The index row keys to read
     * @param rowSetColumn The source data index row set column
     * @param usePrev Whether to use previous values
     * @param action What to do with each index row set
     */
    private void forEachIndexRowSet(
            @NotNull final RowSet indexRowKeys,
            @NotNull final ColumnSource<RowSet> rowSetColumn,
            final boolean usePrev,
            @NotNull final Consumer<RowSet> action) {
        if (indexRowKeys.isEmpty()) {
            return;
        }
        final ColumnSource<RowSet> sourceToUse = usePrev ? rowSetColumn.getPrevSource() : rowSetColumn;
        try (final CloseableIterator<RowSet> rowSets =
                ChunkedColumnIterator.make(sourceToUse, indexRowKeys, CHUNK_SIZE)) {
            rowSets.forEachRemaining(rowSet -> {
                if (rowSet != null) {
                    action.accept(rowSet);
                }
            });
        }
    }

    @NotNull
    private WritableRowSet filterFullIndex(@NotNull final RowSet selection, final boolean usePrev) {
        Assert.neqNull(sourceDataIndex, "sourceDataIndex");

        final long step = getUpdateGraph().clock().currentStep();
        // noinspection DataFlowIssue
        final DataIndex.RowKeyLookup rowKeyLookup = sourceDataIndex.rowKeyLookup(DataIndexOptions.USING_PARTIAL_TABLE);
        final ColumnSource<RowSet> rowSetColumn = sourceDataIndex.rowSetColumn(DataIndexOptions.USING_PARTIAL_TABLE);

        final long kernelGeneration = sharedSet.beginRead();

        // The kernel reads below throw SnapshotInconsistentException when the set table mutates during this concurrent
        // snapshot attempt; that triggers the normal retry path and is not an error. The batcher owns everything it
        // has gathered until it is built, so an abandoned attempt releases it; what is built is closed here.
        WritableRowSet matching = null;
        try (final RowSet indexRowKeys = lookupIndexRowKeys(kernelGeneration, rowKeyLookup, usePrev, step)) {
            // One row set per index row, and the lookup has already reduced the values to distinct row keys.
            try (final RowSetUnionBatcher batcher = new RowSetUnionBatcher(indexRowKeys.size())) {
                // An index row set holds every source row for its key, so it is clipped to selection on the way in.
                // Without that, excluding many keys would accumulate a union approaching the whole source.
                forEachIndexRowSet(indexRowKeys, rowSetColumn, usePrev,
                        rowSet -> batcher.add(rowSet.intersect(selection)));
                matching = batcher.build();
            }
        } catch (final Throwable t) {
            if (matching != null) {
                matching.close();
            }
            throw t;
        }
        if (inclusion) {
            return matching;
        }
        try (final SafeCloseable ignored = matching) {
            return selection.minus(matching);
        }
    }

    @NotNull
    private WritableRowSet filterPartialIndex(@NotNull final RowSet selection, final boolean usePrev) {
        Assert.neqNull(sourceDataIndex, "sourceDataIndex");
        Assert.gt(sourceKeyColumns.length, "sourceKeyColumns.length", 1);

        // First, compute a possibly-matching subset of selection based on the partial index.

        final long step = getUpdateGraph().clock().currentStep();
        // noinspection DataFlowIssue
        final DataIndex.RowKeyLookup rowKeyLookup = sourceDataIndex.rowKeyLookup(DataIndexOptions.USING_PARTIAL_TABLE);
        final ColumnSource<RowSet> rowSetColumn = sourceDataIndex.rowSetColumn(DataIndexOptions.USING_PARTIAL_TABLE);

        final long kernelGeneration = sharedSet.beginRead();

        final WritableRowSet matching;
        try (final RowSet indexRowKeys = lookupIndexRowKeys(kernelGeneration, rowKeyLookup, usePrev, step)) {
            // Set keys project onto a subset of their columns here, so many of them can land on the same index row.
            // The lookup collects the row keys into a row set, which leaves each index row set taken once.
            final WritableRowSet possiblyMatching;
            try (final RowSetUnionBatcher batcher = new RowSetUnionBatcher(indexRowKeys.size())) {
                forEachIndexRowSet(indexRowKeys, rowSetColumn, usePrev,
                        rowSet -> batcher.add(rowSet.intersect(selection)));
                possiblyMatching = batcher.build();
            }

            // Now, do linear filter on possiblyMatching to determine the values to include or exclude from selection.
            try (possiblyMatching) {
                matching = filterLinear(possiblyMatching, true, usePrev);
            }
        }
        if (inclusion) {
            return matching;
        }
        try (final SafeCloseable ignored = matching) {
            return selection.minus(matching);
        }
    }

    private WritableRowSet filterLinear(final RowSet selection, final boolean filterInclusion, final boolean usePrev) {
        if (selection.isEmpty()) {
            return RowSetFactory.empty();
        }

        final long kernelGeneration = sharedSet.beginRead();
        final SetKernel setKernel = sharedSet.kernel();

        final RowSetBuilderSequential filteredRowSetBuilder = RowSetFactory.builderSequential();

        final int maxChunkSize = getChunkSize(selection);
        // noinspection unchecked
        final Chunk<Values>[] keyChunks = new Chunk[reinterpretedSourceKeyColumns.length];
        // @formatter:off
        try (final ProbeContext keyContext = new ProbeContext(reinterpretedSourceKeyColumns, maxChunkSize);
             final RowSequence.Iterator selectionIterator = selection.getRowSequenceIterator();
             final WritableLongChunk<OrderedRowKeys> matchingKeys = WritableLongChunk.makeWritableChunk(maxChunkSize)) {
            // @formatter:on

            while (selectionIterator.hasMore()) {
                final RowSequence selectionChunk = selectionIterator.getNextRowSequenceWithLength(maxChunkSize);
                final LongChunk<OrderedRowKeys> selectionRowKeyChunk = selectionChunk.asRowKeyChunk();
                if (usePrev) {
                    getPrevKeyChunks(reinterpretedSourceKeyColumns, keyContext.getContexts, keyChunks, selectionChunk);
                } else {
                    getKeyChunks(reinterpretedSourceKeyColumns, keyContext.getContexts, keyChunks, selectionChunk);
                }
                setKernel.matchValues(keyChunks, selectionRowKeyChunk, matchingKeys, filterInclusion);
                keyContext.resetSharedContexts();
                // A set change makes this attempt's results junk; abandon it rather than finish them.
                sharedSet.failIfChangedSince(kernelGeneration);
                filteredRowSetBuilder.appendOrderedRowKeysChunk(matchingKeys);
            }
        }

        return filteredRowSetBuilder.build();
    }

    private static int getChunkSize(@NotNull final RowSet selection) {
        return (int) Math.min(selection.size(), CHUNK_SIZE);
    }

    /**
     * This filter performs its own data-index-driven evaluation (see {@link #beginOperation(Table)} and
     * {@link #filter(RowSet, RowSet, Table, boolean)}) and its set-table subscription is bound to this instance, so an
     * external pushdown would duplicate that work and could bypass the {@code filter()} call the subscription relies
     * on.
     *
     * @return false
     */
    @Override
    public boolean canPushdown() {
        return false;
    }

    @Override
    public boolean isSimpleFilter() {
        /* This doesn't execute any user code, so it should be safe to execute it against untrusted data. */
        return true;
    }

    @Override
    public boolean isRefreshing() {
        return sharedSet.isRefreshing();
    }

    @Override
    public void setRecomputeListener(RecomputeListener listener) {
        this.listener = listener;
        if (isRefreshing()) {
            listener.setIsRefreshing(true);
        }
    }

    @Override
    public boolean subscribe(final long requiredLastStateChangeStep) {
        // A static set never changes, so there is nothing to follow and nothing to refuse.
        return !isRefreshing() || sharedSet.addFilter(this, requiredLastStateChangeStep);
    }

    @Override
    public void unsubscribe() {
        if (isRefreshing()) {
            sharedSet.removeFilter(this);
        }
    }

    @Override
    protected void destroy() {
        super.destroy();
        // Stop the shared set from holding, and notifying, a filter whose result is gone.
        sharedSet.removeFilter(this);
    }

    /**
     * Called by {@link SharedSetKernel} when the shared keys change, so that this filter's result re-evaluates the rows
     * that may have changed status. Exclusion filters invert the requests.
     *
     * @param added Whether keys were added to the set
     * @param removed Whether keys were removed from the set
     */
    void onSetChanged(final boolean added, final boolean removed) {
        final RecomputeListener localListener = listener;
        if (localListener == null) {
            return;
        }
        final QueryTable localResult = localListener.getTable();
        // Skip a result already known to be dead, to avoid queueing a notification that would only be dropped. This
        // is an early out, not the guard: a result released after this check is caught in WhereListener.process.
        if (!localResult.tryRetainReference()) {
            return;
        }
        try {
            if (added) {
                if (inclusion) {
                    localListener.requestRecomputeUnmatched();
                } else {
                    localListener.requestRecomputeMatched();
                }
            }
            if (removed) {
                if (inclusion) {
                    localListener.requestRecomputeMatched();
                } else {
                    localListener.requestRecomputeUnmatched();
                }
            }
        } finally {
            localResult.dropReference();
        }
    }

    /**
     * Called by {@link SharedSetKernel} when maintaining the shared keys fails, to fail this filter's result. The
     * listener fails it exactly once, which failing it here could not: several filters can share one result, and the
     * result may already be notifying for this step.
     */
    void onSetError(final Throwable originalException, final TableListener.Entry sourceEntry) {
        final RecomputeListener localListener = listener;
        if (localListener == null) {
            return;
        }
        final QueryTable localResult = localListener.getTable();
        // The same early out as onSetChanged: a result already released has nothing left to fail, and failing it would
        // only report the set's error a second time, against a table that was never handed out.
        if (!localResult.tryRetainReference()) {
            return;
        }
        try {
            localListener.requestFailure(originalException, sourceEntry);
        } finally {
            localResult.dropReference();
        }
    }

    @VisibleForTesting
    SharedSetKernel sharedSet() {
        return sharedSet;
    }

    @Override
    public DynamicWhereFilter copy() {
        return new DynamicWhereFilter(sharedSet, inclusion, sourceToSetColumnNamePairs);
    }

    /**
     * The later of the steps on which the shared set and the source data index, whose lookups a snapshot attempt reads
     * as it reads the set, last began changing. Including the index's step is what makes a snapshot control reject an
     * attempt that read previous values while the index began changing.
     */
    @Override
    public long lastStateChangeStep() {
        final long setStep = sharedSet.lastStateChangeStep();
        if (sourceDataIndex == null) {
            return setStep;
        }
        DataIndex.RowKeyLookup indexLookup = sourceIndexChangeLookup;
        if (indexLookup == null) {
            sourceIndexChangeLookup = indexLookup = sourceDataIndex.rowKeyLookup(DataIndexOptions.USING_PARTIAL_TABLE);
        }
        return Math.max(setStep, indexLookup.lastStateChangeStep());
    }

    @Override
    public boolean satisfied(final long step) {
        final boolean indexSatisfied =
                sourceDataIndex == null || sourceDataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).satisfied(step);
        return indexSatisfied && sharedSet.satisfied(step);
    }

    @Override
    public LogOutput append(LogOutput logOutput) {
        return logOutput.append("DynamicWhereFilter(")
                .append(MatchPair.MATCH_PAIR_ARRAY_FORMATTER, sourceToSetColumnNamePairs)
                .append(')');
    }

    @Override
    public LongStream parentPerformanceEntryIds() {
        return sharedSet.parentPerformanceEntryIds();
    }
}
