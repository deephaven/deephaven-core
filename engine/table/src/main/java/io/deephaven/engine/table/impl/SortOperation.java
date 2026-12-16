//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.SortSpec;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.LongChunk;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.ChunkSource;
import io.deephaven.engine.table.DataIndexOptions;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.sources.regioned.kernel.BinarySearchKernelHelper;
import io.deephaven.engine.table.impl.sources.RedirectedColumnSource;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.sources.SwitchColumnSource;
import io.deephaven.engine.table.impl.sources.chunkcolumnsource.LongChunkColumnSource;
import io.deephaven.engine.table.impl.util.LongColumnSourceRowRedirection;
import io.deephaven.engine.table.impl.util.RowRedirection;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableList;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMap;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMaps;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMaps.Shape;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.function.IntPredicate;
import java.util.function.LongUnaryOperator;

import static io.deephaven.engine.table.Table.SORT_REVERSE_LOOKUP_ATTRIBUTE;
import static io.deephaven.engine.table.Table.SORT_ROW_REDIRECTION_ATTRIBUTE;
import static io.deephaven.engine.table.impl.SortHelpers.AllowSymbolTable.ALLOW_SYMBOL_TABLE;
import static io.deephaven.engine.table.impl.SortHelpers.AllowSymbolTable.DISALLOW_SYMBOL_TABLE;

public class SortOperation implements QueryTable.MemoizableOperation<QueryTable> {
    /**
     * Rows per run of a refreshing sort's initial layout; zero or less lays the rows out in one dense run. Runs that
     * fill whole blocks of the sort's row redirection keep its memory proportional to the rows, and the free keys
     * between runs absorb inserts without shifting the rest of the result.
     * <p>
     * Why the default is 1,024: the row redirection keeps its values in a {@code LongSparseArraySource}, which stores
     * them in blocks of 1,024 keys and allocates a block only when one of its keys is first written. With the default
     * stride every run starts on a block boundary, so a full run fills exactly one block. The free keys between runs
     * lie in blocks that are never allocated, so they cost no memory.
     * <p>
     * Setting this to zero brings back the old layout (one dense run) but not the old behavior, because bounded spread
     * mode is still on, and it does poorly on a dense run: an insert shifts every row between it and the end of the
     * run, and the run is still mostly dense afterwards, so the next insert pays the same price again.
     * <p>
     * To get the old behavior back, change three settings together:
     * <ul>
     * <li>this one to 0</li>
     * <li>{@link SortListener#REBALANCE_BOUNDED_SPREAD} to false</li>
     * <li>{@link SortListener#REBALANCE_SPREAD_WINDOW} to 0</li>
     * </ul>
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    public static int INITIAL_LAYOUT_RUN_SIZE = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.initialLayout.runSize", 1024);
    /**
     * Keys from the start of one run of a refreshing sort's initial layout to the start of the next; a stride smaller
     * than the run size lays the runs out without gaps.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    public static int INITIAL_LAYOUT_STRIDE = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.initialLayout.stride", 16384);
    /**
     * Rows per sub-run of a refreshing sort's initial layout. Sub-runs leave free keys inside each run. They are off by
     * default: both this setting and {@link #INITIAL_LAYOUT_SUB_RUN_STRIDE} must be set to turn them on.
     * <p>
     * The initial layout is where a refreshing sort puts its rows when it is first created. Two pairs of settings shape
     * it. Each pair is a size and a stride: the size is how many consecutive keys hold rows, and the stride is how many
     * keys lie between the start of one and the start of the next.
     * <ol>
     * <li>Runs: {@link #INITIAL_LAYOUT_RUN_SIZE} (1,024) and {@link #INITIAL_LAYOUT_STRIDE} (16,384). A run of 1,024
     * keys starts every 16,384 keys. Rows are placed only in runs. The other 15,360 keys of each stride start out free,
     * as room for later inserts.</li>
     * <li>Sub-runs: this setting and {@link #INITIAL_LAYOUT_SUB_RUN_STRIDE}, both 0 by default. Inside each run, a
     * sub-run starts every sub-run stride keys, and only the keys of sub-runs hold rows.</li>
     * </ol>
     * Without sub-runs, every key of a run holds a row, so a run holds 1,024 rows:
     *
     * <pre>
     * | run: 1,024 keys, 1,024 rows | 15,360 free keys ................ | next run ...
     * </pre>
     *
     * With a sub-run size of 112 and a sub-run stride of 128, a run is 8 sub-runs of 112 rows, each followed by 16 free
     * keys. The run is still 1,024 keys long, and now holds 896 rows:
     *
     * <pre>
     * | 112 rows, 16 free | 112 rows, 16 free | ... 8 sub-runs in all ... | 15,360 free keys ... | next run ...
     * </pre>
     *
     * The free keys make the first inserts into a run cheap. A row inserted into a full run has no free key near it, so
     * every row between it and the end of the run has to move. With sub-runs, only the rows between it and the end of
     * its own sub-run move. The price is memory: runs that hold fewer rows mean more runs, 14% more at 112 in 128.
     * <p>
     * Sub-runs are not spread mode. Spread mode acts later, when rows are inserted into a crowded area, and rewrites
     * the rows there as {@link SortListener#REBALANCE_RANGE_SIZE} rows followed by
     * {@link SortListener#REBALANCE_GAP_SIZE} free keys (64 and 64). Sub-runs shape only the layout the sort starts
     * with, and do not change what spread mode does.
     * <p>
     * Sub-runs are on only when {@code 0 < sub-run size < sub-run stride <= run size}. Otherwise every run is filled
     * completely. That rule means:
     * <ul>
     * <li>Either setting zero or less: off. Setting only one of the two does nothing.</li>
     * <li>A size equal to or larger than the stride: off, because there would be no free keys between sub-runs.</li>
     * <li>A stride larger than the run size: off, because a run has no room for the pattern. This includes a layout
     * without runs ({@link #INITIAL_LAYOUT_RUN_SIZE} zero or less).</li>
     * </ul>
     * When the sub-run stride does not divide the run size evenly, the last sub-run of each run is cut short. With a
     * run size of 1,000, a sub-run size of 112 and a sub-run stride of 128, a run is 7 sub-runs of 112 rows and 16 free
     * keys, and then 104 keys that all hold rows.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    public static int INITIAL_LAYOUT_SUB_RUN_SIZE = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.initialLayout.subRunSize", 0);
    /**
     * Keys from the start of one sub-run of a refreshing sort's initial layout to the start of the next, within a run.
     * See {@link #INITIAL_LAYOUT_SUB_RUN_SIZE}, which explains sub-runs and when they are on.
     * <p>
     * Not final only so that tests and benchmarks can change it. Production code must not assign it.
     */
    public static int INITIAL_LAYOUT_SUB_RUN_STRIDE = Configuration.getInstance()
            .getIntegerWithDefault("QueryTable.intradaySort.initialLayout.subRunStride", 0);

    static final Map<String, Object> IDENTITY_REDIRECTION_ATTRIBUTES;
    // The "+" sign is not valid in a column, therefore we can be sure that this is a proper sentinel value.
    static final String IDENTITY_REDIRECTION_VALUE = "+IDENTITY_REDIRECTION";
    static {
        final HashMap<String, Object> identityRedirectionAttributes = new HashMap<>();
        identityRedirectionAttributes.put(SORT_ROW_REDIRECTION_ATTRIBUTE, IDENTITY_REDIRECTION_VALUE);
        IDENTITY_REDIRECTION_ATTRIBUTES = Collections.unmodifiableMap(identityRedirectionAttributes);
    }

    private final QueryTable parent;
    private QueryTable resultTable;
    private RowRedirection sortMapping;

    private final String[] sortColumnNames;
    private final SortSpec[] sortSpec;
    private final SortingOrder[] sortOrder;
    private final Comparator[] comparators;
    private final boolean[] comparatorsRespectEquality;
    /** Stores original column sources. */
    private final ColumnSource<Comparable<?>>[] originalSortColumns;
    /** Stores reinterpreted column sources. */
    private final ColumnSource<Comparable<?>>[] sortColumns;

    /** The data index this sort uses, if any, chosen by {@link #beginOperation(QueryTable)}. */
    private DataIndex dataIndex;

    public SortOperation(final QueryTable parent, final SortSpec[] sortSpecIn) {
        this.parent = parent;
        this.sortSpec = sortSpecIn;
        this.sortOrder = Arrays.stream(sortSpecIn).map(SortingOrder::from).toArray(SortingOrder[]::new);
        this.sortColumnNames = new String[sortSpecIn.length];
        this.comparators = new Comparator[sortSpec.length];
        this.comparatorsRespectEquality = new boolean[sortSpec.length];
        // noinspection unchecked
        originalSortColumns = new ColumnSource[sortSpecIn.length];
        // noinspection unchecked
        sortColumns = new ColumnSource[sortSpecIn.length];

        for (int ii = 0; ii < sortSpecIn.length; ++ii) {
            final String sortColumnName = sortColumnNames[ii] = sortSpecIn[ii].column().name();

            originalSortColumns[ii] = parent.getColumnSource(sortColumnName);
            // a comparator orders the column's own values, so only a column in natural order is reinterpreted as the
            // primitive its values order like (an Instant as a long, a Boolean as a byte)
            // noinspection unchecked
            sortColumns[ii] = ComparatorSortColumn.hasComparator(sortSpecIn[ii])
                    ? originalSortColumns[ii]
                    : (ColumnSource<Comparable<?>>) ReinterpretUtils.maybeConvertToPrimitive(originalSortColumns[ii]);

            final Class<?> columnType = sortColumns[ii].getType();

            if (ComparatorSortColumn.hasComparator(sortSpecIn[ii])) {
                if (columnType.isPrimitive()) {
                    throw new NotSortableColumnException(sortColumnName + " is a primitive column (" + columnType
                            + "), therefore cannot accept a Comparator");
                }

                comparators[ii] = ((ComparatorSortColumn) sortSpecIn[ii]).comparator();
                comparatorsRespectEquality[ii] = ((ComparatorSortColumn) sortSpecIn[ii]).respectsEquality();
            } else {
                final Comparator<?> defaultComparator = ComparatorRegistry.INSTANCE.getComparator(columnType);
                // a registered comparator orders a type that is not Comparable, such as an array, whose equals it need
                // not agree with; a natural order respects equality for a primitive and for a type that the engine
                // knows to order consistently with equals
                comparatorsRespectEquality[ii] = defaultComparator == null && (columnType.isPrimitive()
                        || BinarySearchKernelHelper.compareConsistentWithEquality(columnType));
                if (defaultComparator == null) {
                    final boolean isSortable =
                            Comparable.class.isAssignableFrom(columnType) || columnType.isPrimitive();
                    if (!isSortable) {
                        throw new NotSortableColumnException(sortColumnName + " is not a sortable type: " + columnType);
                    }
                } else {
                    comparators[ii] = defaultComparator;
                }
            }
        }

        parent.assertSortable(sortColumnNames);
    }

    /**
     * Chooses the data index this sort uses, if any, and prepares the sort kernel. A refreshing index is kept live, and
     * strongly reachable, until the sort's initialization is complete; the sort's listener does not use it, so the sort
     * does not extend its life afterward. A memoized sort that is not computed neither chooses nor holds an index.
     */
    @Override
    public SafeCloseable beginOperation(@NotNull final QueryTable parent) {
        final LivenessScope dataIndexOwner = new LivenessScope(true);
        try (final SafeCloseable ignored = LivenessScopeStack.open(dataIndexOwner, false)) {
            dataIndex = optimalIndex(parent);

            // A blink table's sort sorts each update's rows, which may number megaSortSize or more.
            final boolean megaSortOnUpdate = parent.isRefreshing() && parent.isBlink();
            if (QueryTable.USE_INDIRECT_SORT_KERNELS || megaSortOnUpdate) {
                // Resolve (compiling on demand if necessary) the multi-column sort kernel for this sort now, while we
                // are on a thread whose ExecutionContext has a QueryCompiler; the sort listener may otherwise be the
                // first to need it, on an update graph thread that cannot compile. This is required even when this
                // sort has a data index: the index accelerates the initial sort, but the listener's incremental sorts
                // of added and modified rows do not use it. For an initially empty table (a refreshing blink table,
                // for instance) the listener is always first. A data index on the leading sort columns sorts the rows
                // of each of its groups by the remaining columns, with their own kernel. A mega sort of two or more
                // columns uses the multi-column sort kernel and a multi-column merge kernel whatever
                // USE_INDIRECT_SORT_KERNELS is.
                SortHelpers.prepareSortKernel(sortOrder, sortColumns, comparators, comparatorsRespectEquality,
                        dataIndex == null ? 0 : dataIndex.keyColumnNames().size(), megaSortOnUpdate);
            }
        } catch (final RuntimeException failure) {
            dataIndexOwner.release();
            throw failure;
        }
        return dataIndexOwner::release;
    }

    @Override
    public String getDescription() {
        return "sort(" + Arrays.toString(sortSpec) + ")";
    }

    @Override
    public String getLogPrefix() {
        return "sort";
    }

    @Override
    public MemoizedOperationKey getMemoizedOperationKey() {
        return MemoizedOperationKey.sort(sortSpec);
    }

    @Override
    public OperationSnapshotControl newSnapshotControl(QueryTable queryTable) {
        return dataIndex != null
                ? new OperationSnapshotControlEx(queryTable, dataIndex.table())
                : new OperationSnapshotControl(queryTable);
    }

    /**
     * Returns the optimal data index for the supplied table, or null if no index is available. The sort drops constant
     * columns, so the index is chosen from the remaining columns: the ideal index contains all of them, and otherwise
     * the index on the most leading columns is chosen, since the sort orders its groups and sorts the rows of each
     * group by the columns after them. An index whose table, full or partial, is already computed and whose groups are
     * too small for the sort to use is passed over for an index on fewer leading columns, whose groups are larger; an
     * index whose table is not yet computed is chosen without computing it. The sort uses an index only when the
     * comparator of each of its columns respects equality, since an index group holds equal values while a comparator
     * may order unequal values as ties. An index table is an aggregation keyed by the indexed columns, and an
     * aggregation cannot key on an array, so no index on an array column is chosen.
     */
    @Nullable
    private DataIndex optimalIndex(final Table inputTable) {
        final int[] effectiveColumns = SortHelpers.effectiveSortColumns(sortColumns, comparatorsRespectEquality);
        final IntPredicate usableIndexKey =
                ii -> comparatorsRespectEquality[ii] && !sortColumns[ii].getType().isArray();
        int usableColumns = 0;
        while (usableColumns < effectiveColumns.length && usableIndexKey.test(effectiveColumns[usableColumns])) {
            ++usableColumns;
        }
        for (int indexedColumns = usableColumns; indexedColumns > 0; --indexedColumns) {
            final DataIndex dataIndex = DataIndexer.getDataIndex(inputTable, Arrays.stream(effectiveColumns, 0,
                    indexedColumns).mapToObj(ii -> sortColumnNames[ii]).toArray(String[]::new));
            if (dataIndex != null && (!dataIndex.tableIsCached()
                    || SortHelpers.indexGroupsLargeEnough(
                            dataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).size(), inputTable.size()))) {
                return dataIndex;
            }
        }
        return null;
    }

    private static boolean alreadySorted(final QueryTable parent, @NotNull final SortHelpers.SortMapping sortedKeys) {
        if (sortedKeys.size() == 0) {
            return true;
        }
        if (sortedKeys instanceof SortHelpers.IdentitySortMapping) {
            return true;
        }
        try (RowSet.Iterator it = parent.getRowSet().iterator()) {
            return sortedKeys.forEachLong(currentKey -> currentKey == it.nextLong());
        }
    }

    @NotNull
    private QueryTable historicalSort(SortHelpers.SortMapping sortedKeys) {
        if (alreadySorted(parent, sortedKeys)) {
            return withSorted(parent);
        }

        final RowRedirection sortMapping = sortedKeys.makeHistoricalRowRedirection();
        final TrackingRowSet resultRowSet = RowSetFactory.flat(sortedKeys.size()).toTracking();

        final Map<String, ColumnSource<?>> resultMap = new LinkedHashMap<>();
        final String sortMappingColumnName = populateRedirectedColumns(resultMap, sortMapping);

        resultTable = new QueryTable(resultRowSet, resultMap);
        parent.copyAttributes(resultTable, BaseTable.CopyAttributeOperation.Sort);
        resultTable.setFlat();
        resultTable.setAttribute(SORT_ROW_REDIRECTION_ATTRIBUTE, sortMappingColumnName);
        setSorted(resultTable);
        return resultTable;
    }

    /**
     * The row keys of a blink sort's sorted rows, by position: the column source of a mega sort's row keys, or else a
     * chunk source over the array of row keys, reusing recycled when it is not null.
     */
    @NotNull
    private static ColumnSource<Long> blinkInnerRedirectionSource(
            @NotNull final SortHelpers.SortMapping sortedKeys,
            @Nullable final LongChunkColumnSource recycled) {
        if (sortedKeys instanceof SortHelpers.ColumnSourceSortMapping) {
            return ((SortHelpers.ColumnSourceSortMapping) sortedKeys).columnSource;
        }
        final LongChunkColumnSource innerRedirectionSource = recycled == null ? new LongChunkColumnSource() : recycled;
        if (sortedKeys.size() > 0) {
            innerRedirectionSource.addChunk(WritableLongChunk.writableChunkWrap(sortedKeys.getArrayMapping()));
        }
        return innerRedirectionSource;
    }

    @NotNull
    private Result<QueryTable> blinkTableSort(@NotNull final SortHelpers.SortMapping initialSortedKeys) {
        final MutableObject<LongChunkColumnSource> recycledInnerRedirectionSource = new MutableObject<>();
        final SwitchColumnSource<Long> redirectionSource = new SwitchColumnSource<>(
                blinkInnerRedirectionSource(initialSortedKeys, null),
                (final ColumnSource<Long> previousInnerRedirectionSource) -> {
                    // a mega sort's column source is not reused
                    if (previousInnerRedirectionSource instanceof LongChunkColumnSource) {
                        final LongChunkColumnSource recycled = (LongChunkColumnSource) previousInnerRedirectionSource;
                        recycled.clear();
                        recycledInnerRedirectionSource.setValue(recycled);
                    }
                });

        sortMapping = new LongColumnSourceRowRedirection<>(redirectionSource);
        final TrackingWritableRowSet resultRowSet =
                RowSetFactory.flat(initialSortedKeys.size()).toTracking();

        final Map<String, ColumnSource<?>> resultMap = new LinkedHashMap<>();
        for (Map.Entry<String, ColumnSource<?>> stringColumnSourceEntry : parent.getColumnSourceMap().entrySet()) {
            resultMap.put(stringColumnSourceEntry.getKey(),
                    RedirectedColumnSource.maybeRedirect(sortMapping, stringColumnSourceEntry.getValue()));
        }

        resultTable = new QueryTable(resultRowSet, resultMap);
        parent.copyAttributes(resultTable, BaseTable.CopyAttributeOperation.Sort);
        resultTable.setFlat();
        setSorted(resultTable);

        QueryTable.startTrackingPrev(resultTable.getColumnSources());
        if (sortMapping.isWritable()) {
            sortMapping.writableCast().startTrackingPrevValues();
        }

        final TableUpdateListener resultListener =
                new BaseTable.ListenerImpl("Stream sort listener", parent, resultTable) {
                    @Override
                    public void onUpdate(@NotNull final TableUpdate upstream) {
                        Assert.assertion(upstream.modified().isEmpty() && upstream.shifted().empty(),
                                "upstream.modified.empty() && upstream.shifted.empty()");
                        Assert.eq(resultRowSet.size(), "resultRowSet.size()", upstream.removed().size(),
                                "upstream.removed.size()");
                        if (upstream.empty()) {
                            return;
                        }

                        final SortHelpers.SortMapping updateSortedKeys =
                                SortHelpers.getSortedKeys(sortOrder, originalSortColumns, sortColumns,
                                        comparators,
                                        comparatorsRespectEquality, null,
                                        upstream.added(), false, DISALLOW_SYMBOL_TABLE);
                        final LongChunkColumnSource recycled = recycledInnerRedirectionSource.getValue();
                        final ColumnSource<Long> updateInnerRedirectionSource =
                                blinkInnerRedirectionSource(updateSortedKeys, recycled);
                        if (updateInnerRedirectionSource == recycled) {
                            recycledInnerRedirectionSource.setValue(null);
                        }
                        redirectionSource.setNewCurrent(updateInnerRedirectionSource);

                        final RowSet added = RowSetFactory.flat(upstream.added().size());
                        final RowSet removed = RowSetFactory.flat(upstream.removed().size());
                        if (added.size() > removed.size()) {
                            resultRowSet.insertRange(removed.size(), added.size() - 1);
                        } else if (removed.size() > added.size()) {
                            resultRowSet.removeRange(added.size(), removed.size() - 1);
                        }
                        resultTable.notifyListeners(new TableUpdateImpl(added, removed, RowSetFactory.empty(),
                                RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
                    }
                };

        return new Result<>(resultTable, resultListener);
    }

    private void setSorted(QueryTable table) {
        // The attribute declares the natural order of the first column, so a first column ordered by an explicit
        // comparator is not recorded.
        if (!ComparatorSortColumn.hasComparator(sortSpec[0])) {
            SortedColumnsAttribute.setOrderForColumn(table, sortColumnNames[0], sortOrder[0]);
        }
    }

    private QueryTable withSorted(QueryTable table) {
        if (ComparatorSortColumn.hasComparator(sortSpec[0])) {
            return (QueryTable) table.withAttributes(IDENTITY_REDIRECTION_ATTRIBUTES);
        }
        return (QueryTable) SortedColumnsAttribute.withOrderForColumn(table, sortColumnNames[0], sortOrder[0],
                IDENTITY_REDIRECTION_ATTRIBUTES);
    }

    @Override
    public Result<QueryTable> initialize(boolean usePrev, long beforeClock) {
        if (!parent.isRefreshing()) {
            final SortHelpers.SortMapping sortedKeys =
                    SortHelpers.getSortedKeys(sortOrder, originalSortColumns, sortColumns, comparators,
                            comparatorsRespectEquality, dataIndex, parent.getRowSet(), false, ALLOW_SYMBOL_TABLE);
            return new Result<>(historicalSort(sortedKeys));
        }
        if (parent.isBlink()) {
            final RowSet rowSetToUse = usePrev ? parent.getRowSet().prev() : parent.getRowSet();
            final SortHelpers.SortMapping sortedKeys =
                    SortHelpers.getSortedKeys(sortOrder, originalSortColumns, sortColumns, comparators,
                            comparatorsRespectEquality, dataIndex, rowSetToUse, usePrev, ALLOW_SYMBOL_TABLE);
            return blinkTableSort(sortedKeys);
        }

        try (final SafeCloseableList closer = new SafeCloseableList()) {
            // reset the sort data structures that we share between invocations
            final Map<String, ColumnSource<?>> resultMap = new LinkedHashMap<>();

            final RowSet rowSetToSort = usePrev ? parent.getRowSet().prev() : parent.getRowSet();

            SortHelpers.checkTickingSortSize(rowSetToSort.size());

            final long[] sortedKeys = SortHelpers
                    .getSortedKeys(sortOrder, originalSortColumns, sortColumns, comparators, comparatorsRespectEquality,
                            dataIndex, rowSetToSort, usePrev, ALLOW_SYMBOL_TABLE)
                    .getArrayMapping();

            // Size the map so the initial population completes without any rehashing. K4V4 outright: the reverse
            // lookup is built dense (load factor 0.75) and read-heavy, and K4V4's reads switch to the windowed (AMAC)
            // strategy by footprint on their own (see NullableLongLongMaps.wantWindowedReads).
            final NullableLongLongMap reverseLookup =
                    NullableLongLongMaps.ofExpectedSize(Shape.K4V4, sortedKeys.length, 0.75, -3);

            sortMapping = SortHelpers.createSortRowRedirection();

            // Runs of rowsPerRun rows start every stride keys, and the layout is centered around the rebalance
            // midpoint.
            // The first run starts at the first multiple of the stride at or after the centered position, and at least
            // one stride above key 0, leaving keys in front of it for inserts.
            final int runKeys =
                    INITIAL_LAYOUT_RUN_SIZE <= 0 ? Math.max(1, sortedKeys.length) : INITIAL_LAYOUT_RUN_SIZE;
            // Inside a run, a sub-run of subRunSize rows starts every subRunStride keys. When sub-runs are off, the
            // whole run is treated as one sub-run with a row on every key, so the arithmetic below covers both cases.
            final boolean useSubRuns = 0 < INITIAL_LAYOUT_SUB_RUN_SIZE
                    && INITIAL_LAYOUT_SUB_RUN_SIZE < INITIAL_LAYOUT_SUB_RUN_STRIDE
                    && INITIAL_LAYOUT_SUB_RUN_STRIDE <= INITIAL_LAYOUT_RUN_SIZE;
            final int subRunStride = useSubRuns ? INITIAL_LAYOUT_SUB_RUN_STRIDE : runKeys;
            final int subRunSize = useSubRuns ? INITIAL_LAYOUT_SUB_RUN_SIZE : runKeys;
            // When the run is not a whole number of sub-run strides, its last sub-run is cut short: it holds as many
            // rows as fit in the keys that are left, up to subRunSize.
            final int rowsPerRun = runKeys / subRunStride * subRunSize + Math.min(subRunSize, runKeys % subRunStride);
            final long stride = Math.max(runKeys, INITIAL_LAYOUT_STRIDE);
            final long runCount = ((long) sortedKeys.length + rowsPerRun - 1) / rowsPerRun;
            final long lastRunRows = sortedKeys.length - (runCount - 1) * rowsPerRun;
            final long keySpan = runCount == 0 ? 0
                    : (runCount - 1) * stride + ((lastRunRows - 1) / subRunSize) * subRunStride
                            + (lastRunRows - 1) % subRunSize + 1;
            final long unalignedOffset = SortListener.REBALANCE_MIDPOINT - keySpan / 2;
            final long offset = Math.max(stride, unalignedOffset + Math.floorMod(-unalignedOffset, stride));
            final RowSetBuilderSequential resultBuilder = RowSetFactory.builderSequential();
            for (long run = 0; run < runCount; ++run) {
                final long runStart = offset + run * stride;
                final long runRows = Math.min(rowsPerRun, sortedKeys.length - run * rowsPerRun);
                for (long placed = 0; placed < runRows; placed += subRunSize) {
                    final long subRunStart = runStart + placed / subRunSize * subRunStride;
                    resultBuilder.appendRange(subRunStart, subRunStart + Math.min(subRunSize, runRows - placed) - 1);
                }
            }
            final TrackingRowSet resultRowSet = resultBuilder.build().toTracking();

            final NullableLongLongMap.ScalarAccess reverseLookupAccess =
                    new NullableLongLongMap.ScalarAccess(reverseLookup);
            for (int ii = 0; ii < sortedKeys.length; ii++) {
                final int inRun = ii % rowsPerRun;
                reverseLookupAccess.put(sortedKeys[ii],
                        offset + (ii / rowsPerRun) * stride + (long) (inRun / subRunSize) * subRunStride
                                + inRun % subRunSize);
            }

            // fillFromChunk may convert the provided RowSequence to a KeyRanges (or RowKeys) chunk that is owned by
            // the RowSequence and is not closed until the RowSequence is closed.
            ChunkSink.FillFromContext fillFromContext =
                    closer.add(sortMapping.writableCast().makeFillFromContext(sortedKeys.length));
            sortMapping.writableCast().fillFromChunk(fillFromContext, LongChunk.chunkWrap(sortedKeys),
                    closer.add(resultRowSet.copy()));

            String sortMappingColumnName = populateRedirectedColumns(resultMap, sortMapping);

            resultTable = new QueryTable(resultRowSet, resultMap);
            parent.copyAttributes(resultTable, BaseTable.CopyAttributeOperation.Sort);
            resultTable.setAttribute(SORT_ROW_REDIRECTION_ATTRIBUTE, sortMappingColumnName);
            setReverseLookup(resultTable, (final long innerRowKey) -> {
                final long outerRowKey = getSingle(reverseLookup, innerRowKey);
                return outerRowKey == reverseLookup.defaultReturnValue() ? RowSequence.NULL_ROW_KEY : outerRowKey;
            });

            final SortListener listener = new SortListener(parent, resultTable, reverseLookup,
                    originalSortColumns, sortColumns, sortOrder, comparators,
                    comparatorsRespectEquality,
                    sortMapping.writableCast(),
                    parent.newModifiedColumnSetIdentityTransformer(resultTable),
                    parent.newModifiedColumnSet(sortColumnNames));

            setSorted(resultTable);

            QueryTable.startTrackingPrev(resultTable.getColumnSources());
            if (sortMapping.isWritable()) {
                sortMapping.writableCast().startTrackingPrevValues();
            }

            return new Result<>(resultTable, listener);
        }
    }

    private String populateRedirectedColumns(Map<String, ColumnSource<?>> resultMap, RowRedirection sortMapping) {
        // if nothing is actually redirected, we can use the identity value
        String sortMappingColumnName = IDENTITY_REDIRECTION_VALUE;

        for (Map.Entry<String, ColumnSource<?>> stringColumnSourceEntry : parent.getColumnSourceMap().entrySet()) {
            final ColumnSource<?> innerSource = stringColumnSourceEntry.getValue();
            final ColumnSource<?> redirectedSource = RedirectedColumnSource.maybeRedirect(sortMapping, innerSource);
            resultMap.put(stringColumnSourceEntry.getKey(), redirectedSource);
            if (redirectedSource != innerSource) {
                sortMappingColumnName = stringColumnSourceEntry.getKey();
            }
        }
        return sortMappingColumnName;
    }

    /**
     * Get the row redirection for a sort result.
     *
     * @param sortResult The sort result table; <em>must</em> be the direct result of a sort.
     * @return The row redirection for this table if at least one column required redirection, otherwise {@code null}
     */
    public static RowRedirection getRowRedirection(@NotNull final Table sortResult) {
        final String columnName = (String) sortResult.getAttribute(SORT_ROW_REDIRECTION_ATTRIBUTE);
        if (columnName == null || columnName.equals(IDENTITY_REDIRECTION_VALUE)) {
            return null;
        }

        return ((RedirectedColumnSource<?>) sortResult.getColumnSource(columnName)).getRowRedirection();
    }

    /**
     * Get a reverse lookup for a sort result, providing a mapping from input row key (that is, in the parent table's
     * row key space) to output row key (that is, in the sorted table's row space). Unknown input row keys are mapped to
     * the {@link RowSequence#NULL_ROW_KEY null row key}. This is effectively the reverse of the mapping provided by the
     * sort's {@link RowRedirection}.
     * <p>
     * Unsupported if the sort result's parent was a {@link BaseTable#isBlink() blink table}.
     * <p>
     * For refreshing tables, using the reverse lookup concurrently requires careful consideration. The mappings are
     * always against "current" data. It is only safe to use before the parent table notifies on a given cycle, or after
     * the sorted table notifies (and during idle phases).
     * <p>
     * For static tables, do note that the reverse lookup will be produced on-demand within this method.
     *
     * @param parent The sort input table; must have been sorted in order to produce {@code sortResult}
     * @param sortResult The sort result table; <em>must</em> be the direct result of a sort on {@code parent}
     * @return The reverse lookup, or null if no redirection is performed.
     */
    public static LongUnaryOperator getReverseLookup(@NotNull final Table parent, @NotNull final Table sortResult) {
        if (BlinkTableTools.isBlink(parent)) {
            throw new UnsupportedOperationException("Blink tables do not support sort reverse lookup");
        }
        final Object value = sortResult.getAttribute(SORT_REVERSE_LOOKUP_ATTRIBUTE);
        if (sortResult.isRefreshing()) {
            Assert.neqNull(value, "sort result reverse lookup");
        }
        if (value != null) {
            return (LongUnaryOperator) value;
        }
        final RowRedirection sortRedirection = getRowRedirection(sortResult);
        if (sortRedirection == null) {
            return null;
        }
        // Size the map so the population below completes without any rehashing. (Reads adapt by footprint on their
        // own; see the comment at the other call site.)
        final NullableLongLongMap reverseLookup =
                NullableLongLongMaps.ofExpectedSize(Shape.K4V4, sortResult.intSize(), 0.75, RowSequence.NULL_ROW_KEY);
        // Populate it a chunk at a time: the redirection's inner keys for a run of outer keys, the run's own keys, and
        // one put of the pairs. The map is new, so there are no previous values to report.
        final RowSet outerRowSet = sortResult.getRowSet();
        final int chunkSize = (int) Math.min(REVERSE_LOOKUP_CHUNK_SIZE, Math.max(1, outerRowSet.size()));
        try (final RowSequence.Iterator outerRuns = outerRowSet.getRowSequenceIterator();
                final ChunkSource.GetContext innerContext = sortRedirection.makeGetContext(chunkSize);
                final WritableLongChunk<OrderedRowKeys> outerRowKeys = WritableLongChunk.makeWritableChunk(chunkSize)) {
            while (outerRuns.hasMore()) {
                final RowSequence outerRun = outerRuns.getNextRowSequenceWithLength(chunkSize);
                final LongChunk<? extends RowKeys> innerRowKeys =
                        sortRedirection.getChunk(innerContext, outerRun).asLongChunk();
                outerRun.fillRowKeyChunk(outerRowKeys);
                reverseLookup.put(innerRowKeys, outerRowKeys);
            }
        }
        return (final long innerRowKey) -> getSingle(reverseLookup, innerRowKey);
    }

    private static void setReverseLookup(
            @NotNull final QueryTable sortResult,
            @NotNull final LongUnaryOperator reverseLookup) {
        sortResult.setAttribute(SORT_REVERSE_LOOKUP_ATTRIBUTE, reverseLookup);
    }

    /** The chunk size for populating a reverse lookup from its sort redirection. */
    private static final int REVERSE_LOOKUP_CHUNK_SIZE = 4096;

    private static final ThreadLocal<NullableLongLongMap.AutoCloseableScalarAccess> REVERSE_LOOKUP_SCALAR_ACCESS =
            ThreadLocal.withInitial(NullableLongLongMap.AutoCloseableScalarAccess::new);

    /**
     * Per-element adapter for the {@link LongUnaryOperator} reverse-lookup contract, which is per-element by design.
     * Deliberately private so batch-capable callers use the chunked {@link NullableLongLongMap#get} directly. The
     * cursor is bound for the one read and released: a thread-local cursor outlives every sorted table the thread
     * touches, and must not keep the last one's map reachable.
     */
    private static long getSingle(final NullableLongLongMap map, final long key) {
        try (final NullableLongLongMap.AutoCloseableScalarAccess scalarAccess = REVERSE_LOOKUP_SCALAR_ACCESS.get()) {
            scalarAccess.reset(map);
            return scalarAccess.get(key);
        }
    }
}
