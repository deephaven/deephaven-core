//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.base.log.LogOutput;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.exceptions.TableAlreadyFailedException;
import io.deephaven.engine.primitive.iterator.CloseableIterator;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.rowset.TrackingRowSet;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.DataIndexOptions;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableUpdateListener;
import io.deephaven.engine.table.WouldMatchPair;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.impl.FailureRecordingListener;
import io.deephaven.engine.table.impl.ForcedParallelWhere;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.table.impl.dataindex.AbstractDataIndex;
import io.deephaven.engine.table.impl.dataindex.DataIndexUtils;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.table.impl.sources.IntegerArraySource;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.sources.IntTestSource;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.updategraph.LogicalClock;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.updategraph.NotificationQueue;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableArray;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;

import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.booleanCol;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests for the lock-free {@link DynamicWhereFilter}: how it snapshots against a set that may change underneath it, and
 * how its shared set listener fans changes and failures out to every result.
 * <p>
 * The race tests park a table operation at a known point on a worker thread (a {@link Gate} inside a column source or a
 * table's listener registration), drive the update graph from the test thread while the operation is parked, and then
 * let the operation continue. The update graph is a {@link ControlledUpdateGraph}, so the set table's listener runs
 * only when the test flushes it.
 */
@Category(OutOfBandTest.class)
public class TestDynamicWhereFilter {

    private static final long TIMEOUT_SECONDS = 10;

    /** A second key column, for a filter that an index on {@link #KEY} covers only in part. */
    private static final String OTHER = "W";

    /** The rows of {@link #indexedSource()}. */
    private static final int INDEXED_SIZE = 40;

    /** The set key column on both the source and the set table. */
    private static final String KEY = "Z";

    /**
     * The {@link RowSet} column name every {@link AbstractDataIndex} uses; asserted against the index in
     * {@link #setUp}.
     */
    private static final String ROW_SET_COLUMN = "dh_row_set";

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    private ControlledUpdateGraph updateGraph;
    private ExecutorService pool;

    @Before
    public void setUp() {
        updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final ExecutionContext executionContext = ExecutionContext.getContext();
        final ThreadFactory threadFactory = runnable -> {
            final Thread thread = new Thread(() -> {
                try (final SafeCloseable ignored = executionContext.open()) {
                    runnable.run();
                }
            });
            thread.setDaemon(true);
            return thread;
        };
        pool = Executors.newFixedThreadPool(2, threadFactory);
    }

    @After
    public void tearDown() {
        pool.shutdownNow();
    }

    private static MatchPair[] pairs() {
        return MatchPairFactory.getExpressions(KEY);
    }

    /**
     * Finish the unit test cycle if a test failed part way through one, so that the failure is reported against this
     * test rather than the next.
     */
    private void endCycleIfOpen() {
        if (updateGraph.clock().currentState() != LogicalClock.State.Updating) {
            return;
        }
        try {
            if (!updateGraph.satisfied(updateGraph.clock().currentStep())) {
                updateGraph.markSourcesRefreshedForUnitTests();
            }
            updateGraph.completeCycleForUnitTests();
        } catch (RuntimeException e) {
            // Cleanup only; a failure here must not hide the test's own failure.
            System.err.println("Ignoring failure while ending the unit test cycle: " + e);
        }
    }

    // region Test scaffolding

    /**
     * A one-shot gate. The first {@link #passThrough()} after {@link #arm()} reports that it was reached and blocks
     * until {@link #release()}; every other call is a no-op, so retries and later reads are never blocked.
     */
    private static final class Gate {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void arm() {
            armed.set(true);
        }

        void passThrough() {
            if (!armed.compareAndSet(true, false)) {
                return;
            }
            reached.countDown();
            try {
                if (!released.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Gate was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while parked at gate", e);
            }
        }

        boolean awaitReached(final long millis) throws InterruptedException {
            return reached.await(millis, TimeUnit.MILLISECONDS);
        }

        void release() {
            released.countDown();
        }
    }

    /**
     * An int column whose chunk reads pass through a {@link Gate}, and are counted. This is the filter's key column on
     * the source table, so it parks a {@code where} or {@code wouldMatch} exactly between the filter's
     * {@link SharedSetKernel#beginRead()} and its first look at the kernel.
     */
    private static final class GatedIntegerArraySource extends IntegerArraySource {
        private final Gate gate;
        final AtomicInteger chunkReads = new AtomicInteger();

        GatedIntegerArraySource(final Gate gate) {
            this.gate = gate;
        }

        @Override
        public Chunk<Values> getChunk(@NotNull final GetContext context, @NotNull final RowSequence rowSequence) {
            gate.passThrough();
            chunkReads.incrementAndGet();
            return super.getChunk(context, rowSequence);
        }

        @Override
        public Chunk<? extends Values> getPrevChunk(@NotNull final GetContext context,
                @NotNull final RowSequence rowSequence) {
            gate.passThrough();
            chunkReads.incrementAndGet();
            return super.getPrevChunk(context, rowSequence);
        }
    }

    /** Add one row to a refreshing table built by {@link #sourceTable}, recording previous values as a tick would. */
    private static void addSourceRow(final QueryTable source, final GatedIntegerArraySource key, final long rowKey,
            final int value) {
        key.ensureCapacity(rowKey + 1, false);
        key.set(rowKey, value);
        source.getRowSet().writableCast().insert(rowKey);
    }

    private static QueryTable sourceTable(final GatedIntegerArraySource key, final boolean refreshing,
            final int... values) {
        key.ensureCapacity(values.length, false);
        for (int ii = 0; ii < values.length; ++ii) {
            key.set(ii, values[ii]);
        }
        final TrackingRowSet rowSet = RowSetFactory.flat(values.length).toTracking();
        final QueryTable table = new QueryTable(rowSet, Map.of(KEY, key));
        if (refreshing) {
            table.setRefreshing(true);
            key.startTrackingPrevValues();
        }
        return table;
    }

    /**
     * A refreshing table whose {@link #addUpdateListener(TableUpdateListener)} passes through a {@link Gate} after the
     * listener is subscribed. Used as a data index table so that the {@link SharedSetKernel} installs its set listener
     * here, parking the kernel's snapshot attempt after the listener is subscribed and before the attempt is judged.
     */
    private static final class GatedListenerTable extends QueryTable {
        private final Gate gate;

        GatedListenerTable(
                @NotNull final TrackingRowSet rowSet,
                @NotNull final Map<String, ? extends ColumnSource<?>> columns,
                @NotNull final Gate gate) {
            super(rowSet, columns);
            this.gate = gate;
            setRefreshing(true);
        }

        @Override
        public void addUpdateListener(@NotNull final TableUpdateListener listener) {
            super.addUpdateListener(listener);
            gate.passThrough();
        }
    }

    /**
     * A data index over {@code setTable}'s key column whose index table is supplied by the test. The set side of a
     * {@link DynamicWhereFilter} only ever reads the index table, so no row key lookup is needed.
     */
    private static final class TestSetIndex extends AbstractDataIndex {
        private final ColumnSource<?> indexedColumn;
        private final QueryTable indexTable;
        /** The options of every index table request. */
        final List<DataIndexOptions> requests = new CopyOnWriteArrayList<>();

        TestSetIndex(@NotNull final QueryTable setTable, @NotNull final QueryTable indexTable) {
            this.indexedColumn = setTable.getColumnSource(KEY);
            this.indexTable = indexTable;
            manage(indexTable);
        }

        @Override
        public boolean isValid() {
            return true;
        }

        @Override
        public @NotNull List<String> keyColumnNames() {
            return List.of(KEY);
        }

        @Override
        public @NotNull Map<ColumnSource<?>, String> keyColumnNamesByIndexedColumn() {
            return Map.of(indexedColumn, KEY);
        }

        @Override
        public boolean tableIsCached() {
            return true;
        }

        @Override
        public @NotNull Table table(final DataIndexOptions options) {
            requests.add(options);
            return indexTable;
        }

        @Override
        public @NotNull RowKeyLookup rowKeyLookup(final DataIndexOptions options) {
            throw new UnsupportedOperationException("Not used by the set side of a DynamicWhereFilter");
        }

        @Override
        public boolean isRefreshing() {
            return indexTable.isRefreshing();
        }
    }

    /**
     * Register a data index for {@code setTable}'s key column whose (refreshing) index table holds the single key
     * {@code 1} and whose listener registration passes through {@code gate}. A {@link DynamicWhereFilter} over
     * {@code setTable} then builds its {@link SharedSetKernel} from, and subscribes its set listener to, that table.
     */
    private static GatedListenerTable installGatedSetIndex(final QueryTable setTable, final Gate gate) {
        final QueryTable indexColumns = TstUtils.testRefreshingTable(i(0).toTracking(),
                intCol(KEY, 1), col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromKeys(0)));
        final GatedListenerTable indexTable =
                new GatedListenerTable(indexColumns.getRowSet(), indexColumns.getColumnSourceMap(), gate);
        final TestSetIndex index = new TestSetIndex(setTable, indexTable);
        assertEquals(ROW_SET_COLUMN, index.rowSetColumnName());
        DataIndexer.of(setTable.getRowSet()).addDataIndex(index);
        return indexTable;
    }

    /**
     * An int column whose chunk reads pass through a {@link Gate}, and which {@link TstUtils#addToTable} can write to.
     * This is the key column of a set index table, so it parks the set listener midway through a kernel mutation.
     */
    private static final class GatedIntTestSource extends IntTestSource {
        private final Gate gate;

        GatedIntTestSource(final Gate gate) {
            this.gate = gate;
        }

        @Override
        public Chunk<? extends Values> getChunk(
                @NotNull final GetContext context,
                @NotNull final RowSequence rowSequence) {
            gate.passThrough();
            return super.getChunk(context, rowSequence);
        }
    }

    /**
     * Register a data index for {@code setTable}'s key column, holding the single key {@code 1}, whose index table
     * reads that key column through {@code keyReadGate}. The {@link SharedSetKernel} builds its kernel from, and
     * subscribes its set listener to, that table, so an armed gate parks the set listener midway through a kernel
     * mutation.
     *
     * @return The index table, which the caller ticks to change the set
     */
    private static QueryTable registerSetIndex(final QueryTable setTable, final Gate keyReadGate) {
        final QueryTable rowSetColumnTable = TstUtils.testRefreshingTable(i(0).toTracking(),
                col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromKeys(0)));
        final GatedIntTestSource keySource = new GatedIntTestSource(keyReadGate);
        try (final RowSet initialKeyRows = RowSetFactory.fromKeys(0)) {
            keySource.add(initialKeyRows, intCol(KEY, 1).getChunk());
        }
        final Map<String, ColumnSource<?>> columns = new LinkedHashMap<>();
        columns.put(KEY, keySource);
        columns.put(ROW_SET_COLUMN, rowSetColumnTable.getColumnSource(ROW_SET_COLUMN));
        final QueryTable indexTable = new QueryTable(rowSetColumnTable.getRowSet(), columns);
        indexTable.setRefreshing(true);
        final TestSetIndex index = new TestSetIndex(setTable, indexTable);
        assertEquals(ROW_SET_COLUMN, index.rowSetColumnName());
        DataIndexer.of(setTable.getRowSet()).addDataIndex(index);
        return indexTable;
    }

    /**
     * A {@link DynamicWhereFilter} that passes through a {@link Gate} once it has been given its recompute listener.
     * That parks a lock-free {@code where} between the moment a set change can reach its result and the moment that
     * result has a {@code WhereListener} to notify.
     */
    private static final class GateAfterRecomputeListenerFilter extends DynamicWhereFilter {

        private final Gate gate;

        private GateAfterRecomputeListenerFilter(@NotNull final Table setTable, final Gate gate) {
            super(setTable, true, pairs());
            this.gate = gate;
        }

        @Override
        public void setRecomputeListener(final RecomputeListener listener) {
            super.setRecomputeListener(listener);
            gate.passThrough();
        }
    }

    /**
     * A {@link DynamicWhereFilter} that passes through a {@link Gate} when a snapshot attempt asks when the set last
     * changed. An attempt asks twice: as it begins, to record what its commit must find unchanged, and at its
     * completion check. Arm the gate once the attempt has begun its read and it parks the attempt at that check, after
     * its result has a {@code WhereListener} and before the attempt is judged, subscribed and, if rejected, released.
     */
    private static final class GateInCompletionCheckFilter extends DynamicWhereFilter {

        private final Gate gate;

        private GateInCompletionCheckFilter(@NotNull final Table setTable, final Gate gate) {
            super(setTable, true, pairs());
            this.gate = gate;
        }

        @Override
        public long lastStateChangeStep() {
            gate.passThrough();
            return super.lastStateChangeStep();
        }
    }

    /**
     * A {@link DynamicWhereFilter} that passes through a {@link Gate} as its snapshot attempt commits, just before that
     * attempt subscribes to the set. The attempt's verdict is already given by then, so a set change or failure made
     * while it is parked is one the verdict did not see, and the subscription is all that can still refuse it.
     */
    private static final class GateBeforeSubscribeFilter extends DynamicWhereFilter {

        private final Gate gate;

        private GateBeforeSubscribeFilter(@NotNull final Table setTable, final Gate gate) {
            super(setTable, true, pairs());
            this.gate = gate;
        }

        @Override
        public boolean subscribe(final long requiredLastStateChangeStep) {
            gate.passThrough();
            return super.subscribe(requiredLastStateChangeStep);
        }
    }

    /**
     * A {@link DynamicWhereFilter} that passes through a {@link Gate} once its snapshot attempt has subscribed to the
     * set, and before that attempt subscribes its result to the source. It is the one window in which a set change can
     * reach a result whose attempt is still going to be rejected.
     */
    private static final class GateAfterSubscribeFilter extends DynamicWhereFilter {

        private final Gate gate;
        /** The result of the first attempt, which is the one these tests reject. */
        private volatile QueryTable firstResult;

        private GateAfterSubscribeFilter(@NotNull final Table setTable, final Gate gate) {
            super(setTable, true, pairs());
            this.gate = gate;
        }

        @Override
        public void setRecomputeListener(final RecomputeListener listener) {
            super.setRecomputeListener(listener);
            if (firstResult == null) {
                firstResult = listener.getTable();
            }
        }

        @Override
        public boolean subscribe(final long requiredLastStateChangeStep) {
            final boolean subscribed = super.subscribe(requiredLastStateChangeStep);
            gate.passThrough();
            return subscribed;
        }
    }

    /**
     * A {@link DynamicWhereFilter} that passes through a {@link Gate} once a snapshot attempt has asked whether the set
     * is satisfied and been told it is not. Arm the gate before the attempt begins, and it parks the attempt after it
     * has recorded when the set last changed and found that it must wait for the set listener, and before it waits.
     */
    private static final class GateWhenUnsatisfiedFilter extends DynamicWhereFilter {

        private final Gate gate;

        private GateWhenUnsatisfiedFilter(@NotNull final Table setTable, final Gate gate) {
            super(setTable, true, pairs());
            this.gate = gate;
        }

        @Override
        public boolean satisfied(final long step) {
            final boolean satisfied = super.satisfied(step);
            if (!satisfied) {
                gate.passThrough();
            }
            return satisfied;
        }
    }

    /**
     * A full data index over a source table's key column whose row key lookup passes through a {@link Gate}, parking a
     * {@code where} inside {@link DynamicWhereFilter}'s index filtering rather than its linear filtering.
     */
    private static final class GatedSourceIndex extends AbstractDataIndex {

        private final ColumnSource<?> indexedColumn;
        private final QueryTable indexTable;
        private final Map<Object, Long> indexRowKeyByKey;
        private final Gate gate;
        final AtomicInteger lookups = new AtomicInteger();
        /** The options of every index table and row key lookup request. */
        final List<DataIndexOptions> requests = new CopyOnWriteArrayList<>();

        private GatedSourceIndex(
                @NotNull final QueryTable sourceTable,
                @NotNull final QueryTable indexTable,
                @NotNull final Map<Object, Long> indexRowKeyByKey,
                @NotNull final Gate gate) {
            this.indexedColumn = sourceTable.getColumnSource(KEY);
            this.indexTable = indexTable;
            this.indexRowKeyByKey = indexRowKeyByKey;
            this.gate = gate;
        }

        @Override
        public boolean isValid() {
            return true;
        }

        @Override
        public @NotNull List<String> keyColumnNames() {
            return List.of(KEY);
        }

        @Override
        public @NotNull Map<ColumnSource<?>, String> keyColumnNamesByIndexedColumn() {
            return Map.of(indexedColumn, KEY);
        }

        @Override
        public boolean tableIsCached() {
            return true;
        }

        @Override
        public @NotNull Table table(final DataIndexOptions options) {
            requests.add(options);
            return indexTable;
        }

        @Override
        public @NotNull RowKeyLookup rowKeyLookup(final DataIndexOptions options) {
            requests.add(options);
            return new RowKeyLookup() {
                @Override
                public long apply(@Nullable final Object key, final boolean usePrev) {
                    gate.passThrough();
                    lookups.incrementAndGet();
                    final Long indexRowKey = indexRowKeyByKey.get(key);
                    return indexRowKey == null ? RowSequence.NULL_ROW_KEY : indexRowKey;
                }

                @Override
                public void apply(
                        @NotNull final Chunk<? extends Values>[] keyChunks,
                        @NotNull final WritableLongChunk<RowKeys> rowKeys,
                        final boolean usePrev) {
                    DataIndexUtils.lookupRowKeysBoxed(this, keyChunks, rowKeys, usePrev);
                }
            };
        }

        @Override
        public boolean isRefreshing() {
            return false;
        }
    }

    /**
     * A source table with the same number of rows for each of the keys {@code 1} and {@code 2}, with a
     * {@link GatedSourceIndex} over its key column. The rows per key are deliberately more than
     * {@code 1 / QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD}, so that {@link DynamicWhereFilter} filters through the
     * index rather than linearly.
     */
    private static QueryTable indexedSourceTable(final GatedSourceIndex[] indexOut, final Gate lookupGate) {
        final int rowsPerKey = (int) Math.ceil(1 / QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD) + 1;
        final int[] values = new int[2 * rowsPerKey];
        for (int ii = 0; ii < values.length; ++ii) {
            values[ii] = ii < rowsPerKey ? 1 : 2;
        }
        final QueryTable source = sourceTable(new GatedIntegerArraySource(new Gate()), true, values);
        final QueryTable indexTable = TstUtils.testTable(i(0, 1).toTracking(), intCol(KEY, 1, 2),
                col(ROW_SET_COLUMN,
                        (RowSet) RowSetFactory.fromRange(0, rowsPerKey - 1),
                        (RowSet) RowSetFactory.fromRange(rowsPerKey, 2L * rowsPerKey - 1)));
        assertTrue("the source must be large enough relative to its index for the index path to be taken",
                source.size() > indexTable.size() / QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD);
        final GatedSourceIndex index =
                new GatedSourceIndex(source, indexTable, Map.of(1, 0L, 2, 1L), lookupGate);
        assertEquals(ROW_SET_COLUMN, index.rowSetColumnName());
        DataIndexer.of(source.getRowSet()).addDataIndex(index);
        indexOut[0] = index;
        return source;
    }

    /**
     * Construct a {@link DynamicWhereFilter} over {@code setTable} on a worker thread, mid-cycle and lock-free, and
     * fail its first {@link SharedSetKernel} snapshot attempt by ticking the index table after the attempt has
     * subscribed its set listener. The attempt's listener therefore has a notification queued when it is discarded, and
     * the retry commits against current values without any notification of its own.
     *
     * @return The filter, whose committed set is {@code {1, 2}}
     */
    private DynamicWhereFilter buildFilterWithDiscardedListener(
            final QueryTable setTable,
            final GatedListenerTable indexTable,
            final Gate listenerGate) throws Exception {
        listenerGate.arm();
        final Future<DynamicWhereFilter> filterFuture =
                pool.submit(() -> new DynamicWhereFilter(setTable, true, pairs()));
        assertTrue("first kernel snapshot attempt subscribed its listener",
                listenerGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

        // The attempt used previous values and has just subscribed. Tick the index table: the attempt must now fail,
        // and the notification for this tick is queued for the listener it leaves behind.
        TstUtils.addToTable(indexTable, i(1), intCol(KEY, 2), col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromKeys(1)));
        indexTable.notifyListeners(i(1), i(), i());
        listenerGate.release();

        return filterFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    // endregion

    /**
     * A set listener left behind by a discarded {@link SharedSetKernel} snapshot attempt is superseded by the retry's
     * listener. When a notification queued for the superseded listener runs, it leaves the shared state alone: the
     * committed kernel's generation does not move, and no state change is reported for the step.
     */
    @Test
    public void testDiscardedSetListenerLeavesSharedStateAlone() throws Exception {
        final Gate listenerGate = new Gate();
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final GatedListenerTable indexTable = installGatedSetIndex(setTable, listenerGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            final DynamicWhereFilter filter = buildFilterWithDiscardedListener(setTable, indexTable, listenerGate);
            final SharedSetKernel shared = filter.sharedSet();

            // The committed kernel was built from current values, after the tick, and nothing has changed it.
            assertNotEquals(step, filter.lastStateChangeStep());
            final long generation = shared.beginRead();

            // The only queued notification belongs to the discarded attempt's listener. Let it run.
            updateGraph.markSourcesRefreshedForUnitTests();
            assertTrue(updateGraph.flushOneNotificationForUnitTests());

            assertNotEquals("a discarded attempt's listener must not report a state change for the committed kernel",
                    step, filter.lastStateChangeStep());
            assertEquals("a discarded attempt's listener must not move the committed kernel's generation",
                    generation, shared.beginRead());
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} that reads the committed kernel with current values while a superseded listener's notification
     * runs completes successfully, with the result the committed set implies.
     */
    @Test
    public void testDiscardedSetListenerDoesNotFailConcurrentWhere() throws Exception {
        final Gate listenerGate = new Gate();
        final Gate sourceGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final GatedListenerTable indexTable = installGatedSetIndex(setTable, listenerGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            final DynamicWhereFilter filter = buildFilterWithDiscardedListener(setTable, indexTable, listenerGate);

            // The source is a quiet root and the index table has ticked, so the where below uses current values.
            updateGraph.markSourcesRefreshedForUnitTests();
            assertTrue(source.satisfied(step));
            assertTrue(filter.satisfied(step));

            sourceGate.arm();
            final Future<Table> whereFuture = pool.submit(() -> source.where(filter));
            assertTrue("where began reading the kernel",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            // Run the discarded attempt's listener underneath the where, then let the where finish its read.
            updateGraph.flushOneNotificationForUnitTests();
            sourceGate.release();

            final Table result;
            try {
                result = whereFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError("where failed although the committed set never changed: " + e.getCause(),
                        e.getCause());
            }
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
            updateGraph.completeCycleForUnitTests();
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * Runs {@code operation} on a static table concurrently with a set change on the same step, arranging for the set
     * listener to run underneath the operation's kernel read when the operation gets there first. A static source with
     * an unsatisfied set filter is the "nothing satisfied" case: the operation reads the set as it stands rather than
     * waiting, the aware check rejects the read if the set moved underneath it, and the retry reads current values. The
     * result must reflect the set as of the step either way.
     */
    private void assertStaticOperationSurvivesSetTick(
            final BiFunction<QueryTable, DynamicWhereFilter, Table> operation,
            final Table expected) throws Exception {
        final Gate sourceGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, false, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            sourceGate.arm();
            final Future<Table> resultFuture = pool.submit(() -> operation.apply(source, filter));

            // Change the set on this step. The set listener has not run yet.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();

            if (sourceGate.awaitReached(1_000)) {
                // The operation reached the kernel before the set listener ran. Run the listener under it, so the
                // aware check must reject this attempt and the retry must read the changed set.
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }
            } else {
                // The operation has not reached the kernel yet. Run the set listener first, then let it get there; it
                // then finds every dependency satisfied and reads current values.
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }
                while (!sourceGate.awaitReached(10)) {
                    updateGraph.flushOneNotificationForUnitTests();
                }
            }
            sourceGate.release();

            final Table result;
            try {
                result = resultFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError("operation on a static table failed when its set ticked: " + e.getCause(),
                        e.getCause());
            }
            updateGraph.completeCycleForUnitTests();
            assertTableEquals(expected, result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * {@code where} on a static table with a {@link DynamicWhereFilter} over a refreshing set: see
     * {@link #assertStaticOperationSurvivesSetTick}.
     */
    @Test
    public void testStaticWhereIsProtectedFromRefreshingSet() throws Exception {
        assertStaticOperationSurvivesSetTick(
                (source, filter) -> source.where(filter),
                newTable(intCol(KEY, 1, 2)));
    }

    /**
     * {@code wouldMatch} on a static table initializes under the same snapshot control as {@code where} when a filter
     * has refreshing dependencies: see {@link #assertStaticOperationSurvivesSetTick}.
     */
    @Test
    public void testStaticWouldMatchIsProtectedFromRefreshingSet() throws Exception {
        assertStaticOperationSurvivesSetTick(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)),
                newTable(intCol(KEY, 1, 2, 3), booleanCol("M", true, true, false)));
    }

    /**
     * A kernel read made on behalf of a concurrent snapshot attempt abandons that attempt with
     * {@link ConstructSnapshot.SnapshotInconsistentException}, whichever thread performs the read: the attempt's own
     * thread, or an operation initializer thread running a parallel {@code where} for it.
     */
    @Test
    public void testKernelReadOnWorkerThreadAbandonsAttemptCleanly() throws Exception {
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());
        final SharedSetKernel shared = filter.sharedSet();
        // Any value other than the current generation stands for "the set moved since this read began".
        final long staleGeneration = shared.beginRead() - 2;

        final MutableObject<Throwable> onCaller = new MutableObject<>();
        final MutableObject<Throwable> onWorker = new MutableObject<>();
        ConstructSnapshot.callDataSnapshotFunction("TestDynamicWhereFilter",
                ConstructSnapshot.makeSnapshotControl(false, true, setTable),
                (usePrev, beforeClockValue) -> {
                    try {
                        shared.failIfChangedSince(staleGeneration);
                    } catch (Throwable t) {
                        onCaller.setValue(t);
                    }
                    final Future<?> workerRead = ExecutionContext.getContext().getOperationInitializer()
                            .submit(() -> shared.failIfChangedSince(staleGeneration));
                    try {
                        workerRead.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    } catch (ExecutionException e) {
                        onWorker.setValue(e.getCause());
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    return true;
                });

        assertTrue("on the attempt's own thread: " + onCaller.getValue(),
                onCaller.getValue() instanceof ConstructSnapshot.SnapshotInconsistentException);
        assertTrue("on an operation initializer thread: " + onWorker.getValue(),
                onWorker.getValue() instanceof ConstructSnapshot.SnapshotInconsistentException);
    }

    /**
     * A set change that lands while an attempt that will be rejected is still running reaches nothing: that attempt
     * subscribes to its set only when it commits, which it never does. The rejected attempt's read and the retry's read
     * are the only reads the source sees.
     */
    @Test
    public void testDiscardedWhereAttemptIsNotRefilteredBySetChange() throws Exception {
        final Gate sourceGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt uses previous values.
            sourceGate.arm();
            final Future<Table> whereFuture = pool.submit(() -> source.where(filter));
            assertTrue("where began its previous-values read",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            // Tick the source under it. The read stays consistent, so the attempt builds its result table and
            // WhereListener, registers the filter against that result, and is only then rejected.
            addSourceRow(source, sourceKey, 3, 4);
            source.notifyListeners(i(3), i(), i());
            sourceGate.release();

            // The retry cannot proceed until the set listener has run for this step. Change the set first, so the
            // listener's recompute request lands while the filter still points at the discarded result.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }

            // Let the retry finish; it may be parked on a wait notification that only a flush can satisfy.
            final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!whereFuture.isDone()) {
                if (System.nanoTime() > deadlineNanos) {
                    fail("where did not complete after its dependencies were satisfied");
                }
                if (!updateGraph.flushOneNotificationForUnitTests()) {
                    // noinspection BusyWait
                    Thread.sleep(1);
                }
            }
            final Table result = whereFuture.get();

            // Anything still queued, including a wake-up for the discarded attempt, runs here.
            updateGraph.completeCycleForUnitTests();

            assertEquals("only the discarded attempt and the retry may read the source; a refilter of the discarded"
                    + " attempt's result is a third read", 2, sourceKey.chunkReads.get());
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * The same guarantee at the latest moment a rejected attempt can reach: parked at its completion check, with its
     * result and where listener built and nothing released yet. It has still not subscribed to its set, so a set change
     * made there reaches nothing, and only the rejected attempt's read and the retry's read reach the source.
     */
    @Test
    public void testSetChangeBeforeDiscardedAttemptIsReleasedDoesNotRefilterIt() throws Exception {
        final Gate sourceGate = new Gate();
        final Gate verdictGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new GateInCompletionCheckFilter(setTable, verdictGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            sourceGate.arm();
            final Future<Table> whereFuture = pool.submit(() -> source.where(filter));
            assertTrue("where began its previous-values read",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            // Tick the source under the read so the attempt will be rejected, then park it at its completion check:
            // its result and where listener exist, and nothing has been released yet.
            verdictGate.arm();
            addSourceRow(source, sourceKey, 3, 4);
            source.notifyListeners(i(3), i(), i());
            sourceGate.release();
            assertTrue("attempt reached its completion check",
                    verdictGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            // Change the set now. The set listener finds the doomed result alive and queues a recompute for it.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }

            // Let the attempt be judged, rejected and released; the retry then reads current values.
            verdictGate.release();
            final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!whereFuture.isDone()) {
                if (System.nanoTime() > deadlineNanos) {
                    fail("where did not complete after its dependencies were satisfied");
                }
                if (!updateGraph.flushOneNotificationForUnitTests()) {
                    // noinspection BusyWait
                    Thread.sleep(1);
                }
            }
            final Table result = whereFuture.get();

            // The recompute queued for the released result runs here, and must not read the source.
            updateGraph.completeCycleForUnitTests();

            assertEquals("only the discarded attempt and the retry may read the source", 2,
                    sourceKey.chunkReads.get());
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} that reads previous values while its set ticks must be retried, because the set kernel keeps no
     * previous values for it to have read. This is what {@link NotificationAwareDependency} exists for, and the only
     * thing that rejects the attempt: the kernel read itself can complete before the mutation begins and still be
     * inconsistent with the previous-value source rows it was combined with.
     * <p>
     * The same interleaving delivers a recompute request to a result that has no where listener yet, which must be
     * dropped rather than fail on the update graph thread.
     */
    @Test
    public void testSetChangeDuringAPreviousValuesWhereForcesARetry() throws Exception {
        final Gate recomputeGate = new Gate();
        // Never armed; this source only counts reads, so that the retry can be asserted.
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(new Gate());
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final GateAfterRecomputeListenerFilter filter =
                new GateAfterRecomputeListenerFilter(setTable, recomputeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values.
            recomputeGate.arm();
            final Future<Table> whereFuture = pool.submit(() -> source.where(filter));
            assertTrue("where finished its previous-values read and registered its filter",
                    recomputeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            assertEquals("the attempt has read the source exactly once", 1, sourceKey.chunkReads.get());

            // Change the set while the attempt is parked. The filter is registered against a result that has no
            // where listener yet, so the recompute request this produces has nothing to notify.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            assertEquals("the set changed on this step", step, filter.lastStateChangeStep());

            recomputeGate.release();

            final Table result;
            try {
                result = whereFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError("where failed when its set ticked mid-attempt: " + e.getCause(),
                        e.getCause());
            }

            // The rejected attempt was retried against current values, so the result reflects the new set.
            assertEquals("the previous-values attempt must be rejected and retried", 2, sourceKey.chunkReads.get());
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
            updateGraph.completeCycleForUnitTests();
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A filter that looks up its source's data index reports the step on which the index began changing, which a
     * snapshot control that read previous values compares to its own step.
     */
    @Test
    public void testFilterReportsItsIndexChange() {
        final QueryTable source = indexedSource();
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        final DynamicWhereFilter filter = new DynamicWhereFilter(newTable(intCol(KEY, 3)), true, pairs());
        filter.beginOperation(source).close();

        updateGraph.startCycleForUnitTests(false);
        try {
            addIndexedRow(source, 3);
            final long step = updateGraph.clock().currentStep();
            assertTrue(filter.lastStateChangeStep() < step);
            flushIndexUpdate(index);
            assertEquals(step, filter.lastStateChangeStep());
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A filter of previous values looks up the index's rows until the index's update begins, and then abandons the
     * snapshot attempt rather than use lookups that no longer answer for previous values. Current values, once the
     * index is satisfied, are looked up again. A filter on more columns than the index covers looks up the index's rows
     * before filtering them, and abandons its attempt the same way.
     */
    @Test
    public void testPreviousValuesIndexLookupsAreAbandonedOnceTheIndexChanges() {
        checkPreviousValuesIndexLookupsAbandoned(false);
        checkPreviousValuesIndexLookupsAbandoned(true);
    }

    /**
     * @param partial whether the filter also matches {@link #OTHER}, which the index on {@link #KEY} does not cover
     */
    private void checkPreviousValuesIndexLookupsAbandoned(final boolean partial) {
        final int[] keys = new int[INDEXED_SIZE];
        for (int ii = 0; ii < INDEXED_SIZE; ++ii) {
            keys[ii] = ii % 2 == 0 ? 3 : 5;
        }
        final QueryTable source = TstUtils.testRefreshingTable(RowSetFactory.flat(INDEXED_SIZE).toTracking(),
                keyColumns(intCol(KEY, keys), partial));
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        final DynamicWhereFilter filter =
                new DynamicWhereFilter(newTable(keyColumns(intCol(KEY, 3), partial)), true, keyPairs(partial));
        filter.beginOperation(source).close();

        updateGraph.startCycleForUnitTests(false);
        try (final RowSet prevRows = source.getRowSet().copyPrev()) {
            TstUtils.addToTable(source, i(INDEXED_SIZE), keyColumns(intCol(KEY, 3), partial));
            source.notifyListeners(i(INDEXED_SIZE), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            try (final RowSet matched = filter.filter(prevRows, prevRows, source, true);
                    final RowSet expected = evenRows(INDEXED_SIZE)) {
                assertEquals(expected, matched);
            }

            flushIndexUpdate(index);
            assertThrows(ConstructSnapshot.SnapshotInconsistentException.class,
                    () -> filter.filter(prevRows, prevRows, source, true));
            try (final RowSet currentRows = source.getRowSet().copy();
                    final RowSet matched = filter.filter(currentRows, currentRows, source, false);
                    final RowSet evens = evenRows(INDEXED_SIZE);
                    final RowSet expected = evens.union(i(INDEXED_SIZE))) {
                assertEquals(expected, matched);
            }
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A lookup that throws is reported as the failure it is while the index is unchanged, and abandons the snapshot
     * attempt once the index's update has begun, when the throw may come from a read the update tore; with a full index
     * and with a partial one.
     */
    @Test
    public void testIndexLookupThatThrowsIsAbandonedOnlyOnceTheIndexChanges() {
        checkThrowingIndexLookupAbandoned(false);
        checkThrowingIndexLookupAbandoned(true);
    }

    /**
     * @param partial whether the filter also matches {@link #OTHER}, which the index on {@link #KEY} does not cover
     */
    private void checkThrowingIndexLookupAbandoned(final boolean partial) {
        final ThrowingKey[] sourceKeys = new ThrowingKey[INDEXED_SIZE];
        for (int ii = 0; ii < INDEXED_SIZE; ++ii) {
            sourceKeys[ii] = new ThrowingKey(ii % 2 == 0 ? 3 : 5);
        }
        final QueryTable source = TstUtils.testRefreshingTable(RowSetFactory.flat(INDEXED_SIZE).toTracking(),
                keyColumns(col(KEY, sourceKeys), partial));
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        final ThrowingKey setKey = new ThrowingKey(3);
        final DynamicWhereFilter filter =
                new DynamicWhereFilter(newTable(keyColumns(col(KEY, setKey), partial)), true, keyPairs(partial));
        filter.beginOperation(source).close();

        updateGraph.startCycleForUnitTests(false);
        try (final RowSet prevRows = source.getRowSet().copyPrev()) {
            TstUtils.addToTable(source, i(INDEXED_SIZE), keyColumns(col(KEY, new ThrowingKey(3)), partial));
            source.notifyListeners(i(INDEXED_SIZE), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();

            setKey.throwOnHash = true;
            assertThrows(IllegalStateException.class, () -> filter.filter(prevRows, prevRows, source, true));

            setKey.throwOnHash = false;
            flushIndexUpdate(index);
            setKey.throwOnHash = true;
            assertThrows(ConstructSnapshot.SnapshotInconsistentException.class,
                    () -> filter.filter(prevRows, prevRows, source, true));
        } finally {
            setKey.throwOnHash = false;
            endCycleIfOpen();
        }
    }

    /**
     * A filter of current values whose index lookups a later cycle's update of the index overlaps abandons the snapshot
     * attempt, since the lookups may have read the later cycle's changes.
     */
    @Test
    public void testCurrentValuesIndexLookupsOverlappedByALaterCycleAreAbandoned() throws Exception {
        final BlockingKey[] sourceKeys = new BlockingKey[INDEXED_SIZE];
        for (int ii = 0; ii < INDEXED_SIZE; ++ii) {
            sourceKeys[ii] = new BlockingKey(ii % 2 == 0 ? 3 : 5);
        }
        final QueryTable source =
                TstUtils.testRefreshingTable(RowSetFactory.flat(INDEXED_SIZE).toTracking(), col(KEY, sourceKeys));
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        index.table();
        final BlockingKey setKey = new BlockingKey(3);
        final DynamicWhereFilter filter = new DynamicWhereFilter(newTable(col(KEY, setKey)), true, pairs());
        filter.beginOperation(source).close();

        try (final RowSet rows = source.getRowSet().copy()) {
            setKey.arm();
            final Future<WritableRowSet> filtered = pool.submit(() -> filter.filter(rows, rows, source, false));
            assertTrue(setKey.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            try {
                updateGraph.runWithinUnitTestCycle(() -> {
                    TstUtils.addToTable(source, i(INDEXED_SIZE), col(KEY, new BlockingKey(11)));
                    source.notifyListeners(i(INDEXED_SIZE), i(), i());
                });
            } finally {
                setKey.release.countDown();
            }
            final ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> filtered.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof ConstructSnapshot.SnapshotInconsistentException);
        }
    }

    /**
     * A where on an indexed source with a refreshing set commits once the index has changed on a later step than the
     * set ever has, since the filter's change step is then the index's, and follows the set's changes after.
     */
    @Test
    public void testWhereInRefreshingSetAfterTheIndexChanges() throws Exception {
        final QueryTable source = indexedSource();
        // built now, so that its aggregation follows the source's next cycle
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        index.table();
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 3));
        updateGraph.runWithinUnitTestCycle(() -> addIndexedRow(source, 3));
        assertEquals(updateGraph.clock().currentStep(), index.rowKeyLookup().lastStateChangeStep());

        final Table result = pool.submit(() -> source.whereIn(setTable, KEY)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        try (final RowSet evens = evenRows(INDEXED_SIZE);
                final RowSet expected = evens.union(i(INDEXED_SIZE))) {
            assertEquals(expected, result.getRowSet());
        }

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 5));
            setTable.notifyListeners(i(1), i(), i());
        });
        assertEquals(source.getRowSet(), result.getRowSet());
    }

    /**
     * {@code keys}, and when {@code partial}, a column of {@link #OTHER} that is 7 in every row, for a filter on
     * {@link #KEY} and {@link #OTHER} that an index on {@link #KEY} covers only in part.
     */
    private static ColumnHolder<?>[] keyColumns(final ColumnHolder<?> keys, final boolean partial) {
        if (!partial) {
            return new ColumnHolder<?>[] {keys};
        }
        final int[] others = new int[keys.size()];
        Arrays.fill(others, 7);
        return new ColumnHolder<?>[] {keys, intCol(OTHER, others)};
    }

    private static MatchPair[] keyPairs(final boolean partial) {
        return partial ? MatchPairFactory.getExpressions(KEY, OTHER) : pairs();
    }

    /**
     * A table that shares its source's rows and key column shares its index too. Once the index's aggregation begins
     * its update, and before the index table is satisfied, a where on that table would filter previous values, which
     * the index's lookup no longer answers for. Its concurrent attempts are abandoned and retried, and it then waits
     * for the update graph lock, filtering the cycle's current values once the cycle completes.
     */
    @Test
    public void testWhereInOnSharedIndexDuringIndexUpdate() throws Exception {
        final QueryTable source = indexedSource();
        final DataIndex index = DataIndexer.getOrCreateDataIndex(source, KEY);
        // like a view, but notified only when the test opens its gate, so that it is not satisfied in between
        final AtomicBoolean gateOpen = new AtomicBoolean();
        final QueryTable shared = source.withAdditionalColumns(Map.of());
        shared.addParentReference(source);
        shared.addParentReference(new NotificationQueue.Dependency() {
            @Override
            public boolean satisfied(final long step) {
                return gateOpen.get();
            }

            @Override
            public UpdateGraph getUpdateGraph() {
                return source.getUpdateGraph();
            }

            @Override
            public LogOutput append(final LogOutput logOutput) {
                return logOutput.append("gate");
            }
        });
        assertNotNull(DataIndexer.getDataIndex(shared, KEY));
        // built now, so that its aggregation follows the source's next cycle
        index.table();
        final Table set = newTable(intCol(KEY, 3, 11));

        updateGraph.startCycleForUnitTests(false);
        try {
            addIndexedRow(source, 11);
            final long step = updateGraph.clock().currentStep();
            // run the index's aggregation, which notifies the index table's own listener but leaves it unsatisfied, so
            // that nothing the where depends on is satisfied and it reads previous values
            final DataIndex.RowKeyLookup lookup = index.rowKeyLookup();
            while (lookup.lastStateChangeStep() < step) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            assertFalse(index.table().satisfied(step));
            assertFalse(shared.satisfied(step));

            final MutableObject<Thread> whereThread = new MutableObject<>();
            final CountDownLatch whereStarted = new CountDownLatch(1);
            final Future<Table> filtered = pool.submit(() -> {
                whereThread.setValue(Thread.currentThread());
                whereStarted.countDown();
                return shared.whereIn(set, KEY);
            });
            assertTrue(whereStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            // the cycle holds the update graph lock, which the where waits for once its concurrent attempts fail
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!waitingForReadWriteLock(whereThread.getValue())) {
                assertFalse("the where completed during the index's update", filtered.isDone());
                assertTrue("the where never waited for the update graph lock", System.nanoTime() < deadline);
                Thread.sleep(1);
            }

            gateOpen.set(true);
            shared.notifyListeners(i(INDEXED_SIZE), i(), i());
            updateGraph.completeCycleForUnitTests();
            final Table result = filtered.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            try (final RowSet evens = evenRows(INDEXED_SIZE);
                    final RowSet expected = evens.union(i(INDEXED_SIZE))) {
                assertEquals(expected, result.getRowSet());
            }

            // the result follows the next cycle
            updateGraph.runWithinUnitTestCycle(() -> {
                addIndexedRow(source, 3);
                shared.notifyListeners(i(INDEXED_SIZE + 1), i(), i());
            });
            try (final RowSet evens = evenRows(INDEXED_SIZE);
                    final RowSet expected = evens.union(i(INDEXED_SIZE, INDEXED_SIZE + 1))) {
                assertEquals(expected, result.getRowSet());
            }
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * Whether {@code thread} is parked on a {@link ReentrantReadWriteLock}, which is how a snapshot waits for the
     * update graph's lock.
     */
    private static boolean waitingForReadWriteLock(final Thread thread) {
        final Object blocker = LockSupport.getBlocker(thread);
        return thread.getState() == Thread.State.WAITING && blocker != null
                && blocker.getClass().getEnclosingClass() == ReentrantReadWriteLock.class;
    }

    /**
     * A refreshing source of {@link #INDEXED_SIZE} rows whose keys alternate between 3 and 5, enough rows per key that
     * a where uses its index.
     */
    private static QueryTable indexedSource() {
        final int[] keys = new int[INDEXED_SIZE];
        for (int ii = 0; ii < INDEXED_SIZE; ++ii) {
            keys[ii] = ii % 2 == 0 ? 3 : 5;
        }
        return TstUtils.testRefreshingTable(RowSetFactory.flat(INDEXED_SIZE).toTracking(), intCol(KEY, keys));
    }

    /**
     * Add a row with {@code key} after the last row of {@code source}, within the open cycle, and mark the sources
     * refreshed.
     */
    private void addIndexedRow(final QueryTable source, final int key) {
        final long rowKey = source.getRowSet().lastRowKey() + 1;
        TstUtils.addToTable(source, i(rowKey), intCol(KEY, key));
        source.notifyListeners(i(rowKey), i(), i());
        if (updateGraph.clock().currentState() == LogicalClock.State.Updating
                && !updateGraph.satisfied(updateGraph.clock().currentStep())) {
            updateGraph.markSourcesRefreshedForUnitTests();
        }
    }

    private static RowSet evenRows(final int size) {
        final RowSetBuilderSequential builder = RowSetFactory.builderSequential();
        for (int ii = 0; ii < size; ii += 2) {
            builder.appendKey(ii);
        }
        return builder.build();
    }

    /**
     * Run notifications until {@code index} has processed this cycle's update.
     */
    private void flushIndexUpdate(final DataIndex index) {
        final long step = updateGraph.clock().currentStep();
        while (!index.table().satisfied(step)) {
            assertTrue(updateGraph.flushOneNotificationForUnitTests());
        }
    }

    /**
     * A key whose hash, the first time it is computed after {@link #arm()}, signals {@link #entered} and waits for
     * {@link #release}.
     */
    private static final class BlockingKey {
        private final int value;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean armed = new AtomicBoolean();

        private BlockingKey(final int value) {
            this.value = value;
        }

        private void arm() {
            armed.set(true);
        }

        @Override
        public int hashCode() {
            if (armed.compareAndSet(true, false)) {
                entered.countDown();
                try {
                    if (!release.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                        throw new AssertionError("the test never released the lookup");
                    }
                } catch (final InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
            return Integer.hashCode(value);
        }

        @Override
        public boolean equals(final Object other) {
            return other instanceof BlockingKey && ((BlockingKey) other).value == value;
        }

        @Override
        public String toString() {
            return "BlockingKey(" + value + ")";
        }
    }

    /**
     * A key whose hash throws while {@link #throwOnHash} is set.
     */
    private static final class ThrowingKey {
        private final int value;
        private volatile boolean throwOnHash;

        private ThrowingKey(final int value) {
            this.value = value;
        }

        @Override
        public int hashCode() {
            if (throwOnHash) {
                throw new IllegalStateException("lookup failed");
            }
            return Integer.hashCode(value);
        }

        @Override
        public boolean equals(final Object other) {
            return other instanceof ThrowingKey && ((ThrowingKey) other).value == value;
        }

        @Override
        public String toString() {
            return "ThrowingKey(" + value + ")";
        }
    }

    /**
     * A reader that arrives while the set listener is midway through mutating the kernel abandons its attempt at once,
     * rather than reading a half-rewritten set. This is the window that the kernel's odd generation marks, and the only
     * one that {@link SharedSetKernel#beginRead()} can detect by itself.
     */
    @Test
    public void testKernelReadDuringASetMutationAbandonsTheAttempt() throws Exception {
        final Gate setReadGate = new Gate();
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, setReadGate);
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());
        final SharedSetKernel shared = filter.sharedSet();

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            TstUtils.addToTable(indexTable, i(1), intCol(KEY, 2),
                    col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromKeys(1)));
            indexTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();

            // Read the kernel from another thread once the set listener has parked between its two generation
            // increments, then let the listener finish.
            setReadGate.arm();
            final MutableObject<Throwable> readFailure = new MutableObject<>();
            final Future<?> readerFuture = pool.submit(() -> {
                try {
                    assertTrue("the set listener parked mid-mutation",
                            setReadGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
                    try {
                        shared.beginRead();
                    } catch (final Throwable t) {
                        readFailure.setValue(t);
                    }
                } finally {
                    setReadGate.release();
                }
                return null;
            });

            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            readerFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertTrue("a read begun during the mutation must abandon its attempt: " + readFailure.getValue(),
                    readFailure.getValue() instanceof ConstructSnapshot.SnapshotInconsistentException);

            // The mutation is complete, so the generation is even again and a read proceeds normally.
            shared.beginRead();
            updateGraph.completeCycleForUnitTests();
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A set change that arrives while a {@code where} is filtering through a data index abandons that attempt too. The
     * index paths build their result incrementally, so the abandoned attempt must close what it built rather than leak
     * it, and the retry must produce the answer the new set implies.
     */
    @Test
    public void testSetChangeDuringIndexFilteringAbandonsTheAttempt() throws Exception {
        final Gate lookupGate = new Gate();
        final GatedSourceIndex[] indexOut = new GatedSourceIndex[1];
        final QueryTable source = indexedSourceTable(indexOut, lookupGate);
        final GatedSourceIndex index = indexOut[0];
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values through the index.
            lookupGate.arm();
            final Future<Table> whereFuture = pool.submit(() -> source.where(filter));
            assertTrue("where began looking keys up in the index",
                    lookupGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            lookupGate.release();

            final Table result;
            try {
                result = whereFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                throw new AssertionError("where failed when its set ticked during index filtering: " + e.getCause(),
                        e.getCause());
            }

            assertTrue("the abandoned attempt and the retry must both look keys up", index.lookups.get() >= 2);
            assertEquals("every row matches the retried set", source.size(), result.size());
            updateGraph.completeCycleForUnitTests();
            assertTableEquals(source, result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * Filtering through a source index reads row sets only for the index rows whose keys are in the set, so every
     * request it makes of the index is for the partial table. A merged index would otherwise read and merge every key's
     * row sets from every location.
     */
    @Test
    public void testIndexFilteringRequestsOnlyThePartialIndexTable() {
        final GatedSourceIndex[] indexOut = new GatedSourceIndex[1];
        final QueryTable source = indexedSourceTable(indexOut, new Gate());
        final GatedSourceIndex index = indexOut[0];
        final QueryTable setTable = TstUtils.testTable(intCol(KEY, 1));

        final Table result = updateGraph.sharedLock().computeLocked(
                () -> source.where(new DynamicWhereFilter(setTable, true, pairs())));

        assertTrue("where filtered through the index", index.lookups.get() > 0);
        assertEquals("the rows of key 1, half of the source", source.size() / 2, result.size());
        assertFalse(index.requests.isEmpty());
        for (final DataIndexOptions options : index.requests) {
            assertTrue("requested the fully merged index table", options.operationUsesPartialTable());
        }
    }

    /**
     * The set is built from the key columns of the set table's index alone, so it asks only for the partial index
     * table. A merged index would otherwise read and merge every key's row sets from every location.
     */
    @Test
    public void testSetIndexRequestsOnlyThePartialIndexTable() {
        final QueryTable setTable = TstUtils.testTable(intCol(KEY, 1, 1, 2));
        final QueryTable indexTable = TstUtils.testTable(intCol(KEY, 1, 2),
                col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromRange(0, 1), (RowSet) RowSetFactory.fromKeys(2)));
        final TestSetIndex index = new TestSetIndex(setTable, indexTable);
        DataIndexer.of(setTable.getRowSet()).addDataIndex(index);
        final QueryTable source = TstUtils.testTable(intCol(KEY, 1, 2, 3, 1));

        final Table result = source.where(new DynamicWhereFilter(setTable, true, pairs()));

        assertEquals(3, result.size());
        assertFalse(index.requests.isEmpty());
        for (final DataIndexOptions options : index.requests) {
            assertTrue("requested the fully merged index table", options.operationUsesPartialTable());
        }
    }

    /**
     * A failure of the set table fails every result sharing that set, not just the first. One listener now maintains
     * the set for all of them, so a failure has to be fanned back out to each filter.
     */
    @Test
    public void testSetTableFailureReachesEverySharingResult() {
        final QueryTable source = sourceTable(new GatedIntegerArraySource(new Gate()), true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        final Table first = source.where(filter.copy());
        final Table second = source.where(filter.copy());
        assertEquals(2, filter.sharedSet().registeredFilterCount());
        assertFalse(first.isFailed());
        assertFalse(second.isFailed());

        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> indexTable.notifyListenersOnError(
                    new RuntimeException("set table failure"), null));
        }

        assertTrue("the first result must fail with its set", first.isFailed());
        assertTrue("the second result must fail with its set", second.isFailed());
    }

    /**
     * A modified set key is removed and re-added, and the results refilter accordingly. An update that leaves the keys
     * alone must instead report no state change at all, so that concurrent previous-value snapshots are not retried for
     * a kernel that did not move.
     */
    @Test
    public void testSetModifyRewritesKeysAndAnIrrelevantSetUpdateDoesNot() {
        final QueryTable source = sourceTable(new GatedIntegerArraySource(new Gate()), true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        final Table result = source.where(filter);
        assertTableEquals(newTable(intCol(KEY, 1)), result);

        // Modifying the key replaces it in the kernel: the old key's rows leave and the new key's arrive.
        final long[] modifyStep = new long[1];
        updateGraph.runWithinUnitTestCycle(() -> {
            modifyStep[0] = updateGraph.clock().currentStep();
            TstUtils.addToTable(indexTable, i(0), intCol(KEY, 3),
                    col(ROW_SET_COLUMN, (RowSet) RowSetFactory.fromKeys(0)));
            indexTable.notifyListeners(i(), i(), i(0));
        });
        assertEquals("a key change is a kernel change", modifyStep[0], filter.lastStateChangeStep());
        assertTableEquals(newTable(intCol(KEY, 3)), result);

        // An update that touches only the row set column leaves the keys alone.
        final long[] quietStep = new long[1];
        updateGraph.runWithinUnitTestCycle(() -> {
            quietStep[0] = updateGraph.clock().currentStep();
            indexTable.notifyListeners(new TableUpdateImpl(i(), i(), i(0), RowSetShiftData.EMPTY,
                    indexTable.newModifiedColumnSet(ROW_SET_COLUMN)));
        });
        assertNotEquals("a modify that leaves every key alone must not report a kernel change",
                quietStep[0], filter.lastStateChangeStep());
        assertTableEquals(newTable(intCol(KEY, 3)), result);
    }

    /**
     * {@code wouldMatch} on a refreshing table initializes from previous values when neither the table nor the filter
     * is satisfied yet, and the result still tracks both once the cycle finishes. This is the refreshing counterpart of
     * {@link #testStaticWouldMatchIsProtectedFromRefreshingSet()}: here the parent's previous row set is read too.
     */
    @Test
    public void testRefreshingWouldMatchInitializesFromPreviousValues() throws Exception {
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(new Gate());
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Neither the source nor the filter is satisfied, so the operation reads previous values.
            final Table result = pool.submit(() -> source.wouldMatch(new WouldMatchPair("M", filter)))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertTableEquals(newTable(intCol(KEY, 1, 2, 3), booleanCol("M", true, false, false)), result);

            // The result tracks the source from there, on the same cycle it was built in.
            addSourceRow(source, sourceKey, 3, 1);
            source.notifyListeners(i(3), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!result.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            updateGraph.completeCycleForUnitTests();

            assertTableEquals(newTable(intCol(KEY, 1, 2, 3, 1), booleanCol("M", true, false, false, true)), result);
        } finally {
            endCycleIfOpen();
        }
    }
    // region Attempts that cannot commit over the set they read (DH-23666)

    /** @return Whether {@code thrown}, or anything it was caused by, is an instance of {@code causeType} */
    private static boolean hasCause(final Throwable thrown, final Class<? extends Throwable> causeType) {
        for (Throwable current = thrown; current != null; current = current.getCause()) {
            if (causeType.isInstance(current)) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return false;
    }

    /**
     * Pump notifications until {@code future} completes, for an operation whose retry cannot proceed until the work
     * queued on this thread's update graph runs.
     */
    private void pumpUntilDone(@NotNull final Future<Table> future) {
        final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (!future.isDone()) {
            if (System.nanoTime() > deadlineNanos) {
                fail("the operation did not complete after its dependencies were satisfied");
            }
            if (!updateGraph.flushOneNotificationForUnitTests()) {
                try {
                    // noinspection BusyWait
                    Thread.sleep(1);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while pumping notifications", e);
                }
            }
        }
    }

    /**
     * Run {@code operation} with its attempt parked between its verdict and its subscription, change the set while it
     * is parked, and return the result the caller eventually receives.
     * <p>
     * The attempt read the old set, and would begin following the new one having missed the change, so its subscription
     * refuses it. The retry reads the changed set instead, which is what the result must reflect. While the attempt is
     * parked nothing is registered with the set at all, so the change has no result to reach.
     */
    private Table assertSetChangeBeforeSubscriptionRejectsTheAttempt(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate subscribeGate = new Gate();
        // Never armed; this source only counts reads, so that the retry can be asserted.
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(new Gate());
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new GateBeforeSubscribeFilter(setTable, subscribeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values.
            subscribeGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt reached its subscription",
                    subscribeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            assertEquals("the attempt has read the source exactly once", 1, sourceKey.chunkReads.get());
            assertEquals("an attempt that has not committed follows nothing", 0,
                    filter.sharedSet().registeredFilterCount());

            // Change the set while the attempt is parked: its verdict is already given, so only the subscription can
            // refuse it now.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }

            subscribeGate.release();
            pumpUntilDone(future);
            final Table result = future.get();

            assertEquals("the refused attempt was retried against the changed set", 2, sourceKey.chunkReads.get());
            assertEquals("the committed attempt is the one following the set", 1,
                    filter.sharedSet().registeredFilterCount());
            updateGraph.completeCycleForUnitTests();
            return result;
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} whose set changes between its verdict and its subscription is refused and retried, so the result
     * the caller receives already reflects the change rather than catching up to it later.
     */
    @Test
    public void testSetChangeBeforeSubscriptionRejectsTheWhereAttempt() throws Exception {
        final Table result = assertSetChangeBeforeSubscriptionRejectsTheAttempt(QueryTable::where);
        assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
    }

    /** The same guarantee for {@code wouldMatch}, which commits through the same snapshot control. */
    @Test
    public void testSetChangeBeforeSubscriptionRejectsTheWouldMatchAttempt() throws Exception {
        final Table result = assertSetChangeBeforeSubscriptionRejectsTheAttempt(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
        assertTableEquals(newTable(intCol(KEY, 1, 2, 3), booleanCol("M", true, true, false)), result);
    }

    /**
     * Run {@code operation} with its attempt parked between its verdict and its subscription, and fail the set while it
     * is parked.
     * <p>
     * No result over a dead set could ever follow it, so the subscription refuses outright rather than retrying, and
     * the caller is told by the operation throwing. Nothing is left registered with the set, and the caller never
     * receives a table.
     */
    private void assertSetFailureBeforeSubscriptionThrows(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate subscribeGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(new Gate());
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new GateBeforeSubscribeFilter(setTable, subscribeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            subscribeGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt reached its subscription",
                    subscribeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            final RuntimeException setError = new RuntimeException("set table failure");
            try (final SafeCloseable ignored = base.new ErrorExpectation()) {
                indexTable.notifyListenersOnError(setError, null);
                updateGraph.markSourcesRefreshedForUnitTests();
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }
            }

            subscribeGate.release();
            pumpUntilDone(future);

            final ExecutionException failure = assertThrows(ExecutionException.class, future::get);
            assertTrue("the operation must fail because its set failed: " + failure.getCause(),
                    hasCause(failure, TableAlreadyFailedException.class));
            assertEquals("an operation that could not be built follows nothing", 0,
                    filter.sharedSet().registeredFilterCount());
            updateGraph.completeCycleForUnitTests();

            for (final Throwable reported : base.getUpdateErrors()) {
                assertSame("only the set's own failure may be reported", setError, reported);
            }
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} whose set fails between its verdict and its subscription throws, rather than handing back a table
     * that can never follow its set.
     */
    @Test
    public void testSetFailureBeforeSubscriptionFailsTheWhere() throws Exception {
        assertSetFailureBeforeSubscriptionThrows(QueryTable::where);
    }

    /** The same guarantee for {@code wouldMatch}. */
    @Test
    public void testSetFailureBeforeSubscriptionFailsTheWouldMatch() throws Exception {
        assertSetFailureBeforeSubscriptionThrows(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
    }

    /**
     * A filter whose set has already failed cannot be used to build anything: {@code where} and {@code wouldMatch} over
     * it throw, exactly as listening to the failed set directly would, rather than returning a refreshing table that
     * can never again follow its set.
     */
    @Test
    public void testOperationsOnAFilterWhoseSetHasFailedThrow() {
        final QueryTable source = sourceTable(new GatedIntegerArraySource(new Gate()), true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> indexTable.notifyListenersOnError(
                    new RuntimeException("set table failure"), null));
        }

        assertThrows(TableAlreadyFailedException.class, () -> source.where(filter));
        assertThrows(TableAlreadyFailedException.class,
                () -> source.wouldMatch(new WouldMatchPair("M", filter.copy())));
        assertEquals("a filter that could not be used must not follow its set",
                0, filter.sharedSet().registeredFilterCount());
    }

    /**
     * Run {@code operation} to completion on an open cycle with nothing ticking, so that its attempt commits and hands
     * out a result, and then fail the set on that same step. The attempt is over and the filter is following its set,
     * so it is the handed-out result the failure must reach. That result carries the step of the previous values it
     * read, so it can be failed at once, exactly once.
     * <p>
     * There is no current-values counterpart: an attempt reads current values only once the set listener is satisfied
     * for the step, after which the set can neither change nor fail on it.
     */
    private void assertSetFailureAfterCommitFailsResultAtOnce(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation,
            @NotNull final Table expected) throws Exception {
        final QueryTable source = sourceTable(new GatedIntegerArraySource(new Gate()), true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            final Table result =
                    pool.submit(() -> operation.apply(source, filter)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals("the result carries the step of the previous values it read", step - 1,
                    ((QueryTable) result).getLastNotificationStep());
            assertTableEquals(expected, result);
            final FailureRecordingListener failures = new FailureRecordingListener(result);

            final RuntimeException setError = new RuntimeException("set table failure");
            try (final SafeCloseable ignored = base.new ErrorExpectation()) {
                indexTable.notifyListenersOnError(setError, null);
                updateGraph.markSourcesRefreshedForUnitTests();
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }
                // noinspection StatementWithEmptyBody
                while (updateGraph.flushOneNotificationForUnitTests()) {
                }
            }

            assertTrue("a result carrying an earlier step fails on this one", result.isFailed());
            failures.assertFailedOnceWith(setError);
            for (final Throwable reported : base.getUpdateErrors()) {
                assertSame("only the set's own failure may be reported", setError, reported);
            }
            updateGraph.completeCycleForUnitTests();
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A set failure that lands on a committed {@code where} result's own creating step fails that result then and
     * there, exactly once and with the set's own error.
     */
    @Test
    public void testSetFailureAfterCommitFailsTheWhereResultAtOnce() throws Exception {
        assertSetFailureAfterCommitFailsResultAtOnce(QueryTable::where, newTable(intCol(KEY, 1)));
    }

    /** The same guarantee for {@code wouldMatch}. */
    @Test
    public void testSetFailureAfterCommitFailsTheWouldMatchResultAtOnce() throws Exception {
        assertSetFailureAfterCommitFailsResultAtOnce(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)),
                newTable(intCol(KEY, 1, 2, 3), booleanCol("M", true, false, false)));
    }

    /**
     * Run {@code operation} with its attempt parked between subscribing to its set and subscribing its result to the
     * source, tick the source so that second subscription is refused, and change the set while it is parked.
     * <p>
     * This is the one window in which a set change reaches a result whose attempt is still going to be rejected. This
     * test holds the recompute it queues until that attempt has been released, and it must then do nothing: refiltering
     * would read the source for a table nobody holds, and, for {@code wouldMatch}, a listener that read the operation's
     * fields rather than its own attempt's would act on the retried result instead. (A recompute that runs before the
     * release refilters a table that is about to be released, which wastes work but harms nothing; it is not what this
     * test pins.)
     */
    private Table assertRecomputeForARejectedAttemptDoesNothing(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate sourceGate = new Gate();
        final Gate subscribeGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new GateAfterSubscribeFilter(setTable, subscribeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values.
            subscribeGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt subscribed to its set",
                    subscribeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            assertEquals("the attempt is following its set", 1, filter.sharedSet().registeredFilterCount());

            // Tick the source, so this attempt's own subscription to it is refused and the attempt is rejected.
            addSourceRow(source, sourceKey, 3, 4);
            source.notifyListeners(i(3), i(), i());

            // Change the set, which the attempt is following, so a recompute is queued for its doomed result.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }

            // Let the attempt be rejected and released, and park the retry at its read. Reaching that read is what
            // proves the release happened, so the queued recompute below runs against a result that is already gone.
            sourceGate.arm();
            subscribeGate.release();
            assertTrue("the retry began its read",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            // noinspection StatementWithEmptyBody
            while (updateGraph.flushOneNotificationForUnitTests()) {
            }
            assertEquals("the released result must not be refiltered", 1, sourceKey.chunkReads.get());

            sourceGate.release();
            pumpUntilDone(future);
            final Table result = future.get();

            assertEquals("only the rejected attempt and the retry may read the source", 2,
                    sourceKey.chunkReads.get());
            assertEquals("only the committed attempt is following the set", 1,
                    filter.sharedSet().registeredFilterCount());
            updateGraph.completeCycleForUnitTests();

            assertFalse("the retried result must not fail", result.isFailed());
            assertTrue("no error may be reported: " + base.getUpdateErrors(), base.getUpdateErrors().isEmpty());
            return result;
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A recompute queued for a {@code where} attempt that is rejected after it subscribed does nothing once that
     * attempt's result is released, and the retry's result is correct and unfailed.
     */
    @Test
    public void testRecomputeForARejectedWhereAttemptDoesNothing() throws Exception {
        final Table result = assertRecomputeForARejectedAttemptDoesNothing(QueryTable::where);
        assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
    }

    /**
     * The same guarantee for {@code wouldMatch}, whose listener must act on its own attempt's result and columns rather
     * than on the operation's fields, which the retry has since reassigned.
     */
    @Test
    public void testRecomputeForARejectedWouldMatchAttemptDoesNothing() throws Exception {
        final Table result = assertRecomputeForARejectedAttemptDoesNothing(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
        assertTableEquals(newTable(intCol(KEY, 1, 2, 3, 4), booleanCol("M", true, true, false, false)), result);
    }

    /**
     * A where listener whose filters run through the update graph's job scheduler finishes its work on notifications of
     * its own, after its own notification has returned. A recompute that reaches a doomed result while it is still
     * alive can therefore be in flight when that result's attempt is rejected and released. The listener must hold the
     * result until that work completes, so the work runs against a live table, and release it afterwards, so the table
     * does not leak.
     */
    @Test
    public void testRefilterInFlightForARejectedWhereAttemptOutlivesItsRelease() throws Exception {
        final Gate sourceGate = new Gate();
        final Gate subscribeGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final GateAfterSubscribeFilter filter = new GateAfterSubscribeFilter(setTable, subscribeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try (final SafeCloseable ignored = new ForcedParallelWhere()) {
            // Nothing is satisfied yet, so this attempt reads previous values.
            subscribeGate.arm();
            final Future<Table> future = pool.submit(() -> source.where(filter));
            assertTrue("the attempt subscribed to its set",
                    subscribeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            final QueryTable rejectedResult = filter.firstResult;
            assertNotNull(rejectedResult);

            // Tick the source, so this attempt's own subscription to it is refused and the attempt is rejected.
            addSourceRow(source, sourceKey, 3, 4);
            source.notifyListeners(i(3), i(), i());

            // Change the set, which the attempt is following, so a recompute is queued for its doomed result.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }

            // Run the where listener now, while its result is alive. It schedules its filter work on the update graph
            // and returns; that work has not run yet.
            assertTrue("the where listener's notification was queued", updateGraph.flushOneNotificationForUnitTests());
            assertEquals("the filter work has not run yet", 1, sourceKey.chunkReads.get());

            // Let the attempt be rejected and released, and park the retry at its read, which proves the release.
            sourceGate.arm();
            subscribeGate.release();
            assertTrue("the retry began its read",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            assertTrue("the listener must hold its result while its filter work is in flight",
                    rejectedResult.tryRetainReference());
            rejectedResult.dropReference();

            // Run the filter work. It reads the source for a table that is alive, and the listener then lets go of it.
            // noinspection StatementWithEmptyBody
            while (updateGraph.flushOneNotificationForUnitTests()) {
            }
            assertEquals("the in-flight refilter read the source once", 2, sourceKey.chunkReads.get());
            assertFalse("the listener must release its result once its filter work is done",
                    rejectedResult.tryRetainReference());

            sourceGate.release();
            pumpUntilDone(future);
            final Table result = future.get();
            assertEquals("the retry read the source once", 3, sourceKey.chunkReads.get());
            updateGraph.completeCycleForUnitTests();

            assertFalse("the retried result must not fail", result.isFailed());
            assertTrue("no error may be reported: " + base.getUpdateErrors(), base.getUpdateErrors().isEmpty());
            assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * Run {@code operation} with its attempt parked between subscribing to its set and subscribing its result to the
     * source, tick the source so that second subscription is refused, and fail the set while it is parked.
     * <p>
     * The failure reaches the rejected attempt's result through its listener. This test holds that listener until the
     * attempt has been released, and it must then leave the released result alone: nobody was handed that table, so
     * failing it would only report the set's error against it. The retry finds the set failed, and the operation
     * throws.
     */
    private void assertSetFailureForARejectedAttemptFailsNothing(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate sourceGate = new Gate();
        final Gate subscribeGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final GateAfterSubscribeFilter filter = new GateAfterSubscribeFilter(setTable, subscribeGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values.
            subscribeGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt subscribed to its set",
                    subscribeGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            final QueryTable rejectedResult = filter.firstResult;
            assertNotNull(rejectedResult);

            // Tick the source, so this attempt's own subscription to it is refused and the attempt is rejected.
            addSourceRow(source, sourceKey, 3, 4);
            source.notifyListeners(i(3), i(), i());

            final RuntimeException setError = new RuntimeException("set table failure");
            try (final SafeCloseable ignored = base.new ErrorExpectation()) {
                // Fail the set, which the attempt is following, so a failure is queued for its doomed result.
                indexTable.notifyListenersOnError(setError, null);
                updateGraph.markSourcesRefreshedForUnitTests();
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }

                // Let the attempt be rejected and released, and park the retry at its read. Reaching that read is what
                // proves the release happened, so the queued failure below runs against a result that is already gone.
                sourceGate.arm();
                subscribeGate.release();
                assertTrue("the retry began its read",
                        sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

                // noinspection StatementWithEmptyBody
                while (updateGraph.flushOneNotificationForUnitTests()) {
                }
                assertFalse("the rejected attempt's result must have been released",
                        rejectedResult.tryRetainReference());
                assertFalse("a result that was never handed out must not be failed", rejectedResult.isFailed());

                // The retry reaches its commit and finds the set failed.
                sourceGate.release();
                pumpUntilDone(future);
                final ExecutionException failure = assertThrows(ExecutionException.class, future::get);
                assertTrue("the operation must fail because its set failed: " + failure.getCause(),
                        hasCause(failure, TableAlreadyFailedException.class));
                assertEquals("an operation that could not be built follows nothing", 0,
                        filter.sharedSet().registeredFilterCount());
                updateGraph.completeCycleForUnitTests();
            }
            for (final Throwable reported : base.getUpdateErrors()) {
                assertSame("only the set's own failure may be reported", setError, reported);
            }
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A set failure queued for a {@code where} attempt that is rejected after it subscribed leaves that attempt's
     * released result alone, and the operation throws.
     */
    @Test
    public void testSetFailureForARejectedWhereAttemptFailsNothing() throws Exception {
        assertSetFailureForARejectedAttemptFailsNothing(QueryTable::where);
    }

    /** The same guarantee for {@code wouldMatch}. */
    @Test
    public void testSetFailureForARejectedWouldMatchAttemptFailsNothing() throws Exception {
        assertSetFailureForARejectedAttemptFailsNothing(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
    }

    /**
     * Run {@code operation} with its source satisfied and its set listener still pending, so that the attempt must wait
     * for that listener, and run the listener while the attempt is parked just before its wait.
     * <p>
     * The listener changes the set, and the attempt then reads current values, which include that change. Its commit
     * must accept what it read rather than refuse it for having changed since the attempt began: the source is read
     * once, and the result follows the set from then on.
     */
    private Table assertWaitingAttemptCommitsOnItsFirstRead(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate unsatisfiedGate = new Gate();
        // Never armed; this source only counts reads, so that the single read can be asserted.
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(new Gate());
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final DynamicWhereFilter filter = new GateWhenUnsatisfiedFilter(setTable, unsatisfiedGate);

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Tick the set, so that its listener is pending, and refresh the sources, so that the source is satisfied.
            TstUtils.addToTable(setTable, i(1), intCol(KEY, 2));
            setTable.notifyListeners(i(1), i(), i());
            updateGraph.markSourcesRefreshedForUnitTests();

            unsatisfiedGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt found the set unsatisfied",
                    unsatisfiedGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
            assertEquals("the attempt has not read the source", 0, sourceKey.chunkReads.get());

            // Run the set listener while the attempt is parked, so that the wait it is about to begin is satisfied.
            while (!filter.satisfied(step)) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
            }
            assertEquals("the set changed on this step", step, filter.lastStateChangeStep());

            unsatisfiedGate.release();
            pumpUntilDone(future);
            final Table result = future.get();

            assertEquals("the attempt read the source once and committed", 1, sourceKey.chunkReads.get());
            assertEquals("the committed attempt is following the set", 1,
                    filter.sharedSet().registeredFilterCount());
            updateGraph.completeCycleForUnitTests();
            return result;
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} that waits for the set listener commits on its first read, with the result reflecting the change
     * that listener made.
     */
    @Test
    public void testWhereWaitingForTheSetListenerCommitsOnItsFirstRead() throws Exception {
        final Table result = assertWaitingAttemptCommitsOnItsFirstRead(QueryTable::where);
        assertTableEquals(newTable(intCol(KEY, 1, 2)), result);
    }

    /** The same guarantee for {@code wouldMatch}, which commits through the same snapshot control. */
    @Test
    public void testWouldMatchWaitingForTheSetListenerCommitsOnItsFirstRead() throws Exception {
        final Table result = assertWaitingAttemptCommitsOnItsFirstRead(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
        assertTableEquals(newTable(intCol(KEY, 1, 2, 3), booleanCol("M", true, true, false)), result);
    }

    /**
     * Run {@code operation} with its attempt parked in its previous-values read of the source, and fail the set while
     * it is parked.
     * <p>
     * The attempt read a set that then died on its own step, so its completion check refuses it, the same way it
     * refuses a set change on that step. The retry reads current values and is refused at its commit, because no result
     * over a dead set can follow it, so the caller is told by the operation throwing. Nothing is left registered with
     * the set, and the caller never receives a table that would silently stop following its set.
     */
    private void assertSetFailureDuringTheReadFailsTheOperation(
            @NotNull final BiFunction<QueryTable, DynamicWhereFilter, Table> operation) throws Exception {
        final Gate sourceGate = new Gate();
        final GatedIntegerArraySource sourceKey = new GatedIntegerArraySource(sourceGate);
        final QueryTable source = sourceTable(sourceKey, true, 1, 2, 3);
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol(KEY, 1));
        final QueryTable indexTable = registerSetIndex(setTable, new Gate());
        final DynamicWhereFilter filter = new DynamicWhereFilter(setTable, true, pairs());

        updateGraph.startCycleForUnitTests(false);
        final long step = updateGraph.clock().currentStep();
        try {
            // Nothing is satisfied yet, so this attempt reads previous values.
            sourceGate.arm();
            final Future<Table> future = pool.submit(() -> operation.apply(source, filter));
            assertTrue("the attempt began its previous-values read",
                    sourceGate.awaitReached(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

            final RuntimeException setError = new RuntimeException("set table failure");
            try (final SafeCloseable ignored = base.new ErrorExpectation()) {
                indexTable.notifyListenersOnError(setError, null);
                updateGraph.markSourcesRefreshedForUnitTests();
                while (!filter.satisfied(step)) {
                    assertTrue(updateGraph.flushOneNotificationForUnitTests());
                }
            }
            assertEquals("a failure is a state change on its step", step, filter.lastStateChangeStep());

            sourceGate.release();
            pumpUntilDone(future);

            final ExecutionException failure = assertThrows(ExecutionException.class, future::get);
            assertTrue("the operation must fail because its set failed: " + failure.getCause(),
                    hasCause(failure, TableAlreadyFailedException.class));
            assertEquals("the refused attempt was retried once, and that retry was refused at its commit", 2,
                    sourceKey.chunkReads.get());
            assertEquals("an operation that could not be built follows nothing", 0,
                    filter.sharedSet().registeredFilterCount());
            updateGraph.completeCycleForUnitTests();

            for (final Throwable reported : base.getUpdateErrors()) {
                assertSame("only the set's own failure may be reported", setError, reported);
            }
        } finally {
            endCycleIfOpen();
        }
    }

    /**
     * A {@code where} whose set fails while it is reading throws, rather than handing back a table built from a set
     * that can never again notify it.
     */
    @Test
    public void testSetFailureDuringTheReadFailsTheWhere() throws Exception {
        assertSetFailureDuringTheReadFailsTheOperation(QueryTable::where);
    }

    /** The same guarantee for {@code wouldMatch}. */
    @Test
    public void testSetFailureDuringTheReadFailsTheWouldMatch() throws Exception {
        assertSetFailureDuringTheReadFailsTheOperation(
                (source, filter) -> source.wouldMatch(new WouldMatchPair("M", filter)));
    }

    // endregion Attempts that cannot commit over the set they read (DH-23666)

    /**
     * A where on an inverted inclusion filter follows its set table as a whereNotIn does: a key entering the set
     * removes the rows holding it from the result, and a key leaving the set adds them back.
     */
    @Test
    public void testInvertedFilterFollowsSetChanges() {
        final QueryTable source = TstUtils.testRefreshingTable(i(10, 20, 30).toTracking(), intCol(KEY, 1, 2, 3));
        final QueryTable setTable = TstUtils.testRefreshingTable(i(10).toTracking(), intCol(KEY, 1));

        final WhereFilter notInSet =
                WhereFilterInvertedImpl.of(new DynamicWhereFilter(setTable, true, new MatchPair(KEY, KEY)));
        final Table result = updateGraph.sharedLock().computeLocked(() -> source.where(notInSet));
        final Table expected = updateGraph.sharedLock().computeLocked(() -> source.whereNotIn(setTable, KEY));
        assertTableEquals(newTable(intCol(KEY, 2, 3)), result);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(20), intCol(KEY, 2));
            setTable.notifyListeners(i(20), i(), i());
        });
        assertTableEquals(newTable(intCol(KEY, 3)), expected);
        assertTableEquals(expected, result);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(10));
            setTable.notifyListeners(i(), i(10), i());
        });
        assertTableEquals(newTable(intCol(KEY, 1, 3)), expected);
        assertTableEquals(expected, result);
    }

    /**
     * A negated disjunction inverts the recompute requests of the set filter it holds: {@code not(Z in set || W > 10)}
     * drops the rows whose key the set gains, and restores those whose key the set loses.
     */
    @Test
    public void testInvertedDisjunctionFollowsSetChanges() {
        final QueryTable source = TstUtils.testRefreshingTable(i(1, 2, 3).toTracking(),
                intCol(KEY, 1, 2, 3), intCol(OTHER, 1, 2, 30));
        final QueryTable setTable = TstUtils.testRefreshingTable(i(1).toTracking(), intCol(KEY, 1));

        final WhereFilter disjunction = DisjunctiveFilter.of(
                new DynamicWhereFilter(setTable, true, new MatchPair(KEY, KEY)),
                WhereFilterFactory.getExpression(OTHER + " > 10"));
        final Table result =
                updateGraph.sharedLock().computeLocked(() -> source.where(WhereFilterInvertedImpl.of(disjunction)));
        final Table expected = updateGraph.sharedLock()
                .computeLocked(() -> source.whereNotIn(setTable, KEY).where(OTHER + " <= 10"));
        assertTableEquals(newTable(intCol(KEY, 2), intCol(OTHER, 2)), result);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(2), intCol(KEY, 2));
            setTable.notifyListeners(i(2), i(), i());
        });
        assertEquals(0, expected.size());
        assertTableEquals(expected, result);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(1, 2));
            setTable.notifyListeners(i(), i(1, 2), i());
        });
        assertTableEquals(newTable(intCol(KEY, 1, 2), intCol(OTHER, 1, 2)), expected);
        assertTableEquals(expected, result);
    }

    /**
     * A filter on more key columns than a data index covers uses the index whatever the number of key columns, and
     * selects the rows that an unindexed table's filter does.
     */
    @Test
    public void testPartialIndexWithManyKeyColumns() {
        final int numColumns = 31;
        final String[] formulas = new String[numColumns];
        final String[] names = new String[numColumns];
        for (int ci = 0; ci < numColumns; ++ci) {
            names[ci] = "C" + ci;
            formulas[ci] = names[ci] + " = (int) (ii % " + (ci + 2) + ")";
        }
        final Table plain = TableTools.emptyTable(100).update(formulas);
        final Table indexed = TableTools.emptyTable(100).update(formulas);
        DataIndexer.getOrCreateDataIndex(indexed, "C0");
        DataIndexer.getOrCreateDataIndex(indexed, "C0", "C1");
        final Table setTable = TableTools.emptyTable(100).update(formulas).where("ii % 7 == 3");

        assertTableEquals(plain.whereIn(setTable, names), indexed.whereIn(setTable, names));
        assertTableEquals(plain.whereNotIn(setTable, names), indexed.whereNotIn(setTable, names));
    }

    /**
     * A key of four columns makes {@code ArrayTuple}s of boxed values, unboxed to be matched and exported: a null
     * element must match the type's null value, and doubles must match as they do for {@code ==}, so the set holds -0.0
     * where the source holds 0.0. The four values identify each id, so matching keys selects the ids in the set's
     * window, and exporting them yields each of the window's keys once, in any projection of the columns.
     */
    @Test
    public void testFourColumnKeysMatchArrayTuples() {
        final int sourceIds = 6_000;
        final int windowSize = 1_500;
        final int slide = 400;
        final int[] ids = new int[sourceIds];
        final long[] key1 = new long[sourceIds];
        final int[] key2 = new int[sourceIds];
        final String[] key3 = new String[sourceIds];
        final double[] key4 = new double[sourceIds];
        for (int id = 0; id < sourceIds; ++id) {
            ids[id] = id;
            key1[id] = fourColumnKey1(id);
            key2[id] = fourColumnKey2(id);
            key3[id] = fourColumnKey3(id);
            key4[id] = fourColumnKey4(id, false);
        }
        final Table source = newTable(intCol("Id", ids), longCol("K1", key1), intCol("K2", key2),
                stringCol("K3", key3), doubleCol("K4", key4));

        // Set row key r holds id r, so the window [first, first + windowSize) is also its row set.
        final QueryTable setTable = TstUtils.testRefreshingTable(RowSetFactory.empty().toTracking(),
                intCol("Id"), longCol("K1"), intCol("K2"), stringCol("K3"), doubleCol("K4"));
        addFourColumnIds(setTable, 0, windowSize);

        final MatchPair[] keyPairs = MatchPairFactory.getExpressions("K1", "K2", "K3", "K4");
        final DynamicWhereFilter inFilter = new DynamicWhereFilter(setTable, true, keyPairs);
        final Table in = source.where(inFilter);
        final Table notIn = source.where(new DynamicWhereFilter(setTable, false, keyPairs));
        checkFourColumnExport(inFilter.sharedSet().kernel(), 0, windowSize);

        for (int cycle = 0; cycle <= 20; ++cycle) {
            final long first = (long) cycle * slide;
            if (cycle > 0) {
                updateGraph.runWithinUnitTestCycle(() -> {
                    final RowSet removed = RowSetFactory.fromRange(first - slide, first - 1);
                    final RowSet added = RowSetFactory.fromRange(first - slide + windowSize, first + windowSize - 1);
                    TstUtils.removeRows(setTable, removed);
                    addFourColumnIds(setTable, first - slide + windowSize, slide);
                    setTable.notifyListeners(added, removed, i());
                });
            }
            final String inWindow = "Id >= " + first + " && Id < " + (first + windowSize);
            assertTableEquals(source.where(inWindow), in);
            checkFourColumnExport(inFilter.sharedSet().kernel(), first, windowSize);
            assertTableEquals(source.where("!(" + inWindow + ")"), notIn);
        }
    }

    /**
     * Export {@code kernel}'s keys, all four columns in order and then {@code K4} and {@code K2} alone, and check that
     * each export yields one key per id in {@code [first, first + count)}.
     */
    private static void checkFourColumnExport(final SetKernel kernel, final long first, final int count) {
        final int[] allColumns = {0, 1, 2, 3};
        final int[] projected = {3, 1};
        final ChunkType[] allTypes = {ChunkType.Long, ChunkType.Int, ChunkType.Object, ChunkType.Double};
        final Set<Long> exportedIds = new HashSet<>();
        final WritableChunk<Values>[] keyChunks = makeChunks(allTypes, 100);
        try (final SetKernel.ExportContext context = kernel.makeExportContext(allColumns);
                final SafeCloseableArray<WritableChunk<Values>> ignored = new SafeCloseableArray<>(keyChunks)) {
            while (kernel.exportKeys(context, keyChunks)) {
                for (int ii = 0; ii < keyChunks[0].size(); ++ii) {
                    final long key1 = keyChunks[0].asLongChunk().get(ii);
                    final int key2 = keyChunks[1].asIntChunk().get(ii);
                    final String key3 = (String) keyChunks[2].asObjectChunk().get(ii);
                    final double key4 = keyChunks[3].asDoubleChunk().get(ii);
                    final long id = fourColumnId(key1, key2, key3, key4);
                    assertTrue("exported " + id + " twice", exportedIds.add(id));
                }
            }
        }
        assertEquals(count, exportedIds.size());
        for (long id = first; id < first + count; ++id) {
            assertTrue("missing " + id, exportedIds.contains(id));
        }

        final Map<Integer, Integer> projectedKey2s = new HashMap<>();
        int projectedCount = 0;
        final WritableChunk<Values>[] projectedChunks =
                makeChunks(new ChunkType[] {ChunkType.Double, ChunkType.Int}, 64);
        try (final SetKernel.ExportContext context = kernel.makeExportContext(projected);
                final SafeCloseableArray<WritableChunk<Values>> ignored =
                        new SafeCloseableArray<>(projectedChunks)) {
            while (kernel.exportKeys(context, projectedChunks)) {
                projectedCount += projectedChunks[0].size();
                for (int ii = 0; ii < projectedChunks[1].size(); ++ii) {
                    projectedKey2s.merge(projectedChunks[1].asIntChunk().get(ii), 1, Integer::sum);
                }
            }
        }
        // A projection exports one entry per set key, so each id's K2 appears as often as ids share it.
        assertEquals(count, projectedCount);
        final Map<Integer, Integer> expectedKey2s = new HashMap<>();
        for (long id = first; id < first + count; ++id) {
            expectedKey2s.merge(fourColumnKey2(Math.toIntExact(id)), 1, Integer::sum);
        }
        assertEquals(expectedKey2s, projectedKey2s);
    }

    private static WritableChunk<Values>[] makeChunks(final ChunkType[] types, final int capacity) {
        // noinspection unchecked
        final WritableChunk<Values>[] chunks = new WritableChunk[types.length];
        for (int ii = 0; ii < types.length; ++ii) {
            chunks[ii] = types[ii].makeWritableChunk(capacity);
        }
        return chunks;
    }

    /**
     * @return The id whose four column key this is, from the columns that identify it
     */
    private static long fourColumnId(final long key1, final int key2, final String key3, final double key4) {
        if (key1 != QueryConstants.NULL_LONG) {
            return key1 * 7 + key2;
        }
        // K1 is null only for ids divisible by 11, whose K3 is never null; K3 holds id / 5, and K2 holds id % 7.
        final long block = Long.parseLong(key3.substring(1)) * 5;
        for (long id = block; id < block + 5; ++id) {
            if (id % 11 == 0 && id % 7 == key2) {
                return id;
            }
        }
        throw new AssertionError("No id for " + key2 + ", " + key3 + ", " + key4);
    }

    private static long fourColumnKey1(final int id) {
        return id % 11 == 0 ? QueryConstants.NULL_LONG : id / 7;
    }

    private static int fourColumnKey2(final int id) {
        return id % 7;
    }

    private static String fourColumnKey3(final int id) {
        // Never null where K1 is, so that K3 and K4 identify the ids K1 and K2 cannot.
        return id % 13 == 0 && id % 11 != 0 ? null : "S" + id / 5;
    }

    private static double fourColumnKey4(final int id, final boolean negativeZero) {
        if (id % 17 == 0) {
            return Double.NaN;
        }
        if (id % 19 == 0) {
            return QueryConstants.NULL_DOUBLE;
        }
        final int remainder = id % 5;
        return remainder == 0 && negativeZero ? -0.0 : remainder * 0.5;
    }

    private static void addFourColumnIds(final QueryTable setTable, final long firstId, final int count) {
        final int[] ids = new int[count];
        final long[] key1 = new long[count];
        final int[] key2 = new int[count];
        final String[] key3 = new String[count];
        final double[] key4 = new double[count];
        for (int ii = 0; ii < count; ++ii) {
            final int id = Math.toIntExact(firstId + ii);
            ids[ii] = id;
            key1[ii] = fourColumnKey1(id);
            key2[ii] = fourColumnKey2(id);
            key3[ii] = fourColumnKey3(id);
            key4[ii] = fourColumnKey4(id, true);
        }
        TstUtils.addToTable(setTable, RowSetFactory.fromRange(firstId, firstId + count - 1), intCol("Id", ids),
                longCol("K1", key1), intCol("K2", key2), stringCol("K3", key3), doubleCol("K4", key4));
    }
}
