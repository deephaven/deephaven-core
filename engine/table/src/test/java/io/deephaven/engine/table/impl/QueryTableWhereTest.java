//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import com.google.common.collect.Lists;
import it.unimi.dsi.fastutil.longs.LongList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import io.deephaven.api.ColumnName;
import io.deephaven.api.RawString;
import io.deephaven.api.expression.Method;
import io.deephaven.api.literal.Literal;
import io.deephaven.api.filter.Filter;
import io.deephaven.base.FileUtils;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.*;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.exceptions.TableInitializationException;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.impl.WritableRowSetImpl;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.chunkfilter.ChunkFilter;
import io.deephaven.engine.table.impl.chunkfilter.IntRangeComparator;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.select.*;
import io.deephaven.engine.table.impl.select.vectorchunkfilter.VectorComponentFilterWrapper;
import io.deephaven.engine.table.impl.sources.*;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.engine.table.impl.verify.TableAssertions;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.QueryTableTestBase.TableComparator;
import io.deephaven.engine.testutil.filters.ParallelizedRowSetCapturingFilter;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.generator.*;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.testutil.sources.IntTestSource;
import io.deephaven.engine.util.TableTools;
import io.deephaven.gui.table.filters.Condition;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.parquet.table.ParquetTools;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.annotations.ReflexiveUse;
import io.deephaven.util.datastructures.CachingSupplier;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntUnaryOperator;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.testutil.testcase.RefreshingTableTestCase.printTableUpdates;
import static io.deephaven.engine.testutil.testcase.RefreshingTableTestCase.simulateShiftAwareStep;
import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.time.DateTimeUtils.parseInstant;
import static org.junit.Assert.*;

public abstract class QueryTableWhereTest {
    private final Logger log = LoggerFactory.getLogger(QueryTableWhereTest.class);

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    private boolean oldParallel;
    private boolean oldDisable;
    private int oldSegments;
    private long oldSize;
    private boolean oldUseDataIndex;

    @Before
    public void setUp() throws Exception {
        oldParallel = QueryTable.FORCE_PARALLEL_WHERE;
        oldDisable = QueryTable.DISABLE_PARALLEL_WHERE;
        oldSegments = QueryTable.PARALLEL_WHERE_SEGMENTS;
        oldSize = QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT;
        oldUseDataIndex = QueryTable.USE_DATA_INDEX_FOR_WHERE;
    }

    @After
    public void tearDown() throws Exception {
        QueryTable.FORCE_PARALLEL_WHERE = oldParallel;
        QueryTable.DISABLE_PARALLEL_WHERE = oldDisable;
        QueryTable.PARALLEL_WHERE_SEGMENTS = oldSegments;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = oldSize;
        QueryTable.USE_DATA_INDEX_FOR_WHERE = oldUseDataIndex;
    }

    @Test
    public void testWhere() {
        java.util.function.Function<String, WhereFilter> filter = ConditionFilter::createConditionFilter;

        final QueryTable table = testRefreshingTable(i(2, 4, 6).toTracking(),
                col("x", 1, 2, 3), col("y", 'a', 'b', 'c'));

        assertTableEquals(table.where("k%2 == 0"), table);
        assertTableEquals(table.where(filter.apply("k%2 == 0")), table);

        assertTableEquals(table.where("i%2 == 0"),
                testRefreshingTable(i(2, 6).toTracking(), col("x", 1, 3), col("y", 'a', 'c')));
        assertTableEquals(table.where(filter.apply("i%2 == 0")), testRefreshingTable(
                i(2, 6).toTracking(), col("x", 1, 3), col("y", 'a', 'c')));

        assertTableEquals(table.where("(y-'a') = 2"), testRefreshingTable(
                i(2).toTracking(), col("x", 3), col("y", 'c')));
        assertTableEquals(table.where(filter.apply("(y-'a') = 2")), testRefreshingTable(
                i(2).toTracking(), col("x", 3), col("y", 'c')));

        final QueryTable whereResult = (QueryTable) table.where(filter.apply("x%2 == 1"));
        final ShiftObliviousListener whereResultListener = base.newListenerWithGlobals(whereResult);
        whereResult.addUpdateListener(whereResultListener);
        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6).toTracking(), col("x", 1, 3), col("y", 'a', 'c')));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(7, 9), col("x", 4, 5), col("y", 'd', 'e'));
            table.notifyListeners(i(7, 9), i(), i());
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6, 9).toTracking(), col("x", 1, 3, 5), col("y", 'a', 'c', 'e')));
        assertEquals(base.added, i(9));
        assertEquals(base.removed, i());
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(7, 9), col("x", 3, 10), col("y", 'e', 'd'));
            table.notifyListeners(i(), i(), i(7, 9));
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6, 7).toTracking(), col("x", 1, 3, 3), col("y", 'a', 'c', 'e')));

        assertEquals(base.added, i(7));
        assertEquals(base.removed, i(9));
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table, i(2, 6, 7));
            table.notifyListeners(i(), i(2, 6, 7), i());
        });

        assertTableEquals(testRefreshingTable(i().toTracking(), intCol("x"), charCol("y")), whereResult);

        assertEquals(base.added, i());
        assertEquals(base.removed, i(2, 6, 7));
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table, i(9));
            addToTable(table, i(2, 4, 6), col("x", 1, 21, 3), col("y", 'a', 'x', 'c'));
            table.notifyListeners(i(2, 6), i(9), i(4));
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 4, 6).toTracking(), col("x", 1, 21, 3), col("y", 'a', 'x', 'c')));

        assertEquals(base.added, i(2, 4, 6));
        assertEquals(base.removed, i());
        assertEquals(base.modified, i());

    }

    @Test
    public void testFailedFilter() {
        final Table input = TableTools.newTable(stringCol("Date", "2025-05-14", "2025-05-30", "2025-06-02"));
        // This failed filter previously would double free a chunk. The double free Exception would have been
        // suppresssed by the filter exception. The validation here is simply validating that the check() on the
        // ReleaseTracker did not identify a double-free during execution.
        final Exception e = assertThrows(Exception.class, () -> input.where("Date>= 2005"));
        assertTrue(e.getMessage().contains(
                "Error while initializing where([RangeFilter(Date greater than or equal to 2005)]): an exception occurred while performing the initial filter"));
        assertTrue(e.getCause().getMessage()
                .contains("java.lang.ClassCastException encountered in filter={ Date>= 2005 }"));
    }

    @Test
    public void testWhereBiggerTable() {
        final Table table = TableTools.emptyTable(100000).update("Sym=ii%2==0 ? `AAPL` : `BANANA`", "II=ii").select();
        final Table filtered = table.where("Sym = (`AAPL`)");
        assertTableEquals(TableTools.emptyTable(50000).update("Sym=`AAPL`", "II=ii*2"), filtered);
        showWithRowSet(filtered);
    }

    @Test
    public void testIandK() {
        final Table table = testRefreshingTable(i(2, 4, 6).toTracking(), intCol("x", 1, 2, 3));

        assertTableEquals(newTable(intCol("x", 2)), table.where("k=4"));
        assertTableEquals(newTable(intCol("x", 2, 3)), table.where("ii > 0"));
        assertTableEquals(newTable(intCol("x", 1)), table.where("i < 1"));
    }

    // adds a second clause
    @Test
    public void testWhereOneOfTwo() {
        final QueryTable table = testRefreshingTable(i(2, 4, 6, 8).toTracking(),
                col("x", 1, 2, 3, 4), col("y", 'a', 'b', 'c', 'f'));

        final QueryTable whereResult = (QueryTable) table.where(Filter.or(Filter.from("x%2 == 1", "y=='f'")));
        final ShiftObliviousListener whereResultListener = base.newListenerWithGlobals(whereResult);
        whereResult.addUpdateListener(whereResultListener);
        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6, 8).toTracking(), col("x", 1, 3, 4), col("y", 'a', 'c', 'f')));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(7, 9), col("x", 4, 5), col("y", 'd', 'e'));
            table.notifyListeners(i(7, 9), i(), i());
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6, 8, 9).toTracking(),
                col("x", 1, 3, 4, 5),
                col("y", 'a', 'c', 'f', 'e')));
        assertEquals(base.added, i(9));
        assertEquals(base.removed, i());
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(7, 9), col("x", 3, 10), col("y", 'e', 'd'));
            table.notifyListeners(i(), i(), i(7, 9));
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 6, 7, 8).toTracking(),
                col("x", 1, 3, 3, 4),
                col("y", 'a', 'c', 'e', 'f')));

        assertEquals(base.added, i(7));
        assertEquals(base.removed, i(9));
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table, i(2, 6, 7));
            table.notifyListeners(i(), i(2, 6, 7), i());
        });

        assertTableEquals(whereResult, testRefreshingTable(i(8).toTracking(), col("x", 4), col("y", 'f')));

        assertEquals(base.added, i());
        assertEquals(base.removed, i(2, 6, 7));
        assertEquals(base.modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table, i(9));
            addToTable(table, i(2, 4, 6), col("x", 1, 21, 3), col("y", 'a', 'x', 'c'));
            table.notifyListeners(i(2, 6), i(9), i(4));
        });

        assertTableEquals(whereResult, testRefreshingTable(
                i(2, 4, 6, 8).toTracking(), col("x", 1, 21, 3, 4), col("y", 'a', 'x', 'c', 'f')));

        assertEquals(base.added, i(2, 4, 6));
        assertEquals(base.removed, i());
        assertEquals(base.modified, i());

        showWithRowSet(table);
        final Table usingStringArray = table.where(Filter.or(Filter.from("x%3 == 0", "y=='f'")));
        assertTableEquals(usingStringArray, testRefreshingTable(
                i(4, 6, 8).toTracking(), col("x", 21, 3, 4), col("y", 'x', 'c', 'f')));
    }

    @Test
    public void testWhereOneOfIncremental() {

        final ColumnInfo<?, ?>[] filteredInfo;

        final int setSize = 10;
        final int filteredSize = 500;
        final Random random = new Random(0);

        final QueryTable filteredTable = getTable(setSize, random,
                filteredInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>("aa", "bb", "bc", "cc", "dd", "ee", "ff", "gg", "hh", "ii"),
                        new IntGenerator(0, 100),
                        new DoubleGenerator(0, 100)));

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> filteredTable.where(
                        Filter.or(Filter.from("Sym in `aa`, `ee`", "intCol % 2 == 0")))),
                EvalNugget.from(() -> filteredTable.where(Filter.or(
                        Filter.and(Filter.from("intCol % 2 == 0", "intCol % 2 == 1")),
                        RawString.of("Sym in `aa`, `ee`")))),
                EvalNugget.from(() -> filteredTable.where(Filter.or(
                        Filter.and(Filter.from("intCol % 2 == 0", "Sym in `aa`, `ii`")),
                        RawString.of("Sym in `aa`, `ee`")))),
                EvalNugget.from(() -> filteredTable.where(Filter.or(
                        RawString.of("intCol % 2 == 0"),
                        RawString.of("intCol % 2 == 1"),
                        RawString.of("Sym in `aa`, `ee`")))),
        };

        try {
            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            for (int i = 0; i < 100; i++) {
                log.debug().append("Step = " + i).endl();

                updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                        GenerateTableUpdates.DEFAULT_PROFILE, filteredSize, random, filteredTable, filteredInfo));
                validate(en);
            }
        } catch (Exception e) {
            fail(e.getMessage());
        }
    }

    @Test
    public void testWhereWithExcessiveShifting() {
        // Select a prime that guarantees shifts from the merge operations.
        final int PRIME = 61409;
        assertTrue(2 * PRIME > UnionRedirection.ALLOCATION_UNIT_ROW_KEYS);

        final ColumnInfo<?, ?>[] filteredInfo;

        final int setSize = 10;
        final int filteredSize = 500;
        final Random random = new Random(0);

        final QueryTable growingTable = testRefreshingTable(i(1).toTracking(), col("intCol", 1));
        final QueryTable randomTable = getTable(setSize, random, filteredInfo = initColumnInfos(new String[] {"intCol"},
                new IntGenerator(0, 1 << 8)));
        final Table m2 = TableTools.merge(growingTable, randomTable).updateView("intCol=intCol*53");

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> TableTools.merge(growingTable, randomTable)),
                EvalNugget.from(() -> TableTools.merge(growingTable, m2).where("intCol % 3 == 0")),
        };

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int ii = 1; ii < 100; ++ii) {
            final int fii = PRIME * ii;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(growingTable, i(fii), col("intCol", fii));
                growingTable.notifyListeners(i(fii), i(), i());
                GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE, filteredSize,
                        random, randomTable, filteredInfo);
            });
            validate(en);
        }
    }

    @Test
    public void testWhereBoolean() {
        final Random random = new Random(0);
        final int size = 10;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable filteredTable = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sentinel", "boolCol", "nullBoolCol"},
                        new IntGenerator(0, 10000),
                        new BooleanGenerator(0.5),
                        new BooleanGenerator(0.5, 0.2)));

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> filteredTable.where("boolCol")),
                EvalNugget.from(() -> filteredTable.where("!boolCol")),
                EvalNugget.from(() -> filteredTable.select().where("boolCol")),
                EvalNugget.from(() -> filteredTable.select().sort("Sentinel").where("boolCol")),
                EvalNugget.from(() -> filteredTable.select().sort("Sentinel").reverse().where("boolCol")),
                EvalNugget.from(() -> filteredTable.updateView("boolCol2=!!boolCol").where("boolCol2")),
        };

        for (int step = 0; step < 100; ++step) {
            simulateShiftAwareStep(size, random, filteredTable, columnInfo, en);
        }
    }

    private static class SleepCounter implements IntUnaryOperator {
        final int sleepDurationNanos;
        AtomicLong invokes = new AtomicLong();
        CountDownLatch latch = new CountDownLatch(1);

        private SleepCounter(int sleepDurationNanos) {
            this.sleepDurationNanos = sleepDurationNanos;
        }

        @Override
        public int applyAsInt(int value) {
            if (sleepDurationNanos > 0) {
                final long start = System.nanoTime();
                final long end = start + sleepDurationNanos;
                // noinspection StatementWithEmptyBody
                while (System.nanoTime() < end);
            }
            if (invokes.incrementAndGet() == 1) {
                latch.countDown();
            }
            return value;
        }

        void reset() {
            invokes = new AtomicLong();
            latch = new CountDownLatch(1);
        }
    }

    private static class TestChunkFilter implements ChunkFilter {
        final ChunkFilter actualFilter;
        /** The invocation, counting from one, that interrupts the filtering thread; zero never interrupts. */
        final long interruptAtInvocation;
        long invokes;
        long invokedValues;

        private TestChunkFilter(ChunkFilter actualFilter) {
            this(actualFilter, 0);
        }

        private TestChunkFilter(ChunkFilter actualFilter, long interruptAtInvocation) {
            this.actualFilter = actualFilter;
            this.interruptAtInvocation = interruptAtInvocation;
        }

        private void beforeFilter(final int size) {
            if (++invokes == interruptAtInvocation) {
                Thread.currentThread().interrupt();
            }
            invokedValues += size;
        }

        @Override
        public void filter(
                final Chunk<? extends Values> values,
                final LongChunk<OrderedRowKeys> keys,
                final WritableLongChunk<OrderedRowKeys> results) {
            beforeFilter(values.size());
            actualFilter.filter(values, keys, results);
        }

        @Override
        public int filter(
                final Chunk<? extends Values> values,
                final WritableBooleanChunk<Values> results) {
            beforeFilter(values.size());
            return actualFilter.filter(values, results);
        }

        @Override
        public int filterAnd(
                final Chunk<? extends Values> values,
                final WritableBooleanChunk<Values> results) {
            beforeFilter(values.size());
            return actualFilter.filterAnd(values, results);
        }

        void reset() {
            invokes = invokedValues = 0;
        }
    }

    @Test
    public void testInterFilterInterruption() {
        final Table tableToFilter = TableTools.emptyTable(2_000_000).update("X=i");

        final SleepCounter slowCounter = new SleepCounter(2);
        final SleepCounter fastCounter = new SleepCounter(0);

        QueryScope.addParam("slowCounter", slowCounter);
        QueryScope.addParam("fastCounter", fastCounter);

        final long start = System.currentTimeMillis();
        final Table filtered = tableToFilter.where(
                "slowCounter.applyAsInt(X) % 2 == 0", "fastCounter.applyAsInt(X) % 3 == 0");
        final long end = System.currentTimeMillis();
        log.debug().append("Duration: " + (end - start)).endl();

        assertTableEquals(tableToFilter.where("X%6==0"), filtered);

        assertEquals(2_000_000, slowCounter.invokes.get());
        assertEquals(1_000_000, fastCounter.invokes.get());

        fastCounter.reset();
        slowCounter.reset();

        final MutableObject<Exception> caught = new MutableObject<>();
        final ExecutionContext executionContext = ExecutionContext.getContext();
        final Thread t = new Thread(() -> {
            final long start1 = System.currentTimeMillis();
            try (final SafeCloseable ignored = executionContext.open()) {
                tableToFilter.where(Filter.and(
                        RawString.of("slowCounter.applyAsInt(X) % 2 == 0").withSerial(),
                        RawString.of("fastCounter.applyAsInt(X) % 3 == 0").withSerial()));
            } catch (Exception e) {
                log.error().append("extra thread caught ").append(e).endl();
                caught.setValue(e);
            }
            final long end1 = System.currentTimeMillis();
            log.debug().append("Duration: " + (end1 - start1)).endl();
        });
        t.start();

        waitForLatch(slowCounter.latch);

        t.interrupt();

        try {
            final long timeout_ms = 300_000; // 5 min
            t.join(timeout_ms);
            if (t.isAlive()) {
                throw new RuntimeException("Thread did not terminate within " + timeout_ms + " ms");
            }
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        if (QueryTable.FORCE_PARALLEL_WHERE) {
            assertTrue(slowCounter.invokes.get() > 0);
        } else {
            assertEquals(2_000_000, slowCounter.invokes.get());
        }

        // we want to make sure we can push something through the thread pool and are not hogging it
        final CountDownLatch latch = new CountDownLatch(1);
        ExecutionContext.getContext().getOperationInitializer().submit(latch::countDown);
        waitForLatch(latch);

        assertEquals(0, fastCounter.invokes.get());
        Throwable err = caught.getValue();
        assertNotNull(err);
        assertEquals(TableInitializationException.class, err.getClass());
        err = err.getCause();
        assertEquals(CancellationException.class, err.getClass());

        QueryScope.addParam("slowCounter", null);
        QueryScope.addParam("fastCounter", null);
    }

    private void waitForLatch(CountDownLatch latch) {
        try {
            if (!latch.await(50000, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Latch never reached zero!");
            }
        } catch (InterruptedException ignored) {
        }
    }

    @Test
    public void testChunkFilterInterruption() {
        final Table tableToFilter = TableTools.emptyTable(2_000_000).update("X=i");
        final ColumnSource<?> columnSource = tableToFilter.getColumnSource("X");

        final TestChunkFilter counter =
                new TestChunkFilter(IntRangeComparator.makeIntFilter(0, 1_000_000, true, false));
        try (final RowSet result =
                ChunkFilter.applyChunkFilter(tableToFilter.getRowSet(), columnSource, false, counter)) {
            assertEquals(RowSetFactory.fromRange(0, 999_999), result);
        }
        assertEquals(2_000_000, counter.invokedValues);

        // The filter interrupts its own thread while filtering the first chunk, which the first interruption
        // check observes one INITIAL_INTERRUPTION_SIZE of rows later.
        final TestChunkFilter interrupting =
                new TestChunkFilter(IntRangeComparator.makeIntFilter(0, 1_000_000, true, false), 1);
        assertThrows(CancellationException.class,
                () -> ChunkFilter.applyChunkFilter(tableToFilter.getRowSet(), columnSource, false, interrupting));

        System.out.println("Invoked Values: " + interrupting.invokedValues);
        assertEquals(ChunkFilter.INITIAL_INTERRUPTION_SIZE, interrupting.invokedValues);
    }

    private static final long FIRST_WINDOW_CHUNKS =
            ChunkFilter.INITIAL_INTERRUPTION_SIZE / ChunkFilter.FILTER_CHUNK_SIZE;

    /**
     * Filter {@code totalChunks} chunks of rows, against a clock that reports {@code chunksToMillis} of the chunks
     * filtered so far, and return the number of chunks filtered between successive interruption checks.
     */
    private static long[] interruptionWindows(final long totalChunks, final LongUnaryOperator chunksToMillis) {
        // Nothing reads the values, so an empty column source and a filter that rejects everything suffice.
        final TestChunkFilter counter = new TestChunkFilter(IntRangeComparator.makeIntFilter(0, 1, true, false));

        // The clock is read once before filtering begins, and once per interruption check.
        final LongArrayList checkedAfterChunks = new LongArrayList();
        final LongSupplier clockMillis = () -> {
            checkedAfterChunks.add(counter.invokes);
            return chunksToMillis.applyAsLong(counter.invokes);
        };

        try (final RowSet selection = RowSetFactory.flat(totalChunks * ChunkFilter.FILTER_CHUNK_SIZE);
                final RowSet result = ChunkFilter.applyChunkFilter(selection,
                        NullValueColumnSource.getInstance(int.class, null), false, counter, clockMillis)) {
            assertTrue(result.isEmpty());
            assertEquals(totalChunks, counter.invokes);
        }

        final long[] windows = new long[checkedAfterChunks.size() - 1];
        for (int ii = 0; ii < windows.length; ++ii) {
            windows[ii] = checkedAfterChunks.getLong(ii + 1) - checkedAfterChunks.getLong(ii);
        }
        return windows;
    }

    @Test
    public void testInterruptionIntervalDoublesWhenChecksAreInstantaneous() {
        // A clock that never advances leaves nothing to measure, so the interval simply doubles.
        final long[] windows = interruptionWindows(7 * FIRST_WINDOW_CHUNKS + 1, chunks -> 0);
        assertArrayEquals(
                new long[] {FIRST_WINDOW_CHUNKS, 2 * FIRST_WINDOW_CHUNKS, 4 * FIRST_WINDOW_CHUNKS},
                windows);
    }

    @Test
    public void testInterruptionIntervalGrowthIsCappedAtDoubling() {
        // The first window takes a quarter of the goal duration, which asks for four times as many chunks; the
        // interval may only double.
        final long[] windows = interruptionWindows(3 * FIRST_WINDOW_CHUNKS + 1,
                chunks -> chunks * ChunkFilter.INTERRUPTION_GOAL_MILLIS / (4 * FIRST_WINDOW_CHUNKS));
        assertArrayEquals(new long[] {FIRST_WINDOW_CHUNKS, 2 * FIRST_WINDOW_CHUNKS}, windows);
    }

    @Test
    public void testInterruptionIntervalConvergesOnTheGoalDuration() {
        // A millisecond per chunk: the first window overshoots the goal, and one retune lands on it exactly.
        final long[] windows = interruptionWindows(
                FIRST_WINDOW_CHUNKS + 2 * ChunkFilter.INTERRUPTION_GOAL_MILLIS + 1, chunks -> chunks);
        assertArrayEquals(new long[] {FIRST_WINDOW_CHUNKS, ChunkFilter.INTERRUPTION_GOAL_MILLIS,
                ChunkFilter.INTERRUPTION_GOAL_MILLIS}, windows);
    }

    @Test
    public void testInterruptionIntervalNeverShrinksBelowOneChunk() {
        // A second per chunk: a single chunk already overshoots the goal, so the interval bottoms out at one.
        final long[] windows = interruptionWindows(FIRST_WINDOW_CHUNKS + 3, chunks -> chunks * 1000);
        assertArrayEquals(new long[] {FIRST_WINDOW_CHUNKS, 1, 1}, windows);
    }

    @ReflexiveUse(referrers = "QueryTableWhereTest.class")
    public static BigInteger convertToBigInteger(long value) {
        return value == QueryConstants.NULL_LONG ? null : BigInteger.valueOf(value);
    }

    private static Table multiplyAssertSorted(Table table, SortingOrder order, String... columns) {
        for (String colName : columns) {
            table = TableAssertions.assertSorted(table, colName, order);
        }
        return table;
    }

    @Test
    public void testComparableBinarySearch() {
        final Random random = new Random(0);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"BD1", "D2", "L3", "CH", "DT"},
                        new BigDecimalGenerator(BigInteger.ONE, BigInteger.TEN),
                        new DoubleGenerator(0.0, 100.0, 0, 0, 0, 0),
                        new LongGenerator(-100, 100, 0.01),
                        new CharGenerator('A', 'Z', 0.1),
                        new UnsortedInstantGenerator(DateTimeUtils.parseInstant("2020-01-01T00:00:00 NY"),
                                DateTimeUtils.parseInstant("2020-01-01T01:00:00 NY"))));
        final String bigIntConversion = "BI4=" + getClass().getCanonicalName() + ".convertToBigInteger(L3)";
        final Table augmentedInts =
                table.update(bigIntConversion, "D5=(double)L3", "I6=(int)L3", "S7=(short)L3", "B8=(byte)L3");
        final Table augmentedFloats = table.update("F6=(float)D2");

        final Table sortedBD1 = table.sort("BD1");
        final Table sortedDT = table.sort("DT");
        final Table sortedCH = table.sort("CH");
        final Table sortedD2 = multiplyAssertSorted(augmentedFloats.sort("D2"), SortingOrder.Ascending, "F6");
        final Table sortedL3 =
                multiplyAssertSorted(augmentedInts.sort("L3"), SortingOrder.Ascending, "BI4", "D5", "I6", "S7", "B8");
        final Table sortedBD1R = table.sortDescending("BD1");
        final Table sortedD2R =
                multiplyAssertSorted(augmentedFloats.sortDescending("D2"), SortingOrder.Descending, "F6");
        final Table sortedL3R = multiplyAssertSorted(augmentedInts.sortDescending("L3"), SortingOrder.Descending, "BI4",
                "D5", "I6", "S7", "B8");

        final BigDecimal two = BigDecimal.valueOf(2);
        final BigDecimal nine = BigDecimal.valueOf(9);
        final String filterTimeString = "2020-01-01T00:30:00 NY";
        final Instant filterTime = DateTimeUtils.parseInstant(filterTimeString);

        QueryScope.addParam("two", two);
        QueryScope.addParam("nine", nine);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(sortedBD1.where("BD1.compareTo(two) > 0 && BD1.compareTo(nine) < 0"),
                        sortedBD1.where(ComparableRangeFilter.makeForTest("BD1", two, nine, false, false))),
                new TableComparator(sortedD2.where("D2 > 50 && D2 < 75"),
                        sortedD2.where(new DoubleRangeFilter("D2", 50.0, 75.0, false, false))),
                new TableComparator(sortedL3.where("L3 > -50 && L3 < 80"),
                        sortedL3.where(new LongRangeFilter("L3", -50, 80, false, false))),
                new TableComparator(sortedL3.where("L3 > -50 && L3 <= 80"),
                        sortedL3.where(new LongRangeFilter("L3", -50, 80, false, true))),
                new TableComparator(sortedL3.where("L3 >= -50 && L3 < 80"),
                        sortedL3.where(new LongRangeFilter("L3", -50, 80, true, false))),
                new TableComparator(sortedL3.where("L3 >= -50 && L3 <= 80"),
                        sortedL3.where(new LongRangeFilter("L3", -50, 80, true, true))),
                new TableComparator(sortedL3.where("L3 * 2 >= -100"), sortedL3.where("L3 >= -50")),
                new TableComparator(sortedL3.where("L3 * 2 > -100"), sortedL3.where("L3 > -50")),
                new TableComparator(sortedL3.where("L3 * 2 < -100"), sortedL3.where("L3 < -50")),
                new TableComparator(sortedL3.where("L3 * 2 <= -100"), sortedL3.where("L3 <= -50")),
                new TableComparator(sortedBD1R.where("BD1.compareTo(two) > 0 && BD1.compareTo(nine) < 0"),
                        sortedBD1R.where(ComparableRangeFilter.makeForTest("BD1", two, nine, false, false))),
                new TableComparator(sortedD2R.where("D2 > 50 && D2 < 75"),
                        sortedD2R.where(new DoubleRangeFilter("D2", 50.0, 75.0, false, false))),
                new TableComparator(sortedD2R.where("D2 > 50 && D2 <= 75"), sortedD2R.where("F6 > 50", "F6 <= 75")),
                new TableComparator(sortedL3R.where("L3 > -50 && L3 < 80"),
                        sortedL3R.where(new LongRangeFilter("L3", -50, 80, false, false))),
                new TableComparator(sortedL3R.where("L3 > -50 && L3 <= 80"),
                        sortedL3R.where(new LongRangeFilter("L3", -50, 80, false, true))),
                new TableComparator(sortedL3R.where("L3 >= -50 && L3 < 80"),
                        sortedL3R.where(new LongRangeFilter("L3", -50, 80, true, false))),
                new TableComparator(sortedL3R.where("L3 >= -50 && L3 <= 80"),
                        sortedL3R.where(new LongRangeFilter("L3", -50, 80, true, true))),
                new TableComparator(sortedL3R.where("L3 * 2 >= -100"), sortedL3R.where("L3 >= -50")),
                new TableComparator(sortedL3R.where("L3 * 2 > -100"), sortedL3R.where("L3 > -50")),
                new TableComparator(sortedL3R.where("L3 * 2 < -100"), sortedL3R.where("L3 < -50")),
                new TableComparator(sortedL3R.where("L3 * 2 <= -100"), sortedL3R.where("L3 <= -50")),
                new TableComparator(sortedL3.where("L3 >= -50"), sortedL3.where("D5 >= -50")),
                new TableComparator(sortedL3.where("L3 > -100"), sortedL3.where("D5 > -100")),
                new TableComparator(sortedL3.where("L3 < -50"), sortedL3.where("D5 < -50")),
                new TableComparator(sortedL3.where("L3 <= -50"), sortedL3.where("D5 <= -50")),
                new TableComparator(sortedL3.where("L3 > 10 && L3 < 20"),
                        sortedL3.where(ComparableRangeFilter.makeForTest("BI4", BigInteger.valueOf(10),
                                BigInteger.valueOf(20), false, false))),
                new TableComparator(sortedL3R.where("L3 > 10 && L3 < 20"),
                        sortedL3R.where(ComparableRangeFilter.makeForTest("BI4", BigInteger.valueOf(10),
                                BigInteger.valueOf(20), false, false))),
                new TableComparator(sortedL3.where("L3 <= 20"), "L3", sortedL3.where("BI4 <= 20"), "BI4"),
                new TableComparator(sortedL3R.where("L3 > 20"), "L3", sortedL3R.where("BI4 > 20"), "BI4"),
                new TableComparator(sortedL3.where("L3 < 20"), "L3", sortedL3.where("BI4 < 20"), "BI4"),
                new TableComparator(sortedL3R.where("L3 >= 20"), "L3", sortedL3R.where("BI4 >= 20"), "BI4"),
                new TableComparator(sortedL3R.where("L3 >= 20 && true"), sortedL3R.where("I6 >= 20")),
                new TableComparator(sortedL3R.where("L3 >= 20 && true"), sortedL3R.where("B8 >= 20")),
                new TableComparator(sortedL3R.where("L3 >= 20 && true"), sortedL3R.where("S7 >= 20")),
                new TableComparator(sortedL3R.where("L3 < 20 && true"), sortedL3R.where("I6 < 20")),
                new TableComparator(sortedL3R.where("L3 < 20 && true"), sortedL3R.where("B8 < 20")),
                new TableComparator(sortedL3R.where("L3 < 20 && true"), sortedL3R.where("S7 < 20")),
                new TableComparator(
                        sortedDT.where("epochNanos(DT) < " + DateTimeUtils.epochNanos(filterTime)),
                        sortedDT.where("DT < '" + filterTimeString + "'")),
                new TableComparator(
                        sortedDT.where("epochNanos(DT) >= " + DateTimeUtils.epochNanos(filterTime)),
                        sortedDT.where("DT >= '" + filterTimeString + "'")),
                new TableComparator(sortedCH.where("true && CH > 'M'"), sortedCH.where("CH > 'M'")),
                new TableComparator(sortedCH.where("CH==null || CH <= 'O'"), sortedCH.where("CH <= 'O'")),
                new TableComparator(sortedCH.where("true && CH >= 'Q'"), sortedCH.where("CH >= 'Q'")),
                new TableComparator(sortedCH.where("true && CH < 'F'"), sortedCH.where("CH < 'F'")),
        };

        for (int step = 0; step < 500; step++) {
            if (printTableUpdates) {
                System.out.print("Step = " + step);
            }
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }

        QueryScope.addParam("two", null);
        QueryScope.addParam("nine", null);
    }

    @Test
    public void testZonedDateRangeFilter() {
        final ZonedDateTime startTime = DateTimeUtils.parseZonedDateTime("2021-04-23T09:30 NY");
        final ZonedDateTime[] array = new ZonedDateTime[10];
        for (int ii = 0; ii < array.length; ++ii) {
            array[ii] = DateTimeUtils.plus(startTime, 60_000_000_000L * ii);
        }
        final Table table = TableTools.newTable(col("ZDT", array));
        showWithRowSet(table);

        testRangeFilterHelper(table, "ZDT", array[5]);
    }

    @Test
    public void testInstantRangeFilter() {
        final Instant startTime = DateTimeUtils.parseInstant("2021-04-23T09:30 NY");
        final Instant[] array = new Instant[10];
        for (int ii = 0; ii < array.length; ++ii) {
            array[ii] = DateTimeUtils.plus(startTime, 60_000_000_000L * ii);
        }
        final Table table = TableTools.newTable(col("DT", array));
        showWithRowSet(table);

        testRangeFilterHelper(table, "DT", array[5]);
    }

    @Test
    public void testCharRangeFilter() {
        char[] array = new char[10];
        for (int ii = 0; ii < array.length; ++ii) {
            if (ii % 3 == 0) {
                array[ii] = (char) ('Z' - ii);
            } else if (ii % 2 == 0) {
                array[ii] = QueryConstants.NULL_CHAR;
            } else {
                array[ii] = (char) ('A' + ii);
            }
        }
        final Table table = TableTools.newTable(charCol("CH", array));
        showWithRowSet(table);

        testRangeFilterHelper(table, "CH", array[5]);
    }

    private <T> void testRangeFilterHelper(Table table, String name, T mid) {
        final Table sorted = table.sort(name);
        final Table backwards = table.sort(name);

        showWithRowSet(sorted);
        log.debug().append("Pivot: " + mid).endl();

        final Table rangeFiltered = sorted.where(name + " < '" + mid + "'");
        final Table standardFiltered = sorted.where("'" + mid + "' > " + name);

        showWithRowSet(rangeFiltered);
        showWithRowSet(standardFiltered);
        assertTableEquals(rangeFiltered, standardFiltered);
        assertTableEquals(backwards.where(name + " < '" + mid + "'"), backwards.where("'" + mid + "' > " + name));
        assertTableEquals(backwards.where(name + " <= '" + mid + "'"), backwards.where("'" + mid + "' >= " + name));
        assertTableEquals(backwards.where(name + " > '" + mid + "'"), backwards.where("'" + mid + "' < " + name));
        assertTableEquals(backwards.where(name + " >= '" + mid + "'"), backwards.where("'" + mid + "' <= " + name));
    }

    @Test
    public void testSingleSidedRangeFilterSimple() {
        final Table table = TableTools.emptyTable(10).update("L1=ii");
        final String bigIntConversion = "BI2=" + getClass().getCanonicalName() + ".convertToBigInteger(L1)";
        final Table augmented = table.update(bigIntConversion).sort("BI2");
        final Table augmentedBackwards = table.update(bigIntConversion).sortDescending("BI2");

        assertTableEquals(augmented.where("L1 < 5"), augmented.where("BI2 < 5"));
        assertTableEquals(augmented.where("L1 <= 5"), augmented.where("BI2 <= 5"));
        assertTableEquals(augmented.where("L1 > 5"), augmented.where("BI2 > 5"));
        assertTableEquals(augmented.where("L1 >= 5"), augmented.where("BI2 >= 5"));

        assertTableEquals(augmentedBackwards.where("L1 < 5"), augmentedBackwards.where("BI2 < 5"));
        assertTableEquals(augmentedBackwards.where("L1 <= 5"), augmentedBackwards.where("BI2 <= 5"));
        assertTableEquals(augmentedBackwards.where("L1 > 5"), augmentedBackwards.where("BI2 > 5"));
        assertTableEquals(augmentedBackwards.where("L1 >= 5"), augmentedBackwards.where("BI2 >= 5"));
    }

    @Test
    public void testComparableRangeFilter() {
        final Random random = new Random(0);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"L1"}, new LongGenerator(90, 110, 0.1)));

        final String bigIntConversion = "BI2=" + getClass().getCanonicalName() + ".convertToBigInteger(L1)";
        final Table augmented = table.update(bigIntConversion);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(augmented.where("L1 > 100"), augmented.where("BI2 > 100")),
                new TableComparator(augmented.where("L1 < 100"), augmented.where("BI2 < 100")),
                new TableComparator(augmented.where("L1 >= 100"), augmented.where("BI2 >= 100")),
                new TableComparator(augmented.where("L1 <= 100"), augmented.where("BI2 <= 100")),

                new TableComparator(augmented.where("L1 > 100"),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, true))),
                new TableComparator(augmented.where("L1 < 100"),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, false))),
                new TableComparator(augmented.where("L1 >= 100"),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, true))),
                new TableComparator(augmented.where("L1 <= 100"),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, false))),

                new TableComparator(augmented.where("L1 > 95 && L1 <= 100"),
                        augmented.where(ComparableRangeFilter.makeForTest("BI2", BigInteger.valueOf(95),
                                BigInteger.valueOf(100), false, true))),
                new TableComparator(augmented.where("L1 > 95 && L1 < 100"),
                        augmented.where(ComparableRangeFilter.makeForTest("BI2", BigInteger.valueOf(95),
                                BigInteger.valueOf(100), false, false))),
                new TableComparator(augmented.where("L1 >= 95 && L1 < 100"),
                        augmented.where(ComparableRangeFilter.makeForTest("BI2", BigInteger.valueOf(95),
                                BigInteger.valueOf(100), true, false))),
                new TableComparator(augmented.where("L1 >= 95 && L1 <= 100"),
                        augmented.where(ComparableRangeFilter.makeForTest("BI2", BigInteger.valueOf(95),
                                BigInteger.valueOf(100), true, true))),
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testComparableRangeFilterCopies() {
        final Random random = new Random(0);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"L1"}, new LongGenerator(90, 110, 0.1)));

        final String bigIntConversion = "BI2=" + getClass().getCanonicalName() + ".convertToBigInteger(L1)";
        final Table augmented = table.update(bigIntConversion);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                // Test the SingleSidedComparableRangeFilter against copies
                new TableComparator(
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, true)),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, true).copy())),
                new TableComparator(
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, false)),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), false, false).copy())),
                new TableComparator(
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, true)),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, true).copy())),
                new TableComparator(
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, false)),
                        augmented.where(SingleSidedComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(100), true, false).copy())),

                // Test the ComparableRangeFilter against copies
                new TableComparator(
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), false, true)),
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), false, true)
                                .copy())),
                new TableComparator(
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), false, false)),
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), false, false)
                                .copy())),
                new TableComparator(
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), true, true)),
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), true, true)
                                .copy())),
                new TableComparator(
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), true, false)),
                        augmented.where(ComparableRangeFilter
                                .makeForTest("BI2", BigInteger.valueOf(95), BigInteger.valueOf(100), true, false)
                                .copy())),
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testBigTable() {
        final Table source = new QueryTable(
                RowSetFactory.flat(10_000_000L).toTracking(),
                Collections.singletonMap("A", RowKeyColumnSource.INSTANCE));
        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(0, 1000000L);
        final Table filtered = source.where(incrementalReleaseFilter);
        final Table result = filtered.where("A >= 6_000_000L", "A < 7_000_000L");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        while (filtered.size() < source.size()) {
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
        }

        assertEquals(1_000_000, result.size());
        assertEquals(6_000_000L, result.getColumnSource("A").getLong(result.getRowSet().firstRowKey()));
        assertEquals(6_999_999L, result.getColumnSource("A").getLong(result.getRowSet().get(result.size() - 1)));
    }

    @Test
    public void testBigTableInitial() {
        final Table source = new QueryTable(
                RowSetFactory.flat(10_000_000L).toTracking(),
                Collections.singletonMap("A", RowKeyColumnSource.INSTANCE));
        final Table result = source.where("A >= 6_000_000L", "A < 7_000_000L");

        assertEquals(1_000_000, result.size());
        assertEquals(6_000_000L, result.getColumnSource("A").getLong(result.getRowSet().firstRowKey()));
        assertEquals(6_999_999L, result.getColumnSource("A").getLong(result.getRowSet().get(result.size() - 1)));
    }

    @Test
    public void testBigTableIndexed() {
        final Random random = new Random(0);
        final int size = 100_000;

        final QueryTable source = getTable(size, random,
                initColumnInfos(
                        new String[] {"A"},
                        new LongGenerator(0, 1000, 0.01)));
        DataIndexer.getOrCreateDataIndex(source, "A");

        final Table result = source.where("A >= 600", "A < 700");
        Table sorted = result.sort("A");
        show(sorted);

        Assert.geq(sorted.getColumnSource("A").getLong(sorted.getRowSet().firstRowKey()), "lowest value", 600, "600");
        Assert.leq(sorted.getColumnSource("A").getLong(sorted.getRowSet().get(result.size() - 1)), "highest value", 699,
                "699");
    }

    @Test
    public void testFilterErrorInitial() {
        final QueryTable table = testRefreshingTable(
                i(2, 4, 6, 8).toTracking(),
                col("x", 1, 2, 3, 4),
                col("y", "a", "b", "c", null));

        try {
            final QueryTable whereResult = (QueryTable) table.where("y.length() > 0");
            Assert.statementNeverExecuted("Expected exception not thrown.");
        } catch (Throwable e) {
            Assert.eqTrue(e instanceof TableInitializationException,
                    "TableInitializationException expected.");
            e = e.getCause();
            Assert.eqTrue(e instanceof FormulaEvaluationException
                    && e.getCause() != null && e.getCause() instanceof NullPointerException,
                    "NPE causing FormulaEvaluationException expected.");
        }
    }

    @Test
    public void testFilterErrorUpdate() {
        final QueryTable table = testRefreshingTable(
                i(2, 4, 6).toTracking(),
                col("x", 1, 2, 3),
                col("y", "a", "b", "c"));

        final QueryTable whereResult = (QueryTable) table.where("y.length() > 0");

        Assert.eqFalse(table.isFailed(), "table.isFailed()");
        Assert.eqFalse(whereResult.isFailed(), "whereResult.isFailed()");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(8), col("x", 5), col("y", (String) null));
            table.notifyListeners(i(8), i(), i());
        });

        Assert.eqFalse(table.isFailed(), "table.isFailed()");

        // The where result should have failed, because the filter expression is invalid for the new data.
        Assert.eqTrue(whereResult.isFailed(), "whereResult.isFailed()");
    }

    // region Set table failures (DH-23666)

    /**
     * Assert that every error reported to the async client error notifier is one of {@code expected}, that is, one of
     * the failures the test itself caused. An engine error raised while propagating them is not acceptable.
     */
    private void assertOnlyReportedErrors(final Throwable... expected) {
        final Set<Throwable> allowed = Collections.newSetFromMap(new IdentityHashMap<>());
        allowed.addAll(Arrays.asList(expected));
        for (final Throwable reported : base.getUpdateErrors()) {
            assertTrue("unexpected error reported: " + reported, allowed.contains(reported));
        }
    }

    /**
     * A refilter of the unmatched rows evaluates the rows the upstream update modified only when the update modified a
     * column the filters read, as an ordinary update does.
     */
    @Test
    public void testUnmatchedRecomputeSkipsModifiesOfOtherColumns() {
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(10).toTracking(),
                intCol("Key", IntStream.range(0, 10).map(ii -> ii % 2).toArray()),
                intCol("Value", IntStream.range(0, 10).toArray()), intCol("Other", IntStream.range(0, 10).toArray()));
        final QueryTable setTable = testRefreshingTable(i(0).toTracking(), intCol("Key", 0));

        final Object barrier = new Object();
        try (final RowSetCapturingFilter valueFilter = new RowSetCapturingFilter(RawString.of("Value >= 0"))) {
            final Table result = source.where(Filter.and(valueFilter.withDeclaredBarriers(barrier),
                    keyIn(setTable).withRespectedBarriers(barrier)));
            assertEquals(5, result.size());
            valueFilter.reset();

            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            updateGraph.runWithinUnitTestCycle(() -> {
                final RowSet modified = RowSetFactory.flat(10);
                addToTable(source, modified, intCol("Key", IntStream.range(0, 10).map(ii -> ii % 2).toArray()),
                        intCol("Value", IntStream.range(0, 10).toArray()),
                        intCol("Other", IntStream.range(0, 10).map(ii -> -ii).toArray()));
                source.notifyListeners(new TableUpdateImpl(i(), i(), modified, RowSetShiftData.EMPTY,
                        source.newModifiedColumnSet("Other")));
                addToTable(setTable, i(1), intCol("Key", 1));
                setTable.notifyListeners(i(1), i(), i());
            });
            assertEquals(10, result.size());
            assertEquals("rows the value filter evaluated", 5, valueFilter.numRowsProcessed());
        }
    }

    private static DynamicWhereFilter keyIn(final Table setTable) {
        return new DynamicWhereFilter(setTable, true, new MatchPair("Key", "Key"));
    }

    /**
     * When a set table fails, every result filtered by it fails, exactly once, with the set's own error. Two filters in
     * one {@code where} share a result, and a second {@code where} over the same set shares the set's listener, so the
     * failure must reach each of those results once and only once.
     */
    @Test
    public void testSetFailureFailsEveryResultOnceWithTwoFiltersSharingOneResult() {
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(), intCol("Key", 1, 2, 3));
        final QueryTable setTable = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));

        // Copies of one filter share a single set listener; independent filters over the same table would not.
        final DynamicWhereFilter filter = keyIn(setTable);
        final Table twoFilters = source.where(Filter.and(filter.copy(), filter.copy()));
        final Table oneFilter = source.where(filter.copy());
        final FailureRecordingListener twoFiltersFailures = new FailureRecordingListener(twoFilters);
        final FailureRecordingListener oneFilterFailures = new FailureRecordingListener(oneFilter);
        assertFalse(twoFilters.isFailed());
        assertFalse(oneFilter.isFailed());

        final RuntimeException setError = new RuntimeException("set table failure");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> setTable.notifyListenersOnError(setError, null));
        }

        assertTrue("the result with two filters over the set must fail", twoFilters.isFailed());
        assertTrue("the result with one filter over the set must fail", oneFilter.isFailed());
        twoFiltersFailures.assertFailedOnceWith(setError);
        oneFilterFailures.assertFailedOnceWith(setError);
        assertOnlyReportedErrors(setError);
    }

    /**
     * When two set tables fail on the same cycle, a result filtered by both fails exactly once, and a result filtered
     * by only the second set still fails. The first failure to arrive fails the shared result; the second must not
     * disturb it, and must still reach every other result of its own set.
     */
    @Test
    public void testSetFailuresFailEveryResultOnceWhenTwoSetsFailInOneCycle() {
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(), intCol("Key", 1, 2, 3));
        final QueryTable firstSet = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));
        final QueryTable secondSet = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));

        // Copies of one filter share a single set listener, so both results hear about the second set from it.
        final DynamicWhereFilter secondSetFilter = keyIn(secondSet);
        final Table bothSets = source.where(Filter.and(keyIn(firstSet), secondSetFilter.copy()));
        final Table secondSetOnly = source.where(secondSetFilter.copy());
        final FailureRecordingListener bothSetsFailures = new FailureRecordingListener(bothSets);
        final FailureRecordingListener secondSetOnlyFailures = new FailureRecordingListener(secondSetOnly);
        assertFalse(bothSets.isFailed());
        assertFalse(secondSetOnly.isFailed());

        final RuntimeException firstError = new RuntimeException("first set table failure");
        final RuntimeException secondError = new RuntimeException("second set table failure");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> {
                firstSet.notifyListenersOnError(firstError, null);
                secondSet.notifyListenersOnError(secondError, null);
            });
        }

        assertTrue("the result over both sets must fail", bothSets.isFailed());
        assertTrue("the result over the second set alone must fail", secondSetOnly.isFailed());
        // Whichever set's failure arrives first is the one the shared result fails with; there must be only one.
        assertEquals(1, bothSetsFailures.failureCount());
        secondSetOnlyFailures.assertFailedOnceWith(secondError);
        assertOnlyReportedErrors(firstError, secondError);
    }

    /**
     * When a filter fails while refiltering the rows it asked to recompute, the where fails its result once and stops
     * listening to its source, as it does when a filter fails while filtering an ordinary update.
     */
    @Test
    public void testRefilterFailureRemovesListenerFromSource() {
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(), intCol("Key", 1, 2, 3));
        final FailOnRecomputeFilter filter = new FailOnRecomputeFilter();
        final Table result = source.where(filter);
        assertTrue(source.hasListeners());
        final FailureRecordingListener failures = new FailureRecordingListener(result);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(source, i(8), intCol("Key", 4));
                source.notifyListeners(i(8), i(), i());
                filter.failOnRecompute();
            });
        }
        assertTrue(result.isFailed());
        failures.assertFailedOnceWith(filter.failure);
        assertFalse("the failed where must stop listening to its source", source.hasListeners());
    }

    /**
     * A refreshing filter that matches every row until {@link #failOnRecompute()} asks its result to recompute, after
     * which it fails.
     */
    private static final class FailOnRecomputeFilter extends WhereFilterImpl {
        private final RuntimeException failure = new RuntimeException("refilter failure");
        private RecomputeListener listener;
        private boolean failing;

        private void failOnRecompute() {
            failing = true;
            listener.requestRecompute();
        }

        @Override
        public List<String> getColumns() {
            return List.of();
        }

        @Override
        public List<String> getColumnArrays() {
            return List.of();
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
            if (failing) {
                throw failure;
            }
            return selection.copy();
        }

        @Override
        public boolean isSimpleFilter() {
            return true;
        }

        @Override
        public boolean isRefreshing() {
            return true;
        }

        @Override
        public void setRecomputeListener(final RecomputeListener listener) {
            this.listener = listener;
            listener.setIsRefreshing(true);
        }

        @Override
        public WhereFilter copy() {
            return new FailOnRecomputeFilter();
        }
    }

    /**
     * When a set table fails on the same cycle its source ticks, the result fails exactly once, on that cycle, with the
     * set's error. The source update must not be applied to a result whose set is gone, and it must not produce a
     * second notification of any kind.
     */
    @Test
    public void testSetFailureWhileSourceTicksFailsResultOnce() {
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(), intCol("Key", 1, 2, 3));
        final QueryTable setTable = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));

        final Table result = source.where(keyIn(setTable));
        final FailureRecordingListener failures = new FailureRecordingListener(result);
        assertFalse(result.isFailed());

        final RuntimeException setError = new RuntimeException("set table failure");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> {
                setTable.notifyListenersOnError(setError, null);
                addToTable(source, i(8), intCol("Key", 1));
                source.notifyListeners(i(8), i(), i());
            });
        }

        assertTrue("the result must fail on the cycle its set failed", result.isFailed());
        failures.assertFailedOnceWith(setError);
        assertOnlyReportedErrors(setError);
    }

    /**
     * A {@code where} over a static source with a refreshing set is driven by a where listener with no recorder, which
     * hears only from its filters. When the set fails, that listener must fail the result exactly once, with the set's
     * error.
     */
    @Test
    public void testStaticSourceSetFailureFailsResultOnce() {
        final QueryTable source = testTable(i(2, 4, 6).toTracking(), intCol("Key", 1, 2, 3));
        final QueryTable setTable = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));

        final Table result = source.where(keyIn(setTable));
        assertTrue("a static source filtered by a refreshing set is refreshing", result.isRefreshing());
        final FailureRecordingListener failures = new FailureRecordingListener(result);
        assertFalse(result.isFailed());

        final RuntimeException setError = new RuntimeException("set table failure");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> setTable.notifyListenersOnError(setError, null));
        }

        assertTrue("the result must fail on the cycle its set failed", result.isFailed());
        failures.assertFailedOnceWith(setError);
        assertOnlyReportedErrors(setError);
    }

    /**
     * A filter error fails the result from outside its listener's notification. When the set table fails afterwards,
     * the failure request that reaches the listener must leave the already-failed result alone, rather than failing it
     * a second time, and must not surface as an engine error.
     */
    @Test
    public void testSetFailureAfterAFilterErrorLeavesTheFailedResultAlone() {
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(),
                intCol("Key", 1, 2, 3), col("y", "a", "b", "c"));
        final QueryTable setTable = testRefreshingTable(i(0).toTracking(), intCol("Key", 1));

        final Table result =
                source.where(Filter.and(keyIn(setTable), WhereFilterFactory.getExpression("y.length() > 0")));
        final FailureRecordingListener failures = new FailureRecordingListener(result);
        assertFalse(result.isFailed());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final RuntimeException setError = new RuntimeException("set table failure");
        try (final SafeCloseable ignored = base.new ErrorExpectation()) {
            // A null y makes the formula filter throw, which fails the result through the filter error path.
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(source, i(8), intCol("Key", 1), col("y", (String) null));
                source.notifyListeners(i(8), i(), i());
            });
            assertTrue("the filter error must fail the result", result.isFailed());
            assertEquals(1, failures.failureCount());

            updateGraph.runWithinUnitTestCycle(() -> setTable.notifyListenersOnError(setError, null));
        }

        assertEquals("the set failure must not fail the result a second time", 1, failures.failureCount());
        for (final Throwable reported : base.getUpdateErrors()) {
            assertTrue("unexpected error reported: " + reported,
                    reported == setError || reported instanceof FormulaEvaluationException);
        }
    }

    // endregion Set table failures (DH-23666)

    @Test
    public void testMatchFilterFallback() {
        final Table table = emptyTable(10).update("X=i");
        ExecutionContext.getContext().getQueryScope().putParam("var1", 10);
        ExecutionContext.getContext().getQueryScope().putParam("var2", 20);

        final MutableBoolean called = new MutableBoolean(false);
        final MatchFilter filter = new MatchFilter(
                new CachingSupplier<>(() -> {
                    called.setValue(true);
                    return (ConditionFilter) ConditionFilter.createConditionFilter("var1 != var2");
                }),
                MatchOptions.builder().caseInsensitive(true).inverted(true).build(),
                "var1", new String[] {"var2"}, null);

        final Table result = table.where(filter);
        assertTableEquals(table, result);

        Assert.eqTrue(called.booleanValue(), "called.booleanValue()");
    }

    @Test
    public void testRangeFilterFallback() {
        final Table table = emptyTable(10).update("X=i");
        ExecutionContext.getContext().getQueryScope().putParam("var1", 10);
        ExecutionContext.getContext().getQueryScope().putParam("var2", 20);

        final RangeFilter filter = new RangeFilter(
                "0", Condition.LESS_THAN, "var2", "0 < var2", FormulaParserConfiguration.parser);

        final Table result = table.where(filter);
        assertTableEquals(table, result);

        final WhereFilter realFilter = filter.getRealFilter();
        Assert.eqTrue(realFilter instanceof ConditionFilter, "realFilter instanceof ConditionFilter");
    }

    @Test
    public void testEnsureColumnsTakePrecedence() {
        final Table table = emptyTable(10).update("X=i", "Y=i%2");
        ExecutionContext.getContext().getQueryScope().putParam("Y", 5);

        {
            final Table r1 = table.where("X == Y");
            final Table r2 = table.where("Y == X");
            Assert.equals(r1.getRowSet(), "r1.getRowSet()", RowSetFactory.flat(2));
            assertTableEquals(r1, r2);
        }

        {
            final Table r1 = table.where("X >= Y");
            final Table r2 = table.where("Y <= X");
            Assert.equals(r1.getRowSet(), "r1.getRowSet()", RowSetFactory.flat(10));
            assertTableEquals(r1, r2);
        }

        {
            final Table r1 = table.where("X > Y");
            final Table r2 = table.where("Y < X");
            Assert.equals(r1.getRowSet(), "r1.getRowSet()", RowSetFactory.fromRange(2, 9));
            assertTableEquals(r1, r2);
        }

        {
            final Table r1 = table.where("X < Y");
            final Table r2 = table.where("Y > X");
            Assert.equals(r1.getRowSet(), "r1.getRowSet()", RowSetFactory.empty());
            assertTableEquals(r1, r2);
        }

        {
            final Table r1 = table.where("X <= Y");
            final Table r2 = table.where("Y >= X");
            Assert.equals(r1.getRowSet(), "r1.getRowSet()", RowSetFactory.flat(2));
            assertTableEquals(r1, r2);
        }
    }

    @Test
    public void testEnsureColumnArraysTakePrecedence() {
        final Table table = emptyTable(10).update("X = i", "Y = ii == 1 ? 5 : -1");
        ExecutionContext.getContext().getQueryScope().putParam("Y_", new int[] {0, 4, 0});

        {
            final Table result = table.where("X == Y_[1]");
            Assert.equals(result.getRowSet(), "result.getRowSet()", RowSetFactory.fromKeys(5));

            // check that the mirror matches the expected result
            final Table mResult = table.where("Y_[1] == X");
            assertTableEquals(result, mResult);
        }

        {
            final Table result = table.where("X < Y_[1]");
            Assert.equals(result.getRowSet(), "result.getRowSet()", RowSetFactory.flat(5));

            // check that the mirror matches the expected result
            final Table mResult = table.where("Y_[1] > X");
            assertTableEquals(result, mResult);
        }

        // note that array access doesn't match the RangeFilter/MatchFilter regex, so let's try to override the
        // array access with a type that would otherwise work.
        ExecutionContext.getContext().getQueryScope().putParam("Y_", 4);
        try {
            table.where("X == Y_");
            // noinspection ThrowableNotThrown
            Assert.statementNeverExecuted();
        } catch (IllegalArgumentException expected) {

        }
    }

    @Test
    public void testIntToByteCoercion() {
        final Table table = emptyTable(11).update("X = ii % 2 == 0 ? (byte) ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", byte.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testIntToShortCoercion() {
        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? (short) ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", short.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testLongToIntCoercion() {
        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? (int) ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", int.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_LONG);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5L);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testIntToLongCoercion() {
        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", long.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testIntToFloatCoercion() {
        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? (float) ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", float.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testIntToDoubleCoercion() {
        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? (double) ii : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", double.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);
    }

    @Test
    public void testBigIntegerCoercion() {
        ExecutionContext.getContext().getQueryLibrary().importClass(BigInteger.class);

        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? BigInteger.valueOf(ii) : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", BigInteger.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);

        // let's also test BigDecimal -> BigInteger conversion; note that conversion does not round
        ExecutionContext.getContext().getQueryScope().putParam("bd_5", BigDecimal.valueOf(5.8));
        final Table bd_result = table.where("X >= bd_5");
        assertTableEquals(range_result, bd_result);
    }

    @Test
    public void testBigDecimalCoercion() {
        ExecutionContext.getContext().getQueryLibrary().importClass(BigDecimal.class);

        final Table table = emptyTable(11).update("X= ii % 2 == 0 ? BigDecimal.valueOf(ii) : null");
        final Class<Object> colType = table.getDefinition().getColumn("X").getDataType();
        Assert.eq(colType, "colType", BigDecimal.class);

        ExecutionContext.getContext().getQueryScope().putParam("real_null", null);
        ExecutionContext.getContext().getQueryScope().putParam("val_null", QueryConstants.NULL_INT);
        ExecutionContext.getContext().getQueryScope().putParam("val_5", 5);

        final Table real_null_result = table.where("X == real_null");
        final Table null_result = table.where("X == val_null");
        Assert.eq(null_result.size(), "null_result.size()", 5);
        assertTableEquals(real_null_result, null_result);

        final Table range_result = table.where("X >= val_5");
        Assert.eq(range_result.size(), "range_result.size()", 3);

        // let's also test BigInteger -> BigDecimal conversion
        ExecutionContext.getContext().getQueryScope().putParam("bi_5", BigInteger.valueOf(5));
        final Table bi_result = table.where("X >= bi_5");
        assertTableEquals(range_result, bi_result);
    }

    @Test
    public void testWhereFilterEquality() {
        final Table x = TableTools.newTable(intCol("A", 1, 2, 3), intCol("B", 4, 2, 1), stringCol("S", "A", "B", "C"));

        final WhereFilter f1 = WhereFilterFactory.getExpression("A in 7");
        final WhereFilter f2 = WhereFilterFactory.getExpression("A in 8");
        final WhereFilter f3 = WhereFilterFactory.getExpression("A in 7");

        final Table ignored = x.where(Filter.and(f1, f2, f3));

        assertEquals(f1, f3);
        assertNotEquals(f1, f2);
        assertNotEquals(f2, f3);

        final WhereFilter fa = WhereFilterFactory.getExpression("A in 7");
        final WhereFilter fb = WhereFilterFactory.getExpression("B in 7");
        final WhereFilter fap = WhereFilterFactory.getExpression("A not in 7");

        final Table ignored2 = x.where(Filter.and(fa, fb, fap));

        assertNotEquals(fa, fb);
        assertNotEquals(fa, fap);
        assertNotEquals(fb, fap);

        final WhereFilter fs = WhereFilterFactory.getExpression("S icase in `A`");
        final WhereFilter fs2 = WhereFilterFactory.getExpression("S icase in `A`, `B`, `C`");
        final WhereFilter fs3 = WhereFilterFactory.getExpression("S icase in `A`, `B`, `C`");
        final Table ignored3 = x.where(Filter.and(fs, fs2, fs3));
        assertNotEquals(fs, fs2);
        assertNotEquals(fs, fs3);
        assertEquals(fs2, fs3);

        final WhereFilter fof1 = WhereFilterFactory.getExpression("A = B");
        final WhereFilter fof2 = WhereFilterFactory.getExpression("A = B");
        final Table ignored4 = x.where(fof1);
        final Table ignored5 = x.where(fof2);
        // the ConditionFilters do not compare as equal, so this is unfortunate, but expected behavior
        assertNotEquals(fof1, fof2);
    }

    /**
     * Test column sources that simulate push-down operations.
     */
    private static class PushdownColumnSourceHeler {
        static void pushdownFilter(
                final WhereFilter filter,
                final RowSet selection,
                final boolean usePrev,
                final ColumnSource<?> source,
                final double maybePercentage,
                final Consumer<PushdownResult> onComplete) {
            try (final SafeCloseable ignored = LivenessScopeStack.open()) {
                final String colName = filter.getColumns().get(0);
                final Map<String, ColumnSource<?>> csMap = Collections.singletonMap(colName, source);
                final Table dummy = new QueryTable(selection.copy().toTracking(), csMap);

                try (final WritableRowSet matches = filter.filter(selection, selection, dummy, usePrev)) {
                    final long size = matches.size();
                    final long maybeSize = (long) (size * maybePercentage);
                    try (
                            final WritableRowSet addedRowSet = matches.subSetByPositionRange(0, maybeSize);
                            final WritableRowSet maybeRowSet = matches.subSetByPositionRange(maybeSize, size)) {
                        // Obvious these row sets do not overlap
                        onComplete.accept(PushdownResult.of(selection, addedRowSet, maybeRowSet));
                    }
                }
            }
        }
    }

    private static class PushdownIntTestSource extends IntTestSource {
        private static final AtomicInteger counter = new AtomicInteger(0);

        private final long pushdownCost;
        private final double maybePercentage;

        private int encounterOrder = -1;

        public PushdownIntTestSource(RowSet rowSet, long pushdownCost, double maybePercentage, int... data) {
            super(rowSet, IntChunk.chunkWrap(data));
            this.pushdownCost = pushdownCost;
            this.maybePercentage = maybePercentage;
        }

        @Override
        public void estimatePushdownFilterCost(WhereFilter filter, RowSet selection, boolean usePrev,
                PushdownFilterContext context, JobScheduler jobScheduler, LongConsumer onComplete,
                Consumer<Exception> onError) {
            onComplete.accept(pushdownCost);
        }

        @Override
        public void pushdownFilter(final WhereFilter filter, final RowSet input,
                final boolean usePrev, final PushdownFilterContext context,
                final long costCeiling, final JobScheduler jobScheduler, final Consumer<PushdownResult> onComplete,
                final Consumer<Exception> onError) {
            encounterOrder = counter.getAndIncrement();
            PushdownColumnSourceHeler.pushdownFilter(filter, input, usePrev, this, maybePercentage, onComplete);
        }

        public static void resetCounter() {
            counter.set(0);
        }

        public int getEncounterOrder() {
            return encounterOrder;
        }
    }

    @Test
    public void testWherePushdownSingleColumn() {
        final WritableRowSet rowSet = RowSetFactory.flat(5);
        final Map<String, ColumnSource<?>> csMap = Map.of(
                "A", new PushdownIntTestSource(rowSet, 100L, 0.5, 1, 2, 3, 4, 5),
                "B", new PushdownIntTestSource(rowSet, 90L, 0.0, 1, 2, 3, 4, 5),
                "C", new PushdownIntTestSource(rowSet, 80L, 1.0, 1, 2, 3, 4, 5));

        final Table source = new QueryTable(rowSet.toTracking(), csMap);
        Table result;

        final WhereFilter f1 = WhereFilterFactory.getExpression("A <= 4");
        result = source.where(f1);
        try (final RowSet expected = i(0, 1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f2 = WhereFilterFactory.getExpression("A >= 2");
        result = source.where(Filter.and(f1, f2));
        try (final RowSet expected = i(1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f3 = WhereFilterFactory.getExpression("B <= 4");
        result = source.where(f3);
        try (final RowSet expected = i(0, 1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f4 = WhereFilterFactory.getExpression("B >= 2");
        result = source.where(Filter.and(f3, f4));
        try (final RowSet expected = i(1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f5 = WhereFilterFactory.getExpression("C <= 4");
        result = source.where(f5);
        try (final RowSet expected = i(0, 1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f6 = WhereFilterFactory.getExpression("C >= 2");
        result = source.where(Filter.and(f5, f6));
        try (final RowSet expected = i(1, 2, 3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
    }

    /**
     * Validate that user filter order is maintained when pushdown filter costs are equal.
     */
    @Test
    public void testWherePushdownUserOrder() {
        final WritableRowSet rowSet = RowSetFactory.flat(10);

        // Thse have the same cost, so user order should be followed.
        final PushdownIntTestSource sourceA =
                new PushdownIntTestSource(rowSet, 100L, 0.5, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        final PushdownIntTestSource sourceB =
                new PushdownIntTestSource(rowSet, 100L, 0.0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        final PushdownIntTestSource sourceC =
                new PushdownIntTestSource(rowSet, 100L, 1.0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);

        final Map<String, ColumnSource<?>> csMap = Map.of("A", sourceA, "B", sourceB, "C", sourceC);

        final Table source = new QueryTable(rowSet.toTracking(), csMap);
        Table result;

        // Two column test #1
        PushdownIntTestSource.resetCounter();
        result = source.where("A <= 4", "B >= 2");
        try (final RowSet expected = i(2, 3, 4)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceA.getEncounterOrder() == 0, "sourceA.getEncounterOrder()");
        Assert.eqTrue(sourceB.getEncounterOrder() == 1, "sourceB.getEncounterOrder()");

        // Two column test #2
        PushdownIntTestSource.resetCounter();
        result = source.where("B >= 2", "A <= 4");
        try (final RowSet expected = i(2, 3, 4)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceB.getEncounterOrder() == 0, "sourceB.getEncounterOrder()");
        Assert.eqTrue(sourceA.getEncounterOrder() == 1, "sourceA.getEncounterOrder()");

        // Two column test #3
        PushdownIntTestSource.resetCounter();
        result = source.where("C = 3", "A <= 4");
        try (final RowSet expected = i(3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceC.getEncounterOrder() == 0, "sourceC.getEncounterOrder()");
        Assert.eqTrue(sourceA.getEncounterOrder() == 1, "sourceA.getEncounterOrder()");

        // Three column test #1
        PushdownIntTestSource.resetCounter();
        result = source.where("A <= 4", "B >= 2", "C=3");
        try (final RowSet expected = i(3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceA.getEncounterOrder() == 0, "sourceA.getEncounterOrder()");
        Assert.eqTrue(sourceB.getEncounterOrder() == 1, "sourceB.getEncounterOrder()");
        Assert.eqTrue(sourceC.getEncounterOrder() == 2, "sourceC.getEncounterOrder()");

        // Three column test #2
        PushdownIntTestSource.resetCounter();
        result = source.where("B >= 2", "A <= 4", "C=3");
        try (final RowSet expected = i(3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceB.getEncounterOrder() == 0, "sourceB.getEncounterOrder()");
        Assert.eqTrue(sourceA.getEncounterOrder() == 1, "sourceA.getEncounterOrder()");
        Assert.eqTrue(sourceC.getEncounterOrder() == 2, "sourceC.getEncounterOrder()");

        // Three column test #3
        PushdownIntTestSource.resetCounter();
        result = source.where("C=3", "A <= 4", "B >= 2");
        try (final RowSet expected = i(3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceC.getEncounterOrder() == 0, "sourceC.getEncounterOrder()");
        Assert.eqTrue(sourceA.getEncounterOrder() == 1, "sourceA.getEncounterOrder()");
        Assert.eqTrue(sourceB.getEncounterOrder() == 2, "sourceB.getEncounterOrder()");

        // Three column test #4
        PushdownIntTestSource.resetCounter();
        result = source.where("A <= 4", "C=3", "B >= 2");
        try (final RowSet expected = i(3)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
        Assert.eqTrue(sourceA.getEncounterOrder() == 0, "sourceA.getEncounterOrder()");
        Assert.eqTrue(sourceC.getEncounterOrder() == 1, "sourceC.getEncounterOrder()");
        Assert.eqTrue(sourceB.getEncounterOrder() == 2, "sourceB.getEncounterOrder()");
    }

    /**
     * A pushdown source that, like a real one, declines to push down again once its pushdown has run at a cost at least
     * its own, and that records the input row sets it is given and the results it hands out. It reports the first
     * {@code matchFraction} of the rows its filter matches as matches, and the rest as maybe matches.
     */
    private static class RecordingPushdownIntTestSource extends IntTestSource {
        private final long pushdownCost;
        private final double matchFraction;

        private final List<RowSet> inputs = new ArrayList<>();
        private final List<PushdownResult> results = new ArrayList<>();

        private RecordingPushdownIntTestSource(RowSet rowSet, long pushdownCost, double matchFraction,
                int... data) {
            super(rowSet, IntChunk.chunkWrap(data));
            this.pushdownCost = pushdownCost;
            this.matchFraction = matchFraction;
        }

        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            return new BasePushdownFilterContextImpl(filter, filterSources);
        }

        @Override
        public void estimatePushdownFilterCost(WhereFilter filter, RowSet selection, boolean usePrev,
                PushdownFilterContext context, JobScheduler jobScheduler, LongConsumer onComplete,
                Consumer<Exception> onError) {
            onComplete.accept(context.executedFilterCost() >= pushdownCost
                    ? PushdownResult.UNSUPPORTED_ACTION_COST
                    : pushdownCost);
        }

        @Override
        public void pushdownFilter(final WhereFilter filter, final RowSet input,
                final boolean usePrev, final PushdownFilterContext context,
                final long costCeiling, final JobScheduler jobScheduler, final Consumer<PushdownResult> onComplete,
                final Consumer<Exception> onError) {
            inputs.add(input);
            PushdownColumnSourceHeler.pushdownFilter(filter, input, usePrev, this, matchFraction, result -> {
                results.add(result);
                onComplete.accept(result);
            });
        }

        private void assertAllClosed() {
            assertFalse("sanity: the source must have pushed down", results.isEmpty());
            for (final RowSet input : inputs) {
                assertClosed("pushdown input", input);
            }
            for (final PushdownResult result : results) {
                assertClosed("pushdown result match", result.match());
                assertClosed("pushdown result maybeMatch", result.maybeMatch());
            }
        }
    }

    /**
     * A filter that records the row sets it returns, so that a test can check the engine released them.
     * <p>
     * A filter's result belongs to its caller, here the filter driver, which must close it or move its contents into
     * another row set. The leak tests below use this filter to check that every result was released. It extends
     * {@link RowSetCapturingFilter} only to reuse its delegation to the wrapped filter; the captured input copies are
     * unused, and are closed with the filter.
     */
    private static class OutputRecordingFilter extends RowSetCapturingFilter {
        // References to the returned row sets themselves, not copies: a copy is never closed by the engine, so it could
        // not show whether the original was released. They are owned by the engine and not safe to read, so this
        // filter never closes or inspects their contents.
        private final List<RowSet> outputs = new ArrayList<>();

        private OutputRecordingFilter(final Filter filter) {
            super(filter);
        }

        @NotNull
        @Override
        public WritableRowSet filter(
                @NotNull RowSet selection, @NotNull RowSet fullSet, @NotNull Table table, boolean usePrev) {
            final WritableRowSet output = super.filter(selection, fullSet, table, usePrev);
            synchronized (outputs) {
                outputs.add(output);
            }
            return output;
        }

        /**
         * Returns this filter, rather than a copy wrapping a copied inner filter as the base does, so that a result
         * produced by any copy the engine makes is recorded in {@link #outputs}.
         */
        @Override
        public WhereFilter copy() {
            return this;
        }

        /**
         * Asserts that the filter ran, and that the engine released every row set it returned.
         */
        private void assertAllClosed() {
            assertFalse("sanity: the filter must have run", outputs.isEmpty());
            for (final RowSet output : outputs) {
                assertClosed("filter output", output);
            }
        }
    }

    /**
     * A row set that has been closed, or whose contents were moved into a tracking row set, has released its contents.
     */
    private static void assertClosed(final String description, final RowSet rowSet) {
        assertNull(description + " must be closed", ((WritableRowSetImpl) rowSet).getInnerSet());
    }

    /**
     * A pushdown that resolves every row replaces the filter input with its matches; both the replaced input and the
     * pushdown result must be closed.
     */
    @Test
    public void testWherePushdownFullyResolvingClosesResources() {
        final WritableRowSet rowSet = RowSetFactory.flat(5);
        final RecordingPushdownIntTestSource sourceA =
                new RecordingPushdownIntTestSource(rowSet, 100L, 1.0, 1, 2, 3, 4, 5);
        final Table source = new QueryTable(rowSet.toTracking(), Map.of("A", sourceA));

        final Table result = source.where("A <= 4");
        try (final RowSet expected = i(0, 1, 2, 3)) {
            assertEquals(expected, result.getRowSet());
        }
        sourceA.assertAllClosed();
    }

    /**
     * A pushdown that leaves maybe rows, after which another filter becomes cheapest, stores its result for its final
     * filter to use later. Every input it replaced, every pushdown result and every row set the final filter produced
     * must be closed.
     */
    @Test
    public void testWherePushdownDeferredClosesResources() {
        final WritableRowSet rowSet = RowSetFactory.flat(5);
        // A is cheapest, and reports half its matches as maybe rows. It then declines to push down again, which makes B
        // cheapest, and B resolves every row.
        final RecordingPushdownIntTestSource sourceA =
                new RecordingPushdownIntTestSource(rowSet, 50L, 0.5, 1, 2, 3, 4, 5);
        final RecordingPushdownIntTestSource sourceB =
                new RecordingPushdownIntTestSource(rowSet, 100L, 1.0, 1, 2, 3, 4, 5);
        final Table source = new QueryTable(rowSet.toTracking(), Map.of("A", sourceA, "B", sourceB));

        try (final OutputRecordingFilter filterA = new OutputRecordingFilter(RawString.of("A <= 4"))) {
            final Table result = source.where(Filter.and(filterA, RawString.of("B >= 2")));
            try (final RowSet expected = i(1, 2, 3)) {
                assertEquals(expected, result.getRowSet());
            }
            assertEquals("sanity: A must have pushed down once", 1, sourceA.results.size());
            assertEquals("sanity: B must have pushed down once", 1, sourceB.results.size());
            sourceA.assertAllClosed();
            sourceB.assertAllClosed();
            filterA.assertAllClosed();
        }
    }

    /**
     * A disjunction accumulates its components' results; every one of them must be closed or become the result.
     */
    @Test
    public void testDisjunctiveFilterClosesComponentResults() {
        final Table source = TableTools.emptyTable(10).update("A = i");
        try (final OutputRecordingFilter filterA = new OutputRecordingFilter(RawString.of("A < 3"));
                final OutputRecordingFilter filterB = new OutputRecordingFilter(RawString.of("A > 7"))) {
            final Table result = source.where(Filter.or(filterA, filterB));
            try (final RowSet expected = i(0, 1, 2, 8, 9)) {
                assertEquals(expected, result.getRowSet());
            }
            filterA.assertAllClosed();
            filterB.assertAllClosed();
        }
    }

    /**
     * When a later component of a disjunction throws, the results accumulated from the earlier ones must be closed.
     */
    @Test
    public void testDisjunctiveFilterClosesComponentResultsOnError() {
        final Table source = TableTools.emptyTable(10).update("A = i");
        try (final OutputRecordingFilter filterA = new OutputRecordingFilter(RawString.of("A < 3"));
                final RowSetCapturingFilter filterB = new RowSetCapturingFilter(RawString.of("A > 7")) {
                    @NotNull
                    @Override
                    public WritableRowSet filter(
                            @NotNull RowSet selection, @NotNull RowSet fullSet, @NotNull Table table,
                            boolean usePrev) {
                        throw new IllegalStateException("injected component failure");
                    }

                    @Override
                    public WhereFilter copy() {
                        return this;
                    }
                }) {
            final Exception thrown = assertThrows(Exception.class, () -> source.where(Filter.or(filterA, filterB)));
            boolean found = false;
            for (Throwable t = thrown; t != null; t = t.getCause()) {
                found |= "injected component failure".equals(t.getMessage());
            }
            assertTrue("injected failure not found in cause chain of " + thrown, found);
            filterA.assertAllClosed();
        }
    }

    /**
     * A disjunction of no filters matches nothing, and so does the inverse of a conjunction of no filters.
     */
    @Test
    public void testEmptyDisjunctionMatchesNothing() {
        final Table source = TableTools.emptyTable(10);
        final WhereFilter emptyOr = DisjunctiveFilter.makeDisjunctiveFilter();
        final WhereFilter emptyAnd = ConjunctiveFilter.makeConjunctiveFilter();
        try (final WritableRowSet orResult =
                emptyOr.filter(source.getRowSet(), source.getRowSet(), source, false);
                final WritableRowSet andInverseResult =
                        emptyAnd.filterInverse(source.getRowSet(), source.getRowSet(), source, false)) {
            assertTrue("an empty disjunction matches nothing, but matched " + orResult, orResult.isEmpty());
            assertTrue("the inverse of an empty conjunction matches nothing, but matched " + andInverseResult,
                    andInverseResult.isEmpty());
        }
    }

    /**
     * An {@link AbstractColumnSource} -- so it resolves as its own pushdown matcher -- whose pushdown context
     * construction fails.
     */
    private static final class ThrowingPushdownContextSource extends IntegerArraySource {
        static final String MESSAGE = "injected pushdown context construction failure";

        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            throw new IllegalStateException(MESSAGE);
        }
    }

    private static QueryTable makePushdownContextTable(final IntegerArraySource source) {
        final int size = 100;
        source.ensureCapacity(size, false);
        for (int ii = 0; ii < size; ii++) {
            source.set(ii, ii);
        }
        return new QueryTable(RowSetFactory.flat(size).toTracking(), Map.of("X", source));
    }

    private static void assertInjectedPushdownFailure(final Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t instanceof IllegalStateException && ThrowingPushdownContextSource.MESSAGE.equals(t.getMessage())) {
                return;
            }
        }
        throw new AssertionError("injected failure not found in cause chain of " + thrown, thrown);
    }

    /**
     * A failure while constructing a filter's pushdown context is a broken engine invariant, so it must fail the
     * {@code where()} loudly, with the failure as the cause, rather than silently degrade to plain filtering.
     */
    @Test
    public void testPushdownContextConstructionFailureFailsTheOperation() {
        final QueryTable table = makePushdownContextTable(new ThrowingPushdownContextSource());

        final TableInitializationException thrown =
                assertThrows(TableInitializationException.class, () -> table.where("X >= 50"));
        assertInjectedPushdownFailure(thrown);
    }

    /** An {@link Error} that {@link ErrorPushdownContextSource} throws, distinguishable from any other. */
    private static final class InjectedPushdownError extends Error {
        InjectedPushdownError() {
            super("injected pushdown context construction error");
        }
    }

    /** An {@link AbstractColumnSource} whose pushdown context construction throws an {@link Error}. */
    private static final class ErrorPushdownContextSource extends IntegerArraySource {
        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            throw new InjectedPushdownError();
        }
    }

    /** An {@link AbstractColumnSource} whose pushdown contexts record whether they were closed. */
    private static final class CloseTrackingPushdownContextSource extends IntegerArraySource {
        final List<MutableBoolean> contextsClosed = Collections.synchronizedList(new ArrayList<>());

        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            final MutableBoolean closed = new MutableBoolean(false);
            contextsClosed.add(closed);
            return new BasePushdownFilterContextImpl(filter, filterSources) {
                @Override
                public void close() {
                    closed.setTrue();
                    super.close();
                }
            };
        }
    }

    /**
     * An {@link Error} while constructing one filter's pushdown context must not leak the contexts already built for
     * the filters before it.
     */
    @Test
    public void testPushdownContextConstructionErrorClosesEarlierContexts() {
        final int size = 100;
        final CloseTrackingPushdownContextSource tracking = new CloseTrackingPushdownContextSource();
        final ErrorPushdownContextSource failing = new ErrorPushdownContextSource();
        for (final IntegerArraySource source : List.of(tracking, failing)) {
            source.ensureCapacity(size, false);
            for (int ii = 0; ii < size; ii++) {
                source.set(ii, ii);
            }
        }
        final QueryTable table = new QueryTable(RowSetFactory.flat(size).toTracking(),
                Map.of("X", tracking, "Y", failing));

        final Throwable thrown = assertThrows(Throwable.class, () -> table.where("X >= 50", "Y >= 50"));
        boolean found = false;
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            found |= t instanceof InjectedPushdownError;
        }
        assertTrue("injected error not found in cause chain of " + thrown, found);

        assertFalse("sanity: the first filter built a context", tracking.contextsClosed.isEmpty());
        for (final MutableBoolean closed : tracking.contextsClosed) {
            assertTrue("the first filter's context must be closed", closed.booleanValue());
        }
    }

    /**
     * A fresh 100-row table with {@code A = ii % 3}. Only the instances the caller indexes carry a data index. The
     * modulus matters: with {@code % 10} the index table would have 10 rows in {@code A} order, and {@code ii % 2 == 0}
     * evaluated against it would coincidentally agree with the source predicate.
     */
    private static QueryTable makeVirtualRowVariableTable() {
        return (QueryTable) testRefreshingTable(RowSetFactory.flat(100).toTracking()).update("A = (int) (ii % 3)");
    }

    /**
     * Runs {@code A = 1 || ii % 2 == 0}, a disjunction {@code where()} cannot split, against an indexed table and
     * against an unindexed oracle, and requires the two to agree. If the composed filter were pushed down to the data
     * index, {@code ii} would be evaluated against the 3-row index table and select whole {@code A} groups instead of
     * the even source rows.
     */
    private void assertVirtualRowVariableDisjunctionNotPushedDown(final UnaryOperator<Filter> wrapper) {
        assertIndexedWhereMatchesUnindexed(
                wrapper.apply(Filter.or(RawString.of("A = 1"), RawString.of("ii % 2 == 0"))));
    }

    /**
     * Returns a fresh {@link #makeVirtualRowVariableTable()} with a cached data index on {@code A}. where() only uses
     * fully-populated indexes (WhereListener.extractFilterDataIndexMap checks tableIsCached()), so the index table is
     * materialized; otherwise the table would take the plain filtering path.
     */
    private static QueryTable makeIndexedVirtualRowVariableTable() {
        final QueryTable indexedTable = makeVirtualRowVariableTable();
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(indexedTable, "A");
        dataIndex.table();
        assertTrue("the data index must be cached for where() to consider it", dataIndex.tableIsCached());
        return indexedTable;
    }

    /**
     * Runs {@code filter} against an indexed {@link #makeVirtualRowVariableTable()} and against an unindexed oracle,
     * and requires the two to agree.
     */
    private void assertIndexedWhereMatchesUnindexed(final Filter filter) {
        final QueryTable indexedTable = makeIndexedVirtualRowVariableTable();

        // Pin the flag on both sides so the comparison holds whatever the test JVM's configured default is; tearDown
        // restores it.
        final Table oracle;
        QueryTable.USE_DATA_INDEX_FOR_WHERE = false;
        oracle = makeVirtualRowVariableTable().where(filter).coalesce();

        QueryTable.USE_DATA_INDEX_FOR_WHERE = true;
        assertTableEquals(oracle, indexedTable.where(filter).coalesce());
    }

    /**
     * A composed filter that uses virtual row variables must not be pushed down to a data index (see
     * {@code ComposedFilter#hasVirtualRowVariables()}).
     */
    @Test
    public void testVirtualRowVariableDisjunctionNotPushedDownToDataIndex() {
        assertVirtualRowVariableDisjunctionNotPushedDown(UnaryOperator.identity());
    }

    /**
     * The same through a barrier wrapper, which must report the wrapped filter's virtual row variables (see
     * {@code WhereFilterDelegatingBase#hasVirtualRowVariables()}).
     */
    @Test
    public void testBarrierWrappedVirtualRowVariableDisjunctionNotPushedDownToDataIndex() {
        assertVirtualRowVariableDisjunctionNotPushedDown(f -> f.withDeclaredBarriers("VIRTUAL_ROW_VARIABLE_BARRIER"));
    }

    /**
     * {@code A >= ii} parses to a {@link RangeFilter} whose value cannot be converted, so it falls back to a
     * {@link ConditionFilter} that uses {@code ii}. The {@link RangeFilter} must report that, or it is pushed down to
     * the data index and {@code ii} selects index-table positions: every {@code A} group passes instead of the three
     * source rows where {@code A >= ii}.
     */
    @Test
    public void testRangeFilterWithVirtualRowVariableNotPushedDownToDataIndex() {
        final WhereFilter filter = WhereFilter.of(RawString.of("A >= ii"));
        filter.init(makeVirtualRowVariableTable().getDefinition());
        assertTrue("sanity: parses to a RangeFilter, was " + filter.getClass(), filter instanceof RangeFilter);
        assertTrue("sanity: falls back to a ConditionFilter",
                ((RangeFilter) filter).getRealFilter() instanceof ConditionFilter);

        assertIndexedWhereMatchesUnindexed(RawString.of("A >= ii"));
    }

    /**
     * {@code A == ii} parses to a {@link MatchFilter} that fails over to a {@link ConditionFilter} that uses
     * {@code ii}. The {@link MatchFilter} must report that, or it is pushed down to the data index.
     */
    @Test
    public void testMatchFilterWithVirtualRowVariableNotPushedDownToDataIndex() {
        final WhereFilter filter = WhereFilter.of(RawString.of("A == ii"));
        filter.init(makeVirtualRowVariableTable().getDefinition());
        assertTrue("sanity: parses to a MatchFilter, was " + filter.getClass(), filter instanceof MatchFilter);
        assertNotNull("sanity: fails over to a ConditionFilter", ((MatchFilter) filter).getFailoverFilter());

        assertIndexedWhereMatchesUnindexed(RawString.of("A == ii"));
    }

    /**
     * A filter on {@code A} that fails when it is evaluated against any table with other columns -- in particular the
     * data index table, which adds the row set column -- and otherwise accepts every row.
     */
    private static final class IndexTableRejectingFilter extends WhereFilterImpl {
        static final String MESSAGE = "injected failure evaluating against the data index table";

        @Override
        public List<String> getColumns() {
            return List.of("A");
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
                @NotNull final RowSet selection, @NotNull final RowSet fullSet, @NotNull final Table table,
                final boolean usePrev) {
            if (!table.getDefinition().getColumnNames().equals(List.of("A"))) {
                throw new IllegalStateException(MESSAGE);
            }
            return selection.copy();
        }

        @Override
        public boolean isSimpleFilter() {
            return true;
        }

        @Override
        public void setRecomputeListener(final RecomputeListener result) {}

        @Override
        public WhereFilter copy() {
            return new IndexTableRejectingFilter();
        }
    }

    /**
     * A failure while applying a filter to the data index table must reach the caller with the original failure in its
     * cause chain. The error message must not be built from something that can itself throw and mask it.
     */
    @Test
    public void testDataIndexFilterFailureKeepsCause() {
        final QueryTable indexedTable = makeIndexedVirtualRowVariableTable();
        QueryTable.USE_DATA_INDEX_FOR_WHERE = true;

        final TableInitializationException thrown = assertThrows(TableInitializationException.class,
                () -> indexedTable.where(new IndexTableRejectingFilter()));
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t instanceof IllegalStateException && IndexTableRejectingFilter.MESSAGE.equals(t.getMessage())) {
                return;
            }
        }
        throw new AssertionError("injected failure not found in cause chain of " + thrown, thrown);
    }

    /**
     * Test PPM for simple verification of filter execution code.
     */
    private static class TestPPM implements PushdownPredicateManager {
        private final long pushdownCost;
        private final double maybePercentage;

        private Table table;

        public TestPPM(long pushdownCost, double maybePercentage) {
            this.pushdownCost = pushdownCost;
            this.maybePercentage = maybePercentage;
        }

        public void assignTable(Table table) {
            this.table = table;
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
            onComplete.accept(pushdownCost);
        }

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
            if (table == null) {
                throw new IllegalStateException("Table not assigned to TestPPM");
            }
            try (
                    final SafeCloseable ignored = LivenessScopeStack.open();
                    final WritableRowSet matches = filter.filter(selection, table.getRowSet(), table, usePrev)) {
                final long size = matches.size();
                final long maybeSize = (long) (size * maybePercentage);
                try (
                        final WritableRowSet addedRowSet = matches.subSetByPositionRange(0, maybeSize);
                        final WritableRowSet maybeRowSet = matches.subSetByPositionRange(maybeSize, size)) {
                    // Obvious these row sets do not overlap
                    onComplete.accept(PushdownResult.of(selection, addedRowSet, maybeRowSet));
                }
            }
        }

        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            return PushdownFilterContext.NO_PUSHDOWN_CONTEXT;
        }
    }

    private static class PPMIntTestSource extends IntTestSource {
        final PushdownPredicateManager ppm;

        public PPMIntTestSource(PushdownPredicateManager ppm, RowSet rowSet, int... data) {
            super(rowSet, IntChunk.chunkWrap(data));
            this.ppm = ppm;
        }

        @Override
        public PushdownPredicateManager pushdownManager() {
            return ppm;
        }
    }

    @Test
    public void testWherePushdownMultiColumn() {
        final TestPPM ppm = new TestPPM(100L, 0.5);

        final WritableRowSet rowSet = RowSetFactory.flat(5);
        final Map<String, ColumnSource<?>> csMap = Map.of(
                "A", new PPMIntTestSource(ppm, rowSet, 1, 2, 3, 4, 5),
                "B", new PPMIntTestSource(ppm, rowSet, 1, 2, 3, 4, 5),
                "C", new PPMIntTestSource(ppm, rowSet, 1, 2, 3, 4, 5));

        final Table source = new QueryTable(rowSet.toTracking(), csMap);
        // This test PPM needs to be aware of the source table to simulate pushdown filtering.
        ppm.assignTable(source);

        Table result;

        final WhereFilter f1 = WhereFilterFactory.getExpression("A <= 1");
        final WhereFilter f2 = WhereFilterFactory.getExpression("B >= 5");

        result = source.where(Filter.or(f1, f2));
        try (final RowSet expected = i(0, 4)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }

        final WhereFilter f3 = WhereFilterFactory.getExpression("C = 3");
        result = source.where(Filter.or(f1, f2, f3));
        try (final RowSet expected = i(0, 2, 4)) {
            assertEquals("result.getRowSet().equals(expected)", result.getRowSet(), expected);
        }
    }

    @Test
    public void testDataIndexNoBarrierPrioritizes() {
        // this is a baseline test for the barrier related tests that follow
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final Table result = sourceWithData.where(
                Filter.and(preFilter, filter, postFilter));

        // we expect the pre-filter to run after the raw-string filter
        assertEquals(50_000, preFilter.numRowsProcessed());
        assertEquals(50_000, postFilter.numRowsProcessed());
        assertEquals(50_000, result.size());

        assertEquals(100, filter.numRowsProcessed()); // index table size
    }

    @Test
    public void testDataIndexSerialDoesNotPrioritize() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final Table result = sourceWithData.where(
                Filter.and(preFilter, filter.withSerial(), postFilter));

        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(50_000, numRowsFiltered(postFilter));
        assertEquals(50_000, result.size());

        assertEquals(100_000, filter.numRowsProcessed()); // serial so index table ignored
    }

    @Test
    public void testDataIndexRespectBarrierDoesNotPrioritize() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final Object barrier = new Object(); // dummy barrier object for testing
        final Table result = sourceWithData.where(
                Filter.and(
                        preFilter.withDeclaredBarriers(barrier),
                        filter.withRespectedBarriers(barrier),
                        postFilter));

        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(50_000, numRowsFiltered(postFilter));
        assertEquals(50_000, result.size());

        assertEquals(100, filter.numRowsProcessed()); // index table size
    }

    @Test
    public void testDataIndexRespectBarrierPartialPrioritization() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter preFilter2 = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final Object barrier = new Object(); // dummy barrier object for testing
        // we are looking to see the RawString prioritize over preFilter2
        final Table result = sourceWithData.where(
                Filter.and(
                        preFilter.withDeclaredBarriers(barrier),
                        preFilter2,
                        filter.withRespectedBarriers(barrier),
                        postFilter));

        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(50_000, numRowsFiltered(preFilter2)); // raw-string prioritizes over prefilter2
        assertEquals(50_000, numRowsFiltered(postFilter));
        assertEquals(50_000, result.size());

        assertEquals(100, filter.numRowsProcessed()); // index table size
    }

    @Test
    public void testDataIndexRespectBarrierDeepEqValidates() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final class DeepEqBarrier {
            final String name;

            DeepEqBarrier(String name) {
                this.name = name;
            }

            @Override
            public boolean equals(Object obj) {
                if (this == obj)
                    return true;
                if (!(obj instanceof DeepEqBarrier))
                    return false;
                final DeepEqBarrier other = (DeepEqBarrier) obj;
                return name.equals(other.name);
            }

            @Override
            public int hashCode() {
                return name.hashCode();
            }
        }

        final Table result = sourceWithData.where(
                Filter.and(
                        preFilter.withDeclaredBarriers(new DeepEqBarrier("my_test_barrier")),
                        filter.withRespectedBarriers(new DeepEqBarrier("my_test_barrier")),
                        postFilter));

        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(50_000, numRowsFiltered(postFilter));
        assertEquals(50_000, result.size());

        assertEquals(100, filter.numRowsProcessed()); // index table size
    }

    @Test
    public void testNullBarrierRejected() {
        final WhereFilter filter = WhereFilterFactory.getExpression("A < 50");
        final IllegalArgumentException declared =
                assertThrows(IllegalArgumentException.class, () -> filter.withDeclaredBarriers((Object) null));
        assertTrue(declared.getMessage().contains("may not declare a null barrier"));
        final IllegalArgumentException respected =
                assertThrows(IllegalArgumentException.class, () -> filter.withRespectedBarriers(new Object(), null));
        assertTrue(respected.getMessage().contains("may not respect a null barrier"));

        // A table-api filter reaches the same check when where converts it.
        final Table source = emptyTable(10).update("A = ii");
        final Filter apiFilter = RawString.of("A < 5").withDeclaredBarriers((Object) null);
        assertThrows(IllegalArgumentException.class, () -> source.where(apiFilter));
    }

    @Test
    public void testDataIndexRespectBarrierThrowsIfNotFound() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> {
            sourceWithData.where(Filter.and(
                    preFilter.withDeclaredBarriers(new Object()),
                    filter.withRespectedBarriers(new Object()),
                    postFilter));
        });
        assertTrue(err.getMessage().contains("respects barrier"));
        assertTrue(err.getMessage().contains("that is not declared by any filter"));

        // filters should not have run at all
        assertEquals(0, getAndSortSizes(preFilter).size());
        assertEquals(0, getAndSortSizes(postFilter).size());

        assertEquals(0, filter.numRowsProcessed());
    }

    @Test
    public void testDuplicateBarrierDeclarationThrows() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");

        final Object barrier = new Object(); // dummy barrier object for testing
        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(RawString.of("A < 50"));

        final IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> {
            sourceWithData.where(Filter.and(
                    preFilter.withDeclaredBarriers(barrier),
                    filter.withDeclaredBarriers(barrier),
                    postFilter));
        });
        assertTrue(err.getMessage().contains("Filter Barriers must be unique!"));

        // filters should not have run at all
        assertEquals(0, getAndSortSizes(preFilter).size());
        assertEquals(0, getAndSortSizes(postFilter).size());

        assertEquals(0, filter.numRowsProcessed());
    }

    @Test
    public void testDataIndexPrioritizesBarriersAndDependees() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final Object barrier = new Object();
        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter midFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A < 50"));
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(RawString.of("A < 25"));


        final Table result = sourceWithData.where(
                Filter.and(
                        preFilter,
                        filter1.withDeclaredBarriers(barrier),
                        midFilter.withRespectedBarriers(barrier),
                        filter2.withRespectedBarriers(barrier),
                        postFilter));

        // note that while the mid-filter respects the barrier, but will not be prioritized
        assertEquals(25_000, numRowsFiltered(preFilter));
        assertEquals(25_000, numRowsFiltered(midFilter));
        assertEquals(25_000, numRowsFiltered(postFilter));

        assertEquals(100, filter1.numRowsProcessed()); // index table size
        // A barrier respecter is shown only the index keys in its selection: those filter1 kept.
        assertEquals(50, filter2.numRowsProcessed());
    }

    @Test
    public void testDataIndexBarriersRespectTransitiveDependencies() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final Object barrier = new Object();
        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter midFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A < 50"));
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(RawString.of("A < 25"));

        final Table result = sourceWithData.where(
                Filter.and(
                        preFilter,
                        filter1.withSerial().withDeclaredBarriers(barrier),
                        midFilter.withDeclaredBarriers("mid_barrier").withRespectedBarriers(barrier),
                        filter2.withRespectedBarriers("mid_barrier"),
                        postFilter));

        // note that while the mid-filter respects the barrier, but will not be prioritized
        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(100_000, numRowsFiltered(filter1)); // forced to be serial
        assertEquals(50_000, numRowsFiltered(midFilter));
        // A barrier respecter is shown only the index keys in its selection: those filter1 kept.
        assertEquals(50, numRowsFiltered(filter2));
        assertEquals(25_000, numRowsFiltered(postFilter));
    }

    /**
     * A {@link PushdownIntTestSource} whose values are its row keys, and that records the cost ceiling of every
     * pushdown it runs.
     */
    private static class CeilingRecordingPushdownIntTestSource extends PushdownIntTestSource {
        private final List<Long> costCeilings = Collections.synchronizedList(new ArrayList<>());

        public CeilingRecordingPushdownIntTestSource(RowSet rowSet, long pushdownCost, double maybePercentage) {
            super(rowSet, pushdownCost, maybePercentage, IntStream.range(0, rowSet.intSize()).toArray());
        }

        @Override
        public void pushdownFilter(final WhereFilter filter, final RowSet input,
                final boolean usePrev, final PushdownFilterContext context,
                final long costCeiling, final JobScheduler jobScheduler, final Consumer<PushdownResult> onComplete,
                final Consumer<Exception> onError) {
            costCeilings.add(costCeiling);
            super.pushdownFilter(filter, input, usePrev, context, costCeiling, jobScheduler, onComplete, onError);
        }
    }

    /**
     * Builds a flat table of {@code size} rows whose column {@code C<k>} holds the row key and pushes down at
     * {@code costs[k]}, reporting {@code maybePercentages[k]} of its matches as maybe matches.
     */
    private static QueryTable barrierOrderingTable(final int size, final long[] costs,
            final double[] maybePercentages) {
        final WritableRowSet rowSet = RowSetFactory.flat(size);
        final Map<String, ColumnSource<?>> csMap = new LinkedHashMap<>();
        for (int ii = 0; ii < costs.length; ++ii) {
            csMap.put("C" + ii, new CeilingRecordingPushdownIntTestSource(rowSet, costs[ii], maybePercentages[ii]));
        }
        return new QueryTable(rowSet.toTracking(), csMap);
    }

    @Test
    public void testRespecterDoesNotRunBeforeDeclarerAcrossUnrelatedFilter() {
        // User order is declarer, unrelated, respecter with strictly descending costs. Each adjacent pair is unrelated
        // or ordered by cost, so a comparator that only consults barriers for directly related pairs lets a sort run
        // the respecter, and its pushdown, before the declarer without ever comparing the two.
        final QueryTable source = barrierOrderingTable(1_000,
                new long[] {45_000L, 30_000L, 25_000L}, new double[] {0.5, 0.5, 0.5});
        final CeilingRecordingPushdownIntTestSource declarerSource =
                (CeilingRecordingPushdownIntTestSource) source.getColumnSourceMap().get("C0");

        final Object barrier = new Object();
        final RowSetCapturingFilter declarer = new RowSetCapturingFilter(RawString.of("C0 >= 500"));
        final RowSetCapturingFilter unrelated = new RowSetCapturingFilter(RawString.of("C1 >= 0"));
        final RowSetCapturingFilter respecter = new RowSetCapturingFilter(RawString.of("C2 >= 0"));

        final Table result = source.where(Filter.and(
                declarer.withDeclaredBarriers(barrier),
                unrelated,
                respecter.withRespectedBarriers(barrier)));
        assertEquals(500, result.size());

        // The respecter sees only what the declarer kept.
        assertFalse(respecter.rowSets().isEmpty());
        for (final RowSet rowSet : respecter.rowSets()) {
            assertTrue("respecter saw a row the declarer removes: " + rowSet,
                    rowSet.isEmpty() || rowSet.firstRowKey() >= 500);
        }

        // The respecter cannot run before the declarer, so its lower cost must not cap the declarer's pushdown.
        assertFalse(declarerSource.costCeilings.isEmpty());
        for (final long costCeiling : declarerSource.costCeilings) {
            assertTrue("declarer pushdown capped below its own cost: " + costCeiling, costCeiling >= 45_000L);
        }
    }

    @Test
    public void testBarrierOrderingRandomized() {
        final long[] costs = {1_000L, 5_000L, 10_000L, 25_000L, 30_000L, 45_000L, Long.MAX_VALUE};
        final int size = 2_000;
        for (int seed = 0; seed < 100; ++seed) {
            final Random random = new Random(seed);
            // Past 32 filters Arrays.sort merges runs, and can detect an inconsistent comparator and throw.
            final int numFilters = 3 + random.nextInt(seed % 4 == 0 ? 45 : 12);

            final long[] filterCosts = new long[numFilters];
            final double[] maybePercentages = new double[numFilters];
            for (int ii = 0; ii < numFilters; ++ii) {
                filterCosts[ii] = costs[random.nextInt(costs.length)];
                maybePercentages[ii] = random.nextDouble();
            }
            final QueryTable source = barrierOrderingTable(size, filterCosts, maybePercentages);

            // Filter k removes the rows whose key is k modulo 4 * numFilters, and may declare barrier k and respect any
            // barrier declared before it; mustFollow[k] collects every filter k must run after, transitively.
            final int modulus = 4 * numFilters;
            final RowSetCapturingFilter[] capturing = new RowSetCapturingFilter[numFilters];
            final Filter[] filters = new Filter[numFilters];
            final List<Integer> declarers = new ArrayList<>();
            final List<Set<Integer>> mustFollow = new ArrayList<>();
            for (int kk = 0; kk < numFilters; ++kk) {
                capturing[kk] = new RowSetCapturingFilter(RawString.of("C" + kk + " % " + modulus + " != " + kk));
                WhereFilter filter = capturing[kk];
                final Set<Integer> follows = new HashSet<>();
                for (final int declarer : declarers) {
                    if (random.nextInt(3) == 0) {
                        filter = filter.withRespectedBarriers("barrier" + declarer);
                        follows.add(declarer);
                        follows.addAll(mustFollow.get(declarer));
                    }
                }
                if (random.nextBoolean()) {
                    filter = filter.withDeclaredBarriers("barrier" + kk);
                    declarers.add(kk);
                }
                filters[kk] = filter;
                mustFollow.add(follows);
            }

            final Table result = source.where(Filter.and(filters));
            final long expectedSize = IntStream.range(0, size).filter(key -> key % modulus >= numFilters).count();
            assertEquals("seed " + seed, expectedSize, result.size());

            for (int kk = 0; kk < numFilters; ++kk) {
                final String context = "seed " + seed + ": filter " + kk;
                final Set<Integer> follows = mustFollow.get(kk);
                for (final RowSet rowSet : capturing[kk].rowSets()) {
                    rowSet.forAllRowKeys(key -> {
                        final int remover = (int) (key % modulus);
                        if (follows.contains(remover)) {
                            fail(context + " saw row " + key + " that filter " + remover
                                    + ", which it must follow, removes");
                        }
                    });
                }
            }
        }
    }

    private Table getMultiColumnTestSourceTable() {
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        return source.update("A = ii % 97", "B = ii % 11", "C = ii");
    }

    private void testMultiColumnDataIndexInternal(
            final Table source,
            final String columnA,
            final String columnB,
            final String columnC) {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filterA = new ParallelizedRowSetCapturingFilter(RawString.of(columnA + " < 50"));
        final RowSetCapturingFilter filterB = new ParallelizedRowSetCapturingFilter(RawString.of(columnB + " < 3"));
        final RowSetCapturingFilter filterAConditional =
                new ParallelizedRowSetCapturingFilter(RawString.of(columnA + " < (49 + 1)"));
        final RowSetCapturingFilter filterBConditional =
                new ParallelizedRowSetCapturingFilter(RawString.of(columnB + " < (2 + 1)"));
        final RowSetCapturingFilter filterABConditional =
                new ParallelizedRowSetCapturingFilter(RawString.of(columnA + " < 50 && " + columnB + " < 3"));

        final ArrayList<RowSetCapturingFilter> allFilters = Lists.newArrayList(preFilter, postFilter, filterA, filterB,
                filterAConditional, filterBConditional, filterABConditional);

        Table result;

        // Single column filter
        result = source.where(Filter.and(preFilter.withSerial(), filterA, postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(97, filterA.numRowsProcessed()); // indexA table size
        assertEquals(51550, postFilter.numRowsProcessed());
        assertEquals(51550, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Single column filter
        result = source.where(Filter.and(preFilter.withSerial(), filterB, postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(1_067, filterB.numRowsProcessed()); // indexAB table size
        assertEquals(27273, postFilter.numRowsProcessed());
        assertEquals(27273, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Conjunctive filter
        result = source.where(Filter.and(preFilter.withSerial(), Filter.and(filterA, filterB), postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(97, filterA.numRowsProcessed()); // indexA table size
        assertEquals(1_067, filterB.numRowsProcessed()); // indexAB table size
        assertEquals(14062, postFilter.numRowsProcessed());
        assertEquals(14062, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Conditional multi-column filter
        result = source.where(Filter.and(preFilter.withSerial(), filterABConditional, postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(1_067, filterABConditional.numRowsProcessed()); // indexAB table size
        assertEquals(14062, postFilter.numRowsProcessed());
        assertEquals(14062, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Conditional single column filter
        result = source.where(Filter.and(preFilter.withSerial(), filterAConditional, postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(97, filterAConditional.numRowsProcessed()); // indexA table size
        assertEquals(51550, postFilter.numRowsProcessed());
        assertEquals(51550, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Conditional single column filter
        result = source.where(Filter.and(preFilter.withSerial(), filterBConditional, postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(1_067, filterBConditional.numRowsProcessed()); // indexAB table size
        assertEquals(27273, postFilter.numRowsProcessed());
        assertEquals(27273, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Disjunctive filter
        result = source.where(Filter.and(preFilter.withSerial(), Filter.or(filterA, filterB), postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        // NOTE: the disjunctive filter is executed completely against the indexAB table, running A first
        // then B against the A == false results
        assertEquals(1_067, filterA.numRowsProcessed()); // indexAB table size
        assertEquals(517, filterB.numRowsProcessed()); // indexAB minus A == true
        assertEquals(64761, postFilter.numRowsProcessed());
        assertEquals(64761, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Complex filter with internal barriers
        RowSetCapturingFilter tmpFilter = new ParallelizedRowSetCapturingFilter(RawString.of(columnA + " > 10"));
        result = source.where(Filter.and(preFilter.withSerial(),
                Filter.and(
                        filterB.withDeclaredBarriers("b1"),
                        Filter.and(
                                tmpFilter.withDeclaredBarriers("b2"),
                                filterA.withRespectedBarriers("b1", "b2"))),
                postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        // A barrier respecter is shown only the index keys in its selection: those filterB and tmpFilter kept.
        assertEquals(86, filterA.numRowsProcessed());
        assertEquals(1_067, filterB.numRowsProcessed()); // indexAB table size
        assertEquals(97, tmpFilter.numRowsProcessed()); // indexA table size
        assertEquals(10969, postFilter.numRowsProcessed());
        assertEquals(10969, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Ensure data-index-capable filters are prioritized over other filters (when no barriers are present)
        tmpFilter = new RowSetCapturingFilter(RawString.of(columnC + " > 50000")); // non-indexed column

        // force the pre-filter to run before the user filters
        result = source.where(Filter.and(
                preFilter.withSerial(),
                tmpFilter, // user order puts this before filterA
                filterABConditional,
                postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(1_067, filterABConditional.numRowsProcessed()); // indexAB table size
        assertEquals(14062, tmpFilter.numRowsProcessed()); // only rows that passed through indexed filter
        assertEquals(7025, postFilter.numRowsProcessed());
        assertEquals(7025, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // Ensure data-index-capable filters honor barriers
        tmpFilter = new RowSetCapturingFilter(RawString.of(columnC + " > 50000")); // non-indexed column

        result = source.where(Filter.and(
                preFilter.withSerial(),
                tmpFilter.withDeclaredBarriers("b1"),
                filterABConditional.withRespectedBarriers("b1"),
                postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(100_000, tmpFilter.numRowsProcessed()); // processes all rows
        assertEquals(1_067, filterABConditional.numRowsProcessed()); // indexAB table size
        assertEquals(7025, postFilter.numRowsProcessed());
        assertEquals(7025, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);

        // make the non-data-index-capable filter serial
        tmpFilter = new RowSetCapturingFilter(RawString.of(columnC + " > 50000")); // non-indexed column

        result = source.where(Filter.and(
                preFilter.withSerial(),
                tmpFilter.withSerial(),
                filterABConditional,
                postFilter));

        assertEquals(100_000, preFilter.numRowsProcessed());
        assertEquals(100_000, tmpFilter.numRowsProcessed()); // processes all rows
        assertEquals(1_067, filterABConditional.numRowsProcessed()); // indexAB table size
        assertEquals(7025, postFilter.numRowsProcessed());
        assertEquals(7025, result.size());

        allFilters.forEach(RowSetCapturingFilter::reset);
    }

    @Test
    public void testMultiColumnDataIndex() {
        final Table source = getMultiColumnTestSourceTable();

        final DataIndex dataIndexA = DataIndexer.getOrCreateDataIndex(source, "A");
        final DataIndex dataIndexAB = DataIndexer.getOrCreateDataIndex(source, "A", "B");
        // where uses only data indexes whose tables are populated
        dataIndexA.table();
        dataIndexAB.table();

        testMultiColumnDataIndexInternal(source, "A", "B", "C");
    }

    @Test
    public void testMultiColumnDataIndexRenamedColumns() {
        final Table source = getMultiColumnTestSourceTable();

        final DataIndex dataIndexA = DataIndexer.getOrCreateDataIndex(source, "A");
        final DataIndex dataIndexAB = DataIndexer.getOrCreateDataIndex(source, "A", "B");
        // where uses only data indexes whose tables are populated
        dataIndexA.table();
        dataIndexAB.table();

        final Table renamedTable = source.renameColumns("A_renamed=A", "B_renamed=B", "C_renamed=C");

        testMultiColumnDataIndexInternal(renamedTable, "A_renamed", "B_renamed", "C_renamed");
    }

    @Test
    public void testMultiColumnDataIndexOnRenamedColumns() {
        final Table source = getMultiColumnTestSourceTable();
        final DataIndex dataIndexA = DataIndexer.getOrCreateDataIndex(source, "A");
        // where uses only data indexes whose tables are populated
        dataIndexA.table();

        final Table renamedTable = source.renameColumns("A_renamed=A", "B_renamed=B", "C_renamed=C");
        final DataIndex dataIndexAB = DataIndexer.getOrCreateDataIndex(renamedTable, "A_renamed", "B_renamed");
        dataIndexAB.table();

        testMultiColumnDataIndexInternal(renamedTable, "A_renamed", "B_renamed", "C_renamed");
    }

    @Test
    public void testPushdownBarriersAndSerial() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;

        final int[] columnData = new int[100_000];
        for (int ii = 0; ii < columnData.length; ++ii) {
            columnData[ii] = ii;
        }

        final WritableRowSet rowSet = RowSetFactory.flat(columnData.length);
        final Map<String, ColumnSource<?>> csMap = Map.of(
                "A", new PushdownIntTestSource(rowSet, 100L, 1.0, columnData),
                "B", new PushdownIntTestSource(rowSet, 90L, 1.0, columnData),
                "C", new PushdownIntTestSource(rowSet, 80L, 1.0, columnData));

        final Table source = new QueryTable(rowSet.toTracking(), csMap);
        final QueryTable sourceWithData = (QueryTable) source.update("I = ii");
        DataIndexer.getOrCreateDataIndex(sourceWithData, "I");

        final Object barrier = new Object();
        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter midFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A >= 20000"));
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(RawString.of("C < 25000"));

        final ArrayList<RowSetCapturingFilter> allFilters =
                Lists.newArrayList(preFilter, midFilter, postFilter, filter1, filter2);

        // total reorder filter2 in front of filter1
        sourceWithData.where(Filter.and(
                preFilter,
                filter1,
                midFilter,
                filter2,
                postFilter));
        // should bubble up filter2, then filter1, finally remaining three filters
        assertEquals(5_000, numRowsFiltered(preFilter));
        assertEquals(25_000, numRowsFiltered(filter1));
        assertEquals(5_000, numRowsFiltered(midFilter));
        assertEquals(100_000, numRowsFiltered(filter2));
        assertEquals(5_000, numRowsFiltered(postFilter));

        // partial reorder filter2 right behind filter1
        allFilters.forEach(RowSetCapturingFilter::reset);
        sourceWithData.where(Filter.and(
                preFilter,
                filter1.withDeclaredBarriers(barrier),
                midFilter,
                filter2.withRespectedBarriers(barrier),
                postFilter));
        // should bubble up filter1, then filter2, finally remaining three filters
        assertEquals(5_000, numRowsFiltered(preFilter));
        assertEquals(100_000, numRowsFiltered(filter1));
        assertEquals(5_000, numRowsFiltered(midFilter));
        assertEquals(80_000, numRowsFiltered(filter2));
        assertEquals(5_000, numRowsFiltered(postFilter));

        // partial reorder where filter2 bumps up to the serial filter, but not up to the respected barrier
        allFilters.forEach(RowSetCapturingFilter::reset);
        sourceWithData.where(Filter.and(
                preFilter,
                filter1.withDeclaredBarriers(barrier),
                midFilter.withSerial(),
                postFilter,
                filter2.withRespectedBarriers(barrier)));
        // should bubble up filter 1, preFilter, midFilter, then filter2 and postFilter
        assertEquals(80_000, numRowsFiltered(preFilter));
        assertEquals(100_000, numRowsFiltered(filter1));
        assertEquals(80_000, numRowsFiltered(midFilter));
        assertEquals(80_000, numRowsFiltered(filter2));
        assertEquals(5_000, numRowsFiltered(postFilter));

        // partial reorder where filter 1 cannot move, and filter 2 bumps up to the serial filter
        allFilters.forEach(RowSetCapturingFilter::reset);
        sourceWithData.where(Filter.and(
                preFilter.withDeclaredBarriers(preFilter),
                filter1.withRespectedBarriers(preFilter).withDeclaredBarriers(barrier),
                midFilter.withSerial(),
                postFilter,
                filter2.withRespectedBarriers(barrier)));
        // should bubble up preFilter, filter 1, midFilter, then filter2 and postFilter
        assertEquals(100_000, numRowsFiltered(preFilter));
        assertEquals(100_000, numRowsFiltered(filter1));
        assertEquals(80_000, numRowsFiltered(midFilter));
        assertEquals(80_000, numRowsFiltered(filter2));
        assertEquals(5_000, numRowsFiltered(postFilter));
    }

    @Test
    public void testPushdownTransitiveBarriers() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;

        final int[] columnData = new int[100_000];
        for (int ii = 0; ii < columnData.length; ++ii) {
            columnData[ii] = ii;
        }

        final WritableRowSet rowSet = RowSetFactory.flat(columnData.length);
        final Map<String, ColumnSource<?>> csMap = Map.of(
                "A", new PushdownIntTestSource(rowSet, 100L, 1.0, columnData),
                "B", new PushdownIntTestSource(rowSet, 90L, 1.0, columnData),
                "C", new PushdownIntTestSource(rowSet, 80L, 1.0, columnData));

        final Table source = new QueryTable(rowSet.toTracking(), csMap);
        final QueryTable sourceWithData = (QueryTable) source.update("I = ii");
        DataIndexer.getOrCreateDataIndex(sourceWithData, "I");

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A >= 20000"));
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(RawString.of("B < 50000"));
        final RowSetCapturingFilter filter3 = new RowSetCapturingFilter(RawString.of("C < 25000"));

        sourceWithData.where(Filter.and(
                preFilter,
                filter1.withDeclaredBarriers("1"),
                filter2.withRespectedBarriers("1").withDeclaredBarriers("2"),
                filter3.withRespectedBarriers("2"),
                postFilter));
        // should be f1, f2, f3, pre, then post
        assertEquals(5_000, numRowsFiltered(preFilter));
        assertEquals(100_000, numRowsFiltered(filter1));
        assertEquals(80_000, numRowsFiltered(filter2));
        assertEquals(30_000, numRowsFiltered(filter3));
        assertEquals(5_000, numRowsFiltered(postFilter));
    }

    @Test
    public void testSerialOnConstantArrayAccess() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");

        final RowSetCapturingFilter filter0 = new RowSetCapturingFilter(RawString.of("A < 50000"));
        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A > 15000"));

        final Table res0 = sourceWithData.where(Filter.and(
                filter0,
                RawString.of("A_[ii - 1] < 25000").withSerial(),
                filter1));
        assertEquals(filter0.numRowsProcessed(), 100000);
        assertEquals(10_000, res0.size());
        assertEquals(filter1.numRowsProcessed(), 25001);
    }


    @Test
    public void testBarrierOnConstantArrayAccess() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sourceWithData, "A");

        final Object barrier = new Object();
        final RowSetCapturingFilter filter0 = new RowSetCapturingFilter(RawString.of("A < 50000"));
        final RowSetCapturingFilter filter1 = new RowSetCapturingFilter(RawString.of("A > 15000"));

        final Table res0 = sourceWithData.where(Filter.and(
                filter0,
                RawString.of("A_[ii - 1] < 25000").withDeclaredBarriers(barrier),
                filter1.withRespectedBarriers(barrier)));
        assertEquals(filter0.numRowsProcessed(), 100000);
        assertEquals(10_000, res0.size());
        assertEquals(filter1.numRowsProcessed(), 25001);
    }

    @Test
    public void testRespectsBarrierOnConstantArrayAccess() {
        QueryTable.PARALLEL_WHERE_SEGMENTS = 10;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(100_000).toTracking());
        final QueryTable sourceWithData = (QueryTable) source.update("A = ii");

        final Object barrier = new Object();
        final RowSetCapturingFilter filter0 = new RowSetCapturingFilter(RawString.of("A < 50000"));
        // note that we can't fetch the inner filter from RowSetCapturingFilter
        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();

        // ensure that we get what we expect without the respectsBarrier first
        final Table res0 = sourceWithData.where(Filter.and(
                filter0.withDeclaredBarriers(barrier),
                preFilter,
                RawString.of("A_[ii - 1] < 25000")));
        assertEquals(filter0.numRowsProcessed(), 100000);
        assertEquals(preFilter.numRowsProcessed(), 50000);
        assertEquals(25_001, res0.size());

        filter0.reset();
        preFilter.reset();

        // TODO: this respectsBarrier could be lost and we wouldn't know it!
        final Table res1 = sourceWithData.where(Filter.and(
                filter0.withDeclaredBarriers(barrier),
                preFilter,
                RawString.of("A_[ii - 1] < 25000").withRespectedBarriers(barrier)));
        assertEquals(filter0.numRowsProcessed(), 100000);
        assertEquals(preFilter.numRowsProcessed(), 50000);
        assertEquals(25_001, res1.size());

        TstUtils.assertTableEquals(res0, res1);
    }

    @Test
    public void testRowKeyAgnosticColumnSources() {
        SingleValueColumnSource<?> src;

        // Boolean Source
        src = SingleValueColumnSource.getSingleValueColumnSource(boolean.class);
        ((SingleValueColumnSource<Boolean>) src).set(true);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = true", "A = false"); // match
        ((SingleValueColumnSource<Boolean>) src).set(false); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = false", "A = true"); // match

        // Byte Source
        src = SingleValueColumnSource.getSingleValueColumnSource(byte.class);
        src.set((byte) 42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set((byte) 0); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Char Source
        src = SingleValueColumnSource.getSingleValueColumnSource(char.class);
        src.set('A');
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 'A'", "A = 'B'"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 'A'", "A < 'A'"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 'B'", "A + 1 < 'B'"); // condition
        src.set('B'); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 'B'", "A = 'A'"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 'B'", "A < 'B'"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 'C'", "A + 1 < 'C'"); // condition

        // Short Source
        src = SingleValueColumnSource.getSingleValueColumnSource(short.class);
        src.set((short) 42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set((short) 0); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Int Source
        src = SingleValueColumnSource.getSingleValueColumnSource(int.class);
        src.set(42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set(0); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Long Source
        src = SingleValueColumnSource.getSingleValueColumnSource(long.class);
        src.set(42L);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set(0L); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Float Source
        src = SingleValueColumnSource.getSingleValueColumnSource(float.class);
        src.set(42.0f);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set(0.0f); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Double Source
        src = SingleValueColumnSource.getSingleValueColumnSource(double.class);
        src.set(42.0);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition
        src.set(0.0); // change the value
        testRowKeyAgnosticColumnSource(src, "A", "A = 0", "A = 42"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 0", "A < 0"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 1", "A + 1 < 1"); // condition

        // Object Source
        SingleValueColumnSource<String> objectSource = SingleValueColumnSource.getSingleValueColumnSource(String.class);
        objectSource.set("AAA");
        testRowKeyAgnosticColumnSource(objectSource, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(objectSource, "A", "A = `AAA`", "A = `BBB`"); // match
        testRowKeyAgnosticColumnSource(objectSource, "A", "A >= `AAA`", "A < `AAA`"); // range
        testRowKeyAgnosticColumnSource(objectSource, "A", "A + `BBB` >= `AAABBB`", "A + `BBB` < `AAABBB`"); // condition
        objectSource.set("BBB"); // change the value
        testRowKeyAgnosticColumnSource(objectSource, "A", "A = `BBB`", "A = `AAA`"); // match
        testRowKeyAgnosticColumnSource(objectSource, "A", "A >= `BBB`", "A < `BBB`"); // range
        testRowKeyAgnosticColumnSource(objectSource, "A", "A + `CCC` >= `BBBCCC`", "A + `CCC` < `BBBCCC`"); // condition

        // Instant Source
        SingleValueColumnSource<Instant> instantSource =
                SingleValueColumnSource.getSingleValueColumnSource(Instant.class);
        instantSource.set(parseInstant("2020-01-01T00:00:00 NY"));
        testRowKeyAgnosticColumnSource(instantSource, "A", "A != null", "A == null"); // null
        testRowKeyAgnosticColumnSource(instantSource, "A", "A = '2020-01-01T00:00:00 NY'",
                "A = '2020-01-02T00:00:00 NY'"); // match
        testRowKeyAgnosticColumnSource(instantSource, "A", "A <= '2020-01-01T00:00:00 NY'",
                "A > '2020-01-01T00:00:00 NY'"); // range
        testRowKeyAgnosticColumnSource(instantSource, "A",
                "A >= '2020-01-01T00:00:00 NY' && A <= '2020-01-01T00:00:00 NY'",
                "A >= '2020-01-02T00:00:00 NY' && A <= '2020-01-02T00:00:00 NY'"); // condition
        instantSource.set(parseInstant("2020-01-02T00:00:00 NY")); // change the value
        testRowKeyAgnosticColumnSource(instantSource, "A", "A = '2020-01-02T00:00:00 NY'",
                "A = '2020-01-01T00:00:00 NY'"); // match
        testRowKeyAgnosticColumnSource(instantSource, "A", "A <= '2020-01-02T00:00:00 NY'",
                "A > '2020-01-02T00:00:00 NY'"); // range
        testRowKeyAgnosticColumnSource(instantSource, "A",
                "A >= '2020-01-02T00:00:00 NY' && A <= '2020-01-02T00:00:00 NY'",
                "A >= '2020-01-01T00:00:00 NY' && A <= '2020-01-01T00:00:00 NY'"); // condition
    }

    @Test
    public void testImmutableRowKeyAgnosticColumnSources() {
        ColumnSource<?> src;

        // Immutable Byte Source
        src = InMemoryColumnSource.makeImmutableConstantSource(byte.class, null, (byte) 42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Char Source
        src = InMemoryColumnSource.makeImmutableConstantSource(char.class, null, 'A');
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 'A'", "A = 'B'"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 'A'", "A < 'A'"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 'B'", "A + 1 < 'B'"); // condition

        // Immutable Short Source
        src = InMemoryColumnSource.makeImmutableConstantSource(short.class, null, (short) 42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Int Source
        src = InMemoryColumnSource.makeImmutableConstantSource(int.class, null, 42);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Long Source
        src = InMemoryColumnSource.makeImmutableConstantSource(long.class, null, 42L);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Float Source
        src = InMemoryColumnSource.makeImmutableConstantSource(float.class, null, 42.0f);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Double Source
        src = InMemoryColumnSource.makeImmutableConstantSource(double.class, null, 42.0);
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = 42", "A = 0"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= 42", "A < 42"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + 1 >= 43", "A + 1 < 43"); // condition

        // Immutable Object Source
        src = InMemoryColumnSource.makeImmutableConstantSource(String.class, null, "AAA");
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = `AAA`", "A = `BBB`"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A >= `AAA`", "A < `AAA`"); // range
        testRowKeyAgnosticColumnSource(src, "A", "A + `BBB` >= `AAABBB`", "A + `BBB` < `AAABBB`"); // condition

        // Immutable Instant Source
        src = InMemoryColumnSource.makeImmutableConstantSource(Instant.class, null,
                parseInstant("2020-01-01T00:00:00 NY"));
        testRowKeyAgnosticColumnSource(src, "A", "A != null", "A = null"); // null
        testRowKeyAgnosticColumnSource(src, "A", "A = '2020-01-01T00:00:00 NY'",
                "A = '2020-01-02T00:00:00 NY'"); // match
        testRowKeyAgnosticColumnSource(src, "A", "A <= '2020-01-01T00:00:00 NY'", "A > '2020-01-01T00:00:00 NY'"); // range
        testRowKeyAgnosticColumnSource(src, "A",
                "A >= '2020-01-01T00:00:00 NY' && A <= '2020-01-01T00:00:00 NY'",
                "A >= '2020-01-02T00:00:00 NY' && A <= '2020-01-02T00:00:00 NY'"); // condition
    }

    @Test
    public void testNullRowKeyAgnosticColumnSources() {
        // Null Byte Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(byte.class, null),
                "A", "A = null", "A != null");

        // Null Char Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(char.class, null),
                "A", "A = null", "A != null");

        // Null Short Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(short.class, null),
                "A", "A = null", "A != null");

        // Null Int Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(int.class, null),
                "A", "A = null", "A != null");

        // Null Long Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(long.class, null),
                "A", "A = null", "A != null");

        // Null Float Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(float.class, null),
                "A", "A = null", "A != null");

        // Null Double Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(double.class, null),
                "A", "A = null", "A != null");

        // Null Boolean Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(Boolean.class, null),
                "A", "A = null", "A != null");

        // Null String Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(String.class, null),
                "A", "A = null", "A != null");

        // Null Instant Source
        testRowKeyAgnosticColumnSource(
                NullValueColumnSource.getInstance(Instant.class, null),
                "A", "A = null", "A != null");
    }

    private void testRowKeyAgnosticColumnSource(
            final ColumnSource<?> columnSource,
            final String columnName,
            final String filterAllPass,
            final String filterNonePass) {

        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(columnName, columnSource);
        final QueryTable source = new QueryTable(RowSetFactory.flat(100_000).toTracking(), columnSourceMap);
        source.setRefreshing(true);

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of(filterAllPass));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        // force pre and post filters to run when expected using barriers
        final Table res0 = source.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(100_000, preFilter.numRowsProcessed());
        assertTrue(filter0.numRowsProcessed() <= 1); // Constant (0 if chunk filtered, 1 if table filtered)
        assertEquals(100_000, postFilter.numRowsProcessed()); // All rows passed

        assertEquals(100_000, res0.size());

        preFilter.reset();
        postFilter.reset();

        // The rowset capturing filters ignore some optimization opportunities (like chunk filtering) so run these
        // again without wrappers and compare the results.
        assertTableEquals(res0, source.where(filterAllPass));

        final RowSetCapturingFilter filter1 = new ParallelizedRowSetCapturingFilter(RawString.of(filterNonePass));

        // force pre and post filters to run when expected using barriers
        final Table res1 = source.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter1.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(100_000, preFilter.numRowsProcessed());
        assertTrue(filter1.numRowsProcessed() <= 1); // Constant (0 if chunk filtered, 1 if table filtered)
        assertEquals(0, postFilter.numRowsProcessed()); // No rows passed

        assertEquals(0, res1.size());

        assertTableEquals(res1, source.where(filterNonePass));
    }

    @Test
    public void testMergedTableSources() {
        final Table source1 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii");
        final Table source2 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 42L"); // RowKeyAgnosticColumnSource

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of("A = 42"));
        final RowSetCapturingFilter filter1 = new ParallelizedRowSetCapturingFilter(RawString.of("A != 42"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        Table merged;

        merged = TableTools.merge(source1, source2);

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(200_000, preFilter.numRowsProcessed());
        assertEquals(100_000, filter0.numRowsProcessed()); // 100_000 from source1, 0 from source2
        assertEquals(100_001, postFilter.numRowsProcessed()); // 1 from source1, 100_000 from source2

        assertEquals(100_001, res0.size()); // 1 from source1, 100_000 from source2

        preFilter.reset();
        postFilter.reset();

        // force pre and post filters to run when expected using barriers
        final Table res1 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter1.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(200_000, preFilter.numRowsProcessed());
        assertEquals(100_000, filter1.numRowsProcessed()); // 100_000 from source1, 0 from source2
        assertEquals(99_999, postFilter.numRowsProcessed()); // 99_000 from source1, 0 from source2

        assertEquals(99_999, res1.size());

        preFilter.reset();
        postFilter.reset();
    }

    @Test
    public void testMergedTableSourcesWithRenames() {
        final Table source1 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii");
        final Table source2 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 42L"); // RowKeyAgnosticColumnSource

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of("B = 42"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        final Table merged = TableTools.merge(source1, source2).renameColumns("B=A");

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(200_000, preFilter.numRowsProcessed());
        assertEquals(100_000, filter0.numRowsProcessed()); // 100_000 from source1, source2 constant
        assertEquals(100_001, postFilter.numRowsProcessed()); // 1 from source1, 100_000 from source2

        assertEquals(100_001, res0.size()); // 1 from source1, 100_000 from source2

        preFilter.reset();
        postFilter.reset();
    }

    @Test
    public void testMergedTableSourcesWithRenames2() {
        final Table source1 = testRefreshingTable(RowSetFactory.flat(5).toTracking())
                .update("A = 4", "B=42", "C=1");
        final Table source2 = testRefreshingTable(RowSetFactory.flat(5).toTracking())
                .update("A = 42", "B=2", "C=3");

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        // NOTE: filter0 won't be tracked, will be applied as a chunk filter to constant regions.
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of("B = 42"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        // flip around A and B
        final Table merged = TableTools.merge(source1, source2).updateView("D=B", "B=A", "A=D").dropColumns("D");

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));

        TableTools.showWithRowSet(res0);

        assertEquals(10, preFilter.numRowsProcessed());
        assertEquals(0, filter0.numRowsProcessed());
        assertEquals(5, postFilter.numRowsProcessed()); // 5 from source2
        assertEquals(5, res0.size());

        preFilter.reset();
        postFilter.reset();

        assertTableEquals(TableTools.emptyTable(5).update("A=2", "B=42", "C=3"), res0);
    }

    @Test
    public void testInterestingMergedTableSources() {
        // Filter the merged table sources before merging
        final Table source1 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii").where("ii % 3 == 0");
        final Table source2 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 42L").where("ii % 7 == 0");

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter filter = new ParallelizedRowSetCapturingFilter(RawString.of("A = 42"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        Table merged;

        merged = TableTools.merge(source1, source2);

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(47620, preFilter.numRowsProcessed()); // 33334 from source1, 14286 from source2
        assertEquals(33334, filter.numRowsProcessed()); // 33334 from source1, source2 constant (not tracked)
        assertEquals(14287, postFilter.numRowsProcessed()); // 1 from source1, 14286 from source2

        assertEquals(14287, res0.size()); // 1 from source1, 100_000 from source2

        preFilter.reset();
        postFilter.reset();

        // Filter the merged table and add it (twice) to a new merged table
        merged = TableTools.merge(source1, merged, source2, merged).where("ii % 11 == 0");
        final Table memoryTable = merged.select();

        assertTableEquals(memoryTable, merged);

        // Compare filters against an in-memory table
        assertTableEquals(memoryTable.where("A > 50"), merged.where("A > 50"));
        assertTableEquals(memoryTable.where("A < 10"), merged.where("A < 10"));
        assertTableEquals(memoryTable.where("A = 10"), merged.where("A = 10"));
        assertTableEquals(memoryTable.where("A = 42"), merged.where("A = 42"));
    }

    @Test
    public void testNestedMergedTables() {
        final Table source1 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii");
        final Table source2 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 42L"); // RowKeyAgnosticColumnSource

        final Table merged1 = TableTools.merge(source1, source2);

        final Table source3 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii + 200000");
        final Table source4 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 43L"); // RowKeyAgnosticColumnSource

        final Table merged2 = TableTools.merge(source3, source4);

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of("A = 42"));
        final RowSetCapturingFilter filter1 = new ParallelizedRowSetCapturingFilter(RawString.of("A <= 43"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        Table merged;

        merged = TableTools.merge(merged1, merged2);

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(400_000, preFilter.numRowsProcessed());
        // 100_000 from source1, 100_000 from source3, source2 and source4 are constant (not tracked)
        assertEquals(200_000, filter0.numRowsProcessed());
        assertEquals(100_001, postFilter.numRowsProcessed()); // 1 from source1, 100_000 from source2

        assertEquals(100_001, res0.size()); // 1 from source1, 100_000 from source2

        preFilter.reset();
        postFilter.reset();

        // force pre and post filters to run when expected using barriers
        final Table res1 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter1.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(400_000, preFilter.numRowsProcessed());
        // 100_000 from source1, 100_000 from source3, , source2 and source4 are constant (not tracked)
        assertEquals(200_000, filter1.numRowsProcessed());
        // 44 from source1, 100_000 from source2, 100_000 from source4
        assertEquals(200044, postFilter.numRowsProcessed());
        assertEquals(200044, res1.size());

        preFilter.reset();
        postFilter.reset();
    }

    @Test
    public void testNoPushdownWrapperMergedTables() {
        final Table source1_raw = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = ii");

        final Map<String, ColumnSource<?>> columnSourceMap1 = new LinkedHashMap<>();
        source1_raw.getColumnSourceMap().forEach(
                (name, source) -> columnSourceMap1.put(name, new NoPushdownColumnSourceWrapper<>(source)));
        final Table source1 = new QueryTable(source1_raw.getRowSet(), columnSourceMap1);

        final Table source2_raw = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 42L"); // RowKeyAgnosticColumnSource

        final Map<String, ColumnSource<?>> columnSourceMap2 = new LinkedHashMap<>();
        source2_raw.getColumnSourceMap().forEach(
                (name, source) -> columnSourceMap2.put(name, new NoPushdownColumnSourceWrapper<>(source)));
        final Table source2 = new QueryTable(source2_raw.getRowSet(), columnSourceMap2);

        final Table source3 = testRefreshingTable(RowSetFactory.flat(100_000).toTracking())
                .update("A = 2L"); // RowKeyAgnosticColumnSource

        final RowSetCapturingFilter preFilter = new RowSetCapturingFilter();
        // NOTE: filter0 won't be tracked, will be applied as a chunk filter to constant regions.
        final RowSetCapturingFilter filter0 = new ParallelizedRowSetCapturingFilter(RawString.of("A = 42"));
        final RowSetCapturingFilter postFilter = new RowSetCapturingFilter();

        Table merged;

        merged = TableTools.merge(source1, source2, source3);

        // force pre and post filters to run when expected using barriers
        final Table res0 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                filter0.withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(300_000, preFilter.numRowsProcessed());
        assertEquals(200_000, filter0.numRowsProcessed()); // 100_000 source1, 100_000 source2
        assertEquals(100_001, postFilter.numRowsProcessed()); // 1 source1, 100_000 source2, 0 source3

        assertEquals(100_001, res0.size()); // 1 from source1, 100_000 from source2

        preFilter.reset();
        postFilter.reset();

        // force pre and post filters to run when expected using barriers
        final Table res1 = merged.where(Filter.and(
                preFilter.withDeclaredBarriers("1"),
                RawString.of("A != 42").withRespectedBarriers("1").withDeclaredBarriers("2"),
                postFilter.withRespectedBarriers("2")));
        assertEquals(300_000, preFilter.numRowsProcessed());
        assertEquals(200_000, filter0.numRowsProcessed()); // 100_000 source1, 1 source2, 100_000 source3
        assertEquals(199_999, postFilter.numRowsProcessed()); // 99_999 source1, 0 source2, 100_000 source3

        assertEquals(199_999, res1.size());

        preFilter.reset();
        postFilter.reset();
    }

    protected static LongList getAndSortSizes(final RowSetCapturingFilter filter) {
        final List<RowSet> rowSets = filter.rowSets();
        LongList sizes = new LongArrayList(rowSets.size());
        filter.rowSets().stream()
                .mapToLong(RowSet::size)
                .forEach(sizes::add);
        sizes.sort(null);
        return sizes;
    }

    protected static long numRowsFiltered(final RowSetCapturingFilter filter) {
        return filter.rowSets().stream()
                .mapToLong(RowSet::size)
                .sum();
    }

    @Test
    public void testQuickFilterVector() {
        final Table v1 = emptyTable(10).update("X=Long.toString(ii)", "Y=ii%2").groupBy("Y");
        final WhereFilter[] whereFilters = WhereFilterFactory.expandQuickFilter(v1.getDefinition(), "6", Set.of());
        final Table f1 = v1.where(Filter.or(whereFilters));
        assertTableEquals(v1.where("Y in 0"), f1);

        final Table v2 = emptyTable(10).update("X=ii", "Y=ii%2").groupBy("Y");
        final WhereFilter[] whereFilters2 = WhereFilterFactory.expandQuickFilter(v2.getDefinition(), "7", Set.of());
        final Table f2 = v2.where(Filter.or(whereFilters2));
        assertTableEquals(v2.where("Y in 1"), f2);

        final Table a2 = v2.update("X=X.toArray()");
        final WhereFilter[] whereFilters3 = WhereFilterFactory.expandQuickFilter(a2.getDefinition(), "7", Set.of());
        final Table fa2 = a2.where(Filter.or(whereFilters3));
        assertTableEquals(a2.where("Y in 1"), fa2);

    }

    @Test
    public void testFilterType() throws IOException {
        final Table t1 =
                newTable(stringCol("Key", "A", "B", "C"), longCol("Value", 1, 2, 3), intCol("Sentinel", 101, 102, 103));
        // The type doesn't match here, when we try to compare the long to a String we get a false
        final Table t2 = t1.where("Value = `2`");
        assertTableEquals(t1.head(0), t2);

        final File tmpDir = Files.createTempDirectory("QueryTableWhereTest-FilterType").toFile();
        try {
            ParquetTools.writeTable(t1, tmpDir + "/Partition=p0/data.parquet");

            final Table fromDisk = ParquetTools.readTable(tmpDir.getPath());

            final Table t3 = fromDisk.where("Value = `2`").coalesce();
            // make sure we have the same behavior for the regioned column sources
            assertTableEquals(t1.view("Partition=`p0`", "Key", "Value", "Sentinel").head(0), t3);
        } finally {
            FileUtils.deleteRecursively(tmpDir);
        }
    }

    /**
     * A filter on a partitioned table that uses virtual row variables must not be applied to the location table, where
     * {@code i} and {@code ii} are location positions: it would keep or drop whole partitions instead of rows.
     */
    @Test
    public void testVirtualRowVariableFilterNotAppliedToPartitions() throws IOException {
        final File tmpDir = Files.createTempDirectory("QueryTableWhereTest-PartitionVirtualRowVariables").toFile();
        try {
            for (final String partition : List.of("A", "B", "C")) {
                ParquetTools.writeTable(emptyTable(4).update("V = (int) ii"),
                        tmpDir + "/PC=" + partition + "/data.parquet");
            }
            final Table fromDisk = ParquetTools.readTable(tmpDir.getPath());
            assertTrue("sanity: a partitioned table, was " + fromDisk.getClass(),
                    fromDisk instanceof PartitionAwareSourceTable);
            final Table inMemory = fromDisk.select();

            for (final String filter : List.of("ii % 2 == 0", "i % 2 == 0", "PC == `A` || ii % 2 == 0")) {
                assertTableEquals(filter, inMemory.where(filter), fromDisk.where(filter).coalesce());
            }
        } finally {
            FileUtils.deleteRecursively(tmpDir);
        }
    }

    /**
     * Use fairly large chunks so that we can validate cases that span more than one input chunk are handled as
     * expected.
     */
    @Test
    public void testVectorWrapperChunking() {
        for (final int testRow : List.of(0, 300, 3000, 2047 * 3, 2048 * 3, 3332 * 3)) {
            for (final boolean breakTyping : new boolean[] {true, false}) {
                testVectorWrapperChunking(3, 10000, Integer.toString(testRow), 0, breakTyping);
                testVectorWrapperChunking(3, 10000, Integer.toString(testRow + 1), 1, breakTyping);
                testVectorWrapperChunking(3, 10000, Integer.toString(testRow + 2), 2, breakTyping);
            }
        }
    }

    private void testVectorWrapperChunking(int nGroups, int tableSize, String quickFilter, long expectedMatches,
            boolean breakTyping) {
        final Table v1 = emptyTable(tableSize).update("X=ii", "Y=ii % " + nGroups).groupBy("Y");
        final WhereFilter[] vectorFilters =
                WhereFilterFactory.expandQuickFilter(v1.getDefinition(), quickFilter, Set.of("X"));
        final Table f1 = v1.where(Filter.or(breakTyping ? breakChunkType(vectorFilters) : vectorFilters));
        assertTableEquals(v1.where("Y in " + expectedMatches), f1);

        final Table a1 = v1.update("X=X.toArray()");
        final WhereFilter[] arrayFilters =
                WhereFilterFactory.expandQuickFilter(a1.getDefinition(), quickFilter, Set.of("X"));
        final Table fa1 = a1.where(Filter.or(breakTyping ? breakChunkType(arrayFilters) : arrayFilters));
        assertTableEquals(fa1.where("Y in " + expectedMatches), fa1);
    }

    final WhereFilter[] breakChunkType(final WhereFilter[] filters) {
        if (filters.length != 1) {
            throw new IllegalArgumentException("Filters must contain exactly one filter");
        }
        final VectorComponentFilterWrapper vectorComponentFilterWrapper = (VectorComponentFilterWrapper) filters[0];
        return new WhereFilter[] {vectorComponentFilterWrapper.breakChunkType()};
    }

    /**
     * A filter that declares columns that need not exist in the table being filtered, accepting all rows regardless.
     * Models filters (like ClockFilter) whose {@code init} does not validate column presence.
     */
    private static final class DeclaredColumnsFilter extends WhereFilterImpl {
        private final List<String> declaredColumns;

        private DeclaredColumnsFilter(final String... declaredColumns) {
            this.declaredColumns = List.of(declaredColumns);
        }

        @Override
        public List<String> getColumns() {
            return declaredColumns;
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
                @NotNull final RowSet selection, @NotNull final RowSet fullSet, @NotNull final Table table,
                final boolean usePrev) {
            return selection.copy();
        }

        @Override
        public boolean isSimpleFilter() {
            return true;
        }

        @Override
        public void setRecomputeListener(final RecomputeListener result) {}

        @Override
        public WhereFilter copy() {
            return this;
        }
    }

    @Test
    public void testPushdownFilterColumnMissingFromTable() {
        // Regression test for DH-23106: a pushdown-eligible filter whose declared column is not present in the
        // source table must not crash pushdown matcher selection (previously IndexOutOfBoundsException from
        // PushdownFilterMatcher.getPushdownFilterMatcher indexing an empty source list).
        final Table source = emptyTable(100).update("X = ii");
        final Table result = source.where(new DeclaredColumnsFilter("Phantom"));
        assertTableEquals(source, result);
    }

    @Test
    public void testPushdownFilterSomeColumnsMissingFromTable() {
        // Regression test for DH-23106: a multi-column filter with only some columns present must skip pushdown
        // entirely rather than hand a partial source list to PushdownPredicateManager.getSharedPPM.
        final Table source = emptyTable(100).update("X = ii");
        final Table result = source.where(new DeclaredColumnsFilter("X", "Phantom"));
        assertTableEquals(source, result);
    }

    /**
     * When a filter's operation fails to begin, the operations already begun by the filters before it are closed,
     * whether the filters are applied directly, composed in a disjunction, or matched by wouldMatch.
     */
    @Test
    public void testBeginOperationFailureClosesOperationsBegun() {
        final Table source = emptyTable(10).update("A = ii");
        checkBeginOperationFailureClosesOperationsBegun((begun, failing) -> source.where(Filter.and(begun, failing)));
        checkBeginOperationFailureClosesOperationsBegun((begun, failing) -> source.where(Filter.or(begun, failing)));
        checkBeginOperationFailureClosesOperationsBegun((begun, failing) -> source.wouldMatch(
                new WouldMatchPair("Begun", begun), new WouldMatchPair("Failing", failing)));
    }

    private static void checkBeginOperationFailureClosesOperationsBegun(
            final BiConsumer<WhereFilter, WhereFilter> operation) {
        final AtomicInteger closed = new AtomicInteger();
        final WhereFilter begun = new RowSetCapturingFilter() {
            @Override
            public SafeCloseable beginOperation(@NotNull final Table sourceTable) {
                return closed::incrementAndGet;
            }
        };
        final WhereFilter failing = new RowSetCapturingFilter() {
            @Override
            public SafeCloseable beginOperation(@NotNull final Table sourceTable) {
                throw new IllegalStateException("beginOperation failed");
            }
        };
        final IllegalStateException failure =
                assertThrows(IllegalStateException.class, () -> operation.accept(begun, failing));
        assertEquals("beginOperation failed", failure.getMessage());
        assertEquals(1, closed.get());
    }

    @Test
    public void testQuotedTimeLiteralInsideStringLiteral() {
        final Table src = newTable(stringCol("S", "wait 'PT1s' please", "x"));
        final Table expected = src.head(1);
        // A whole-column match takes the MatchFilter path, which already skips the replacement.
        assertTableEquals(expected, src.where("S == `wait 'PT1s' please`"));
        assertTableEquals(expected, src.where("S.contains(`'PT1s'`)"));
        assertTableEquals(expected, src.where("S.equals(`wait 'PT1s' please`)"));
    }

    @Test
    public void testQuotedTimeLiteralInsideTypedApiStringLiteral() {
        // The typed API renders string literals with double quotes.
        final Table src = newTable(stringCol("S", "wait 'PT1s' please", "say \"'PT1s'\"", "x"));
        final ColumnName s = ColumnName.of("S");
        assertTableEquals(src.head(2), src.where(Method.of(s, "contains", Literal.of("'PT1s'"))));
        assertTableEquals(src.slice(1, 2), src.where(Method.of(s, "equals", Literal.of("say \"'PT1s'\""))));
    }

    /** A refreshing table that is neither append-only nor marked as a test source, so refresh validation applies. */
    private static QueryTable unsafeForPositionalFormulas(final QueryTable source) {
        return (QueryTable) source.withoutAttributes(List.of(BaseTable.TEST_SOURCE_TABLE_ATTRIBUTE));
    }

    @Test
    public void testWhereRejectsFormulasUnsafeToRefresh() {
        final QueryTable source = unsafeForPositionalFormulas(testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("X", 2, 1, 0)));

        final IllegalArgumentException updateFailure =
                assertThrows(IllegalArgumentException.class, () -> source.update("Even = ii % 2 == 0"));
        assertTrue(updateFailure.getMessage(), updateFailure.getMessage().contains("is not safe to refresh"));

        final List<String> accepted = new ArrayList<>();
        // X_[ii] would be a constant offset (0) and safe; abs() hides the offset from the shifted-column rewrite
        for (final String filter : List.of("ii % 2 == 0", "i % 2 == 0", "k % 2 == 0", "X_[X] == X",
                "abs(X_[i-1]) == X + 1")) {
            try {
                source.where(filter);
                accepted.add(filter);
            } catch (final IllegalArgumentException e) {
                assertTrue(filter + ": " + e.getMessage(), e.getMessage().contains("is not safe to refresh"));
            }
        }
        assertEquals("where must reject the filters that update rejects as unsafe to refresh", List.of(), accepted);
    }

    @Test
    public void testWhereAcceptsConstantArrayOffsetOnRefreshingTable() {
        // the shifted-column rewrite keeps X_[i-1] correct as rows move, so where accepts it
        final QueryTable source = testRefreshingTable(i(10, 20, 30).toTracking(), intCol("X", 2, 1, 0));
        final Table result = unsafeForPositionalFormulas(source).where("X_[i-1] == X + 1");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        int nextX = 3;
        for (long key = 5; key > 0; --key, ++nextX) {
            final long addedKey = key;
            final int addedX = nextX;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(source, i(addedKey), intCol("X", addedX));
                source.notifyListeners(i(addedKey), i(), i());
            });
            // every row but the top one has the row above it at X + 1
            assertEquals("after prepending X=" + addedX, source.size() - 1, result.size());
        }
    }

    @Test
    public void testWhereMixingConstantArrayOffsetAndIiAcceptedWhereSafe() {
        final QueryTable source = unsafeForPositionalFormulas(testRefreshingTable(i(0, 1, 2).toTracking(),
                intCol("X", 0, 1, 2)));
        final Map<String, Table> safeSources = Map.of(
                "append-only", source.assertAppendOnly(),
                "blink", source.assertBlink());

        final List<String> rejected = new ArrayList<>();
        safeSources.forEach((kind, safe) -> {
            // update accepts the same expressions as separate columns
            safe.update("A = X_[i-1]", "B = ii % 2 == 0");
            try {
                safe.where("X_[i-1] == X - 1", "ii % 2 == 0");
            } catch (final IllegalArgumentException e) {
                rejected.add(kind + ": " + e.getMessage());
            }
        });
        assertEquals("where must accept a shifted filter beside ii on a source where ii is safe", List.of(),
                rejected);
    }

    /** True if the where call throws the not-safe-to-refresh error; other failures propagate. */
    private static boolean whereRejectsAsUnsafe(final Runnable where) {
        try {
            where.run();
            return false;
        } catch (final IllegalArgumentException e) {
            if (e.getMessage() == null || !e.getMessage().contains("is not safe to refresh")) {
                throw e;
            }
            return true;
        }
    }

    @Test
    public void testWhereRefreshSafetyFollowsSourceKind() {
        // non-flat row keys, so asserting add-only does not also make the table append-only
        final QueryTable plain = unsafeForPositionalFormulas(testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("X", 2, 1, 0)));
        final Map<String, Table> sources = Map.of(
                "append-only", plain.assertAppendOnly(),
                "add-only", plain.assertAddOnly(),
                "blink", plain.assertBlink());
        // filter -> source kinds that reject it
        final Map<String, Set<String>> rejectedOn = Map.of(
                "ii % 2 == 0", Set.of("add-only"),
                "i % 2 == 0", Set.of("add-only"),
                "k % 2 == 0", Set.of(),
                "X_[X] == X", Set.of("append-only", "add-only"));

        final List<String> mismatches = new ArrayList<>();
        rejectedOn.forEach((filter, expectedRejecting) -> sources.forEach((kind, source) -> {
            final boolean expected = expectedRejecting.contains(kind);
            if (whereRejectsAsUnsafe(() -> source.where(filter)) != expected) {
                mismatches.add(kind + " " + (expected ? "accepted " : "rejected ") + filter);
            }
        }));
        assertEquals(List.of(), mismatches);
    }

    @Test
    public void testWhereJudgesRowVariablesBesideShiftedFilterBySource() {
        // shifted columns keep the source's rows, so ii and k beside one are as safe as on the source
        final QueryTable plain = unsafeForPositionalFormulas(testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("X", 2, 1, 0)));
        final Map<String, Table> sources = Map.of(
                "plain", plain,
                "append-only", plain.assertAppendOnly(),
                "add-only", plain.assertAddOnly(),
                "blink", plain.assertBlink());
        // filters -> source kinds that reject them
        final Map<List<String>, Set<String>> rejectedOn = Map.of(
                List.of("X_[i+1] > X", "ii % 2 == 0"), Set.of("plain", "add-only"),
                List.of("X_[i-1] > X", "k % 2 == 0"), Set.of("plain"),
                List.of("X_[i] == X", "k % 2 == 0"), Set.of("plain"),
                List.of("X_[i-1] > X", "X_[X] == X"), Set.of("plain", "append-only", "add-only"));

        final List<String> mismatches = new ArrayList<>();
        rejectedOn.forEach((filters, expectedRejecting) -> sources.forEach((kind, source) -> {
            final boolean expected = expectedRejecting.contains(kind);
            if (whereRejectsAsUnsafe(() -> source.where(filters.toArray(String[]::new))) != expected) {
                mismatches.add(kind + " " + (expected ? "accepted " : "rejected ") + filters);
            }
        }));
        assertEquals(List.of(), mismatches);
    }

    @Test
    public void testWhereRejectsUnsafeFilterInsideFilterObjects() {
        final QueryTable source = unsafeForPositionalFormulas(testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("X", 2, 1, 0)));
        final Filter unsafe = RawString.of("ii % 2 == 0");
        final Map<String, Filter> wrapped = Map.of(
                "or", Filter.or(RawString.of("X > 0"), unsafe),
                "and", Filter.and(RawString.of("X > 0"), unsafe),
                "not", Filter.not(unsafe),
                "serial", unsafe.withSerial());

        final List<String> accepted = new ArrayList<>();
        wrapped.forEach((kind, filter) -> {
            if (!whereRejectsAsUnsafe(() -> source.where(filter))) {
                accepted.add(kind);
            }
        });
        assertEquals("where must reject an unsafe filter wrapped in these", List.of(), accepted);
    }
}
