//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.util;

import io.deephaven.api.RawString;
import io.deephaven.api.filter.Filter;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.TrackingRowSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableListener;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.table.impl.select.AutoTuningIncrementalReleaseFilter;
import io.deephaven.engine.table.impl.select.DynamicWhereFilter;
import io.deephaven.engine.table.impl.select.IncrementalReleaseFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.*;
import io.deephaven.engine.table.impl.CapturingUpdateGraph;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.testutil.TstUtils;

@Category(OutOfBandTest.class)
public class TestIncrementalReleaseFilter extends RefreshingTableTestCase {
    @Test
    public void testSimple() {
        final Table source = TableTools.newTable(TableTools.intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10));

        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(2, 1);
        final Table filtered = source.where(incrementalReleaseFilter);

        assertEquals(2, filtered.size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int ii = 0; ii <= 10; ++ii) {
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);

            assertEquals(Math.min(3 + ii, 10), filtered.size());
            if (filtered.size() == source.size()) {
                break;
            }
        }
        assertEquals(source.size(), filtered.size());
    }

    /**
     * A release filter releases the rows of the where that uses it, so a second where refuses it, and the first result
     * keeps releasing rows.
     */
    @Test
    public void testReuseRefused() {
        final Table source = TableTools.newTable(TableTools.intCol("Sentinel", 1, 2, 3, 4, 5));
        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(1, 1);
        final Table filtered = source.where(incrementalReleaseFilter);
        assertEquals(1, filtered.size());

        final IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> source.update("Other = Sentinel").where(incrementalReleaseFilter));
        assertTrue(failure.getMessage(), failure.getMessage().contains("already in use"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
        assertEquals(2, filtered.size());
    }

    @Test
    public void testRefreshBeforeRecomputeListener() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open()) {
            final Table source = TableTools.newTable(intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10));

            // A where() on a static table holds no update graph lock, so the update graph may refresh its sources at
            // any point between the filter's init() and setRecomputeListener().
            final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(2, 4);
            incrementalReleaseFilter.init(source.getDefinition());
            updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);

            final Table filtered = source.where(incrementalReleaseFilter);
            assertEquals(2, filtered.size());

            for (int ii = 0; ii < 10 && filtered.size() < source.size(); ++ii) {
                updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);
            }
            assertTableEquals(source, filtered);
        }
    }

    @Test
    public void testSimpleRefreshingAppend() {
        final Table source =
                TstUtils.testRefreshingTable(intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)).assertAppendOnly();

        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(2, 1);
        final Table filtered = source.where(incrementalReleaseFilter);

        assertEquals(2, filtered.size());

        long lastSize = 2;

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step <= 25; ++step) {
            final int iteration = step;
            updateGraph.runWithinUnitTestCycle(() -> {
                incrementalReleaseFilter.run();

                if (iteration == 6) {
                    TstUtils.addToTable(source, i(10, 11, 12, 13, 14), intCol("Sentinel", 11, 12, 13, 14, 15));
                    ((QueryTable) source).notifyListeners(i(10, 11, 12, 13, 14), i(), i());
                }

                if (iteration == 15) {
                    assertEquals(filtered.size(), source.size());
                    TstUtils.addToTable(source, i(15, 16, 17, 18, 19), intCol("Sentinel", 16, 17, 18, 19, 20));
                    ((QueryTable) source).notifyListeners(i(15, 16, 17, 18, 19), i(), i());
                }

                if (iteration == 16) {
                    TstUtils.addToTable(source, i(20, 21), intCol("Sentinel", 21, 22));
                    ((QueryTable) source).notifyListeners(i(20, 21), i(), i());
                }

                if (iteration == 23) {
                    TstUtils.addToTable(source, i(22, 23), intCol("Sentinel", 23, 24));
                    ((QueryTable) source).notifyListeners(i(22, 23), i(), i());
                }
            });

            System.out.println("Step = " + step + ", source=" + source.size() + ", filtered=" + filtered.size());
            final long expectedSize = Math.min(lastSize + 1, source.size());
            assertEquals(expectedSize, filtered.size());
            lastSize = filtered.size();
        }
        assertEquals(source.size(), filtered.size());
    }

    @Test
    public void testSimpleRefreshingAddOnly() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3, 4, 10, 11, 12, 13, 14).toTracking(),
                intCol("Sentinel", 1, 2, 3, 4, 5, 11, 12, 13, 14, 15));

        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(2, 1);
        final Table filtered = source.where(incrementalReleaseFilter);

        assertEquals(2, filtered.size());

        long lastSize = 2;

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step <= 25; ++step) {
            final int iteration = step;
            updateGraph.runWithinUnitTestCycle(() -> {
                incrementalReleaseFilter.run();

                if (iteration == 6) {
                    TstUtils.addToTable(source, i(5, 6, 7, 15, 16), intCol("Sentinel", 6, 7, 8, 16, 17));
                    source.notifyListeners(i(5, 6, 7, 15, 16), i(), i());
                }

                if (iteration == 15) {
                    assertEquals(filtered.size(), source.size());
                    TstUtils.addToTable(source, i(17, 18, 19, 20, 21), intCol("Sentinel", 18, 19, 20, 21, 22));
                    source.notifyListeners(i(17, 18, 19, 20, 21), i(), i());
                }

                if (iteration == 23) {
                    TstUtils.addToTable(source, i(8, 25), intCol("Sentinel", 9, 26));
                    source.notifyListeners(i(8, 25), i(), i());
                }
            });

            System.out.println("Step = " + step + ", source=" + source.size() + ", filtered=" + filtered.size());
            final long expectedSize = Math.min(lastSize + 1, source.size());
            assertEquals(expectedSize, filtered.size());
            lastSize = filtered.size();
        }
        assertEquals(source.size(), filtered.size());
    }

    /**
     * A release filter that no rows reach has nothing to release: it completes, and does not refilter the table on
     * later cycles.
     */
    @Test
    public void testNoRowsReachTheFilter() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open();
                final RowSetCapturingFilter prior = new RowSetCapturingFilter(RawString.of("A > 5000"))) {
            final Table source = TableTools.emptyTable(1000).update("A = (int) ii");
            final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(10, 1);

            final Table filtered = source.where(Filter.and(prior, incrementalReleaseFilter));
            assertEquals(0, filtered.size());
            assertEquals(1000, prior.numRowsProcessed());
            assertNotEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());
            prior.reset();

            for (int ii = 0; ii < 5; ++ii) {
                updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);
            }
            assertEquals(0, filtered.size());
            assertEquals("rows refiltered after the initial filter", 0, prior.numRowsProcessed());
        }
    }

    /**
     * A release filter that runs while its where is being built, after it has its recompute listener, releases more
     * rows in that cycle and goes on to release every row.
     */
    @Test
    public void testRunWhileWhereIsBuilt() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final Table source = TableTools.emptyTable(100).update("A = (int) ii");
        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(10, 10);
        final MutableObject<Table> filtered = new MutableObject<>();
        try (final RowSetCapturingFilter runsTheReleaseFilter = new RowSetCapturingFilter() {
            @Override
            public void setRecomputeListener(final WhereFilter.RecomputeListener result) {
                super.setRecomputeListener(result);
                // the update graph refreshes the release filter before the where is complete
                incrementalReleaseFilter.run();
            }
        }) {
            updateGraph.runWithinUnitTestCycle(() -> filtered
                    .setValue(source.where(Filter.and(incrementalReleaseFilter, runsTheReleaseFilter))));
            assertEquals(20, filtered.getValue().size());

            int steps = 0;
            while (filtered.getValue().size() < source.size()) {
                updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
                if (++steps > 20) {
                    fail("Did not release rows promptly.");
                }
            }
        }
        assertTableEquals(source, filtered.getValue());
    }

    /**
     * A release filter whose abandoned operation attempt recorded completion, because that attempt's listener never
     * refilters, goes on releasing rows for the attempt that replaces it, though that attempt filters previous values.
     */
    @Test
    public void testAttemptReplacingAbandonedAttempt() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open()) {
            final Table source = TstUtils.testRefreshingTable(RowSetFactory.flat(100).toTracking(),
                    intCol("A", IntStream.range(0, 100).toArray())).assertAppendOnly();
            final TrackingRowSet rows = source.getRowSet();
            final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(10, 10);

            try (final RowSet released = incrementalReleaseFilter.filter(rows, rows, source, false)) {
                assertEquals(10, released.size());
            }
            final RequestCountingListener abandoned = new RequestCountingListener((QueryTable) source);
            incrementalReleaseFilter.setRecomputeListener(abandoned);
            for (int ii = 0; ii < 2; ++ii) {
                updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);
            }
            assertEquals(1, abandoned.requests);

            try (final RowSet released = incrementalReleaseFilter.filter(rows.prev(), rows.prev(), source, true)) {
                assertEquals(10, released.size());
            }
            final RequestCountingListener replacing = new RequestCountingListener((QueryTable) source);
            incrementalReleaseFilter.setRecomputeListener(replacing);
            updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);
            assertEquals(1, replacing.requests);
        }
    }

    /**
     * An add-only release filter whose abandoned operation attempt filtered previous values releases the first rows of
     * the previous values that the attempt replacing it filters.
     */
    @Test
    public void testAddOnlyAttemptReplacingAbandonedPreviousValuesAttempt() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open()) {
            final QueryTable source = TstUtils.testRefreshingTable(i(2, 4, 6).toTracking(), intCol("A", 2, 4, 6));
            source.setAttribute(Table.ADD_ONLY_TABLE_ATTRIBUTE, true);
            final TrackingRowSet rows = source.getRowSet();
            final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(1, 1);

            try (final RowSet released = incrementalReleaseFilter.filter(rows.prev(), rows.prev(), source, true)) {
                assertEquals(i(2), released);
            }
            incrementalReleaseFilter.setRecomputeListener(new RequestCountingListener(source));

            updateGraph.runWithinUnitTestCycle(() -> {
                TstUtils.addToTable(source, i(1), intCol("A", 1));
                source.notifyListeners(i(1), i(), i());
            });
            // the replacing attempt filters previous values in a later cycle, after the row is added
            updateGraph.runWithinUnitTestCycle(() -> {
            });
            try (final RowSet released = incrementalReleaseFilter.filter(rows.prev(), rows.prev(), source, true)) {
                assertEquals(i(1), released);
            }
        }
    }

    /**
     * A release filter whose initial filter of previous values released every row goes on to record its completion.
     */
    @Test
    public void testPreviousValuesAttemptReleasingEveryRow() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open()) {
            final Table source = TstUtils.testRefreshingTable(RowSetFactory.flat(5).toTracking(),
                    intCol("A", 0, 1, 2, 3, 4)).assertAppendOnly();
            final TrackingRowSet rows = source.getRowSet();
            final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(10, 1);

            try (final RowSet released = incrementalReleaseFilter.filter(rows.prev(), rows.prev(), source, true)) {
                assertEquals(5, released.size());
            }
            final RequestCountingListener listener = new RequestCountingListener((QueryTable) source);
            incrementalReleaseFilter.setRecomputeListener(listener);
            updateGraph.runWithinUnitTestCycle(updateGraph::refreshSources, true);
            assertEquals(1, listener.requests);
        }
    }

    /**
     * A recompute listener that counts the recomputes requested of it, and never refilters.
     */
    private static class RequestCountingListener implements WhereFilter.RecomputeListener {
        private final QueryTable table;
        private int requests;

        private RequestCountingListener(final QueryTable table) {
            this.table = table;
        }

        @Override
        public void requestRecompute() {
            ++requests;
        }

        @Override
        public void requestRecomputeUnmatched() {
            ++requests;
        }

        @Override
        public void requestRecomputeMatched() {
            ++requests;
        }

        @Override
        public void requestRecompute(final RowSet rowSet) {
            ++requests;
        }

        @Override
        public void requestFailure(@NotNull final Throwable error, @Nullable final TableListener.Entry sourceEntry) {
            throw new AssertionError("unexpected failure", error);
        }

        @NotNull
        @Override
        public QueryTable getTable() {
            return table;
        }

        @Override
        public void setIsRefreshing(final boolean refreshing) {}
    }

    /**
     * An auto-tuning release filter started after its where, over a table with no rows, completes on its first run.
     */
    @Test
    public void testAutoTuneStartedLaterOverEmptyTable() throws InterruptedException {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final AutoTuningIncrementalReleaseFilter incrementalReleaseFilter =
                new AutoTuningIncrementalReleaseFilter(0, 100, 1.1);
        final Table filtered = TableTools.emptyTable(0).where(incrementalReleaseFilter);
        assertEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());

        incrementalReleaseFilter.start();
        updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
        assertNotEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());
        incrementalReleaseFilter.waitForCompletion(1000);
        assertEquals(0, filtered.size());
    }

    /**
     * A thread waiting for an auto-tuning release filter over a table with no rows wakes when the filter's first run
     * completes it.
     */
    @Test
    public void testAutoTuneWaiterWakesOverEmptyTable() throws InterruptedException {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final AutoTuningIncrementalReleaseFilter incrementalReleaseFilter =
                new AutoTuningIncrementalReleaseFilter(0, 100, 1.1);
        final Table filtered = TableTools.emptyTable(0).where(incrementalReleaseFilter);
        incrementalReleaseFilter.start();

        final Thread waiter = new Thread(() -> {
            try {
                incrementalReleaseFilter.waitForCompletion(TimeUnit.MINUTES.toMillis(1));
            } catch (final InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }, "testAutoTuneWaiterWakesOverEmptyTable-waiter");
        waiter.start();
        try {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (waiter.getState() != Thread.State.TIMED_WAITING) {
                assertTrue("waiter is waiting", System.nanoTime() < deadline);
                Thread.sleep(1);
            }
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            waiter.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse("waiter woke", waiter.isAlive());
        } finally {
            waiter.interrupt();
            waiter.join();
        }
        assertEquals(0, filtered.size());
    }

    /**
     * An auto-tuning release filter that no rows reach completes, and when a refreshing filter before it later passes
     * rows, it releases them.
     */
    @Test
    public void testAutoTuneReleasesRowsThatReachItAfterNone() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final QueryTable setTable = TstUtils.testRefreshingTable(intCol("A"));
        final Table source = TableTools.emptyTable(1000).update("A = (int) (ii % 10)");
        final AutoTuningIncrementalReleaseFilter incrementalReleaseFilter =
                new AutoTuningIncrementalReleaseFilter(0, 10, 1.1);
        incrementalReleaseFilter.start();

        final Table filtered = source.where(Filter.and(
                new DynamicWhereFilter(setTable, true, new MatchPair("A", "A")), incrementalReleaseFilter));
        assertEquals(0, filtered.size());
        assertNotEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(0), intCol("A", 3));
            setTable.notifyListeners(i(0), i(), i());
        });
        int steps = 0;
        while (filtered.size() < 100) {
            assertEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            if (steps++ > 1000) {
                fail("Did not release rows promptly.");
            }
        }
        assertTableEquals(source.where("A == 3"), filtered);
        assertNotEquals(QueryConstants.NULL_LONG, incrementalReleaseFilter.durationNanos());
    }

    @Test
    public void testBigTable() {
        final Table sourcePart = TableTools.emptyTable(1_000_000_000L);
        final List<Table> sourceParts = IntStream.range(0, 20).mapToObj(x -> sourcePart).collect(Collectors.toList());
        final Table source = TableTools.merge(sourceParts);

        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(2, 10_000_000);
        final Table filtered = source.where(incrementalReleaseFilter);
        final Table flattened = filtered.flatten();

        assertEquals(2, filtered.size());

        int cycles = 0;
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        while (filtered.size() < source.size()) {
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            cycles++;
        }
        assertTableEquals(source, filtered);
        assertTableEquals(flattened, filtered);
        System.out.println("Cycles: " + cycles);
    }

    @Test
    public void testWaitForCompletion() throws InterruptedException {
        final Table source = TableTools.emptyTable(1000).update("Sentinel=ii");

        final IncrementalReleaseFilter incrementalReleaseFilter = new IncrementalReleaseFilter(10, 1);
        final Table filtered = source.where(incrementalReleaseFilter);

        assertEquals(10, filtered.size());

        final CountDownLatch latch = new CountDownLatch(1);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        new Thread(() -> {
            try {
                latch.await();
            } catch (InterruptedException e) {
            }
            while (filtered.size() < source.size()) {
                updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            }
        }).start();

        if (source.size() == filtered.size()) {
            fail("Released rows before expected.");
        }

        long start1 = System.currentTimeMillis();
        incrementalReleaseFilter.waitForCompletion(100);
        long end1 = System.currentTimeMillis();
        if (end1 - start1 < 100) {
            fail("Did not wait long enough.");
        }

        latch.countDown();

        long start2 = System.currentTimeMillis();
        incrementalReleaseFilter.waitForCompletion(10000);
        long end2 = System.currentTimeMillis();
        assertEquals(source.size(), filtered.size());
        System.out.println("Waited " + (end2 - start2) + " ms");

        // test the path where we don't wait at all
        incrementalReleaseFilter.waitForCompletion();
    }

    @SuppressWarnings("unused") // used by testAutoTuneCycle via an update query
    static public <T> T sleepValue(long duration, T retVal) {
        final Object blech = new Object();
        // noinspection SynchronizationOnLocalVariableOrMethodParameter
        synchronized (blech) {
            try {
                final long seconds = duration / 1000000000L;
                final int nanos = (int) (duration % 1000000000L);
                blech.wait(seconds, nanos);
            } catch (InterruptedException e) {
            }
        }
        return retVal;
    }

    @Test
    public void testAutoTune() {
        final int cycles50 = testAutoTuneCycle(50);
        final int cycles100 = testAutoTuneCycle(100);
        final int cycles1000 = testAutoTuneCycle(1000);
        System.out.println("50ms: " + cycles50);
        System.out.println("100ms: " + cycles100);
        System.out.println("1000ms: " + cycles1000);
    }

    @Test
    public void testAutoTune2() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // I just want to see commas in the output
        updateGraph.setTargetCycleDurationMillis(100);
        final Table source = TableTools.emptyTable(1_000_000);

        final AutoTuningIncrementalReleaseFilter incrementalReleaseFilter =
                new AutoTuningIncrementalReleaseFilter(0, 100, 1.1, true);
        incrementalReleaseFilter.start();
        final Table filtered = source.where(incrementalReleaseFilter);

        final Table updated = updateGraph.sharedLock().computeLocked(() -> filtered.update("I=0"));

        int steps = 0;

        while (filtered.size() < source.size()) {
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            if (steps++ > 100) {
                fail("Did not release rows promptly.");
            }
        }

        assertEquals(source.size(), updated.size());
    }

    private int testAutoTuneCycle(int cycleTime) {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.setTargetCycleDurationMillis(cycleTime);
        final Table source = TableTools.emptyTable(10_000);

        final AutoTuningIncrementalReleaseFilter incrementalReleaseFilter =
                new AutoTuningIncrementalReleaseFilter(0, 100, 1.1, true);
        incrementalReleaseFilter.start();
        final Table filtered = source.updateView("I = ii").where(incrementalReleaseFilter);

        final Table updated = updateGraph.sharedLock().computeLocked(() -> filtered
                .update("I=io.deephaven.engine.table.impl.util.TestIncrementalReleaseFilter.sleepValue(100000, I)"));

        int cycles = 0;
        while (filtered.size() < source.size()) {
            updateGraph.runWithinUnitTestCycle(incrementalReleaseFilter::run);
            System.out.println(filtered.size() + " / " + updated.size());
            if (cycles++ > (2 * (source.size() * 100) / cycleTime)) {
                fail("Did not release rows promptly.");
            }
        }
        return cycles;
    }
}
