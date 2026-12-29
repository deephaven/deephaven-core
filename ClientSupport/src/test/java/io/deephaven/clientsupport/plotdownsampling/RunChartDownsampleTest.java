//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.clientsupport.plotdownsampling;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableDoubleChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderRandom;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import static io.deephaven.engine.testutil.TstUtils.removeRows;
import static io.deephaven.engine.util.TableTools.intCol;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListener;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.table.impl.TableUpdateValidator;
import io.deephaven.engine.table.impl.UncoalescedTableImpl;
import io.deephaven.engine.table.impl.sources.DoubleArraySource;
import io.deephaven.engine.testutil.ColumnInfo;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.generator.DoubleGenerator;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.LongGenerator;
import io.deephaven.engine.testutil.generator.SortedLongGenerator;
import io.deephaven.engine.testutil.generator.TestDataGenerator;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.annotations.ReferentialIntegrity;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import static io.deephaven.engine.testutil.GenerateTableUpdates.DEFAULT_PROFILE;
import static io.deephaven.engine.testutil.GenerateTableUpdates.generateShiftAwareTableUpdates;
import static io.deephaven.engine.testutil.TstUtils.addToTable;
import static io.deephaven.engine.testutil.TstUtils.getTable;
import static io.deephaven.engine.testutil.TstUtils.initColumnInfos;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.testutil.TstUtils.testRefreshingTable;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.emptyTable;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RunChartDownsampleTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    /** The oracle's keys for the buckets before and after the zoom range; other buckets are keyed by bin start. */
    private enum ZoomBucket {
        HEAD, TAIL
    }

    @Test
    public void testXColumnTypes() {
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6, 7, 8, 9).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000, 1_000_001, 1_000_002, 1_000_003, 1_000_004),
                doubleCol("Y", 1, 2, 3, 4, 5, 1, 2, 3, 4, 5));
        new Downsampled(source, 100, null, "X", "Y").check();
        // formula columns do not support reinterpretation
        new Downsampled(source.view("X = X + 1", "Y"), 100, null, "X", "Y").check();
        new Downsampled(source.view("X = DateTimeUtils.epochNanosToInstant(X)", "Y"), 100, null, "X", "Y").check();
    }

    @Test
    public void testModifiedRowMovesBucket() {
        // two clusters of X values, far enough apart to land in different buckets
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6, 7, 8, 9).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000, 1_000_001, 1_000_002, 1_000_003, 1_000_004),
                doubleCol("Y", 1, 2, 3, 4, 5, 1, 2, 3, 4, 5));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();

        // row 4 moves to a new bucket between the clusters
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4), longCol("X", 500_000), doubleCol("Y", 5));
            source.notifyListeners(i(), i(), i(4));
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(3, 4));
    }

    @Test
    public void testModifiedRowsAfterBucketMove() {
        // two clusters of X values, far enough apart to land in different buckets
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6, 7, 8, 9).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000, 1_000_001, 1_000_002, 1_000_003, 1_000_004),
                doubleCol("Y", 1, 2, 3, 4, 5, 1, 2, 3, 4, 5));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();

        // row 4 moves to a new bucket between the clusters; row 7, after it, becomes its bucket's max
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4, 7), longCol("X", 500_000, 1_000_002), doubleCol("Y", 5, 100));
            source.notifyListeners(i(), i(), i(4, 7));
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(7, 7));
    }

    @Test
    public void testReusedSlotStartsEmpty() {
        final ValueTracker[] trackers = ValueTracker.of(List.of(new DoubleArraySource()), 4);
        try (final WritableDoubleChunk<Values> values = WritableDoubleChunk.makeWritableChunk(1)) {
            // noinspection unchecked
            final Chunk<? extends Values>[] chunks = new Chunk[] {values};
            final BucketState released = new BucketState(0, 2, trackers, true);
            values.set(0, 100);
            released.append(10, chunks, 0);
            released.remove(10);

            // a new bucket given the released bucket's slot must not see row 10
            final BucketState reused = new BucketState(1, 2, trackers, true);
            values.set(0, 50);
            reused.append(20, chunks, 0);
            assertEquals(i(20), reused.makeRowSet());
        }
    }

    @Test
    public void testValidateWithoutYContexts() {
        final Table source = newTable(longCol("X", 0, 1, 2), doubleCol("Y", 3, 1, 2), doubleCol("Z", 1, 2, 3));
        final List<ColumnSource<?>> ySources = List.of(source.getColumnSource("Y"), source.getColumnSource("Z"));
        final ValueTracker[] trackers = ValueTracker.of(ySources, 3);
        final BucketState bucket = new BucketState(0, 2, trackers, true);
        final int[] allYColumns = {0, 1};
        try (final DownsampleChunkContext context =
                new DownsampleChunkContext(source.getColumnSource("X", long.class), ySources, 16)) {
            context.addYColumnsOfInterest(allYColumns);
            final Chunk<? extends Values>[] chunks = context.getYValues(allYColumns, source.getRowSet(), false);
            for (int ii = 0; ii < 3; ++ii) {
                bucket.append(ii, chunks, ii);
            }
        }
        // a fresh context, as after an update that read no Y values
        try (final DownsampleChunkContext context =
                new DownsampleChunkContext(source.getColumnSource("X", long.class), ySources, 16)) {
            bucket.validate(false, context, allYColumns);
        }
    }

    @Test
    public void testShiftingSource() {
        final Random random = new Random(0);
        // a source whose updates shift its rows, and the sort of one whose row keys are not in X order
        final ColumnInfo<?, ?>[] sortedColumns = randomColumns(new SortedLongGenerator(0, 100_000));
        final QueryTable sorted = getTable(2000, random, sortedColumns);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        final List<Downsampled> downsampled = List.of(
                new Downsampled(sorted, 100, null, "X", "Y", "Z"),
                new Downsampled(base.sort("X"), 100, null, "X", "Y", "Z"));
        downsampled.forEach(Downsampled::check);
        for (int step = 0; step < 100; ++step) {
            updateGraph().runWithinUnitTestCycle(() -> {
                generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, sorted, sortedColumns);
                generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, base, columns);
            });
            downsampled.forEach(Downsampled::check);
        }
    }

    @Test
    public void testUncoalescedSource() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        final Downsampled downsampled =
                new Downsampled(new TestUncoalescedTable(base.sort("X")), 100, null, "X", "Y", "Z");
        downsampled.check();
        for (int step = 0; step < 20; ++step) {
            updateGraph().runWithinUnitTestCycle(
                    () -> generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, base, columns));
            downsampled.check();
        }
    }

    @Test
    public void testZoomedShiftingSource() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        final Downsampled downsampled =
                new Downsampled(base.sort("X"), 100, new long[] {30_000, 70_000}, "X", "Y", "Z");
        downsampled.check();
        for (int step = 0; step < 100; ++step) {
            updateGraph().runWithinUnitTestCycle(
                    () -> generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, base, columns));
            downsampled.check();
        }

        // empty the head and tail, adding a row inside the zoom range
        updateGraph().runWithinUnitTestCycle(() -> {
            final RowSet inside = RowSetFactory.fromKeys(base.getRowSet().lastRowKey() + 1);
            final ColumnSource<?> xSource = base.getColumnSource("X");
            final RowSetBuilderRandom outsideBuilder = RowSetFactory.builderRandom();
            base.getRowSet().forAllRowKeys(rowKey -> {
                final long x = xSource.getLong(rowKey);
                if (x < 30_000 || x > 70_000) {
                    outsideBuilder.addKey(rowKey);
                }
            });
            final RowSet outside = outsideBuilder.build();
            removeRows(base, outside);
            addToTable(base, inside, longCol("X", 50_000), doubleCol("Y", 0.5), intCol("Z", 1));
            base.notifyListeners(inside, outside, i());
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().isNonempty());

        // and refill them
        updateGraph().runWithinUnitTestCycle(() -> {
            final long first = base.getRowSet().lastRowKey() + 1;
            final RowSet added = RowSetFactory.fromRange(first, first + 19);
            addToTable(base, added,
                    longCol("X", LongStream.range(0, 20).map(ii -> ii < 10 ? ii * 1000 : 90_000 + ii * 100).toArray()),
                    columns[1].generateUpdateColumnHolder(added, random),
                    columns[2].generateUpdateColumnHolder(added, random));
            base.notifyListeners(added, i(), i());
        });
        downsampled.check();
    }

    @Test
    public void testNarrowSources() {
        // an X span narrower than the number of bins
        new Downsampled(emptyTable(5).update("L = (long) i", "Y = i * 2"), 100, null, "L", "Y").check();
        new Downsampled(emptyTable(5).update("T = DateTimeUtils.epochNanosToInstant(i)", "Y = i * 2"), 100, null, "T",
                "Y").check();
        // a single row
        new Downsampled(emptyTable(1).update("L = (long) i", "Y = i * 2"), 100, null, "L", "Y").check();
        // a zoom range narrower than the number of bins
        new Downsampled(emptyTable(100).update("L = (long) i", "Y = i * 2"), 100, new long[] {10, 20}, "L", "Y")
                .check();
        // a span that overflows a long
        new Downsampled(newTable(longCol("L", Long.MIN_VALUE + 1, 0, Long.MAX_VALUE), doubleCol("Y", 1, 2, 3)), 100,
                null, "L", "Y").check();
    }

    @Test
    public void testInitiallyEmptySource() {
        final QueryTable source = testRefreshingTable(i().toTracking(), longCol("X"), doubleCol("Y"));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 1, 2), longCol("X", 0, 1, 2), doubleCol("Y", 3, 1, 2));
            source.notifyListeners(i(0, 1, 2), i(), i());
        });
        downsampled.check();
        assertEquals(i(0, 1, 2), downsampled.result.getRowSet());
    }

    @Test
    public void testUnsortedX() {
        // descending, and out of order within a span narrower than the bins
        for (final long[] x : new long[][] {{3, 2, 1, 0}, {0, 5, 3, 10}}) {
            final Table source = newTable(longCol("X", x), doubleCol("Y", 1, 2, 3, 4));
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> new RunChartDownsample(100, null, "X", new String[] {"Y"}).apply(source));
            assertTrue(e.getMessage(), e.getMessage().contains("sorted in ascending order"));
        }
    }

    @Test
    public void testUpdateBreaksXOrder() {
        // rows added and X values modified in order are accepted
        final QueryTable source = testRefreshingTable(i(0, 2, 4, 6).toTracking(),
                longCol("X", 0, 10, 20, 30), doubleCol("Y", 1, 2, 3, 4));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(3, 6), longCol("X", 15, 35), doubleCol("Y", 5, 6));
            source.notifyListeners(i(3), i(), i(6));
        });
        downsampled.check();

        // an added row, or a modified X, out of order with the row before or after it fails the result
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(3), longCol("X", 5), doubleCol("Y", 5));
            table.notifyListeners(i(3), i(), i());
        });
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(1), longCol("X", 12), doubleCol("Y", 5));
            table.notifyListeners(i(1), i(), i());
        });
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(7), longCol("X", 29), doubleCol("Y", 5));
            table.notifyListeners(i(7), i(), i());
        });
        // as does one in the second of two changed ranges
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(1, 7), longCol("X", 5, 29), doubleCol("Y", 5, 6));
            table.notifyListeners(i(1, 7), i(), i());
        });
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(4), longCol("X", 9), doubleCol("Y", 3));
            table.notifyListeners(i(), i(), i(4));
        });
        assertUpdateFails("sorted in ascending order", table -> {
            addToTable(table, i(4), longCol("X", 31), doubleCol("Y", 3));
            table.notifyListeners(i(), i(), i(4));
        });
    }

    /**
     * Applies {@code update} to a table with rows 0, 2, 4 and 6 at X = 0, 10, 20 and 30, and checks that it fails the
     * downsampled result with a message containing {@code expectedMessage}.
     */
    private void assertUpdateFails(final String expectedMessage, final Consumer<QueryTable> update) {
        assertUpdateFails(expectedMessage, new long[] {0, 10, 20, 30}, update);
    }

    /**
     * Applies {@code update} to a table with rows 0, 2, 4 and 6 at the given X values, and checks that it fails the
     * downsampled result with a message containing {@code expectedMessage}.
     */
    private void assertUpdateFails(final String expectedMessage, final long[] x, final Consumer<QueryTable> update) {
        final QueryTable source = testRefreshingTable(i(0, 2, 4, 6).toTracking(),
                longCol("X", x), doubleCol("Y", 1, 2, 3, 4));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        try (final SafeCloseable ignored = framework.new ErrorExpectation()) {
            updateGraph().runWithinUnitTestCycle(() -> update.accept(source));
        }
        final Throwable failure = downsampled.resultFailureListener.failure;
        assertNotNull(failure);
        assertTrue(failure.getMessage(), failure.getMessage().contains(expectedMessage));
    }

    @Test
    public void testNullX() {
        // rows 1, 2, 4, 7 and 8 share a bucket, with the minimum at row 1 and the maximum at row 8. A chart draws a
        // null X as a gap between the rows on either side of it, so the result keeps rows 2-4 for the run at row 3; the
        // run at rows 5-6 is drawn within the same pixel, and the runs at rows 0 and 10 are not between two rows.
        final long nul = QueryConstants.NULL_LONG;
        final Table source = newTable(longCol("X", nul, 0, 1, nul, 2, nul, nul, 3, 4, 1_000_000, nul),
                doubleCol("Y", 9, 1, 2, 9, 3, 9, 9, 4, 5, 6, 9));
        for (final Table table : new Table[] {source, source.view("X = DateTimeUtils.epochNanosToInstant(X)", "Y")}) {
            final Downsampled downsampled = new Downsampled(table, 100, null, "X", "Y");
            downsampled.check();
            assertEquals(i(1, 2, 3, 4, 8, 9), downsampled.result.getRowSet());
        }

        // a run that ends a bucket's span is drawn up to the next bucket's first row
        final Downsampled acrossBuckets = new Downsampled(
                newTable(longCol("X", 0, 1, nul, 1_000_000), doubleCol("Y", 1, 2, 9, 3)), 100, null, "X", "Y");
        acrossBuckets.check();
        assertEquals(i(0, 1, 2, 3), acrossBuckets.result.getRowSet());

        // a run between two buckets is kept even when the bucket before it has a gap within it
        final Downsampled bothGaps = new Downsampled(
                newTable(longCol("X", 0, nul, 1, nul, 1_000_000), doubleCol("Y", 1, 1, 1, 1, 1)), 100, null, "X", "Y");
        bothGaps.check();
        assertEquals(i(0, 1, 2, 3, 4), bothGaps.result.getRowSet());

        // in zoom mode, the runs between the head, the buckets in the zoom range and the tail are kept, including one
        // from the head to the tail across the whole range; the run within the head is drawn outside the range
        final long[] zoom = {0, 100};
        final Downsampled headToTail = new Downsampled(
                newTable(longCol("X", -1_000_000, nul, 1_000_000), doubleCol("Y", 1, 2, 3)), 100, zoom, "X", "Y");
        headToTail.check();
        assertEquals(i(0, 1, 2), headToTail.result.getRowSet());
        final Downsampled zoomEdges = new Downsampled(
                newTable(longCol("X", -2_000_000, nul, -1_000_000, nul, 50, 60, nul, 1_000_000),
                        doubleCol("Y", 1, 2, 3, 4, 5, 6, 7, 8)),
                100, zoom, "X", "Y");
        zoomEdges.check();
        assertEquals(i(0, 2, 3, 4, 5, 6, 7), zoomEdges.result.getRowSet());

        // no row has an X
        final Downsampled allNull =
                new Downsampled(newTable(longCol("X", nul, nul), doubleCol("Y", 1, 2)), 100, null, "X", "Y");
        allNull.check();
        assertTrue(allNull.result.isEmpty());
    }

    @Test
    public void testNullXEdges() {
        // runs of null X values at both ends, over several ranges of row keys; the X range, and so the bin width, runs
        // from the first X that is not null to the last
        final long nul = QueryConstants.NULL_LONG;
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 10, 11, 20, 21, 30, 31, 40, 50, 51).toTracking(),
                longCol("X", nul, nul, nul, nul, nul, 0, 500_000, 1_000_000, nul, nul, nul, nul),
                doubleCol("Y", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();
        assertEquals((long) Math.ceil(1.1 * 1_000_000 / 500), downsampled.binWidth.getAsLong());

        // a row added between the trailing nulls widens the range tenfold, so the bins are widened
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(32), longCol("X", 10_000_000), doubleCol("Y", 13));
            source.notifyListeners(i(32), i(), i());
        });
        downsampled.check();
        assertEquals((long) Math.ceil(1.1 * 10_000_000 / 500), downsampled.binWidth.getAsLong());

        // the first and last X values become null, narrowing the range to rows 21-30, so the bins are narrowed
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(20, 32), longCol("X", nul, nul), doubleCol("Y", 6, 13));
            source.notifyListeners(i(), i(), i(20, 32));
        });
        downsampled.check();
        assertEquals((long) Math.ceil(1.1 * 500_000 / 500), downsampled.binWidth.getAsLong());
    }

    @Test
    public void testNullXUpdates() {
        // rows 0-8 share a bucket in auto mode, and are in the zoom range
        final long nul = QueryConstants.NULL_LONG;
        final QueryTable source = testRefreshingTable(i(0, 2, 4, 6, 8, 20).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000), doubleCol("Y", 5, 6, 7, 8, 9, 1));
        final Downsampled auto = new Downsampled(source, 100, null, "X", "Y");
        final Downsampled zoomed = new Downsampled(source, 100, new long[] {0, 100}, "X", "Y");
        auto.check();
        zoomed.check();
        assertEquals(i(0, 8, 20), auto.result.getRowSet());

        // row 4's X becomes null
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4), longCol("X", nul), doubleCol("Y", 7));
            source.notifyListeners(i(), i(), i(4));
        });
        auto.check();
        zoomed.check();
        assertEquals(i(0, 2, 4, 6, 8, 20), auto.result.getRowSet());

        // a row with a null X is added after it, and a row before it is removed
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(5), longCol("X", nul), doubleCol("Y", 7));
            removeRows(source, i(2));
            source.notifyListeners(i(5), i(2), i());
        });
        auto.check();
        zoomed.check();
        assertEquals(i(0, 4, 6, 8, 20), auto.result.getRowSet());

        // the rows shift, and row 4's X is no longer null
        updateGraph().runWithinUnitTestCycle(() -> {
            final RowSetShiftData.Builder shifts = new RowSetShiftData.Builder();
            shifts.shiftRange(4, 8, 10);
            final RowSetShiftData shifted = shifts.build();
            removeRows(source, i(4, 5, 6, 8));
            addToTable(source, i(14, 15, 16, 18), longCol("X", 2, nul, 3, 4), doubleCol("Y", 7, 7, 8, 9));
            final ModifiedColumnSet modifiedColumns = source.getModifiedColumnSetForUpdates();
            modifiedColumns.clear();
            modifiedColumns.setAll("X", "Y");
            source.notifyListeners(new TableUpdateImpl(i(), i(), i(14), shifted, modifiedColumns));
        });
        auto.check();
        zoomed.check();
        assertEquals(i(0, 14, 15, 16, 18, 20), auto.result.getRowSet());

        // its X becomes null again, joining row 15's run
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(14), longCol("X", nul), doubleCol("Y", 7));
            source.notifyListeners(i(), i(), i(14));
        });
        auto.check();
        zoomed.check();
        assertEquals(i(0, 14, 16, 18, 20), auto.result.getRowSet());
    }

    @Test
    public void testNullXOrder() {
        // X values on either side of a null X must be in order
        final long[] x = {0, 10, QueryConstants.NULL_LONG, 30};
        assertUpdateFails("sorted in ascending order", x, table -> {
            addToTable(table, i(5), longCol("X", 5), doubleCol("Y", 5));
            table.notifyListeners(i(5), i(), i());
        });
        assertUpdateFails("sorted in ascending order", x, table -> {
            addToTable(table, i(3), longCol("X", 35), doubleCol("Y", 5));
            table.notifyListeners(i(3), i(), i());
        });
        assertUpdateFails("sorted in ascending order", x, table -> {
            addToTable(table, i(2), longCol("X", 31), doubleCol("Y", 5));
            table.notifyListeners(i(), i(), i(2));
        });
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "X", new String[] {"Y"})
                        .apply(newTable(longCol("X", 10, QueryConstants.NULL_LONG, 5), doubleCol("Y", 1, 2, 3))));
        assertTrue(e.getMessage(), e.getMessage().contains("sorted in ascending order"));

        // changed rows scattered through one run of null X values; the last of them is out of order with the row
        // after the run, which only the check widened past the run's null X values sees
        final long nul = QueryConstants.NULL_LONG;
        final QueryTable run = testRefreshingTable(RowSetFactory.flat(10).toTracking(),
                longCol("X", 0, nul, nul, nul, nul, nul, nul, nul, nul, 100),
                doubleCol("Y", 1, 1, 1, 1, 1, 1, 1, 1, 1, 1));
        final Downsampled runDownsampled = new Downsampled(run, 100, null, "X", "Y");
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(run, i(2, 4, 6), longCol("X", nul, nul, 50), doubleCol("Y", 2, 2, 2));
            run.notifyListeners(i(), i(), i(2, 4, 6));
        });
        runDownsampled.check();
        try (final SafeCloseable ignored = framework.new ErrorExpectation()) {
            updateGraph().runWithinUnitTestCycle(() -> {
                addToTable(run, i(2, 4, 6), longCol("X", nul, nul, 200), doubleCol("Y", 3, 3, 3));
                run.notifyListeners(i(), i(), i(2, 4, 6));
            });
        }
        assertNotNull(runDownsampled.resultFailureListener.failure);
        assertTrue(runDownsampled.resultFailureListener.failure.getMessage(),
                runDownsampled.resultFailureListener.failure.getMessage().contains("sorted in ascending order"));

        // rows added in order next to a null X, and X values becoming null, are accepted
        final QueryTable source = testRefreshingTable(i(0, 2, 4, 6).toTracking(), longCol("X", x),
                doubleCol("Y", 1, 2, 3, 4));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(3, 5, 6), longCol("X", 15, 25, QueryConstants.NULL_LONG), doubleCol("Y", 5, 6, 7));
            source.notifyListeners(i(3, 5), i(), i(6));
        });
        downsampled.check();
    }

    @Test
    public void testNullXRandom() {
        // X is null in scattered rows, and in runs over ranges of X; changes to Z change which rows' X is null
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        final Table scattered = base.sort("X").update("X = Z % 7 == 0 ? NULL_LONG : X");
        final Table runs = base.sort("X").update("X = X % 20_000 >= 5_000 && X % 20_000 < 10_000 ? NULL_LONG : X");
        final List<Downsampled> downsampled = List.of(
                new Downsampled(scattered, 100, null, "X", "Y", "Z"),
                new Downsampled(scattered, 100, new long[] {30_000, 70_000}, "X", "Y", "Z"),
                new Downsampled(runs, 100, null, "X", "Y", "Z"),
                new Downsampled(runs, 100, new long[] {30_000, 70_000}, "X", "Y", "Z"));
        downsampled.forEach(Downsampled::check);
        for (int step = 0; step < 100; ++step) {
            updateGraph().runWithinUnitTestCycle(
                    () -> generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, base, columns));
            downsampled.forEach(Downsampled::check);
        }
    }

    @Test
    public void testConcurrentInstantiation() throws Exception {
        final Random random = new Random(0);
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(1000).toTracking(),
                longCol("X", LongStream.range(0, 1000).toArray()),
                doubleCol("Y", random.doubles(1000).toArray()));
        final ExecutionContext executionContext = ExecutionContext.getContext();
        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            updateGraph().startCycleForUnitTests(false);
            // the source changes but has not yet notified, so the downsample must start from its previous values:
            // row 0, the first of its bucket, is removed, row 999 moves from X=999 to X=1999, and rows are appended
            removeRows(source, i(0));
            addToTable(source, i(999), longCol("X", 1999), doubleCol("Y", 0.5));
            final RowSet added = RowSetFactory.fromRange(1000, 1009);
            addToTable(source, added, longCol("X", LongStream.range(2000, 2010).toArray()),
                    doubleCol("Y", random.doubles(10).toArray()));
            final Downsampled downsampled = pool.submit(() -> {
                try (final SafeCloseable ignored = executionContext.open()) {
                    return new Downsampled(source, 100, null, "X", "Y");
                }
            }).get(10, TimeUnit.SECONDS);
            // the bin width fits the previous X range [0, 999], not the current [1, 2009]
            assertTrue("binWidth=" + downsampled.binWidth.getAsLong(), downsampled.binWidth.getAsLong() <= 3);
            assertTrue(downsampled.result.getRowSet().prev().containsRange(0, 0));
            assertEquals(downsampled.result.getRowSet(), downsampled.result.getRowSet().prev());

            source.notifyListeners(added, i(0), i(999));
            updateGraph().markSourcesRefreshedForUnitTests();
            updateGraph().completeCycleForUnitTests();
            downsampled.check();
            assertFalse(downsampled.result.getRowSet().containsRange(0, 0));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testAppendingSourceStaysBounded() {
        final Random random = new Random(0);
        final int batch = 1000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(batch).toTracking(),
                longCol("X", LongStream.range(0, batch).toArray()),
                doubleCol("Y", random.doubles(batch).toArray()));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();
        final long maxResultSize = (2 + 2) * (500 + 500 / 2 + 2);
        for (int step = 1; step <= 50; ++step) {
            final long first = (long) step * batch;
            updateGraph().runWithinUnitTestCycle(() -> {
                final RowSet added = RowSetFactory.fromRange(first, first + batch - 1);
                addToTable(source, added, longCol("X", LongStream.range(first, first + batch).toArray()),
                        doubleCol("Y", random.doubles(batch).toArray()));
                source.notifyListeners(added, i(), i());
            });
            downsampled.check();
            assertTrue("result size " + downsampled.result.size(), downsampled.result.size() <= maxResultSize);
        }
    }

    @Test
    public void testLargeBatchStaysBounded() {
        final Random random = new Random(0);
        // a batch spanning far more bins than the result allows, on an empty source and then on one that emptied
        final int batch = 100_000;
        final QueryTable source = testRefreshingTable(i().toTracking(), longCol("X"), doubleCol("Y"));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        final int initialSlots = downsampled.state.slotCount();
        for (int round = 0; round < 2; ++round) {
            updateGraph().runWithinUnitTestCycle(() -> {
                final RowSet added = RowSetFactory.flat(batch);
                addToTable(source, added, longCol("X", LongStream.range(0, batch).toArray()),
                        doubleCol("Y", random.doubles(batch).toArray()));
                source.notifyListeners(added, i(), i());
            });
            downsampled.check();
            // the bins fit the batch before it is bucketed, so it reuses the slots allocated up front
            assertEquals(initialSlots, downsampled.state.slotCount());

            updateGraph().runWithinUnitTestCycle(() -> {
                final RowSet removed = RowSetFactory.flat(batch);
                removeRows(source, removed);
                source.notifyListeners(i(), removed, i());
            });
            downsampled.check();
        }
    }

    @Test
    public void testDenseNarrowSourceStaysBounded() {
        // four rows per X value, each of which is the first, last, minimum or maximum of its bucket
        final Downsampled downsampled = new Downsampled(emptyTable(3604).update("X = (long) (i / 4)",
                "Y = i % 4 == 0 ? 1.0 : i % 4 == 1 ? 3.0 : i % 4 == 2 ? 0.0 : 2.0"), 100, null, "X", "Y");
        downsampled.check();
        final long maxResultSize = (2 + 2) * (500 + 500 / 2 + 2);
        assertTrue("result size " + downsampled.result.size(), downsampled.result.size() <= maxResultSize);
    }

    @Test
    public void testLargeOffsetNarrowSourceStaysBounded() {
        // a narrow span far from zero, which a double cannot resolve
        final Downsampled downsampled = new Downsampled(emptyTable(4004).update(
                "X = 8_000_000_000_000_000_000L - 500 + (long) (i / 4)",
                "Y = i % 4 == 0 ? 1.0 : i % 4 == 1 ? 3.0 : i % 4 == 2 ? 0.0 : 2.0"), 100, null, "X", "Y");
        downsampled.check();
        final long maxResultSize = (2 + 2) * (500 + 500 / 2 + 2);
        assertTrue("result size " + downsampled.result.size(), downsampled.result.size() <= maxResultSize);
    }

    @Test
    public void testGrowingShiftingSource() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        final Downsampled downsampled = new Downsampled(base.sort("X"), 100, null, "X", "Y", "Z");
        downsampled.check();
        final long initialBinWidth = downsampled.binWidth.getAsLong();
        for (int step = 0; step < 100; ++step) {
            final ColumnInfo<?, ?>[] grown = randomColumns(new LongGenerator(0, 100_000L * (step + 2)));
            updateGraph().runWithinUnitTestCycle(
                    () -> generateShiftAwareTableUpdates(DEFAULT_PROFILE, 400, random, base, grown));
            downsampled.check();
        }
        // the bins were widened along the way
        assertTrue(downsampled.binWidth.getAsLong() > initialBinWidth);
    }

    @Test
    public void testShrinkingSourceNarrowsBins() {
        final Random random = new Random(0);
        final int size = 10_000;
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(size).toTracking(),
                longCol("X", LongStream.range(0, size).toArray()),
                doubleCol("Y", random.doubles(size).toArray()));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();
        final long wideBinWidth = downsampled.binWidth.getAsLong();
        assertTrue(wideBinWidth > 1);

        // the remaining rows cluster at one end, leaving few buckets, but the range is unchanged, so the bins stay
        updateGraph().runWithinUnitTestCycle(() -> {
            final RowSet removed = RowSetFactory.fromRange(100, size - 2);
            removeRows(source, removed);
            source.notifyListeners(i(), removed, i());
        });
        downsampled.check();
        assertEquals(wideBinWidth, downsampled.binWidth.getAsLong());

        // removing the last row shrinks the range to [0, 99], so the bins narrow and each X gets its own bucket
        updateGraph().runWithinUnitTestCycle(() -> {
            removeRows(source, i(size - 1));
            source.notifyListeners(i(), i(size - 1), i());
        });
        downsampled.check();
        assertEquals(1, downsampled.binWidth.getAsLong());
        assertEquals(100, downsampled.result.size());

        // refilling the whole range widens the bins again
        updateGraph().runWithinUnitTestCycle(() -> {
            final RowSet added = RowSetFactory.fromRange(100, size - 1);
            addToTable(source, added, longCol("X", LongStream.range(100, size).toArray()),
                    doubleCol("Y", random.doubles(size - 100).toArray()));
            source.notifyListeners(added, i(), i());
        });
        downsampled.check();
        assertEquals(wideBinWidth, downsampled.binWidth.getAsLong());
    }

    @Test
    public void testUnrelatedColumnModified() {
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4).toTracking(),
                longCol("X", 0, 1, 2, 3, 1_000_000), doubleCol("Y", 1, 5, 3, 2, 4), intCol("Z", 1, 2, 3, 4, 5));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();
        final RowSet before = downsampled.result.getRowSet().copy();

        // only Z, which the downsample does not track, changes
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 1, 2), longCol("X", 0, 1, 2), doubleCol("Y", 1, 5, 3), intCol("Z", 10, 20, 30));
            notifyModified(source, i(0, 1, 2), "Z");
        });
        downsampled.check();
        assertEquals(before, downsampled.result.getRowSet());
    }

    @Test
    public void testModifiedColumnSubsets() {
        // two clusters of X values, far enough apart to land in different buckets
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6, 7, 8, 9).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000, 1_000_001, 1_000_002, 1_000_003, 1_000_004),
                doubleCol("Y1", 1, 2, 3, 4, 5, 1, 2, 3, 4, 5),
                doubleCol("Y2", 15, 14, 13, 12, 11, 15, 14, 13, 12, 11));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y1", "Y2");
        downsampled.check();

        // only Y2, which is not the first Y column, changes: row 2 becomes its bucket's Y2 maximum
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(2), longCol("X", 2), doubleCol("Y1", 3), doubleCol("Y2", 100));
            notifyModified(source, i(2), "Y2");
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(2, 2));

        // both Y columns change, in different rows: row 6 becomes its bucket's Y1 maximum and row 8 its Y2 minimum
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(6, 8), longCol("X", 1_000_001, 1_000_003), doubleCol("Y1", 100, 4),
                    doubleCol("Y2", 14, -100));
            notifyModified(source, i(6, 8), "Y1", "Y2");
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(6, 6));
        assertTrue(downsampled.result.getRowSet().containsRange(8, 8));

        // only X changes, moving row 4 to a new bucket between the clusters, which needs both of its Y values
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4), longCol("X", 500_000), doubleCol("Y1", 5), doubleCol("Y2", 11));
            notifyModified(source, i(4), "X");
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(4, 4));
    }

    /**
     * Notifies the listeners of {@code source} that the {@code modified} rows changed in only the named columns.
     */
    private static void notifyModified(final QueryTable source, final RowSet modified, final String... columns) {
        final ModifiedColumnSet modifiedColumns = source.getModifiedColumnSetForUpdates();
        modifiedColumns.clear();
        modifiedColumns.setAll(columns);
        source.notifyListeners(new TableUpdateImpl(i(), i(), modified, RowSetShiftData.EMPTY, modifiedColumns));
    }

    @Test
    public void testOneGapPerBucket() {
        // rows 0-9 share a bucket; Y has gaps at rows 2-3 and 7, and Z is missing at row 0
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(11).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 1_000_000),
                doubleCol("Y", 5, 1, QueryConstants.NULL_DOUBLE, QueryConstants.NULL_DOUBLE, 2, 3, 4,
                        QueryConstants.NULL_DOUBLE, 6, 0, 1),
                doubleCol("Z", QueryConstants.NULL_DOUBLE, 1, 2, 3, 4, 5, 6, 7, 8, 9, 1));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y", "Z");
        downsampled.check();
        // the first and last rows, the edges of Y's first gap and of Z's, and the minimums and maximums; the bucket
        // is drawn within one pixel, so Y's second gap at row 7 adds nothing
        assertEquals(i(0, 1, 2, 3, 4, 8, 9, 10), downsampled.result.getRowSet());

        // the second gap grows to rows 6-8, and Z gets a second gap at row 4
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4, 6, 8), longCol("X", 4, 6, 8),
                    doubleCol("Y", 2, QueryConstants.NULL_DOUBLE, QueryConstants.NULL_DOUBLE),
                    doubleCol("Z", QueryConstants.NULL_DOUBLE, 6, 8));
            source.notifyListeners(i(), i(), i(4, 6, 8));
        });
        downsampled.check();
        assertEquals(i(0, 1, 2, 3, 4, 9, 10), downsampled.result.getRowSet());
    }

    @Test
    public void testGapAcrossRowKeyRanges() {
        // rows 0-43 share a bucket, with row keys in the ranges [0, 3], [10, 12], [20, 23], [30, 33] and [40, 43].
        // Y's first gap spans three of the ranges and ends inside the last of them; Z's starts at the first row and
        // ends with its range; W's crosses from one range into the next and ends at the last row; and V's ends with
        // its range, before a range that starts with a value. Each column's gap edges are rows no other column needs.
        final double missing = QueryConstants.NULL_DOUBLE;
        final QueryTable source = testRefreshingTable(
                i(0, 1, 2, 3, 10, 11, 12, 20, 21, 22, 23, 30, 31, 32, 33, 40, 41, 42, 43, 50).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 1_000_000),
                doubleCol("Y", 9, 5, missing, missing, missing, missing, missing, missing, 5, 5, 5, 5, 5, 5, 5, 5, 5,
                        5, 1, 1),
                doubleCol("Z", missing, missing, missing, missing, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 1),
                doubleCol("W", 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, missing, missing, missing, missing, missing,
                        1),
                doubleCol("V", 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, missing, 5, missing, 5, 5, 5, 5, 5, 5, 1));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y", "Z", "W", "V");
        downsampled.check();
        // the first and last rows, which hold Y's maximum and minimum and W's and V's only value, Z's only value at
        // row 10, and the edges of each column's first gap: Y's at rows 1-2 and 20-21, Z's at rows 3-10, W's at rows
        // 32-33, and V's at rows 22-23 and 23-30
        assertEquals(i(0, 1, 2, 3, 10, 20, 21, 22, 23, 30, 32, 33, 43, 50), downsampled.result.getRowSet());
    }

    @Test
    public void testFrequentGapsStayBounded() {
        // a null in every other row of Y and in every third row of Z
        final Downsampled downsampled = new Downsampled(emptyTable(100_000).update("X = (long) i",
                "Y = i % 2 == 0 ? NULL_DOUBLE : (double) (i % 1000)", "Z = i % 3 == 0 ? NULL_DOUBLE : (double) i"),
                100, null, "X", "Y", "Z");
        downsampled.check();
        // first and last, two gap edges and a minimum and maximum per column, in each of at most 500 + 500 / 2 + 2
        final long maxResultSize = (2 + 6 * 2) * (500 + 500 / 2 + 2);
        assertTrue("result size " + downsampled.result.size(), downsampled.result.size() <= maxResultSize);
    }

    @Test
    public void testNaNValues() {
        // rows 0-5 share a bucket; a NaN first value must not hide the bucket's minimum (-7) or maximum (9)
        final QueryTable source = testRefreshingTable(RowSetFactory.flat(7).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 5, 1_000_000),
                doubleCol("Y", Double.NaN, 5, -7, 9, 2, 3, 1),
                floatCol("F", Float.NaN, 5, -7, 9, 2, 3, 1));
        final Downsampled auto = new Downsampled(source, 100, null, "X", "Y", "F");
        final Downsampled zoomed = new Downsampled(source, 100, new long[] {500_000, 600_000}, "X", "Y", "F");
        auto.check();
        zoomed.check();
        assertTrue(auto.result.getRowSet().containsRange(2, 3));

        // the maximum becomes NaN, a NaN becomes the minimum, and a null becomes NaN
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 3, 4), longCol("X", 0, 3, 4),
                    doubleCol("Y", -8, Double.NaN, QueryConstants.NULL_DOUBLE),
                    floatCol("F", -8, Float.NaN, QueryConstants.NULL_FLOAT));
            source.notifyListeners(i(), i(), i(0, 3, 4));
        });
        auto.check();
        zoomed.check();
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(4), longCol("X", 4), doubleCol("Y", Double.NaN), floatCol("F", Float.NaN));
            source.notifyListeners(i(), i(), i(4));
        });
        auto.check();
        zoomed.check();
    }

    @Test
    public void testInfiniteValues() {
        // rows 0-4 share a bucket, whose finite minimum is row 0 and maximum is row 2; a chart draws an infinite value
        // as a gap
        final Downsampled downsampled = new Downsampled(testRefreshingTable(RowSetFactory.flat(6).toTracking(),
                longCol("X", 0, 1, 2, 3, 4, 1_000_000),
                doubleCol("Y", 1, Double.POSITIVE_INFINITY, 7, Double.NEGATIVE_INFINITY, 3, 1),
                floatCol("F", 1, Float.POSITIVE_INFINITY, 7, Float.NEGATIVE_INFINITY, 3, 1)), 100, null, "X", "Y",
                "F");
        downsampled.check();
        assertEquals(i(0, 1, 2, 4, 5), downsampled.result.getRowSet());
    }

    @Test
    public void testRemovalOnlyUpdate() {
        // rows 0-3 share a bucket
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4).toTracking(),
                longCol("X", 0, 1, 2, 3, 1_000_000), doubleCol("Y", 1, 5, 3, 2, 4));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();

        // removing the maximum, with nothing added or modified, requires a rescan
        updateGraph().runWithinUnitTestCycle(() -> {
            removeRows(source, i(1));
            source.notifyListeners(i(), i(1), i());
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(2, 2));
    }

    @Test
    public void testFirstBinAfterAnotherBin() {
        // rows 0-2 are in a bin before bin 0, rows 3-5 are in bin 0
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6).toTracking(),
                longCol("X", -1000, -999, -998, 0, 1, 2, 1_000_000),
                doubleCol("Y", 1, 2, 3, 1, 2, 3, 1));
        final Downsampled downsampled = new Downsampled(source, 100, null, "X", "Y");
        downsampled.check();

        // a modified chunk with a bin-0 row after a row from another bin
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(1, 4), longCol("X", -999, 1), doubleCol("Y", 2, 100));
            source.notifyListeners(i(), i(), i(1, 4));
        });
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(4, 4));

        // a removed chunk with a bin-0 row after a row from another bin
        updateGraph().runWithinUnitTestCycle(() -> {
            removeRows(source, i(0, 3));
            source.notifyListeners(i(), i(0, 3), i());
        });
        downsampled.check();
    }

    @Test
    public void testYColumnTypes() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columns = randomColumns(new LongGenerator(0, 100_000));
        final QueryTable base = getTable(2000, random, columns);
        // every Y type, null wherever Y is
        final Table source = base.sort("X").view("X", "Y",
                "B = isNull(Y) ? NULL_BYTE : (byte) (Z % 128)",
                "S = isNull(Y) ? NULL_SHORT : (short) Z",
                "I = isNull(Y) ? NULL_INT : Z",
                "L = isNull(Y) ? NULL_LONG : Z * 1_000_000_000L",
                "F = isNull(Y) ? NULL_FLOAT : (float) Y",
                "C = isNull(Y) ? NULL_CHAR : (char) ('a' + Z % 26)",
                "Str = isNull(Y) ? null : Integer.toString(Z)",
                "Bool = isNull(Y) ? null : Z % 2 == 0",
                "T = isNull(Y) ? null : DateTimeUtils.epochNanosToInstant(Z)");
        final String[] yColumns = {"Y", "B", "S", "I", "L", "F", "C", "Str", "Bool", "T"};
        final Downsampled auto = new Downsampled(source, 100, null, "X", yColumns);
        final Downsampled zoomed = new Downsampled(source, 100, new long[] {30_000, 70_000}, "X", yColumns);
        auto.check();
        zoomed.check();
        for (int step = 0; step < 50; ++step) {
            updateGraph().runWithinUnitTestCycle(
                    () -> generateShiftAwareTableUpdates(DEFAULT_PROFILE, 20, random, base, columns));
            auto.check();
            zoomed.check();
        }
    }

    @Test
    public void testSourcesThatRemoveFromTheFront() {
        // the tail of an appending source, and a rolling source that removes its oldest rows as it appends
        final Random random = new Random(0);
        final int batch = 50;
        final QueryTable appending = testRefreshingTable(RowSetFactory.flat(1000).toTracking(),
                longCol("X", LongStream.range(0, 1000).toArray()), doubleCol("Y", random.doubles(1000).toArray()));
        final QueryTable rolling = testRefreshingTable(RowSetFactory.flat(1000).toTracking(),
                longCol("X", LongStream.range(0, 1000).toArray()), doubleCol("Y", random.doubles(1000).toArray()));
        final Table tail = appending.tail(500);
        final List<Downsampled> downsampled = List.of(
                new Downsampled(tail, 100, null, "X", "Y"),
                new Downsampled(tail, 100, new long[] {1500, 2000}, "X", "Y"),
                new Downsampled(rolling, 100, null, "X", "Y"),
                new Downsampled(rolling, 100, new long[] {1500, 2000}, "X", "Y"));
        downsampled.forEach(Downsampled::check);
        for (int step = 0; step < 40; ++step) {
            final long first = 1000L + (long) step * batch;
            updateGraph().runWithinUnitTestCycle(() -> {
                final RowSet added = RowSetFactory.fromRange(first, first + batch - 1);
                final long[] x = LongStream.range(first, first + batch).toArray();
                addToTable(appending, added, longCol("X", x), doubleCol("Y", random.doubles(batch).toArray()));
                appending.notifyListeners(added, i(), i());

                final RowSet removed = RowSetFactory.fromRange(first - 1000, first - 1000 + batch - 1);
                removeRows(rolling, removed);
                final RowSet rollingAdded = added.copy();
                addToTable(rolling, rollingAdded, longCol("X", x), doubleCol("Y", random.doubles(batch).toArray()));
                rolling.notifyListeners(rollingAdded, removed, i());
            });
            downsampled.forEach(Downsampled::check);
        }
    }

    @Test
    public void testMemoizedResults() {
        final boolean oldMemoize = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                    longCol("X", 0, 1, 2, 3), doubleCol("Y", 1, 2, 3, 4), intCol("Z", 4, 3, 2, 1));
            final Table result = new RunChartDownsample(100, null, "X", new String[] {"Y"}).apply(source);
            final Table zoomed = new RunChartDownsample(100, new long[] {1, 2}, "X", new String[] {"Y"}).apply(source);
            assertNotSame(result, zoomed);

            // equal requests share a result, including pixel counts that round up to the same number of bins
            assertSame(result, new RunChartDownsample(100, null, "X", new String[] {"Y"}).apply(source));
            assertSame(result, new RunChartDownsample(400, null, "X", new String[] {"Y"}).apply(source));
            assertSame(zoomed,
                    new RunChartDownsample(100, new long[] {1, 2}, "X", new String[] {"Y"}).apply(source));
            // a Y column named more than once is downsampled once
            assertSame(result, new RunChartDownsample(100, null, "X", new String[] {"Y", "Y"}).apply(source));
            final Table both = new RunChartDownsample(100, null, "X", new String[] {"Y", "Z"}).apply(source);
            assertSame(both, new RunChartDownsample(100, null, "X", new String[] {"Y", "Z", "Y"}).apply(source));

            // any other difference does not
            assertNotSame(result, new RunChartDownsample(600, null, "X", new String[] {"Y"}).apply(source));
            assertNotSame(result, both);
            assertNotSame(result, new RunChartDownsample(100, null, "X", new String[] {"Z"}).apply(source));
            assertNotSame(zoomed,
                    new RunChartDownsample(100, new long[] {1, 3}, "X", new String[] {"Y"}).apply(source));
        } finally {
            QueryTable.setMemoizeResults(oldMemoize);
        }
    }

    @Test
    public void testZoomTailAtLongMax() {
        // X=Long.MAX_VALUE is in the tail; rows 0-2 are in the head, whose maximum is row 1, and the bin of row 3
        // ends where the zoom range starts
        final Downsampled downsampled = new Downsampled(
                newTable(longCol("X", -4, -3, -2, -1, 0, 1, Long.MAX_VALUE), doubleCol("Y", 1, 5, 2, 3, 4, 6, 100)),
                100, new long[] {0, 1}, "X", "Y");
        downsampled.check();
        assertTrue(downsampled.result.getRowSet().containsRange(1, 1));
        assertTrue(downsampled.result.getRowSet().containsRange(6, 6));
    }

    @Test
    public void testZoomNearLongMin() {
        // with a bin width of 3, the first bin starts below Long.MIN_VALUE; rows 0-1 are in the zoom range, and rows
        // 2-4 are in the tail, whose first row is row 2
        final long min = Long.MIN_VALUE;
        final Downsampled downsampled = new Downsampled(
                newTable(longCol("X", min + 1, min + 2, min + 2000, min + 2001, min + 2002),
                        doubleCol("Y", 100, 0, 5, 1, 10)),
                100, new long[] {min + 1, min + 1001}, "X", "Y");
        downsampled.check();
        assertEquals(3, downsampled.binWidth.getAsLong());
        assertEquals(i(0, 1, 2, 3, 4), downsampled.result.getRowSet());
    }

    @Test
    public void testValidateMode() {
        final boolean oldValidate = RunChartDownsample.VALIDATE;
        RunChartDownsample.VALIDATE = true;
        try {
            testZoomedShiftingSource();
            testYColumnTypes();
            testMemoizedResults();
            testShiftingSource();
            testObjectNullTransitions();
            testNaNValues();
            testOneGapPerBucket();
            testNullX();
            testNullXEdges();
            testNullXUpdates();
            testNullXRandom();
        } finally {
            RunChartDownsample.VALIDATE = oldValidate;
        }
    }

    @Test
    public void testInvalidArguments() {
        final String[] y = {"Y"};
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(0, null, "X", y));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(RunChartDownsample.MAX_PIXEL_COUNT + 1, null, "X", y));
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(100, null, null, y));
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(100, null, "", y));
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(100, null, "X", new String[] {""}));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "X", new String[] {"Y", null}));
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(100, null, "X", new String[0]));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, new long[] {1, 2, 3}, "X", y));
        assertThrows(IllegalArgumentException.class, () -> new RunChartDownsample(100, new long[] {2, 2}, "X", y));

        final Table source = emptyTable(10).update("X = (long) i", "D = (double) i", "A = new int[] {i}");
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "Q", new String[] {"D"}).apply(source));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "X", new String[] {"Q"}).apply(source));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "D", new String[] {"X"}).apply(source));
        assertThrows(IllegalArgumentException.class,
                () -> new RunChartDownsample(100, null, "X", new String[] {"A"}).apply(source));
    }

    @Test
    public void testObjectNullTransitions() {
        // rows 0-2 share a bucket in auto mode, and are in the zoom head
        final QueryTable source = testRefreshingTable(i(0, 1, 2, 3, 4).toTracking(),
                longCol("X", 0, 1, 2, 550_000, 1_000_000),
                stringCol("S", "m", "z", null, "q", "r"),
                stringCol("T", "m", null, null, "q", "r"));
        final Downsampled auto = new Downsampled(source, 100, null, "X", "S", "T");
        final Downsampled zoomed = new Downsampled(source, 100, new long[] {500_000, 600_000}, "X", "S", "T");
        auto.check();
        zoomed.check();

        // the maximum of S becomes null; T becomes entirely null in the bucket
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 1), longCol("X", 0, 1), stringCol("S", "m", null), stringCol("T", null, null));
            source.notifyListeners(i(), i(), i(0, 1));
        });
        auto.check();
        zoomed.check();

        // a null T becomes the bucket's only non-null value
        updateGraph().runWithinUnitTestCycle(() -> {
            addToTable(source, i(1), longCol("X", 1), stringCol("S", (String) null), stringCol("T", "a"));
            source.notifyListeners(i(), i(), i(1));
        });
        auto.check();
        zoomed.check();
    }

    /**
     * The columns of a random source: a long X column from {@code xGenerator}, a double Y column with some nulls, NaNs
     * and infinities, and an int Z column.
     */
    private static ColumnInfo<?, ?>[] randomColumns(final TestDataGenerator<Long, Long> xGenerator) {
        return initColumnInfos(new String[] {"X", "Y", "Z"}, xGenerator,
                new DoubleGenerator(0, 1, 0.1, 0.04, 0.02, 0.02),
                new IntGenerator(0, 999));
    }

    private static ControlledUpdateGraph updateGraph() {
        return ExecutionContext.getContext().getUpdateGraph().cast();
    }

    /**
     * A downsampled table together with what is needed to check it: the bin width the downsampler currently uses and,
     * for a refreshing source, a validator of the result's update stream.
     */
    private static final class Downsampled {
        private final Table source;
        private final Table result;
        private final RunChartDownsample.DownsampleState state;
        private final LongSupplier binWidth;
        private final long[] zoomRange;
        private final String xColumn;
        private final String[] yColumns;

        private final TableUpdateValidator validator;
        @ReferentialIntegrity
        private final FailureListener resultFailureListener;
        @ReferentialIntegrity
        private final FailureListener validatorFailureListener;

        private Downsampled(final Table source, final int pxCount, @Nullable final long[] zoomRange,
                final String xColumn, final String... yColumns) {
            this.source = source;
            this.zoomRange = zoomRange;
            this.xColumn = xColumn;
            this.yColumns = yColumns;
            final MutableObject<RunChartDownsample.DownsampleState> stateHolder = new MutableObject<>();
            result = new RunChartDownsample(pxCount, zoomRange, xColumn, yColumns).apply(source,
                    stateHolder::setValue);
            state = stateHolder.get();
            assertNotNull(state);
            binWidth = state::binWidth;

            if (result.isRefreshing()) {
                validator = TableUpdateValidator.make((QueryTable) result);
                resultFailureListener = new FailureListener();
                result.addUpdateListener(resultFailureListener);
                validatorFailureListener = new FailureListener();
                validator.getResultTable().addUpdateListener(validatorFailureListener);
            } else {
                validator = null;
                resultFailureListener = null;
                validatorFailureListener = null;
            }
        }

        private void check() {
            if (validator != null) {
                assertNull(resultFailureListener.failure);
                assertNull(validatorFailureListener.failure);
                assertFalse(validator.hasFailed());
                validator.deepValidation();
            }
            assertConsistent(source, result, binWidth.getAsLong(), zoomRange, xColumn, yColumns);
        }
    }

    /**
     * A table that is not a {@link QueryTable} until coalesced.
     */
    private static final class TestUncoalescedTable extends UncoalescedTableImpl<TestUncoalescedTable> {
        private final Table delegate;

        private TestUncoalescedTable(final Table delegate) {
            super(delegate.getDefinition(), "TestUncoalescedTable");
            this.delegate = delegate;
            setRefreshing(delegate.isRefreshing());
        }

        @Override
        protected Table doCoalesce() {
            return delegate;
        }

        @Override
        protected TestUncoalescedTable copy(final Map<String, Object> attributes) {
            return new TestUncoalescedTable(delegate);
        }
    }

    private static final class FailureListener extends InstrumentedTableUpdateListener {
        private Throwable failure;

        private FailureListener() {
            super("RunChartDownsampleTest failure listener");
        }

        @Override
        public void onUpdate(final TableUpdate upstream) {}

        @Override
        public void onFailureInternal(final Throwable originalException, final Entry sourceEntry) {
            failure = originalException;
        }
    }

    /**
     * Checks a downsampled table against its source: every result row is a source row, and for every bucket the result
     * holds the first and last row, a row with the minimum and maximum of each Y column, and the rows on both sides of
     * each edge of the first run of missing values in each Y column. Rows with a null X are in no bucket; for each run
     * of them between two buckets, and the first run within each bucket other than the head and tail, the result holds
     * the row before the run, the run's first row and the row after it, and no other row with a null X. Any other
     * result row in a bucket holds a minimum or maximum of a Y column, and there are at most
     * {@code 2 * yColumns.length} of those.
     */
    private static void assertConsistent(final Table source, final Table result, final long binWidth,
            @Nullable final long[] zoomRange, final String xColumn, final String... yColumns) {
        final RowSet sourceRows = source.getRowSet();
        final RowSet resultRows = result.getRowSet();
        assertTrue("result rows " + resultRows + " are not all in the source " + sourceRows,
                resultRows.subsetOf(sourceRows));
        assertTrue("binWidth=" + binWidth, binWidth > 0);

        final ColumnSource<?> xSource = source.getColumnSource(xColumn);
        final Map<Object, List<Long>> buckets = new LinkedHashMap<>();
        // a chart draws a run of rows with a null X as a gap between the rows on either side of it, and one gap looks
        // the same as several within the pixel a bucket is drawn in
        final Set<Long> nullXGapRows = new HashSet<>();
        final Set<Object> bucketsWithNullXGap = new HashSet<>();
        long rowBefore = QueryConstants.NULL_LONG;
        Object bucketBefore = null;
        long nullRunStart = QueryConstants.NULL_LONG;
        try (final RowSet.Iterator it = sourceRows.iterator()) {
            while (it.hasNext()) {
                final long rowKey = it.nextLong();
                final long x = xValue(xSource, rowKey);
                if (x == QueryConstants.NULL_LONG) {
                    if (nullRunStart == QueryConstants.NULL_LONG) {
                        nullRunStart = rowKey;
                    }
                    continue;
                }
                final Object bucketKey = bucketKey(x, binWidth, zoomRange);
                // every run between two buckets, which the line between them may draw anywhere, and the first run
                // within each bucket other than the head and tail
                if (nullRunStart != QueryConstants.NULL_LONG && bucketBefore != null
                        && (!bucketKey.equals(bucketBefore)
                                || !(bucketBefore instanceof ZoomBucket) && bucketsWithNullXGap.add(bucketBefore))) {
                    nullXGapRows.addAll(List.of(rowBefore, nullRunStart, rowKey));
                }
                nullRunStart = QueryConstants.NULL_LONG;
                buckets.computeIfAbsent(bucketKey, key -> new ArrayList<>()).add(rowKey);
                rowBefore = rowKey;
                bucketBefore = bucketKey;
            }
        }
        for (final long row : nullXGapRows) {
            assertTrue("null X gap row " + row + " missing (binWidth=" + binWidth + ")", contains(resultRows, row));
        }
        resultRows.forAllRowKeys(row -> {
            if (xValue(xSource, row) == QueryConstants.NULL_LONG) {
                assertTrue("row " + row + " with a null X keeps no gap (binWidth=" + binWidth + ")",
                        nullXGapRows.contains(row));
            }
        });

        for (final Map.Entry<Object, List<Long>> bucket : buckets.entrySet()) {
            final List<Long> rows = bucket.getValue();
            final String what = "bucket " + bucket.getKey() + " (binWidth=" + binWidth + ", rows=" + rows + ")";
            assertTrue("first row missing from " + what, contains(resultRows, rows.get(0)));
            assertTrue("last row missing from " + what, contains(resultRows, rows.get(rows.size() - 1)));

            // the first and last rows and the gap edges, which the bucket must keep, and the rows that hold a minimum
            // or maximum of some Y column
            final Set<Long> required = new HashSet<>(List.of(rows.get(0), rows.get(rows.size() - 1)));
            required.addAll(nullXGapRows);
            final Set<Long> extremes = new HashSet<>();
            for (final String yColumn : yColumns) {
                final ColumnSource<?> ySource = source.getColumnSource(yColumn);
                Comparable<Object> min = null;
                Comparable<Object> max = null;
                for (final long row : rows) {
                    // noinspection unchecked
                    final Comparable<Object> value = (Comparable<Object>) ySource.get(row);
                    if (isMissing(value)) {
                        continue;
                    }
                    if (min == null || value.compareTo(min) < 0) {
                        min = value;
                    }
                    if (max == null || value.compareTo(max) > 0) {
                        max = value;
                    }
                }
                // a chart draws a run of missing values as a gap, and one gap looks the same as several within the
                // pixel a bucket is drawn in, so the result keeps the rows on both sides of each edge of the first
                // run; the head and tail buckets do not keep gaps
                if (!(bucket.getKey() instanceof ZoomBucket)) {
                    int runStart = 0;
                    while (runStart < rows.size() && !isMissing(ySource.get(rows.get(runStart)))) {
                        ++runStart;
                    }
                    int runEnd = runStart;
                    while (runEnd + 1 < rows.size() && isMissing(ySource.get(rows.get(runEnd + 1)))) {
                        ++runEnd;
                    }
                    if (runStart < rows.size()) {
                        final List<Long> edges = new ArrayList<>();
                        if (runStart > 0) {
                            edges.add(rows.get(runStart - 1));
                            edges.add(rows.get(runStart));
                        }
                        if (runEnd + 1 < rows.size()) {
                            edges.add(rows.get(runEnd));
                            edges.add(rows.get(runEnd + 1));
                        }
                        for (final long edge : edges) {
                            assertTrue(yColumn + " gap edge " + edge + " missing from " + what,
                                    contains(resultRows, edge));
                        }
                        required.addAll(edges);
                    }
                }
                if (max == null) {
                    continue;
                }
                assertTrue(yColumn + " minimum " + min + " missing from " + what,
                        containsValue(resultRows, rows, ySource, min));
                assertTrue(yColumn + " maximum " + max + " missing from " + what,
                        containsValue(resultRows, rows, ySource, max));
                for (final long row : rows) {
                    // noinspection unchecked
                    final Comparable<Object> value = (Comparable<Object>) ySource.get(row);
                    if (!isMissing(value) && (value.compareTo(min) == 0 || value.compareTo(max) == 0)) {
                        extremes.add(row);
                    }
                }
            }

            long extremeRows = 0;
            for (final long row : rows) {
                if (contains(resultRows, row) && !required.contains(row)) {
                    assertTrue("row " + row + " is neither required nor an extreme in " + what, extremes.contains(row));
                    ++extremeRows;
                }
            }
            assertTrue(what + " has " + extremeRows + " extreme rows", extremeRows <= 2L * yColumns.length);
        }
    }

    /**
     * The X of {@code rowKey} as a long, or null as {@link QueryConstants#NULL_LONG}.
     */
    private static long xValue(final ColumnSource<?> xSource, final long rowKey) {
        if (xSource.getType() == Instant.class) {
            final Instant x = (Instant) xSource.get(rowKey);
            return x == null ? QueryConstants.NULL_LONG : DateTimeUtils.epochNanos(x);
        }
        return xSource.getLong(rowKey);
    }

    /**
     * Whether a chart draws {@code value} as a gap.
     */
    private static boolean isMissing(final Object value) {
        return value == null
                || value instanceof Double && !Double.isFinite((Double) value)
                || value instanceof Float && !Float.isFinite((Float) value);
    }

    /**
     * The bucket that {@code x} belongs in: the start of its bin, computed exactly since it may not fit in a long, or
     * the head or tail bucket for a bin that ends before or starts after the zoom range.
     */
    private static Object bucketKey(final long x, final long binWidth, @Nullable final long[] zoomRange) {
        final BigInteger width = BigInteger.valueOf(binWidth);
        final BigInteger binStart = BigInteger.valueOf(x).subtract(BigInteger.valueOf(x).mod(width));
        if (zoomRange != null) {
            if (binStart.add(width).compareTo(BigInteger.valueOf(zoomRange[0])) < 0) {
                return ZoomBucket.HEAD;
            }
            if (binStart.compareTo(BigInteger.valueOf(zoomRange[1])) > 0) {
                return ZoomBucket.TAIL;
            }
        }
        return binStart;
    }

    private static boolean contains(final RowSet rowSet, final long rowKey) {
        return rowSet.find(rowKey) >= 0;
    }

    private static boolean containsValue(final RowSet resultRows, final List<Long> rows, final ColumnSource<?> ySource,
            final Object value) {
        return rows.stream().anyMatch(row -> contains(resultRows, row) && value.equals(ySource.get(row)));
    }
}
