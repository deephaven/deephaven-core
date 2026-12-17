//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.api.ColumnName;
import io.deephaven.api.RawString;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.filter.FilterComparison;
import io.deephaven.api.literal.Literal;

import io.deephaven.base.Factory;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.CapturingUpdateGraph;
import io.deephaven.engine.table.impl.NoSuchColumnException;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.filters.PreviousRejectingFilter;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.junit4.EngineCleanup;

import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.time.DateTimeUtils.epochNanosToInstant;
import static org.junit.Assert.*;

import io.deephaven.engine.testutil.StepClock;
import io.deephaven.engine.util.TableTools;
import io.deephaven.time.DateTimeUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import io.deephaven.util.SafeCloseable;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.LongStream;

/**
 * Test for Sorted and Unsorted ClockFilter implementations.
 */
public class TestClockFilters {

    private Table testInput1;
    private Table testInput2;
    private Table testInput3;

    private StepClock clock;

    /** Set by {@link #runIndexedSteps} -- whether {@code ClockFilter.filter()} actually ran. */
    private boolean filterInitialized;

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    @Before
    public void setUp() {
        final Table testInputRangeA = newTable(
                col("Timestamp", epochNanosToInstant(1000L), epochNanosToInstant(2000L), epochNanosToInstant(3000L),
                        epochNanosToInstant(1000L), epochNanosToInstant(2000L), epochNanosToInstant(3000L)),
                intCol("Int", 1, 2, 3, 1, 2, 3));
        testInput1 = merge(testInputRangeA, testInputRangeA, testInputRangeA);
        final Table testInputRangeB = newTable(
                col("Timestamp", epochNanosToInstant(2000L), epochNanosToInstant(2000L), epochNanosToInstant(3000L),
                        epochNanosToInstant(2000L), epochNanosToInstant(2000L), epochNanosToInstant(3000L)),
                intCol("Int", 2, 2, 3, 2, 2, 3));
        testInput2 = merge(testInputRangeA, testInputRangeB, testInputRangeA);
        testInput3 = merge(testInputRangeA, testInputRangeB, testInputRangeB);
        clock = new StepClock(1000L, 2000L, 3000L);
    }

    @Test
    public void testSorted1() {
        clock.reset();
        final SortedClockFilter filter = new SortedClockFilter("Timestamp", clock, true);

        final Table result = testInput1.sort("Timestamp").where(filter);
        assertArrayEquals(new int[] {1, 1, 1, 1, 1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testUnsorted1() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table result = testInput1.where(filter);
        assertArrayEquals(new int[] {1, 1, 1, 1, 1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testSorted2() {
        clock.reset();
        final SortedClockFilter filter = new SortedClockFilter("Timestamp", clock, true);

        final Table result = testInput2.sort("Timestamp").where(filter);
        assertArrayEquals(new int[] {1, 1, 1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testUnsorted2() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table result = testInput2.where(filter);
        assertArrayEquals(new int[] {1, 1, 1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 1, 2, 1, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 1, 2, 3, 1, 2, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testSorted3() {
        clock.reset();
        final SortedClockFilter filter = new SortedClockFilter("Timestamp", clock, true);

        final Table result = testInput3.sort("Timestamp").where(filter);
        assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testUnsorted3() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table result = testInput3.where(filter);
        assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                ColumnVectors.ofInt(result, "Int").toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                ColumnVectors.ofInt(result, "Int").toArray());
    }

    @Test
    public void testInitiallyEmptyUnsorted() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table testEmpty = TableTools.newTable(instantCol("Timestamp"), intCol("Int"));

        final Table result = testEmpty.where(filter);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertEquals(0, result.size());
    }

    @Test
    public void testInitiallyEmptySorted() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table testEmpty = TableTools.newTable(instantCol("Timestamp"), intCol("Int"));

        final Table result = testEmpty.where(filter);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertEquals(0, result.size());
    }

    @Test
    public void testSortedWithBarriers() {
        Factory<SortedClockFilter> factory = () -> new SortedClockFilter("Timestamp", clock, true);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // clock filter declares barrier, following RowSetCapturingFilters respects it barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {

            clock.reset();

            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1,
                    clockFilter.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Clock filter between two RowSetCapturingFilters with barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {

            clock.reset();

            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    clockFilter,
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Clock filter followed by two RowSetCapturingFilters with barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {

            clock.reset();
            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    clockFilter,
                    filter1.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(2, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(10, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(6, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Two RowSetCapturingFilters with barriers followed by Clock filter
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {

            clock.reset();
            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A"),
                    clockFilter));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
        }

        // Four RowSetCapturingFilters with barriers surrounding Clock filter
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter3 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter4 = new RowSetCapturingFilter()) {
            clock.reset();
            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withDeclaredBarriers("B"),
                    clockFilter,
                    filter3.withRespectedBarriers("B"),
                    filter4.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());
            assertEquals(2, filter3.numRowsProcessed());
            assertEquals(2, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(10, filter3.numRowsProcessed());
            assertEquals(10, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(6, filter3.numRowsProcessed());
            assertEquals(6, filter4.numRowsProcessed());
        }

        // Four RowSetCapturingFilters with barriers surrounding Clock filter with respected barrier
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter3 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter4 = new RowSetCapturingFilter()) {
            clock.reset();
            final SortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withDeclaredBarriers("B"),
                    filter3.withRespectedBarriers("B"),
                    clockFilter.withRespectedBarriers("A"),
                    filter4.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());
            assertEquals(18, filter3.numRowsProcessed());
            assertEquals(2, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(0, filter3.numRowsProcessed());
            assertEquals(10, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(0, filter3.numRowsProcessed());
            assertEquals(6, filter4.numRowsProcessed());
        }
    }

    @Test
    public void testUnsortedWithBarriers() {
        Factory<UnsortedClockFilter> factory = () -> new UnsortedClockFilter("Timestamp", clock, true);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // clock filter declares barrier, following RowSetCapturingFilters respects it barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1,
                    clockFilter.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Sandwiched clock filter between two RowSetCapturingFilters with barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    clockFilter,
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Clock filter followed by two RowSetCapturingFilters with barriers
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    clockFilter,
                    filter1.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(2, filter1.numRowsProcessed());
            assertEquals(2, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(10, filter1.numRowsProcessed());
            assertEquals(10, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(6, filter1.numRowsProcessed());
            assertEquals(6, filter2.numRowsProcessed());
        }

        // Two RowSetCapturingFilters with barriers followed by Clock filter
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withRespectedBarriers("A"),
                    clockFilter));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
        }

        // Four RowSetCapturingFilters with barriers surrounding Clock filter
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter3 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter4 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withDeclaredBarriers("B"),
                    clockFilter,
                    filter3.withRespectedBarriers("B"),
                    filter4.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());
            assertEquals(2, filter3.numRowsProcessed());
            assertEquals(2, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(10, filter3.numRowsProcessed());
            assertEquals(10, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(6, filter3.numRowsProcessed());
            assertEquals(6, filter4.numRowsProcessed());
        }

        // Four RowSetCapturingFilters with barriers surrounding Clock filter with respected barrier
        try (final RowSetCapturingFilter filter1 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter2 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter3 = new RowSetCapturingFilter();
                final RowSetCapturingFilter filter4 = new RowSetCapturingFilter()) {
            clock.reset();
            final UnsortedClockFilter clockFilter = factory.create();
            final Table result = testInput3.where(Filter.and(
                    filter1.withDeclaredBarriers("A"),
                    filter2.withDeclaredBarriers("B"),
                    filter3.withRespectedBarriers("B"),
                    clockFilter.withRespectedBarriers("A"),
                    filter4.withRespectedBarriers("A")));
            assertArrayEquals(new int[] {1, 1}, ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(18, filter1.numRowsProcessed());
            assertEquals(18, filter2.numRowsProcessed());
            assertEquals(18, filter3.numRowsProcessed());
            assertEquals(2, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(0, filter3.numRowsProcessed());
            assertEquals(10, filter4.numRowsProcessed());

            filter1.reset();
            filter2.reset();
            filter3.reset();
            filter4.reset();
            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                clockFilter.run();
            });
            assertArrayEquals(new int[] {1, 2, 3, 1, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3, 2, 2, 3},
                    ColumnVectors.ofInt(result, "Int").toArray());

            assertEquals(0, filter1.numRowsProcessed());
            assertEquals(0, filter2.numRowsProcessed());
            assertEquals(0, filter3.numRowsProcessed());
            assertEquals(6, filter4.numRowsProcessed());
        }
    }

    @Test
    public void testMissingColumn() {
        final Table input = testInput1.dropColumns("Timestamp");
        for (final ClockFilter filter : new ClockFilter[] {
                new UnsortedClockFilter("Timestamp", clock, true),
                new SortedClockFilter("Timestamp", clock, true)}) {
            try {
                input.where(filter);
                fail("Expected NoSuchColumnException for clock filter on missing column");
            } catch (NoSuchColumnException expected) {
                assertTrue(expected.getMessage().contains("Timestamp"));
            }
        }
    }

    @Test
    public void testWrongColumnType() {
        for (final ClockFilter filter : new ClockFilter[] {
                new UnsortedClockFilter("Int", clock, true),
                new SortedClockFilter("Int", clock, true)}) {
            try {
                testInput1.where(filter);
                fail("Expected ClassCastException for clock filter on non-Instant column");
            } catch (ClassCastException expected) {
                assertTrue(expected.getMessage().contains("Int"));
            }
        }
    }

    /**
     * Reindexing filters will throw {@link UnsupportedOperationException} when added to composed filters or when
     * inverted. This test codifies that behavior to signal additional changes will bve required if this changes.
     */
    @Test
    public void verifyFilterExclusions() {
        final UnsortedClockFilter unsortedFilter = new UnsortedClockFilter("Timestamp", clock, true);
        assertTrue("unsortedFilter instanceof ReindexingFilter", unsortedFilter instanceof ReindexingFilter);

        try {
            final WhereFilter filter = ConjunctiveFilter.makeConjunctiveFilter(unsortedFilter, unsortedFilter);
            fail("Expected UnsupportedOperationException when composing reindexing filter");
        } catch (UnsupportedOperationException e) {
            // expected
        }

        try {
            final WhereFilter filter = DisjunctiveFilter.makeDisjunctiveFilter(unsortedFilter, unsortedFilter);
            fail("Expected UnsupportedOperationException when composing reindexing filter");
        } catch (UnsupportedOperationException e) {
            // expected
        }

        try {
            final WhereFilter filter = (WhereFilter) unsortedFilter.invert();
            fail("Expected UnsupportedOperationException when inverting reindexing filter");
        } catch (UnsupportedOperationException e) {
            // expected
        }
    }

    @Test
    public void testSubsequentFilter() {
        clock.reset();

        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);

        final Table input = newTable(
                instantCol("Timestamp",
                        LongStream.of(1000, 2000, 3000, 4000, 5000, 1000, 2000, 3000, 4000, 5000)
                                .mapToObj(DateTimeUtils::epochNanosToInstant).toArray(Instant[]::new)),
                intCol("Int", 10, 20, 30, 40, 50, 100, 200, 300, 400, 500));

        final Table result =
                input.where(Filter.and(filter, FilterComparison.lt(ColumnName.of("Int"), Literal.of(100))));
        assertTableEquals(input.head(1), result);
        TableTools.showWithRowSet(result);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });

        assertTableEquals(input.head(2), result);
        TableTools.showWithRowSet(result);
    }

    @Test
    public void testPriorFilter() {
        testPriorFilter(false, false);
        testPriorFilter(true, false);
        testPriorFilter(true, true);
    }

    private void testPriorFilter(final boolean sorted, final boolean presortInput) {
        clock.reset();

        final ClockFilter filter;
        if (sorted) {
            filter = new SortedClockFilter("Timestamp", clock, true);
        } else {
            filter = new UnsortedClockFilter("Timestamp", clock, true);
        }

        Table input = newTable(
                instantCol("Timestamp",
                        LongStream.of(1000, 1000, 2000, 2000, 5000, 1000, 1000, 2000, 4000, 5000)
                                .mapToObj(DateTimeUtils::epochNanosToInstant).toArray(Instant[]::new)),
                intCol("Int", 10, 20, 30, 40, 50, 100, 200, 300, 400, 500));
        if (presortInput) {
            input = input.sort("Timestamp");
        }

        final Table result =
                input.where(Filter.and(RawString.of("ii % 2 == 0"), filter));
        assertTableEquals(input.where("epochNanos(Timestamp) <= 1000 && ii % 2 == 0"), result);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });

        Table expected = input.where("epochNanos(Timestamp) <= 2000 && ii % 2 == 0");
        if (sorted) {
            expected = expected.sort("Timestamp");
        }
        assertTableEquals(expected, result);
    }

    /**
     * A clock filter that follows a refreshing filter cannot release rows into a result that the earlier filter keeps
     * changing, so the where refuses it wherever it is written, last included, and whether or not the earlier filter
     * initially passes any rows.
     */
    @Test
    public void testRefreshingPriorFilterRefused() {
        clock.reset();
        for (final boolean last : new boolean[] {false, true}) {
            for (final boolean priorPassesRows : new boolean[] {false, true}) {
                final WhereFilter prior = priorPassesRows
                        ? TimeSeriesFilter.newBuilder().columnName("Timestamp").period(500L).clock(clock).build()
                        : new IncrementalReleaseFilter(0, 1);
                final UnsortedClockFilter released = new UnsortedClockFilter("Timestamp", clock, true);
                final Filter filter = last
                        ? Filter.and(prior, released)
                        : Filter.and(prior, released, FilterComparison.gt(ColumnName.of("Int"), Literal.of(0)));
                final RuntimeException refused =
                        assertThrows(RuntimeException.class, () -> testInput1.where(filter));
                assertTrue(refused.toString(),
                        ExceptionUtils.getRootCause(refused).getMessage().contains("notDynamicOrNotRefreshing"));
            }
        }
    }

    /**
     * An inversion or a disjunction cannot hold a clock filter, whether it holds the clock filter directly or through
     * serial and barrier wrappers.
     */
    @Test
    public void testInversionAndDisjunctionRefuseWrappedClockFilters() {
        final Object barrier = new Object();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);
        final WhereFilter other = WhereFilterFactory.getExpression("Int == 2");
        for (final WhereFilter held : new WhereFilter[] {
                filter,
                filter.withSerial(),
                filter.withDeclaredBarriers(barrier),
                filter.withSerial().withRespectedBarriers(barrier),
                new PreviousRejectingFilter(filter),
                ConjunctiveFilter.of(filter.withSerial(), other)}) {
            assertThrows(held.toString(), UnsupportedOperationException.class,
                    () -> WhereFilterInvertedImpl.of(held));
            assertThrows(held.toString(), UnsupportedOperationException.class,
                    () -> DisjunctiveFilter.of(held, other));
        }
    }

    /**
     * A where cannot run a clock filter apart from the filters a wrapped conjunction combines it with, so it refuses
     * the conjunction, whether the other filters come before or after the clock filter and whether or not they refresh.
     * An unwrapped conjunction is filtered as its filters are.
     */
    @Test
    public void testWrappedConjunctionWithClockFilterRefused() {
        clock.reset();
        final Object barrier = new Object();
        final WhereFilter other = WhereFilterFactory.getExpression("Int == 2");
        final List<UnaryOperator<WhereFilter>> wrappers = List.of(WhereFilter::withSerial,
                conjunction -> conjunction.withDeclaredBarriers(barrier), PreviousRejectingFilter::new);
        for (final UnaryOperator<WhereFilter> wrapper : wrappers) {
            final WhereFilter refreshingBefore = ConjunctiveFilter.of(
                    TimeSeriesFilter.newBuilder().columnName("Timestamp").period(500L).clock(clock).build(),
                    new UnsortedClockFilter("Timestamp", clock, true).withSerial());
            final WhereFilter staticAfter =
                    ConjunctiveFilter.of(new UnsortedClockFilter("Timestamp", clock, true).withSerial(), other);
            for (final WhereFilter conjunction : List.of(refreshingBefore, staticAfter)) {
                final WhereFilter wrapped = wrapper.apply(conjunction);
                final UnsupportedOperationException refused = assertThrows(wrapped.toString(),
                        UnsupportedOperationException.class, () -> testInput1.where(wrapped));
                assertTrue(refused.getMessage(), refused.getMessage().startsWith(
                        "A reindexing filter cannot be combined with other filters inside a wrapper"));
            }
        }

        assertTableEquals(
                testInput1.where(Filter.and(other, new UnsortedClockFilter("Timestamp", clock, true).withSerial())),
                testInput1.where(
                        ConjunctiveFilter.of(other, new UnsortedClockFilter("Timestamp", clock, true).withSerial())));
    }

    /**
     * A clock filter holds the ranges and result of the where that uses it, so a second where refuses it, and the first
     * result keeps releasing rows.
     */
    @Test
    public void testReuseRefused() {
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);
        final Table result = testInput1.where(filter);
        assertEquals(6, result.size());

        final IllegalStateException failure =
                assertThrows(IllegalStateException.class, () -> testInput2.where(filter));
        assertTrue(failure.getMessage(), failure.getMessage().contains("copy()"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            clock.run();
            filter.run();
        });
        assertEquals(12, result.size());
        assertEquals(12, testInput2.where(filter.copy()).size());
    }

    /**
     * A clock filter that outlives its result stops releasing rows into the result once the result is released.
     */
    @Test
    public void testFilterStopsAfterResultReleased() {
        final CapturingUpdateGraph updateGraph =
                new CapturingUpdateGraph(ExecutionContext.getContext().getUpdateGraph().cast());
        try (final SafeCloseable ignored = updateGraph.getContext().open()) {
            clock.reset();
            final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);
            final Table result;
            try (final SafeCloseable ignored2 = LivenessScopeStack.open()) {
                result = testInput1.where(filter);
                assertEquals(6, result.size());
            }

            updateGraph.runWithinUnitTestCycle(() -> {
                clock.run();
                updateGraph.refreshSources();
            }, true);
            assertEquals(6, result.size());
        }
    }

    @Test
    public void testUnsortedNarrowedTable() {
        // Regression test for DH-23106: ClockFilter.init does not validate column presence, so an UnsortedClockFilter
        // on a column that was narrowed away used to crash pushdown matcher selection with IndexOutOfBoundsException.
        // The correct failure is a clear NoSuchColumnException from the filter's execution.
        clock.reset();
        final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);
        final Table narrowed = testInput1.view("Int");
        try {
            narrowed.where(filter);
            fail("expected NoSuchColumnException");
        } catch (Exception expected) {
            final StringBuilder chain = new StringBuilder();
            Throwable cause = expected;
            while (cause != null && !(cause instanceof NoSuchColumnException)) {
                chain.append(cause).append("; caused by ");
                cause = cause.getCause();
            }
            assertNotNull("expected NoSuchColumnException in failure chain, but was: " + chain + "null", cause);
        }
    }

    /**
     * A clock filter must release rows as the clock advances whether or not a data index exists on the clock column.
     * {@code ClockFilter.filter()} is load-bearing initialization, not a pure predicate: it assigns
     * {@code nanosColumnSource} and builds the range state the per-cycle {@code run()} consumes. With a cached data
     * index, pushdown could otherwise fully resolve the filter and never call {@code filter()} at all, leaving the
     * refresh with nothing to work with; {@link ReindexingFilter#canPushdown()} keeps it out of pushdown.
     */
    @Test
    public void testUnsortedIndexedReleasesRowsLikeUnindexed() {
        final int[][] oracle = runIndexedSteps(false, UnaryOperator.identity());
        assertTrue("sanity: without an index the clock filter's filter() runs", filterInitialized);

        final int[][] actual = runIndexedSteps(true, UnaryOperator.identity());
        assertTrue("ClockFilter.filter() is load-bearing initialization and must not be skipped by pushdown",
                filterInitialized);

        assertArrayEquals("initial result", oracle[0], actual[0]);
        assertArrayEquals("after clock step 1", oracle[1], actual[1]);
        assertArrayEquals("after clock step 2", oracle[2], actual[2]);
    }

    /**
     * As {@link #testUnsortedIndexedReleasesRowsLikeUnindexed}, through a barrier wrapper that hides the
     * {@link ReindexingFilter} type from the outer filter.
     */
    @Test
    public void testUnsortedIndexedWithBarrierReleasesRowsLikeUnindexed() {
        final UnaryOperator<WhereFilter> barrier = f -> f.withDeclaredBarriers("BARRIER");

        final int[][] oracle = runIndexedSteps(false, barrier);
        assertTrue("sanity: without an index the clock filter's filter() runs", filterInitialized);

        final int[][] actual = runIndexedSteps(true, barrier);
        assertTrue("a barrier wrapper must not make the load-bearing filter() skippable", filterInitialized);

        assertArrayEquals("initial result", oracle[0], actual[0]);
        assertArrayEquals("after clock step 1", oracle[1], actual[1]);
        assertArrayEquals("after clock step 2", oracle[2], actual[2]);
    }

    /**
     * Optionally indexes the clock column of {@code testInput1}, applies {@code wrapper} to a refreshing
     * {@link UnsortedClockFilter}, and captures the {@code Int} column after the initial filter and after each of two
     * clock steps. Mirrors {@link #testUnsorted1}, which without an index releases 6, then 12, then 18 rows.
     */
    private int[][] runIndexedSteps(final boolean withDataIndex, final UnaryOperator<WhereFilter> wrapper) {
        clock.reset();
        final boolean savedUseDataIndex = QueryTable.USE_DATA_INDEX_FOR_WHERE;
        QueryTable.USE_DATA_INDEX_FOR_WHERE = withDataIndex;
        try {
            // UnsortedClockFilter does not require sorting, so where() applies it directly to this table -- the one
            // we indexed. SortedClockFilter would instead sort+flatten internally, producing a fresh table that
            // carries no data index, which quietly prevents the pushdown path from ever being reached.
            if (withDataIndex) {
                // where() only uses fully-populated indexes (WhereListener.extractFilterDataIndexMap checks
                // tableIsCached()), so materialize it.
                DataIndexer.getOrCreateDataIndex(testInput1, "Timestamp").table();
            }

            final UnsortedClockFilter filter = new UnsortedClockFilter("Timestamp", clock, true);
            final Table result = testInput1.where(wrapper.apply(filter));

            final List<int[]> captured = new ArrayList<>();
            // ClockFilter.filter() is its initialization: it assigns nanosColumnSource. If pushdown fully
            // resolved the filter, the driver never called it and the per-cycle run() has nothing to work with.
            filterInitialized = filter.nanosColumnSource != null;

            captured.add(ColumnVectors.ofInt(result, "Int").toArray());

            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            for (int step = 0; step < 2; step++) {
                updateGraph.runWithinUnitTestCycle(() -> {
                    clock.run();
                    filter.run();
                });
                captured.add(ColumnVectors.ofInt(result, "Int").toArray());
            }
            return captured.toArray(new int[0][]);
        } finally {
            QueryTable.USE_DATA_INDEX_FOR_WHERE = savedUseDataIndex;
        }
    }
}
