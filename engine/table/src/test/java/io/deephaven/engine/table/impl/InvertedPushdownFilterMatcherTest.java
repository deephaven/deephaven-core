//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.RawString;
import io.deephaven.api.filter.Filter;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.MatchOptions;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.select.DoubleRangeFilter;
import io.deephaven.engine.table.impl.select.IntRangeFilter;
import io.deephaven.engine.table.impl.select.MatchFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterInvertedImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithDeclaredBarriersImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithRespectedBarriersImpl;
import io.deephaven.engine.table.impl.util.ImmediateJobScheduler;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link InvertedPushdownFilterMatcher}: inverting a {@link PushdownResult}, finding the filter inside an
 * inversion, delegating to the wrapped filter's matcher, and a where with an inverted filter
 * ({@link WhereFilterInvertedImpl}) over the pushdowns that recognize only a plain filter.
 */
public class InvertedPushdownFilterMatcherTest {

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    /**
     * The rows the wrapped filter rejects match the inverted filter, the wrapped filter's maybe rows stay maybe rows,
     * and the wrapped filter's matches are dropped.
     */
    @Test
    public void testInvert() {
        try (final RowSet selection = RowSetFactory.fromRange(0, 9);
                final RowSet match = RowSetFactory.fromKeys(1, 2);
                final RowSet maybeMatch = RowSetFactory.fromKeys(3, 4);
                final RowSet expectedMatch = RowSetFactory.fromKeys(0, 5, 6, 7, 8, 9);
                final PushdownResult inverted = InvertedPushdownFilterMatcher.invert(
                        selection, PushdownResult.of(selection, match, maybeMatch))) {
            assertEquals(expectedMatch, inverted.match());
            assertEquals(maybeMatch, inverted.maybeMatch());
        }
    }

    /**
     * The edge results: all match, all maybe and none match.
     */
    @Test
    public void testInvertEdgeResults() {
        try (final RowSet selection = RowSetFactory.fromRange(0, 9)) {
            try (final PushdownResult inverted =
                    InvertedPushdownFilterMatcher.invert(selection, PushdownResult.allMatch(selection))) {
                assertTrue(inverted.match().isEmpty());
                assertTrue(inverted.maybeMatch().isEmpty());
            }
            try (final PushdownResult inverted =
                    InvertedPushdownFilterMatcher.invert(selection, PushdownResult.allMaybeMatch(selection))) {
                assertTrue(inverted.match().isEmpty());
                assertEquals(selection, inverted.maybeMatch());
            }
            try (final PushdownResult inverted =
                    InvertedPushdownFilterMatcher.invert(selection, PushdownResult.noneMatch(selection))) {
                assertEquals(selection, inverted.match());
                assertTrue(inverted.maybeMatch().isEmpty());
            }
        }
    }

    /**
     * The filter inside an inversion is found through the wrappers that do not change the accepted rows; a respected
     * barrier stays around the filter found, and a declared barrier does not.
     */
    @Test
    public void testExtractWrappedFilter() {
        final WhereFilter plain = new MatchFilter(MatchOptions.REGULAR, "A", 1);
        final WhereFilter inverted = WhereFilterInvertedImpl.of(plain);

        assertNull(InvertedPushdownFilterMatcher.extractWrappedFilter(plain));
        assertSame(plain, InvertedPushdownFilterMatcher.extractWrappedFilter(inverted));
        assertSame(plain, InvertedPushdownFilterMatcher.extractWrappedFilter(
                WhereFilterWithDeclaredBarriersImpl.of(inverted, "declared")));
        assertSame(plain, InvertedPushdownFilterMatcher.extractWrappedFilter(new RowSetCapturingFilter(inverted)));
        assertNull(InvertedPushdownFilterMatcher.extractWrappedFilter(
                WhereFilterWithDeclaredBarriersImpl.of(plain, "declared")));

        // an inversion of an inversion yields the inner inversion
        assertSame(inverted, InvertedPushdownFilterMatcher.extractWrappedFilter(WhereFilterInvertedImpl.of(inverted)));

        // a respected barrier inside the inversion is part of the wrapped filter
        final WhereFilter respectingPlain = WhereFilterWithRespectedBarriersImpl.of(plain, "respected");
        assertSame(respectingPlain,
                InvertedPushdownFilterMatcher.extractWrappedFilter(WhereFilterInvertedImpl.of(respectingPlain)));

        // a respected barrier outside the inversion is moved inside the inversion
        final WhereFilter respecting = InvertedPushdownFilterMatcher.extractWrappedFilter(
                WhereFilterWithRespectedBarriersImpl.of(inverted, "respected", "also respected"));
        assertTrue(respecting instanceof WhereFilterWithRespectedBarriersImpl);
        assertSame(plain, ((WhereFilterWithRespectedBarriersImpl) respecting).getWrappedFilter());
        assertEquals(List.of("respected", "also respected"),
                List.of(((WhereFilterWithRespectedBarriersImpl) respecting).respectedBarriers()));
    }

    /**
     * The matcher hands the wrapped filter, not the filter the matcher is given, to the wrapped matcher for the
     * context, the estimate and the pushdown, and inverts the pushdown's result.
     */
    @Test
    public void testDelegatesWithTheWrappedFilter() {
        final WhereFilter wrapped = new MatchFilter(MatchOptions.REGULAR, "A", 1);
        final WhereFilter outer = WhereFilterInvertedImpl.of(wrapped);
        try (final RowSet selection = RowSetFactory.fromRange(0, 9);
                final RowSet match = RowSetFactory.fromKeys(1, 2);
                final RowSet maybeMatch = RowSetFactory.fromKeys(3, 4);
                final RowSet expectedMatch = RowSetFactory.fromKeys(0, 5, 6, 7, 8, 9)) {
            final RecordingMatcher recording = new RecordingMatcher(match, maybeMatch);
            final PushdownFilterMatcher matcher = InvertedPushdownFilterMatcher.wrap(wrapped, recording);

            final PushdownFilterContext context = matcher.makePushdownFilterContext(outer, List.of());
            assertSame(recording.context, context);

            final MutableLong cost = new MutableLong();
            matcher.estimatePushdownFilterCost(outer, selection, false, context, new ImmediateJobScheduler(),
                    cost::setValue, RecordingMatcher::fail);
            assertEquals(RecordingMatcher.COST, cost.longValue());

            final MutableObject<PushdownResult> result = new MutableObject<>();
            matcher.pushdownFilter(outer, selection, false, context, Long.MAX_VALUE, new ImmediateJobScheduler(),
                    result::setValue, RecordingMatcher::fail);
            try (final PushdownResult inverted = result.getValue()) {
                assertEquals(expectedMatch, inverted.match());
                assertEquals(maybeMatch, inverted.maybeMatch());
            }

            assertEquals(List.of(wrapped, wrapped, wrapped), recording.filters);
        }
    }

    /**
     * A wrapped filter without a matcher leaves the inverted filter without a matcher.
     */
    @Test
    public void testNoWrappedMatcher() {
        assertNull(InvertedPushdownFilterMatcher.wrap(new MatchFilter(MatchOptions.REGULAR, "A", 1), null));
    }

    /**
     * An aggregation's single key column answers an inverted match by key lookup, including a null key, which the
     * inverted match keeps.
     */
    @Test
    public void testAggregationKeyColumn() {
        final Table distinct = newTable(intCol("Key", 1, 2, NULL_INT, 3, 4, 1, 2)).selectDistinct("Key");
        assertTakesThePushdown(distinct, new MatchFilter(MatchOptions.REGULAR, "Key", 1, 3), 3);
        assertTakesThePushdown(distinct, new MatchFilter(MatchOptions.REGULAR, "Key", (Object) null), 4);
        assertTakesThePushdown(distinct, new MatchFilter(MatchOptions.INVERTED, "Key", 1, 3), 2);
    }

    /**
     * A table sorted on the filter column answers an inverted match and an inverted range by binary search, with nulls
     * and NaN in the column.
     */
    @Test
    public void testSortedColumn() {
        final Table sorted = TableTools.emptyTable(1_000).update(
                "A = ii % 13 == 0 ? NULL_INT : (int) (ii % 100)",
                "D = ii % 17 == 0 ? NULL_DOUBLE : ii % 19 == 0 ? Double.NaN : (ii % 50) / 2.0")
                .sort("A");
        assertTakesThePushdown(sorted, new MatchFilter(MatchOptions.REGULAR, "A", 5, 7, 99));
        assertTakesThePushdown(sorted, new MatchFilter(MatchOptions.INVERTED, "A", 5, 7, 99));
        assertTakesThePushdown(sorted, new IntRangeFilter("A", 10, 20, true, false));

        final Table sortedDouble = sorted.sort("D");
        assertTakesThePushdown(sortedDouble, new MatchFilter(MatchOptions.REGULAR, "D", 1.5, 2.0));
        assertTakesThePushdown(sortedDouble, new DoubleRangeFilter("D", 1.0, 10.0, true, true));
    }

    /**
     * A merged table passes the filter inside the inversion to each constituent's pushdown.
     */
    @Test
    public void testUnion() {
        final Table first = newTable(intCol("Key", 1, 2, 3, 4)).selectDistinct("Key");
        final Table second = newTable(intCol("Key", 3, 4, 5, NULL_INT)).selectDistinct("Key");
        final Table merged = TableTools.merge(first, second);
        assertTakesThePushdown(merged, new MatchFilter(MatchOptions.REGULAR, "Key", 1, 4));
    }

    /**
     * A data index answers the inverted filter itself, by filtering the index table, so the where scans one row per
     * index key and no row of the table.
     */
    @Test
    public void testDataIndex() {
        final QueryTable source = (QueryTable) TableTools.emptyTable(100_000).update("A = ii % 100");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(source, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        final WhereFilter inverted = WhereFilterInvertedImpl.of(WhereFilter.of(RawString.of("A < 50")));
        try (final RowSetCapturingFilter capturing = new RowSetCapturingFilter(inverted)) {
            final Table result = source.where(capturing);
            assertEquals(50_000, result.size());
            assertTableEquals(scanned(source, inverted), result);
            assertEquals(100, capturing.numRowsProcessed()); // index table size
        }
    }

    /**
     * A table sorted on the filter column and indexed on the same column holds both pushdowns in the chain: the data
     * index at the outer level, around the inversion, and the sorted-column matcher at the inner level. The binary
     * search answers every row exactly, so the data index has no maybe rows left to filter, and the where scans neither
     * the table nor the index table (compare {@link #testDataIndex()}, which scans the index table).
     */
    @Test
    public void testSortedColumnWithDataIndex() {
        final QueryTable sorted = (QueryTable) TableTools.emptyTable(100_000)
                .update("A = ii % 13 == 0 ? NULL_INT : (int) (ii % 100)")
                .sort("A");
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(sorted, "A");
        // where uses only data indexes whose tables are populated
        dataIndex.table();

        assertTakesThePushdown(sorted, new IntRangeFilter("A", 10, 50, true, false));
        assertTakesThePushdown(sorted, new MatchFilter(MatchOptions.REGULAR, "A", 5, 7, 99));
        assertTakesThePushdown(sorted, new MatchFilter(MatchOptions.INVERTED, "A", 5, 7, 99));
        assertTakesThePushdown(sorted, WhereFilter.of(RawString.of("A < 50")));
    }

    /**
     * An inverted filter that respects a barrier gives the same rows as a scan.
     */
    @Test
    public void testRespectedBarrier() {
        final Table sorted = TableTools.emptyTable(1_000).update("A = (int) (ii % 100)", "B = ii % 3").sort("A");
        final Object barrier = new Object();
        final WhereFilter declaring = WhereFilterWithDeclaredBarriersImpl.of(
                WhereFilter.of(RawString.of("B != 0")), barrier);
        final WhereFilter respecting = WhereFilterWithRespectedBarriersImpl.of(
                WhereFilterInvertedImpl.of(new MatchFilter(MatchOptions.REGULAR, "A", 5, 7)), barrier);
        final Table expected = scanned(sorted, declaring.copy(), respecting.copy());
        assertTableEquals(expected, sorted.where(Filter.and(declaring, respecting)));
        assertFalse(expected.isEmpty());
    }

    /**
     * A where on {@code table} with the inversion of {@code plain} gives the same rows as a scan and scans no row.
     */
    private static void assertTakesThePushdown(final Table table, final WhereFilter plain) {
        assertTakesThePushdown(table, plain, -1);
    }

    /**
     * A where on {@code table} with the inversion of {@code plain} gives the same rows as a scan, {@code expectedSize}
     * rows unless negative, and scans no row.
     */
    private static void assertTakesThePushdown(final Table table, final WhereFilter plain, final long expectedSize) {
        final WhereFilter inverted = WhereFilterInvertedImpl.of(plain);
        try (final RowSetCapturingFilter capturing = new RowSetCapturingFilter(inverted.copy())) {
            final Table result = table.where(capturing);
            assertTableEquals(scanned(table, inverted.copy()), result);
            if (expectedSize >= 0) {
                assertEquals(inverted.toString(), expectedSize, result.size());
            }
            assertEquals(inverted + " scanned rows", 0, capturing.numRowsProcessed());
        }
    }

    /**
     * Filter {@code table} through column sources that decline pushdown.
     */
    private static Table scanned(final Table table, final WhereFilter... filters) {
        final Map<String, ColumnSource<?>> sources = new LinkedHashMap<>();
        table.getColumnSourceMap()
                .forEach((name, source) -> sources.put(name, new NoPushdownColumnSourceWrapper<>(source)));
        return new QueryTable(table.getRowSet().copy().toTracking(), sources).where(Filter.and(filters));
    }

    /**
     * A matcher that records the filters the matcher is given and answers a fixed result.
     */
    private static final class RecordingMatcher implements PushdownFilterMatcher {
        static final long COST = 42;

        final List<WhereFilter> filters = new ArrayList<>();
        final PushdownFilterContext context = new PushdownFilterContext() {
            @Override
            public long executedFilterCost() {
                return 0;
            }

            @Override
            public void updateExecutedFilterCost(final long executedFilterCost) {}

            @Override
            public void close() {}
        };
        private final RowSet match;
        private final RowSet maybeMatch;

        RecordingMatcher(final RowSet match, final RowSet maybeMatch) {
            this.match = match;
            this.maybeMatch = maybeMatch;
        }

        static void fail(final Exception e) {
            throw new AssertionError(e);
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
            assertSame(this.context, context);
            filters.add(filter);
            onComplete.accept(COST);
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
            assertSame(this.context, context);
            filters.add(filter);
            onComplete.accept(PushdownResult.of(selection, match, maybeMatch));
        }

        @Override
        public PushdownFilterContext makePushdownFilterContext(
                final WhereFilter filter,
                final List<ColumnSource<?>> filterSources) {
            filters.add(filter);
            return context;
        }
    }
}
