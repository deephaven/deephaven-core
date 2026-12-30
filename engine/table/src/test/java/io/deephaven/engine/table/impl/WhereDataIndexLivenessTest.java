//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.filter.Filter;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterFactory;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.util.SafeCloseable;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A where keeps the refreshing data indexes it looks up live during its initialization, and only then, so releasing the
 * indexes' other owners releases them while the where result remains live. The lookup finds every index of the source's
 * row set, not only the one the filter uses.
 */
@Category(OutOfBandTest.class)
public class WhereDataIndexLivenessTest extends RefreshingTableTestCase {

    /**
     * The index's only other owner is released by a filter that runs before the filter that uses the index, during the
     * where's initial filter; the where still completes, using the index, which is destroyed once it completes.
     */
    @Test
    public void testWhereKeepsIndexLiveDuringInitialization() {
        // Large enough, relative to the index's two keys, for the where to use the index.
        final int size = 100;
        final int[] keys = new int[size];
        final int[] values = new int[size];
        for (int ii = 0; ii < size; ++ii) {
            keys[ii] = ii % 2;
            values[ii] = ii;
        }
        final QueryTable source = TstUtils.testRefreshingTable(RowSetFactory.flat(size).toTracking(),
                intCol("Key", keys), intCol("V", values));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex keyIndex;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            keyIndex = DataIndexer.getOrCreateDataIndex(source, "Key");
            assertTrue(keyIndex.tableIsCached());
        }

        final Object barrier = new Object();
        final ReleasingFilter releasingFilter = new ReleasingFilter(indexScope);
        final WhereFilter keyFilter = WhereFilterFactory.getExpression("Key = 0").withRespectedBarriers(barrier);
        final LivenessScope whereScope = new LivenessScope();
        final Table filtered;
        try (final SafeCloseable ignored = LivenessScopeStack.open(whereScope, false)) {
            filtered = source.where(Filter.and(releasingFilter.withDeclaredBarriers(barrier), keyFilter));
        }

        assertEquals(1, releasingFilter.releases);
        assertFalse(keyIndex.tableIsCached());
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));
        final int[] expectedValues = new int[size / 2];
        for (int ii = 0; ii < expectedValues.length; ++ii) {
            expectedValues[ii] = 2 * ii;
        }
        TstUtils.assertTableEquals(
                TableTools.newTable(intCol("Key", new int[size / 2]), intCol("V", expectedValues)), filtered);
        whereScope.release();
    }

    /**
     * A filter that matches every row, and releases a scope the first time it filters.
     */
    private static final class ReleasingFilter extends RowSetCapturingFilter {

        private final LivenessScope scope;
        private int releases;

        private ReleasingFilter(final LivenessScope scope) {
            this.scope = scope;
        }

        @NotNull
        @Override
        public synchronized WritableRowSet filter(
                @NotNull final RowSet selection,
                @NotNull final RowSet fullSet,
                @NotNull final Table table,
                final boolean usePrev) {
            if (releases++ == 0) {
                scope.release();
            }
            return super.filter(selection, fullSet, table, usePrev);
        }
    }

    @Test
    public void testWhereDoesNotRetainIndexes() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                intCol("Key", 0, 1, 0, 1), intCol("V", 3, 2, 1, 0));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex keyIndex;
        final DataIndex valueIndex;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            keyIndex = DataIndexer.getOrCreateDataIndex(source, "Key");
            valueIndex = DataIndexer.getOrCreateDataIndex(source, "V");
            assertTrue(keyIndex.tableIsCached());
            assertTrue(valueIndex.tableIsCached());
        }

        final LivenessScope whereScope = new LivenessScope();
        final Table filtered;
        try (final SafeCloseable ignored = LivenessScopeStack.open(whereScope, false)) {
            filtered = source.where("Key = 0");
        }

        indexScope.release();
        assertFalse(keyIndex.tableIsCached());
        assertFalse(valueIndex.tableIsCached());
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));
        assertFalse(DataIndexer.hasDataIndex(source, "V"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(4, 5), intCol("Key", 0, 1), intCol("V", 4, 5));
            source.notifyListeners(i(4, 5), i(), i());
        });
        TstUtils.assertTableEquals(TableTools.newTable(intCol("Key", 0, 0, 0), intCol("V", 3, 1, 4)), filtered);
        whereScope.release();
    }
}
