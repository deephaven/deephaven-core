//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * A sort keeps the refreshing data index it uses live only during its initialization, so releasing the index's other
 * owners releases the index while the sort result remains live.
 */
@Category(OutOfBandTest.class)
public class SortDataIndexLivenessTest extends RefreshingTableTestCase {

    @Test
    public void testSortDoesNotRetainIndex() {
        final QueryTable source = createSource();
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex dataIndex = createIndexInScope(source, indexScope);

        final LivenessScope sortScope = new LivenessScope();
        final Table sorted;
        try (final SafeCloseable ignored = LivenessScopeStack.open(sortScope, false)) {
            sorted = source.sort("Key");
        }

        indexScope.release();
        assertFalse(dataIndex.tableIsCached());
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(8), intCol("Key", 0), intCol("V", 8));
            source.notifyListeners(i(8), i(), i());
        });
        TstUtils.assertTableEquals(TableTools.newTable(intCol("Key", 0, 0, 0, 0, 0, 1, 1, 1, 1),
                intCol("V", 7, 5, 3, 1, 8, 6, 4, 2, 0)), sorted);
        sortScope.release();
    }

    @Test
    public void testMemoizedSortDoesNotRetainIndex() {
        final boolean memoizeResults = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = createSource();
            final LivenessScope indexScope = new LivenessScope();
            final DataIndex dataIndex = createIndexInScope(source, indexScope);

            final LivenessScope sortScope = new LivenessScope();
            try (final SafeCloseable ignored = LivenessScopeStack.open(sortScope, false)) {
                assertSame(source.sort("Key"), source.sort("Key"));
            }

            indexScope.release();
            assertFalse(dataIndex.tableIsCached());
            assertFalse(DataIndexer.hasDataIndex(source, "Key"));
            sortScope.release();
        } finally {
            QueryTable.setMemoizeResults(memoizeResults);
        }
    }

    /**
     * A refreshing table whose index on {@code Key} has groups large enough for a sort to use.
     */
    private static QueryTable createSource() {
        return TstUtils.testRefreshingTable(i(0, 1, 2, 3, 4, 5, 6, 7).toTracking(),
                intCol("Key", 0, 1, 0, 1, 0, 1, 0, 1), intCol("V", 7, 6, 5, 4, 3, 2, 1, 0));
    }

    private static DataIndex createIndexInScope(final QueryTable source, final LivenessScope scope) {
        try (final SafeCloseable ignored = LivenessScopeStack.open(scope, false)) {
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(source, "Key");
            assertTrue(dataIndex.tableIsCached());
            return dataIndex;
        }
    }
}
