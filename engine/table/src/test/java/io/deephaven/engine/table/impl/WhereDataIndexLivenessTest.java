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
import static org.junit.Assert.assertTrue;

/**
 * A where keeps the refreshing data indexes it looks up live only during its initialization, so releasing the indexes'
 * other owners releases them while the where result remains live. The lookup finds every index of the source's row set,
 * not only the one the filter uses.
 */
@Category(OutOfBandTest.class)
public class WhereDataIndexLivenessTest extends RefreshingTableTestCase {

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
