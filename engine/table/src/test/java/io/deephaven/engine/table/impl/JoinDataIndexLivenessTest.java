//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.NaturalJoinType;
import io.deephaven.engine.exceptions.MismatchedJoinKeyException;
import io.deephaven.engine.liveness.LivenessManager;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.select.MatchPairFactory;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A join keeps the refreshing data indexes it selects live while it uses them, even when their other owners release
 * them during the join's initialization, and does not keep them live afterward.
 */
@Category(OutOfBandTest.class)
public class JoinDataIndexLivenessTest extends RefreshingTableTestCase {

    @Test
    public void testNaturalJoinIndexReleasedAfterSelection() {
        final QueryTable left = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                intCol("Key", 0, 1, 0, 1), intCol("L", 0, 1, 2, 3));
        final QueryTable right = TstUtils.testRefreshingTable(i(0, 1).toTracking(),
                intCol("Key", 0, 1), intCol("R", 10, 11));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex leftIndex = createIndexInScope(left, indexScope);

        final Table joined = NaturalJoinHelper.naturalJoin(left, right,
                MatchPairFactory.getExpressions("Key"), MatchPairFactory.getExpressions("R"),
                NaturalJoinType.ERROR_ON_DUPLICATE, releasingAfterSelection(leftIndex, indexScope));

        assertFalse(leftIndex.tableIsCached());
        TstUtils.assertTableEquals(TableTools.newTable(intCol("Key", 0, 1, 0, 1), intCol("L", 0, 1, 2, 3),
                intCol("R", 10, 11, 10, 11)), joined);
    }

    @Test
    public void testAsOfJoinIndexReleasedAfterSelection() {
        final QueryTable left = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                intCol("Key", 0, 1, 0, 1), intCol("Stamp", 1, 1, 3, 3));
        final QueryTable right = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(),
                intCol("Key", 0, 1, 0), intCol("Stamp", 0, 0, 2), intCol("R", 10, 11, 12));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex leftIndex = createIndexInScope(left, indexScope);

        final Table joined = AsOfJoinHelper.asOfJoin(releasingAfterSelection(leftIndex, indexScope), left, right,
                MatchPairFactory.getExpressions("Key", "Stamp"), MatchPairFactory.getExpressions("R"),
                SortingOrder.Ascending, false);

        assertFalse(leftIndex.tableIsCached());
        TstUtils.assertTableEquals(TableTools.newTable(intCol("Key", 0, 1, 0, 1), intCol("Stamp", 1, 1, 3, 3),
                intCol("R", 10, 11, 12, 11)), joined);
    }

    /**
     * A natural join that fails after selecting its data index releases the index, so the index is destroyed when its
     * other owner releases it.
     */
    @Test
    public void testFailedNaturalJoinReleasesIndex() {
        final QueryTable left = TstUtils.testRefreshingTable(i(0, 1).toTracking(),
                intCol("Key", 0, 1), intCol("L", 0, 1));
        final QueryTable right = TstUtils.testRefreshingTable(i(0, 1).toTracking(),
                longCol("Key", 0, 1), intCol("R", 10, 11));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex leftIndex = createIndexInScope(left, indexScope);

        assertThrows(MismatchedJoinKeyException.class, () -> NaturalJoinHelper.naturalJoin(left, right,
                MatchPairFactory.getExpressions("Key"), MatchPairFactory.getExpressions("R"),
                NaturalJoinType.ERROR_ON_DUPLICATE, new JoinControl()));

        indexScope.release();
        assertFalse(leftIndex.tableIsCached());
    }

    private static DataIndex createIndexInScope(final QueryTable source, final LivenessScope scope) {
        try (final SafeCloseable ignored = LivenessScopeStack.open(scope, false)) {
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(source, "Key");
            assertTrue(dataIndex.tableIsCached());
            return dataIndex;
        }
    }

    /**
     * A JoinControl that releases {@code indexScope}, the only other owner of {@code dataIndex}, right after the join
     * selects that index.
     */
    private static JoinControl releasingAfterSelection(final DataIndex dataIndex, final LivenessScope indexScope) {
        return new JoinControl() {
            @Override
            DataIndex dataIndexToUse(final Table table, final ColumnSource<?>[] sources, final LivenessManager owner) {
                final DataIndex selected = super.dataIndexToUse(table, sources, owner);
                if (selected == dataIndex) {
                    indexScope.release();
                }
                return selected;
            }
        };
    }
}
