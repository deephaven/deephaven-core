//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Pins that {@code k} is the row key and {@code ii} the row position, in formulas and filters, on a table whose keys
 * are not contiguous.
 */
public class FormulaRowKeyTest extends FormulaBackendTestBase {

    // Keys 0, 2, 4 at positions 0, 1, 2.
    private static Table sparse() {
        return TableTools.emptyTable(6).update("X = i").where("X % 2 == 0");
    }

    @Test
    public void keysAreNotPositions() {
        final List<Long> keys = new ArrayList<>();
        sparse().getRowSet().forAllRowKeys(keys::add);
        assertEquals(List.of(0L, 2L, 4L), keys);
        assertFormulaAndFilter(sparse(), "k", 0L, 2L, 4L);
        assertFormulaAndFilter(sparse(), "ii", 0L, 1L, 2L);
        assertFormulaAndFilter(sparse(), "k * 10 + X", 0L, 22L, 44L);
        assertFormulaAndFilter(sparse(), "k - ii", 0L, 1L, 2L);
    }

    @Test
    public void filtersSeeKeys() {
        assertFormulaAndFilter(sparse(), "k == 2", false, true, false);
        assertFormulaAndFilter(sparse(), "k > ii", false, true, true);
        assertEquals(List.of(2L), wherePositions(sparse(), "k == 4"));
    }
}
