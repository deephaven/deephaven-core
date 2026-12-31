//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.List;

import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins what {@code X_} names: a column named {@code X_} first, then the array of column {@code X}, then a query-scope
 * param named {@code X_}.
 */
public class FormulaArraySuffixPrecedenceTest extends FormulaBackendTestBase {

    private static Table xOnly() {
        return TableTools.newTable(intCol("X", 10, 20));
    }

    private static Table xAndSuffix() {
        return TableTools.newTable(intCol("X", 10, 20), intCol("X_", 16, 14));
    }

    @Test
    public void suffixIsTheArrayOfX() {
        assertFormulaAndFilter(xOnly(), "X_[1]", 20, 20);
        assertFormulaAndFilter(xOnly(), "X_.size()", 2L, 2L);
        assertEquals(int[].class, formulaType(xOnly(), "X_ + 1"));
    }

    @Test
    public void columnBeatsTheArray() {
        assertFormulaAndFilter(xAndSuffix(), "X_", 16, 14);
        assertEquals(List.of(0L), filterPositions(xAndSuffix(), "X_ > 15"));
        assertEquals(List.of(0L), wherePositions(xAndSuffix(), "X_ > 15"));
        assertFormulaAndFilter(TableTools.newTable(intCol("X_", 16, 14)), "X_", 16, 14);
    }

    // With an X_ column, the array of X cannot be reached.
    @Test
    public void columnHidesTheArray() {
        assertFormulaAndFilterThrow(xAndSuffix(), "X_[1]", Exception.class, "get(int) in int");
        assertFormulaAndFilterThrow(xAndSuffix(), "X_.size()", Exception.class, "size() in int");
    }

    @Test
    public void arrayBeatsAParam() {
        QueryScope.addParam("X_", 99);
        assertFormulaAndFilter(xOnly(), "X_[1]", 20, 20);
        assertFormulaAndFilter(xAndSuffix(), "X_", 16, 14);
    }
}
