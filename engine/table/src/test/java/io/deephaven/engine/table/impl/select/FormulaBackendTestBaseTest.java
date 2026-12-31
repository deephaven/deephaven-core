//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertThrows;

public class FormulaBackendTestBaseTest extends FormulaBackendTestBase {

    private static Table source() {
        return TableTools.newTable(intCol("X", 1, NULL_INT, 3));
    }

    @Test
    public void valuesAgree() {
        assertFormulaAndFilter(source(), "X * 2", 2, null, 6);
        assertFormulaAndFilter(source(), "X / 2", 0.5, null, 1.5);
        assertFormulaAndFilter(source(), "X > 1", false, false, true);
    }

    @Test
    public void wrongValuesFail() {
        assertThrows(AssertionError.class, () -> assertFormulaAndFilter(source(), "X * 2", 2, null, 7));
    }

    @Test
    public void throwsInBoth() {
        assertFormulaAndFilterThrow(source(), "Integer.parseInt(`x` + X)", NumberFormatException.class);
    }

    @Test
    public void notThrowingFails() {
        assertThrows(AssertionError.class,
                () -> assertFormulaAndFilterThrow(source(), "X * 2", NumberFormatException.class));
    }
}
