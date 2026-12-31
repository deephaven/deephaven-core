//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.stringCol;

/**
 * Pins that switch expressions, {@code yield} and {@code instanceof} are rejected in formulas and filters. Today the
 * rejection comes from JavaParser's default language level, so a JavaParser upgrade that raises it fails these.
 */
public class FormulaUnsupportedSyntaxTest extends FormulaBackendTestBase {

    private static Table source() {
        return TableTools.newTable(intCol("X", 1, 2), stringCol("S", "a", "b"));
    }

    @Test
    public void switchExpressionsRejected() {
        assertFormulaAndFilterThrow(source(), "switch (X) { case 1 -> 10; default -> 20; }", Exception.class,
                "language level");
        assertFormulaAndFilterThrow(source(), "switch ((Object) S) { case String s -> 10; default -> 20; }",
                Exception.class, "language level");
        assertFormulaAndFilterThrow(source(), "switch (X) { case 1: yield 10; default: yield 20; }", Exception.class,
                "unexpected token: \"yield\"");
    }

    @Test
    public void instanceofRejected() {
        assertFormulaAndFilterThrow(source(), "((Object) S) instanceof String s ? 1 : 2", Exception.class,
                "language level");
        assertFormulaAndFilterThrow(source(), "((Object) S) instanceof String ? 1 : 2", Exception.class,
                "not supported");
    }
}
