//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static io.deephaven.engine.util.TableTools.booleanCol;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins how formulas and filters treat null boxes and null {@code Boolean}s today; every backend must match.
 */
public class FormulaNullHandlingTest extends FormulaBackendTestBase {

    public static class Box {
        public static Integer maybe(final int a) {
            return a == 2 ? null : a;
        }

        public static int prim(final int a) {
            return a;
        }

        public static String describe(final Object o) {
            return String.valueOf(o);
        }
    }

    @Before
    public void importBox() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Box.class);
    }

    private static Table booleans() {
        return TableTools.newTable(booleanCol("B", true, false, null), intCol("A", 1, 1, 1));
    }

    // A null box returned by a user method into a primitive parameter NPEs, naming the method.
    @Test
    public void nullBoxFromMethodIntoPrimitiveThrows() {
        final Table source = TableTools.newTable(intCol("A", 1, 2, 3));
        assertFormulaAndFilterThrow(source, "Box.prim(Box.maybe(A))", NullPointerException.class, "Box.maybe(int)");
    }

    // A column declared Integer is stored as int, so its nulls are the null sentinel and nothing unboxes.
    @Test
    public void integerColumnWithNullsDoesNotThrow() {
        final Table source = TableTools.newTable(col("I", 0, null, 2));
        assertEquals(int.class, source.getDefinition().getColumn("I").getDataType());
        assertFormulaAndFilter(source, "Box.prim(I)", 0, null, 2);
    }

    // A null query-scope param is typed Object, so it passes to an Object parameter and compares with null.
    @Test
    public void nullParamIsObject() {
        QueryScope.addParam("p", null);
        final Table source = TableTools.emptyTable(2);
        assertFormulaAndFilter(source, "Box.describe(p)", "null", "null");
        assertFormulaAndFilter(source, "p == null", true, true);
    }

    @Test
    public void shortCircuitAndUnboxOnNullBooleanThrow() {
        for (final String expr : List.of("B && true", "B || false", "true && B", "false || B", "B ? 1 : 0")) {
            assertFormulaAndFilterThrow(booleans(), expr, NullPointerException.class);
        }
    }

    @Test
    public void shortCircuitSkipsNullBoolean() {
        assertFormulaAndFilter(booleans(), "false && B", false, false, false);
        assertFormulaAndFilter(booleans(), "true || B", true, true, true);
        assertFormulaAndFilter(booleans(), "B != null && B", true, false, false);
    }

    @Test
    public void nonShortCircuitOperatorsPreserveNull() {
        assertFormulaAndFilter(booleans(), "B & true", true, false, null);
        assertFormulaAndFilter(booleans(), "B | false", true, false, null);
        assertFormulaAndFilter(booleans(), "B ^ true", false, true, null);
        assertFormulaAndFilter(booleans(), "!B", false, true, null);
    }

    @Test
    public void equalityWithNullBooleanIsFalse() {
        assertFormulaAndFilter(booleans(), "B == true", true, false, false);
        assertEquals(List.of(0L), filterPositions(booleans(), "B = true"));
    }

    // A null Boolean reaching the filter's final result NPEs, even through the null-preserving operators.
    @Test
    public void nullFilterResultThrows() {
        for (final String predicate : List.of("B", "!B", "B & true", "B | false", "B ^ true", "B & A > 0")) {
            assertCause("filter " + predicate, filterFailure(booleans(), predicate), NullPointerException.class, "");
        }
    }
}
