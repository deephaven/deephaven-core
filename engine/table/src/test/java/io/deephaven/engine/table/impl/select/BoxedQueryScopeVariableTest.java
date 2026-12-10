//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins that a formula and a filter treat boxed values the same way: a query-scope variable holding a box is read as its
 * primitive, a null test on a box is a reference test, and otherwise a boxed method result is unboxed where it meets a
 * primitive operator, throwing on a null box.
 */
@RunWith(Parameterized.class)
public class BoxedQueryScopeVariableTest {

    @Parameterized.Parameters(name = "useKernelFormulas={0}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] {false}, new Object[] {true});
    }

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    @Parameterized.Parameter
    public boolean useKernelFormulas;

    private boolean savedUseKernelFormulas;

    public static final class Lib {
        /** Null for even {@code x}. */
        public static Integer maybeInt(final int x) {
            return (x & 1) == 0 ? null : x;
        }

        /** Null for even {@code x}. */
        public static Long maybeLong(final long x) {
            return (x & 1) == 0 ? null : x;
        }

        /** Null for negative {@code x}. */
        public static Double maybeDouble(final double x) {
            return x < 0 ? null : x;
        }

        /** Null below {@code 'b'}. */
        public static Character maybeChar(final char c) {
            return c < 'b' ? null : c;
        }
    }

    // The parser ranks li(long) and li(Integer) as a tie for an int argument and takes the first one reflection lists.
    public static final class LongFirst {
        public static long li(final long x) {
            return 200 + x;
        }

        public static String li(final Integer x) {
            return "Integer:" + x;
        }
    }

    @Before
    public void setUp() {
        savedUseKernelFormulas = DhFormulaColumn.useKernelFormulasProperty;
        DhFormulaColumn.useKernelFormulasProperty = useKernelFormulas;
        ExecutionContext.getContext().getQueryLibrary().importStatic(Lib.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(LongFirst.class);
        QueryScope.addParam("bc", Character.valueOf('q'));
        QueryScope.addParam("bi", Integer.valueOf(1));
        QueryScope.addParam("nv", null);
    }

    @After
    public void tearDown() {
        DhFormulaColumn.useKernelFormulasProperty = savedUseKernelFormulas;
    }

    /** Row 0 has non-null boxes; row 1 has null boxes. */
    private static Table withNullRow() {
        return TableTools.newTable(intCol("I", 1, 2), longCol("L", 1, 2), doubleCol("D", 1.5, -2.5));
    }

    /** No null boxes. */
    private static Table withoutNullRow() {
        return TableTools.newTable(intCol("I", 1, 3), longCol("L", 1, 3), doubleCol("D", 1.5, 0.25));
    }

    // (a) in DH-24757
    @Test
    public void boxEqualsNullIsTrueOnNullBox() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        checkFormulaAndWhere(mismatches, source, "maybeInt(I) == null", false, true);
        checkFormulaAndWhere(mismatches, source, "null == maybeInt(I)", false, true);
        checkFormulaAndWhere(mismatches, source, "maybeInt(I) != null", true, false);
        assertEquals("", String.join("\n", mismatches));
    }

    // isNull called directly, as the parser rewrites (a)
    @Test
    public void isNullOfBoxIsTrueOnNullBox() {
        assertFormulaAndWhere(withNullRow(), "isNull(maybeInt(I))", false, true);
    }

    // (b) in DH-24757
    @Test
    public void boxComparedToPrimitiveThrowsOnNullBox() {
        assertFormulaAndWhereThrow(withNullRow(), "maybeInt(I) > 0", NullPointerException.class);
    }

    // (b) in DH-24757, rows without a null box
    @Test
    public void boxComparedToPrimitiveAgreesWithoutNulls() {
        assertFormulaAndWhere(withoutNullRow(), "maybeInt(I) > 0", true, true);
    }

    // (c) in DH-24757
    @Test
    public void characterVariableWidensToInt() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "type of Math.max(bc, 1)", int.class, () -> formulaType(source, "Math.max(bc, 1)"));
        check(mismatches, "formula Math.max(bc, 1)", List.of(113, 113),
                () -> formulaValues(source, "Math.max(bc, 1)"));
        check(mismatches, "where Math.max(bc, 1) == 113", List.of(0L, 1L),
                () -> wherePositions(source, "Math.max(bc, 1) == 113"));
        assertEquals("", String.join("\n", mismatches));
    }

    // (c) in DH-24757, for a method result
    @Test
    public void characterResultWidensToInt() {
        final Table source = withNullRow();
        final String expr = "Math.max(maybeChar('q'), 1)";
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "formula " + expr, List.of(113, 113), () -> formulaValues(source, expr));
        check(mismatches, "where " + expr + " == 113", List.of(0L, 1L),
                () -> wherePositions(source, expr + " == 113"));
        assertEquals("", String.join("\n", mismatches));
    }

    // (e) in DH-24757
    @Test
    public void methodOnBoxedVariable() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "formula bi.toString()", List.of("1", "1"), () -> formulaValues(source, "bi.toString()"));
        check(mismatches, "where bi.toString().equals(`1`)", List.of(0L, 1L),
                () -> wherePositions(source, "bi.toString().equals(`1`)"));
        assertEquals("", String.join("\n", mismatches));
    }

    // (d) in DH-24757
    @Test
    public void differentBoxesComparedThrowOnNullBox() {
        assertFormulaAndWhereThrow(withNullRow(), "maybeLong(L) >= maybeDouble(D)", NullPointerException.class);
    }

    // (d) in DH-24757, rows without a null box
    @Test
    public void differentBoxesComparedAgreeWithoutNulls() {
        assertFormulaAndWhere(withoutNullRow(), "maybeLong(L) >= maybeDouble(D)", false, true);
    }

    // The behavior change in DH-24757: as an int, bi binds li(long) in formulas as it already does in filters.
    @Test
    public void boxedVariableBindsPrimitiveOverload() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "type of LongFirst.li(bi)", long.class, () -> formulaType(source, "LongFirst.li(bi)"));
        check(mismatches, "formula LongFirst.li(bi)", List.of(201L, 201L),
                () -> formulaValues(source, "LongFirst.li(bi)"));
        check(mismatches, "where Objects.equals(LongFirst.li(bi), 201L)", List.of(0L, 1L),
                () -> wherePositions(source, "java.util.Objects.equals(LongFirst.li(bi), 201L)"));
        assertEquals("", String.join("\n", mismatches));
    }

    // Formulas already give these primitive column types; the fix keeps them.
    @Test
    public void boxedVariableIsPrimitive() {
        final Table source = withNullRow();
        assertEquals("type of bi", int.class, formulaType(source, "bi"));
        assertEquals("type of bc", char.class, formulaType(source, "bc"));
        assertEquals("formula bi + 1", List.of(2, 2), formulaValues(source, "bi + 1"));
        assertEquals("where bi + 1 == 2", List.of(0L, 1L), wherePositions(source, "bi + 1 == 2"));
    }

    @Test
    public void nullVariableStaysObject() {
        final Table source = withNullRow();
        assertEquals("type of nv", Object.class, formulaType(source, "nv"));
        assertFormulaAndWhere(source, "nv == null", true, true);
    }

    private static Class<?> formulaType(final Table source, final String expr) {
        return source.update("R = " + expr).getDefinition().getColumn("R").getDataType();
    }

    private static List<Object> formulaValues(final Table source, final String expr) {
        final Table result = source.update("R = " + expr);
        final ColumnSource<?> column = result.getColumnSource("R");
        final List<Object> values = new ArrayList<>();
        result.getRowSet().forAllRowKeys(k -> values.add(column.get(k)));
        return values;
    }

    private static List<Long> wherePositions(final Table source, final String filter) {
        final Table kept = source.update("Pos = ii").where(filter);
        final ColumnSource<?> pos = kept.getColumnSource("Pos");
        final List<Long> positions = new ArrayList<>();
        kept.getRowSet().forAllRowKeys(k -> positions.add(pos.getLong(k)));
        return positions;
    }

    /** {@code expr} gives {@code expected} as a formula, and {@code where(expr)} keeps the rows where it is true. */
    private static void assertFormulaAndWhere(final Table source, final String expr, final Boolean... expected) {
        final List<String> mismatches = new ArrayList<>();
        checkFormulaAndWhere(mismatches, source, expr, expected);
        assertEquals("", String.join("\n", mismatches));
    }

    private static void checkFormulaAndWhere(final List<String> mismatches, final Table source, final String expr,
            final Boolean... expected) {
        final List<Long> kept = new ArrayList<>();
        for (int i = 0; i < expected.length; i++) {
            if (expected[i]) {
                kept.add((long) i);
            }
        }
        check(mismatches, "formula " + expr, Arrays.asList(expected), () -> formulaValues(source, expr));
        check(mismatches, "where " + expr, kept, () -> wherePositions(source, expr));
    }

    /** {@code expr} throws with {@code causeType} in its cause chain, both as a formula and in {@code where}. */
    private static void assertFormulaAndWhereThrow(final Table source, final String expr,
            final Class<? extends Throwable> causeType) {
        final List<String> mismatches = new ArrayList<>();
        checkThrows(mismatches, "formula " + expr, causeType, () -> formulaValues(source, expr));
        checkThrows(mismatches, "where " + expr, causeType, () -> wherePositions(source, expr));
        assertEquals("", String.join("\n", mismatches));
    }

    private interface Action {
        Object run();
    }

    private static void check(final List<String> mismatches, final String what, final Object expected,
            final Action action) {
        try {
            final Object actual = action.run();
            if (!expected.equals(actual)) {
                mismatches.add(what + ": expected " + expected + " but was " + actual);
            }
        } catch (final RuntimeException e) {
            mismatches.add(what + ": expected " + expected + " but threw " + describe(e));
        }
    }

    private static void checkThrows(final List<String> mismatches, final String what,
            final Class<? extends Throwable> causeType, final Action action) {
        final Object result;
        try {
            result = action.run();
        } catch (final RuntimeException e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (causeType.isInstance(t)) {
                    return;
                }
            }
            mismatches.add(what + ": expected " + causeType.getSimpleName() + " but threw " + describe(e));
            return;
        }
        mismatches.add(what + ": expected " + causeType.getSimpleName() + " but gave " + result);
    }

    /** The innermost cause's type and message, which is where the compiler and the row failures put the reason. */
    private static String describe(final Throwable e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
