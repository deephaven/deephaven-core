//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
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

        public static int sumv(final int... xs) {
            int sum = 0;
            for (final int x : xs) {
                sum += x;
            }
            return sum;
        }

        // one primitive and one box overload per type; a primitive argument binds the first, a box the second
        public static String kb(final byte x) {
            return "byte";
        }

        public static String kb(final Byte x) {
            return "Byte";
        }

        public static String ks(final short x) {
            return "short";
        }

        public static String ks(final Short x) {
            return "Short";
        }

        public static String kc(final char x) {
            return "char";
        }

        public static String kc(final Character x) {
            return "Character";
        }

        public static String ki(final int x) {
            return "int";
        }

        public static String ki(final Integer x) {
            return "Integer";
        }

        public static String kl(final long x) {
            return "long";
        }

        public static String kl(final Long x) {
            return "Long";
        }

        public static String kf(final float x) {
            return "float";
        }

        public static String kf(final Float x) {
            return "Float";
        }

        public static String kd(final double x) {
            return "double";
        }

        public static String kd(final Double x) {
            return "Double";
        }

        public static String kz(final boolean x) {
            return "boolean";
        }

        public static String kz(final Boolean x) {
            return "Boolean";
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

    // (e) in DH-24757, with the variable in parentheses
    @Test
    public void methodOnParenthesizedVariable() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "formula (bi).toString()", List.of("1", "1"),
                () -> formulaValues(source, "(bi).toString()"));
        check(mismatches, "where (bi).toString().equals(`1`)", List.of(0L, 1L),
                () -> wherePositions(source, "(bi).toString().equals(`1`)"));
        assertEquals("", String.join("\n", mismatches));
    }

    // (e) in DH-24757, with a column named like the variable's box type
    @Test
    public void methodOnVariableWhoseBoxNameIsAColumn() {
        QueryScope.addParam("bl", Long.valueOf(5L));
        final Table source = TableTools.newTable(doubleCol("Long", 1.5, 2.5));
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "formula bl.toString()", List.of("5", "5"), () -> formulaValues(source, "bl.toString()"));
        check(mismatches, "where bl.toString().equals(`5`)", List.of(0L, 1L),
                () -> wherePositions(source, "bl.toString().equals(`5`)"));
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

    // (d) in DH-24757, with only one side null
    @Test
    public void differentBoxesComparedThrowWhenOneSideIsNull() {
        final String expr = "maybeLong(L) >= maybeDouble(D)";
        final Table leftNull = TableTools.newTable(longCol("L", 2), doubleCol("D", 1.5));
        final Table rightNull = TableTools.newTable(longCol("L", 1), doubleCol("D", -2.5));
        final List<String> mismatches = new ArrayList<>();
        checkThrows(mismatches, "formula, left null: " + expr, NullPointerException.class,
                () -> formulaValues(leftNull, expr));
        checkThrows(mismatches, "where, left null: " + expr, NullPointerException.class,
                () -> wherePositions(leftNull, expr));
        checkThrows(mismatches, "formula, right null: " + expr, NullPointerException.class,
                () -> formulaValues(rightNull, expr));
        checkThrows(mismatches, "where, right null: " + expr, NullPointerException.class,
                () -> wherePositions(rightNull, expr));
        assertEquals("", String.join("\n", mismatches));
    }

    // Step 3 in DH-24757 for a varargs element
    @Test
    public void characterResultWidensAsVarargsElement() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        checkFormulaAndWhereValue(mismatches, source, "sumv(maybeChar('q'))", 113);
        checkFormulaAndWhereValue(mismatches, source, "sumv(1, maybeChar('q'))", 114);
        assertEquals("", String.join("\n", mismatches));
    }

    // A variable of each box type is declared by its primitive, so it binds the primitive overload in both paths.
    @Test
    public void variableOfEachBoxTypeBindsPrimitiveOverload() {
        QueryScope.addParam("bb", Byte.valueOf((byte) 5));
        QueryScope.addParam("bs", Short.valueOf((short) 5));
        QueryScope.addParam("bl", Long.valueOf(5L));
        QueryScope.addParam("bf", Float.valueOf(1.5f));
        QueryScope.addParam("bd", Double.valueOf(1.5));
        QueryScope.addParam("bz", Boolean.TRUE);
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        final String[][] cases = {{"kb(bb)", "byte"}, {"ks(bs)", "short"}, {"kc(bc)", "char"}, {"ki(bi)", "int"},
                {"kl(bl)", "long"}, {"kf(bf)", "float"}, {"kd(bd)", "double"}, {"kz(bz)", "boolean"}};
        for (final String[] c : cases) {
            check(mismatches, "formula " + c[0], List.of(c[1], c[1]), () -> formulaValues(source, c[0]));
            final String predicate = c[0] + ".equals(`" + c[1] + "`)";
            check(mismatches, "where " + predicate, List.of(0L, 1L), () -> wherePositions(source, predicate));
        }
        assertEquals("", String.join("\n", mismatches));
    }

    @Test
    public void variablesOfEachBoxTypeAgree() {
        QueryScope.addParam("bb", Byte.valueOf((byte) 5));
        QueryScope.addParam("bs", Short.valueOf((short) 5));
        QueryScope.addParam("bl", Long.valueOf(5L));
        QueryScope.addParam("bf", Float.valueOf(1.5f));
        QueryScope.addParam("bd", Double.valueOf(1.5));
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "type of bb", byte.class, () -> formulaType(source, "bb"));
        check(mismatches, "type of bs", short.class, () -> formulaType(source, "bs"));
        check(mismatches, "type of bl", long.class, () -> formulaType(source, "bl"));
        check(mismatches, "type of bf", float.class, () -> formulaType(source, "bf"));
        check(mismatches, "type of bd", double.class, () -> formulaType(source, "bd"));
        checkFormulaAndWhereValue(mismatches, source, "bb + 1", 6);
        checkFormulaAndWhereValue(mismatches, source, "bs + 1", 6);
        checkFormulaAndWhereValue(mismatches, source, "bl + 1", 6L);
        checkFormulaAndWhereValue(mismatches, source, "bf + 1", 2.5f);
        checkFormulaAndWhereValue(mismatches, source, "bd + 1", 2.5);
        assertEquals("", String.join("\n", mismatches));
    }

    // A column wins over a query-scope variable of the same name, and a primitive column is not re-boxed.
    @Test
    public void columnShadowsVariable() {
        final Table source = TableTools.newTable(intCol("bi", 5, 6));
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "formula bi + 1", List.of(6, 7), () -> formulaValues(source, "bi + 1"));
        check(mismatches, "where bi + 1 == 6", List.of(0L), () -> wherePositions(source, "bi + 1 == 6"));
        checkThrows(mismatches, "formula bi.toString()", QueryLanguageParser.QueryLanguageParseException.class,
                () -> formulaValues(source, "bi.toString()"));
        checkThrows(mismatches, "where bi.toString().equals(`5`)",
                QueryLanguageParser.QueryLanguageParseException.class,
                () -> wherePositions(source, "bi.toString().equals(`5`)"));
        assertEquals("", String.join("\n", mismatches));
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
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "type of bi", int.class, () -> formulaType(source, "bi"));
        check(mismatches, "type of bc", char.class, () -> formulaType(source, "bc"));
        checkFormulaAndWhereValue(mismatches, source, "bi + 1", 2);
        assertEquals("", String.join("\n", mismatches));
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

    /** {@code expr} is {@code expected} on every row as a formula, and {@code where((expr) == expected)} keeps all. */
    private static void checkFormulaAndWhereValue(final List<String> mismatches, final Table source, final String expr,
            final Object expected) {
        final List<Object> values = new ArrayList<>();
        final List<Long> all = new ArrayList<>();
        for (long i = 0; i < source.size(); i++) {
            values.add(expected);
            all.add(i);
        }
        check(mismatches, "formula " + expr, values, () -> formulaValues(source, expr));
        final String predicate = "(" + expr + ") == " + expected;
        check(mismatches, "where " + predicate, all, () -> wherePositions(source, predicate));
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
