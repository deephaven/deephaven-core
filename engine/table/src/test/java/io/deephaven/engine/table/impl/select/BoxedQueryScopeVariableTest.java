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
import java.util.Map;

import static io.deephaven.engine.util.TableTools.byteCol;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.shortCol;
import static io.deephaven.util.QueryConstants.NULL_BYTE;
import static io.deephaven.util.QueryConstants.NULL_CHAR;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_FLOAT;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static io.deephaven.util.QueryConstants.NULL_LONG;
import static io.deephaven.util.QueryConstants.NULL_SHORT;
import static org.junit.Assert.assertEquals;

/**
 * Pins that a formula and a filter treat boxed values the same way: a query-scope variable holding a box is read as its
 * primitive, a null test on a box does not unbox it, and otherwise a boxed method result is unboxed where it meets a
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

        // Each returns its type's Deephaven null value, boxed, for even x.
        public static Byte sentinelByte(final int x) {
            return (x & 1) == 0 ? NULL_BYTE : (byte) x;
        }

        public static Short sentinelShort(final int x) {
            return (x & 1) == 0 ? NULL_SHORT : (short) x;
        }

        public static Character sentinelChar(final int x) {
            return (x & 1) == 0 ? NULL_CHAR : (char) x;
        }

        public static Integer sentinelInt(final int x) {
            return (x & 1) == 0 ? NULL_INT : x;
        }

        public static Long sentinelLong(final int x) {
            return (x & 1) == 0 ? NULL_LONG : (long) x;
        }

        public static Float sentinelFloat(final int x) {
            return (x & 1) == 0 ? NULL_FLOAT : (float) x;
        }

        public static Double sentinelDouble(final int x) {
            return (x & 1) == 0 ? NULL_DOUBLE : (double) x;
        }

        // Each takes only its own type, so a narrower argument must widen to reach it.
        public static short widenShort(final short x) {
            return x;
        }

        public static int widenInt(final int x) {
            return x;
        }

        public static long widenLong(final long x) {
            return x;
        }

        public static float widenFloat(final float x) {
            return x;
        }

        public static double widenDouble(final double x) {
            return x;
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

    // Both return long, so the result shows which overload javac binds, whichever one the parser ranks first.
    public static final class WidenOrBox {
        public static long li(final long x) {
            return 200 + x;
        }

        public static long li(final Integer x) {
            return -x;
        }
    }

    // The same overloads in opposite orders, so a tie the parser breaks by reflection order fails in one of them.
    public static final class Ascending {
        public static String which(final byte x) {
            return "byte";
        }

        public static String which(final short x) {
            return "short";
        }

        public static String which(final char x) {
            return "char";
        }

        public static String which(final int x) {
            return "int";
        }

        public static String which(final long x) {
            return "long";
        }

        public static String which(final float x) {
            return "float";
        }

        public static String which(final double x) {
            return "double";
        }
    }

    public static final class Descending {
        public static String which(final double x) {
            return "double";
        }

        public static String which(final float x) {
            return "float";
        }

        public static String which(final long x) {
            return "long";
        }

        public static String which(final int x) {
            return "int";
        }

        public static String which(final char x) {
            return "char";
        }

        public static String which(final short x) {
            return "short";
        }

        public static String which(final byte x) {
            return "byte";
        }
    }

    // A primitive argument can reach w(double) by widening or its own box's overload by boxing. The return types
    // differ,
    // so a parser that ranks boxing first types the call as String while javac binds w(double), and compilation fails.
    public static final class DoubleFirst {
        public static double w(final double x) {
            return x;
        }

        public static String w(final Byte x) {
            return "Byte";
        }

        public static String w(final Short x) {
            return "Short";
        }

        public static String w(final Character x) {
            return "Character";
        }

        public static String w(final Integer x) {
            return "Integer";
        }

        public static String w(final Long x) {
            return "Long";
        }

        public static String w(final Float x) {
            return "Float";
        }

        public static String w(final Double x) {
            return "Double";
        }
    }

    public static final class DoubleLast {
        public static String w(final Byte x) {
            return "Byte";
        }

        public static String w(final Short x) {
            return "Short";
        }

        public static String w(final Character x) {
            return "Character";
        }

        public static String w(final Integer x) {
            return "Integer";
        }

        public static String w(final Long x) {
            return "Long";
        }

        public static String w(final Float x) {
            return "Float";
        }

        public static String w(final Double x) {
            return "Double";
        }

        public static double w(final double x) {
            return x;
        }
    }

    private static final List<String> NARROWER = List.of("Byte", "Short", "Char", "Int", "Long", "Float");

    /** The types each type widens to (JLS 5.1.2). */
    private static final Map<String, List<String>> WIDER = Map.of(
            "Byte", List.of("Short", "Int", "Long", "Float", "Double"),
            "Short", List.of("Int", "Long", "Float", "Double"),
            "Char", List.of("Int", "Long", "Float", "Double"),
            "Int", List.of("Long", "Float", "Double"),
            "Long", List.of("Float", "Double"),
            "Float", List.of("Double"));

    private static final Map<String, Object> ONE = Map.of(
            "Short", (short) 1, "Int", 1, "Long", 1L, "Float", 1f, "Double", 1d);

    @Before
    public void setUp() {
        savedUseKernelFormulas = DhFormulaColumn.useKernelFormulasProperty;
        DhFormulaColumn.useKernelFormulasProperty = useKernelFormulas;
        ExecutionContext.getContext().getQueryLibrary().importStatic(Lib.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(WidenOrBox.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(Ascending.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(Descending.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(DoubleFirst.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(DoubleLast.class);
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

    /** Row 0 holds 1 in each column; row 1 holds each type's Deephaven null value. {@code I} drives the sentinels. */
    private static Table oneAndNullRow() {
        return TableTools.newTable(intCol("I", 1, 2),
                byteCol("ColByte", (byte) 1, NULL_BYTE), shortCol("ColShort", (short) 1, NULL_SHORT),
                charCol("ColChar", (char) 1, NULL_CHAR), intCol("ColInt", 1, NULL_INT),
                longCol("ColLong", 1, NULL_LONG), floatCol("ColFloat", 1, NULL_FLOAT),
                doubleCol("ColDouble", 1, NULL_DOUBLE));
    }

    /** Query-scope variables {@code oneT} holding 1 and {@code nullT} holding T's Deephaven null value, boxed. */
    private static void addOneAndNullVariables() {
        QueryScope.addParam("oneByte", Byte.valueOf((byte) 1));
        QueryScope.addParam("nullByte", Byte.valueOf(NULL_BYTE));
        QueryScope.addParam("oneShort", Short.valueOf((short) 1));
        QueryScope.addParam("nullShort", Short.valueOf(NULL_SHORT));
        QueryScope.addParam("oneChar", Character.valueOf((char) 1));
        QueryScope.addParam("nullChar", Character.valueOf(NULL_CHAR));
        QueryScope.addParam("oneInt", Integer.valueOf(1));
        QueryScope.addParam("nullInt", Integer.valueOf(NULL_INT));
        QueryScope.addParam("oneLong", Long.valueOf(1));
        QueryScope.addParam("nullLong", Long.valueOf(NULL_LONG));
        QueryScope.addParam("oneFloat", Float.valueOf(1));
        QueryScope.addParam("nullFloat", Float.valueOf(NULL_FLOAT));
        QueryScope.addParam("oneDouble", Double.valueOf(1));
        QueryScope.addParam("nullDouble", Double.valueOf(NULL_DOUBLE));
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

    // A box holding its type's Deephaven null value counts as null.
    @Test
    public void boxHoldingNullValueIsNull() {
        final Table source = withNullRow();
        final List<String> mismatches = new ArrayList<>();
        for (final String type : List.of("Byte", "Short", "Char", "Int", "Long", "Float", "Double")) {
            final String box = "sentinel" + type + "(I)";
            checkFormulaAndWhere(mismatches, source, box + " == null", false, true);
            checkFormulaAndWhere(mismatches, source, box + " != null", true, false);
            checkFormulaAndWhere(mismatches, source, "isNull(" + box + ")", false, true);
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A column or query-scope variable passed to a wider parameter widens, its null value becoming the wider type's.
    @Test
    public void primitiveWidensToEachWiderParameter() {
        addOneAndNullVariables();
        final Table source = oneAndNullRow();
        final List<String> mismatches = new ArrayList<>();
        for (final String type : NARROWER) {
            for (final String wider : WIDER.get(type)) {
                final Object one = ONE.get(wider);
                checkFormulaAndWhereNullable(mismatches, source, "widen" + wider + "(Col" + type + ")", one, null);
                checkFormulaAndWhereNullable(mismatches, source, "widen" + wider + "(one" + type + ")", one, one);
                checkFormulaAndWhereNullable(mismatches, source, "widen" + wider + "(null" + type + ")", null, null);
            }
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A boxed result passed to a wider parameter widens the same way.
    @Test
    public void boxWidensToEachWiderParameter() {
        final Table source = oneAndNullRow();
        final List<String> mismatches = new ArrayList<>();
        for (final String type : NARROWER) {
            for (final String wider : WIDER.get(type)) {
                checkFormulaAndWhereNullable(mismatches, source, "widen" + wider + "(sentinel" + type + "(I))",
                        ONE.get(wider), null);
            }
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A column, query-scope variable or boxed result of each type binds the overload for its own type.
    @Test
    public void eachTypeBindsItsOwnOverload() {
        addOneAndNullVariables();
        final Table source = oneAndNullRow();
        final List<String> mismatches = new ArrayList<>();
        for (final String type : List.of("Byte", "Short", "Char", "Int", "Long", "Float", "Double")) {
            final String name = type.equals("Int") ? "int" : type.toLowerCase();
            for (final String overloads : List.of("Ascending", "Descending")) {
                for (final String arg : List.of("Col" + type, "one" + type, "sentinel" + type + "(I)")) {
                    final String expr = overloads + ".which(" + arg + ")";
                    check(mismatches, "formula " + expr, List.of(name, name), () -> formulaValues(source, expr));
                    final String filter = expr + ".equals(`" + name + "`)";
                    check(mismatches, "where " + filter, List.of(0L, 1L), () -> wherePositions(source, filter));
                }
            }
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A primitive binds a widening overload before a boxing one, as in Java, whichever is declared first.
    @Test
    public void primitiveWidensBeforeBoxing() {
        addOneAndNullVariables();
        final Table source = oneAndNullRow();
        final List<String> mismatches = new ArrayList<>();
        for (final String type : List.of("Byte", "Short", "Char", "Int", "Long", "Float", "Double")) {
            for (final String overloads : List.of("DoubleFirst", "DoubleLast")) {
                final String w = overloads + ".w(";
                checkFormulaAndWhereNullable(mismatches, source, w + "Col" + type + ")", 1d, null);
                checkFormulaAndWhereNullable(mismatches, source, w + "one" + type + ")", 1d, 1d);
                checkFormulaAndWhereNullable(mismatches, source, w + "null" + type + ")", null, null);
            }
        }
        assertEquals("", String.join("\n", mismatches));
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
        check(mismatches, "formula WidenOrBox.li(bi)", List.of(201L, 201L),
                () -> formulaValues(source, "WidenOrBox.li(bi)"));
        check(mismatches, "where WidenOrBox.li(bi) == 201", List.of(0L, 1L),
                () -> wherePositions(source, "WidenOrBox.li(bi) == 201"));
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

    /**
     * {@code expr} gives {@code row0} and {@code row1} as a formula; {@code where(isNull(expr))} keeps the null rows.
     */
    private static void checkFormulaAndWhereNullable(final List<String> mismatches, final Table source,
            final String expr, final Object row0, final Object row1) {
        final List<Long> nullRows = new ArrayList<>();
        if (row0 == null) {
            nullRows.add(0L);
        }
        if (row1 == null) {
            nullRows.add(1L);
        }
        check(mismatches, "formula " + expr, Arrays.asList(row0, row1), () -> formulaValues(source, expr));
        final String filter = "isNull(" + expr + ")";
        check(mismatches, "where " + filter, nullRows, () -> wherePositions(source, filter));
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
