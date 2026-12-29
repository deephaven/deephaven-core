//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertEquals;

/**
 * Pins the operator semantics of the language (the QLFU operator methods): division, nulls, overflow onto the null
 * sentinel, NaN comparisons. Each case runs with its operands as literals, columns and query-scope params, as a
 * formula, as a {@link ConditionFilter}, and for booleans through {@code where}. Also pins literal promotion and
 * unsigned hex, and asserts the {@code Long.MIN_VALUE} literal rejection the parser does not do yet.
 */
public class FormulaOperatorSemanticsTest extends FormulaBackendTestBase {

    private static final Pattern OPERAND = Pattern.compile("\\$(7L|2L|NAN|ND|NI|MAX|7|2|0)");
    private static final Map<String, String> LITERAL = Map.of("7L", "7L", "2L", "2L", "NAN", "Double.NaN",
            "ND", "NULL_DOUBLE", "NI", "NULL_INT", "MAX", "Integer.MAX_VALUE", "7", "7", "2", "2", "0", "0");
    private static final Map<String, String> COLUMN = Map.of("7L", "AL", "2L", "BL", "NAN", "D", "ND", "ND", "NI",
            "N", "MAX", "M", "7", "A", "2", "B", "0", "Z");

    @Before
    public void params() {
        QueryScope.addParam("a", 7);
        QueryScope.addParam("b", 2);
        QueryScope.addParam("z", 0);
        QueryScope.addParam("n", NULL_INT);
        QueryScope.addParam("m", Integer.MAX_VALUE);
        QueryScope.addParam("al", 7L);
        QueryScope.addParam("bl", 2L);
        QueryScope.addParam("d", Double.NaN);
        QueryScope.addParam("nd", NULL_DOUBLE);
    }

    private static Table source() {
        return TableTools.newTable(intCol("A", 7), intCol("B", 2), intCol("Z", 0), intCol("N", NULL_INT),
                intCol("M", Integer.MAX_VALUE), longCol("AL", 7L), longCol("BL", 2L), doubleCol("D", Double.NaN),
                doubleCol("ND", NULL_DOUBLE));
    }

    /** {@code template} with its {@code $} operands as literals, then columns, then params. */
    private static List<String> forms(final String template) {
        final List<String> result = new ArrayList<>();
        result.add(substitute(template, LITERAL::get));
        result.add(substitute(template, COLUMN::get));
        result.add(substitute(template, k -> COLUMN.get(k).toLowerCase()));
        return result;
    }

    private static String substitute(final String template, final java.util.function.Function<String, String> f) {
        final Matcher m = OPERAND.matcher(template);
        final StringBuilder sb = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(sb, f.apply(m.group(1)));
        }
        return m.appendTail(sb).toString();
    }

    private static void assertCase(final String template, final Class<?> type, final Object expected) {
        assertForms(forms(template), type, expected);
    }

    private static void assertForms(final List<String> exprs, final Class<?> type, final Object expected) {
        for (final String expr : exprs) {
            assertEquals("type of " + expr, type, formulaType(source(), expr));
            assertFormulaAndFilter(source(), expr, expected);
            if (expected instanceof Boolean) {
                final List<Long> kept = (Boolean) expected ? List.of(0L) : List.of();
                assertEquals("where " + expr, kept, wherePositions(source(), expr));
            }
        }
    }

    @Test
    public void division() {
        assertCase("$7 / $2", double.class, 3.5);
        assertCase("$7L / $2L", double.class, 3.5);
        assertCase("$7 / $0", double.class, Double.POSITIVE_INFINITY);
        assertCase("$7 % $2", int.class, 1);
    }

    @Test
    public void nullComparisons() {
        assertCase("$NI < 5", Boolean.class, true);
        assertCase("$NI > 5", Boolean.class, false);
        assertCase("$NI == $NI", Boolean.class, true);
        assertCase("$ND < 5.0", Boolean.class, true);
    }

    // Unary minus on a param is in unaryMinusOnBoxedOperand.
    @Test
    public void nullArithmetic() {
        assertCase("$NI + 1", int.class, null);
        assertForms(forms("-$NI").subList(0, 2), int.class, null);
    }

    // Unary minus takes a boxed operand as its primitive, and a null box reads as null.
    @Test
    public void unaryMinusOnBoxedOperand() {
        assertForms(List.of("-a", "-(a)", "-(Integer) 7"), int.class, -7);
        assertForms(List.of("-n"), int.class, null);
        assertForms(List.of("-al"), long.class, -7L);
    }

    // Overflow wraps; landing on NULL_INT reads as null.
    @Test
    public void overflow() {
        assertCase("$MAX + 1", int.class, null);
        assertCase("$MAX * 2", int.class, -2);
    }

    // NaN compares false with anything, null included.
    @Test
    public void nanComparisons() {
        assertCase("$NAN == $NAN", Boolean.class, false);
        assertCase("$NAN != $NAN", Boolean.class, true);
        for (final String op : List.of("<", ">")) {
            assertCase("$NAN " + op + " 5.0", Boolean.class, false);
            assertCase("$NAN " + op + " $ND", Boolean.class, false);
        }
    }

    // Documented in the parser: out-of-range int literals become long, and hex int literals are unsigned.
    @Test
    public void literalPromotion() {
        final Table source = TableTools.emptyTable(1);
        for (final Object[] c : new Object[][] {{"-2147483648", -2147483648L}, {"2147483648", 2147483648L},
                {"0xFFFFFFFF", 4294967295L}, {"0x80000000", 2147483648L}}) {
            assertEquals("type of " + c[0], long.class, formulaType(source, (String) c[0]));
            assertFormulaAndFilter(source, (String) c[0], c[1]);
        }
    }

    // Every spelling of Long.MIN_VALUE is NULL_LONG, so the parser rejects it and says what to write instead.
    @Test
    public void longMinValueLiteralsRejectedNamingNullLong() {
        final Table source = TableTools.emptyTable(1);
        final List<String> failures = new ArrayList<>();
        for (final String literal : List.of("-9223372036854775808L", "0x8000000000000000L",
                "0b1000000000000000000000000000000000000000000000000000000000000000L")) {
            try {
                assertFormulaAndFilterThrow(source, literal, Exception.class, "use NULL_LONG or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        // what the message recommends
        checkReadsNull(source, failures, new Object[][] {{"NULL_LONG", long.class}, {"(long) null", long.class}});
        assertEquals(List.of(), failures);
    }

    // A negated float or double constant equal to -MAX_VALUE is NULL_FLOAT or NULL_DOUBLE, whatever its spelling and
    // however many minuses, casts or parentheses surround it, so the parser rejects it as it does Long.MIN_VALUE.
    @Test
    public void floatAndDoubleNullLiteralsRejectedNamingNullConstant() {
        final Table source = TableTools.emptyTable(1);
        final List<String> failures = new ArrayList<>();
        for (final String literal : List.of("-3.4028235e38f", "-3.4028235E38F", "-0x1.fffffeP+127f",
                "-(3.4028235e38f)", "- -3.4028235e38f", "-(float) 3.4028235e38", "(byte) -(float) 3.4028235e38")) {
            try {
                assertFormulaAndFilterThrow(source, literal, Exception.class, "use NULL_FLOAT or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        for (final String literal : List.of("-1.7976931348623157e308", "-1.7976931348623157E308",
                "-0x1.fffffffffffffP+1023", "-1.7976931348623158e308", "-1.79769313486231570e308d",
                "-(1.7976931348623157e308)", "- -1.7976931348623157e308", "-(-1.7976931348623157e308)",
                "-(double) 1.7976931348623157E308", "(float) -(double) 1.7976931348623157E308")) {
            try {
                assertFormulaAndFilterThrow(source, literal, Exception.class, "use NULL_DOUBLE or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        // MAX_VALUE itself, and negation of anything else, are ordinary values
        for (final Object[] c : new Object[][] {{"1.7976931348623157e308", Double.MAX_VALUE},
                {"3.4028235e38f", Float.MAX_VALUE}, {"- -1.5", 1.5}, {"-1.5", -1.5}, {"-(double) 1.5", -1.5},
                {"-(float) 1.5", -1.5f}, {"-(int) 5", -5}}) {
            try {
                assertFormulaAndFilter(source, (String) c[0], c[1]);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
        // what the messages recommend
        checkReadsNull(source, failures, new Object[][] {{"NULL_FLOAT", float.class}, {"(float) null", float.class},
                {"NULL_DOUBLE", double.class}, {"(double) null", double.class}});
        assertEquals(List.of(), failures);
    }

    // A char literal equal to Character.MAX_VALUE is NULL_CHAR, whatever its spelling, so the parser rejects it.
    @Test
    public void charNullLiteralRejectedNamingNullChar() {
        final Table source = TableTools.emptyTable(1).update("C = 'c'");
        final List<String> failures = new ArrayList<>();
        for (final String expr : List.of("'\\uffff'", "'\\uFFFF'", "'\\uuuuffff'", "'" + (char) 0xFFFF + "'",
                "C == '\\uffff'")) {
            try {
                assertFormulaAndFilterThrow(source, expr, Exception.class, "use NULL_CHAR or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        for (final Object[] c : new Object[][] {{"'\\ufffe'", (char) 0xFFFE}, {"'a'", 'a'}}) {
            try {
                assertFormulaAndFilter(source, (String) c[0], c[1]);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
        // what the message recommends; on a null row, comparing to NULL_CHAR agrees with isNull
        checkReadsNull(source, failures, new Object[][] {{"NULL_CHAR", char.class}, {"(char) null", char.class}});
        final Table withNull = TableTools.emptyTable(2).update("C = i == 0 ? 'c' : NULL_CHAR");
        for (final String expr : List.of("C == NULL_CHAR", "isNull(C)")) {
            try {
                assertFormulaAndFilter(withNull, expr, false, true);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(expr + ": " + e);
            }
        }
        assertEquals(List.of(), failures);
    }

    // A primitive cast of a constant (a literal under minus, casts and parentheses) is how a byte or short constant is
    // written; one that lands on the cast type's null value is rejected as a null literal is. A cast of a column is
    // computed per row and wraps onto null as before.
    @Test
    public void constantCastOntoNullRejected() {
        final Table source = TableTools.emptyTable(1).update("X = 128");
        final List<String> failures = new ArrayList<>();
        for (final String[] c : new String[][] {{"(byte) -128", "NULL_BYTE"}, {"(byte) 384", "NULL_BYTE"},
                {"(byte) (-128)", "NULL_BYTE"}, {"(byte) (short) -128", "NULL_BYTE"},
                {"(short) -32768", "NULL_SHORT"}, {"(char) 65535", "NULL_CHAR"}, {"(char) -1", "NULL_CHAR"},
                {"(int) 2147483648L", "NULL_INT"}, {"(int) -2147483648", "NULL_INT"},
                {"(int) -2.147483648E9", "NULL_INT"}, {"(long) -9.223372036854775808E18", "NULL_LONG"},
                {"(float) -3.4028235e38", "NULL_FLOAT"}}) {
            try {
                assertFormulaAndFilterThrow(source, c[0], Exception.class, "use " + c[1] + " or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        // a literal out of its type's range under a cast is not folded: it fails as too large, not as a null value
        for (final String expr : List.of("(char) 1e400", "(long) -1e400", "(int) 18446744071562067968L")) {
            try {
                assertFormulaAndFilterThrow(source, expr, Exception.class, "too large");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        for (final Object[] c : new Object[][] {{"(byte) -127", (byte) -127}, {"(char) 65534", (char) 65534},
                {"(float) 1.5", 1.5f}, {"(byte) X", null}}) {
            try {
                assertFormulaAndFilter(source, (String) c[0], c[1]);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
        // what the messages recommend
        checkReadsNull(source, failures, new Object[][] {{"(byte) null", byte.class}, {"(short) null", short.class},
                {"(int) null", int.class}, {"(byte) NULL_BYTE", byte.class}, {"NULL_BYTE", byte.class},
                {"NULL_SHORT", short.class}, {"NULL_INT", int.class}});
        assertEquals(List.of(), failures);
    }

    // Records in failures each {expression, type} that does not give a column of that type reading null, as a formula
    // and in a filter.
    private static void checkReadsNull(final Table source, final List<String> failures, final Object[][] cases) {
        for (final Object[] c : cases) {
            try {
                assertEquals("type of " + c[0], c[1], formulaType(source, (String) c[0]));
                assertFormulaAndFilter(source, (String) c[0], (Object) null);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
    }

    // Java has no unary minus on a boolean; a primitive one is rejected as a boxed one is.
    @Test
    public void unaryMinusOnBooleanRejected() {
        final Table source = TableTools.emptyTable(1).update("B = true");
        final List<String> failures = new ArrayList<>();
        for (final String expr : List.of("-(1 > 0)", "-true", "-B")) {
            try {
                assertFormulaAndFilterThrow(source, expr, Exception.class, "Cannot find method negate(boolean)");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        assertEquals(List.of(), failures);
    }
}
