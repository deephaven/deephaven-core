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

import java.util.ArrayList;
import java.util.List;

import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins that the type the parser gives a float literal or an overloaded call matches what runs, in formulas and in
 * filters. Each overload adds its own constant, so the value shows which one ran and the column type shows which one
 * the parser chose. Where they disagree today the new backend must do what javac would do with the source.
 */
public class FormulaOverloadAgreementTest extends FormulaBackendTestBase {

    public static class Ov {
        public static float fd(final float x) {
            return 300 + x;
        }

        public static double fd(final double x) {
            return 400 + x;
        }

        public static long lo(final long x) {
            return 200 + x;
        }

        public static String lo(final Object x) {
            return "Object:" + x.getClass().getSimpleName();
        }

        public static int pi(final int x) {
            return 100 + x;
        }

        public static String pi(final Object x) {
            return "Object:" + x.getClass().getSimpleName();
        }

        public static float fo(final float x) {
            return 300 + x;
        }

        public static String fo(final Object x) {
            return "Object:" + x.getClass().getSimpleName();
        }
    }

    // li(long) and li(Integer) in both declaration orders, so a binding cannot depend on the order reflection lists
    // them.
    public static class LongFirst {
        public static long li(final long x) {
            return 200 + x;
        }

        public static String li(final Integer x) {
            return "Integer:" + x;
        }
    }

    public static class IntegerFirst {
        public static String li(final Integer x) {
            return "Integer:" + x;
        }

        public static long li(final long x) {
            return 200 + x;
        }
    }

    // va(String...) and va(Object, Object...), variable arity with different fixed parameter counts, in both
    // declaration orders.
    public static class StringsFirst {
        public static String va(final String... s) {
            return "strings:" + s.length;
        }

        public static int va(final Object o, final Object... os) {
            return 1 + os.length;
        }
    }

    // Primitive widening between two primitive overloads, each returning its own type so the column type shows the
    // parser's choice.
    public static class Widen {
        public static short s(final short x) {
            return (short) (100 + x);
        }

        public static int s(final int x) {
            return 200 + x;
        }

        public static long lf(final long x) {
            return 200 + x;
        }

        public static float lf(final float x) {
            return 300 + x;
        }
    }

    // A null argument where a variable arity overload competes: each overload returns its own type, so the column type
    // shows the parser's choice, and a variable arity one reports a null array as -1.
    public static class NullArgs {
        public static String f(final Object o) {
            return "f(Object)";
        }

        public static int f(final Object... os) {
            return os == null ? -1 : os.length;
        }

        public static String g(final String... s) {
            return "g(String...)";
        }

        public static int g(final String a, final Object... os) {
            return os == null ? -1 : os.length;
        }

        public static int h(final String... s) {
            return s == null ? -1 : s.length;
        }
    }

    public static class PairFirst {
        public static int va(final Object o, final Object... os) {
            return 1 + os.length;
        }

        public static String va(final String... s) {
            return "strings:" + s.length;
        }
    }

    @Before
    public void setUpOverloads() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Ov.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(LongFirst.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(IntegerFirst.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(StringsFirst.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(PairFirst.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(NullArgs.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(Widen.class);
        QueryScope.addParam("bi", Integer.valueOf(1));
        QueryScope.addParam("bl", Long.valueOf(1L));
        QueryScope.addParam("bf", Float.valueOf(1f));
        QueryScope.addParam("bd", Double.valueOf(1.0));
    }

    /** One row, X = 1. */
    private static Table source() {
        return TableTools.newTable(intCol("X", 1));
    }

    /** {@code expr} has column type {@code type} and value {@code expected}, and a filter computes the same value. */
    private static void assertAgree(final String expr, final Class<?> type, final Object expected) {
        try {
            assertEquals("type of " + expr, type, formulaType(source(), expr));
            assertFormulaAndFilter(source(), expr, expected);
        } catch (final RuntimeException e) {
            throw new AssertionError(expr + " threw", e);
        }
    }

    @Test
    public void floatLiterals() {
        assertAgree("1.0F", float.class, 1.0f);
        assertAgree("1.0f", float.class, 1.0f);
        assertAgree("-1.0f", float.class, -1.0f);
        assertAgree("1.0f + 1", float.class, 2.0f);
        assertAgree("1.0f + 1L", float.class, 2.0f);
        assertAgree("1.0f * 2.0f", float.class, 2.0f);
        assertAgree("1.0f * 2.0", double.class, 2.0);
        // Deephaven's divide returns double for any numeric operands
        assertAgree("1.0F / 3", double.class, 1.0 / 3);
    }

    @Test
    public void floatOrDoubleOverload() {
        assertAgree("Ov.fd(1.0f)", float.class, 301.0f);
        assertAgree("Ov.fd(1.0f + 1L)", float.class, 302.0f);
        assertAgree("Ov.fd(X)", float.class, 301.0f);
        assertAgree("Ov.fd(bf)", float.class, 301.0f);
        assertAgree("Ov.fd(1.0)", double.class, 401.0);
        assertAgree("Ov.fd(1.0f * 2.0)", double.class, 402.0);
        assertAgree("Ov.fd(bd)", double.class, 401.0);
    }

    // A boxed query-scope variable is read as its primitive, so lo(bi), pi(bi) and fo(bf) bind the primitive overload
    // where javac on the boxed value would pick the Object one. Scope values arrive boxed from Python and Groovy;
    // every backend keeps this.
    @Test
    public void boxedArgumentPrefersPrimitiveOverObject() {
        assertAgree("Ov.lo(bi)", long.class, 201L);
        assertAgree("Ov.lo(bl)", long.class, 201L);
        assertAgree("Ov.lo(X)", long.class, 201L);
        assertAgree("Ov.pi(bi)", int.class, 101);
        assertAgree("Ov.fo(bf)", float.class, 301.0f);
        assertAgree("Ov.pi(bl)", String.class, "Object:Long");
        assertAgree("Ov.fo(bd)", String.class, "Object:Double");
    }

    // As in Java, an int argument widens to long before it boxes, so li(X) binds li(long) in either declaration order.
    @Test
    public void intArgumentWidensBeforeBoxing() {
        for (final String expr : List.of("LongFirst.li(X)", "IntegerFirst.li(X)")) {
            assertAgree(expr, long.class, 201L);
        }
    }

    // An Integer query-scope variable is read as an int, so li(bi) binds li(long) as li(X) does, in either order.
    @Test
    public void boxedScopeVariableBindsAsPrimitive() {
        for (final String expr : List.of("LongFirst.li(bi)", "IntegerFirst.li(bi)")) {
            assertAgree(expr, long.class, 201L);
        }
    }

    // As in Java, va("a", "b") and va("a") bind va(String...), more specific than va(Object, Object...) position by
    // position, in either declaration order; va(1, 2) binds va(Object, Object...), the only one that applies.
    @Test
    public void variableArityWithDifferentFixedCounts() {
        final List<String> failures = new ArrayList<>();
        for (final String cls : List.of("StringsFirst", "PairFirst")) {
            for (final Object[] c : new Object[][] {{cls + ".va(\"a\", \"b\")", String.class, "strings:2"},
                    {cls + ".va(\"a\")", String.class, "strings:1"}, {cls + ".va(1, 2)", int.class, 2}}) {
                checkAgree(failures, (String) c[0], (Class<?>) c[1], c[2]);
            }
        }
        assertEquals(List.of(), failures);
    }

    // As in Java, a null argument fits a variable arity overload's array parameter in the first phase, and the array is
    // more specific than Object: f(null) binds f(Object...) with a null array, and g("a", null) binds
    // g(String, Object...), the only one whose arity fits two arguments with no expansion.
    @Test
    public void nullArgumentAgainstVariableArity() {
        final List<String> failures = new ArrayList<>();
        checkAgree(failures, "NullArgs.f(null)", int.class, -1);
        checkAgree(failures, "NullArgs.g(\"a\", null)", int.class, -1);
        checkAgree(failures, "NullArgs.h(null)", int.class, -1);
        checkAgree(failures, "NullArgs.h(null, null)", int.class, 2);
        assertEquals(List.of(), failures);
    }

    // As in Java, the narrowest primitive the argument widens to: a byte to short, a char (which does not widen to
    // short) to int, an int to long before float, a long to float before double.
    @Test
    public void primitiveWideningPicksTheNarrowestTarget() {
        final List<String> failures = new ArrayList<>();
        checkAgree(failures, "Widen.s((byte) 1)", short.class, (short) 101);
        checkAgree(failures, "Widen.s('a')", int.class, 297);
        checkAgree(failures, "Widen.lf(X)", long.class, 201L);
        checkAgree(failures, "Ov.fd(1L)", float.class, 301.0f);
        assertEquals(List.of(), failures);
    }

    // The parser records the method javac binds: StringBuilder's own append(String), not the bridge that
    // AbstractStringBuilder's covariant return leaves in getMethods().
    @Test
    public void recordedMethodIsTheOverrideNotItsBridge() throws NoSuchMethodException {
        final AbstractConditionFilter filter = (AbstractConditionFilter) ConditionFilter
                .createConditionFilter("new StringBuilder().append(`a`).length() > 0");
        assertEquals(true, filter.parseFormulaMethodInvocations(source().getDefinition()).getUsedMethods()
                .contains(StringBuilder.class.getMethod("append", String.class)));
    }

    // Records in failures how expr fails assertAgree, with the parser's exception when there is one.
    private static void checkAgree(final List<String> failures, final String expr, final Class<?> type,
            final Object expected) {
        try {
            assertAgree(expr, type, expected);
        } catch (final AssertionError e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            failures.add(e.getMessage() + (root == e ? ""
                    : ": " + root.getClass().getSimpleName() + " " + String.valueOf(root.getMessage()).lines()
                            .filter(l -> l.contains("Exception type") || l.contains("Exception message")
                                    || l.contains("error") || l.contains("incompatible"))
                            .map(String::strip).reduce((a, b) -> a + " / " + b).orElse("")));
        }
    }
}
