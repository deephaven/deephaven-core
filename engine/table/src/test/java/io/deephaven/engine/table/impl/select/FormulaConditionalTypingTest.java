//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.UncheckedDeephavenException;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.util.TableTools;
import io.deephaven.vector.IntVectorDirect;
import org.junit.Assume;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.deephaven.engine.util.TableTools.booleanCol;
import static io.deephaven.engine.util.TableTools.byteCol;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.shortCol;
import static io.deephaven.util.QueryConstants.NULL_BYTE;
import static io.deephaven.util.QueryConstants.NULL_CHAR;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static io.deephaven.util.QueryConstants.NULL_SHORT;
import static org.junit.Assert.assertEquals;

/**
 * Pins how a conditional is typed: as Java types it (JLS 15.25). A {@code byte}, {@code short} or {@code char} branch,
 * or its box, beside an {@code int} constant that fits in it gives the narrower type, so {@code c ? 'a' : 1} is a
 * {@code char} and a null branch value stays null.
 */
public class FormulaConditionalTypingTest extends FormulaBackendTestBase {

    // Row 0 takes the else branch, row 1 the then branch.
    private static Table source() {
        return TableTools.newTable(intCol("X", 1, 2));
    }

    private static void assertColumn(final String expr, final Class<?> type, final Object... values) {
        assertEquals("type of " + expr, type, formulaType(source(), expr));
        assertEquals("formula " + expr, Arrays.asList(values), formulaValues(source(), expr));
    }

    // A constant branch that fits takes the other branch's char or byte type; numeric comparison in a filter agrees.
    @Test
    public void constantBranchTakesNarrowerType() {
        assertColumn("X > 1 ? 'a' : 1", char.class, (char) 1, 'a');
        assertColumn("X > 1 ? (byte) 1 : 1", byte.class, (byte) 1, (byte) 1);
        assertColumn("X > 1 ? Character.valueOf('a') : 1", char.class, (char) 1, 'a');
        assertEquals(List.of(1L), filterPositions(source(), "(X > 1 ? 'a' : 1) == 97"));
        assertEquals(List.of(0L, 1L), filterPositions(source(), "(X > 1 ? (byte) 1 : 1) == 1"));
    }

    // A negated literal is a constant to Java, so the generated code must keep it one; -1 beside a char does not fit.
    @Test
    public void negatedConstantBranchTakesNarrowerType() {
        final List<String> mismatches = new ArrayList<>();
        checkColumn(mismatches, "X > 1 ? (byte) X : -1", byte.class, (byte) -1, (byte) 2);
        checkColumn(mismatches, "X > 1 ? (byte) 1 : -1", byte.class, (byte) -1, (byte) 1);
        checkColumn(mismatches, "X > 1 ? (short) 1 : (-2)", short.class, (short) -2, (short) 1);
        checkColumn(mismatches, "X > 1 ? (byte) 1 : - -3", byte.class, (byte) 3, (byte) 1);
        checkColumn(mismatches, "X > 1 ? (byte) 2 : -(1)", byte.class, (byte) -1, (byte) 2);
        checkColumn(mismatches, "X > 1 ? (byte) 2 : -(-1)", byte.class, (byte) 1, (byte) 2);
        checkColumn(mismatches, "X > 1 ? (byte) 2 : -(-(1))", byte.class, (byte) 1, (byte) 2);
        checkColumn(mismatches, "X > 1 ? 'a' : -1", int.class, -1, 97);
        assertEquals(List.of(), mismatches);
    }

    // A constant that narrows onto the narrower type's null value would read as null, so the parser rejects it.
    @Test
    public void constantNarrowedOntoNullRejected() {
        final Table t = source().update("B = (byte) X", "S = (short) X", "C = (char) ('a' + X)");
        final List<String> failures = new ArrayList<>();
        for (final String[] c : new String[][] {
                {"X > 1 ? -128 : B", "NULL_BYTE"}, {"X > 1 ? B : -128", "NULL_BYTE"},
                {"X > 1 ? -(128) : B", "NULL_BYTE"}, {"X > 1 ? -128 : Byte.valueOf(B)", "NULL_BYTE"},
                {"X > 1 ? -32768 : S", "NULL_SHORT"}, {"X > 1 ? 65535 : C", "NULL_CHAR"}}) {
            try {
                assertFormulaAndFilterThrow(t, c[0], Exception.class, "use " + c[1] + " or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        // the controls keep narrowing; what the messages recommend gives the narrower type with a null
        for (final Object[] c : new Object[][] {{"X > 1 ? -127 : B", byte.class, (byte) 1, (byte) -127},
                {"X > 1 ? 65534 : C", char.class, 'b', (char) 65534},
                {"X > 1 ? NULL_BYTE : B", byte.class, (byte) 1, null}, {"X > 1 ? null : B", byte.class, (byte) 1, null},
                {"X > 1 ? NULL_SHORT : S", short.class, (short) 1, null},
                {"X > 1 ? null : S", short.class, (short) 1, null},
                {"X > 1 ? NULL_CHAR : C", char.class, 'b', null}, {"X > 1 ? null : C", char.class, 'b', null}}) {
            try {
                assertEquals("type of " + c[0], c[1], formulaType(t, (String) c[0]));
                assertFormulaAndFilter(t, (String) c[0], c[2], c[3]);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
        assertEquals(List.of(), failures);
    }

    // A cast of a constant to int is a constant to Java too (JLS 15.29), so it narrows beside a byte, short or char as
    // a literal does, and is rejected when it lands on the narrower type's null value. A cast that changes type, or a
    // minus over a cast, becomes a call in the source javac compiles, so it narrows for neither (Java would narrow).
    @Test
    public void constantCastBranchTakesNarrowerType() {
        final Table t = source().update("B = (byte) X", "C = (char) ('a' + X)");
        final List<String> failures = new ArrayList<>();
        for (final Object[] c : new Object[][] {{"X > 1 ? (int) 5 : C", char.class, 'b', (char) 5},
                {"X > 1 ? (byte) 1 : (int) -2", byte.class, (byte) -2, (byte) 1},
                {"X > 1 ? B : (int) (short) 7", int.class, 7, 2},
                {"X > 1 ? B : -(int) 5", int.class, -5, 2},
                {"isNull(X > 1 ? (int) 65534 : C)", Boolean.class, false, false}}) {
            try {
                assertEquals("type of " + c[0], c[1], formulaType(t, (String) c[0]));
                assertFormulaAndFilter(t, (String) c[0], c[2], c[3]);
            } catch (final AssertionError | RuntimeException e) {
                failures.add(c[0] + ": " + e);
            }
        }
        for (final String[] c : new String[][] {{"X > 1 ? (int) 65535 : C", "NULL_CHAR"},
                {"X > 1 ? (int) -128 : B", "NULL_BYTE"}}) {
            try {
                assertFormulaAndFilterThrow(t, c[0], Exception.class, "use " + c[1] + " or null");
            } catch (final AssertionError e) {
                failures.add(e.getMessage());
            }
        }
        assertEquals(List.of(), failures);
    }

    private static void checkColumn(final List<String> mismatches, final String expr, final Class<?> type,
            final Object... values) {
        try {
            final Class<?> actualType = formulaType(source(), expr);
            final List<Object> actual = formulaValues(source(), expr);
            if (actualType != type || !Arrays.asList(values).equals(actual)) {
                mismatches.add(expr + ": " + actualType + " " + actual);
            }
        } catch (RuntimeException e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            mismatches.add(expr + ": " + root.getMessage().lines().filter(l -> l.contains("lossy")).findFirst()
                    .orElse(root.getMessage()));
        }
    }

    @Test
    public void incompatibleBranchesRejected() {
        for (final String expr : List.of("X > 1 ? (short) 1 : 'a'", "X > 1 ? 1 : `a`")) {
            assertIncompatible("formula " + expr, formulaFailure(source(), expr));
            final String predicate = "java.util.Objects.equals((" + expr + "), null)";
            assertIncompatible("filter " + predicate, filterFailure(source(), predicate));
        }
    }

    // Where the parser's rule and the JLS give the same type.
    @Test
    public void agreeingTypes() {
        assertColumn("X > 1 ? 'a' : 70000", int.class, 70000, 97);
        assertColumn("X > 1 ? 'a' : X", int.class, 1, 97);
        assertColumn("X > 1 ? 1 : 2L", long.class, 2L, 1L);
        assertColumn("X > 1 ? 1 : 2.0", double.class, 2.0, 1.0);
        assertColumn("X > 1 ? 'a' : (char) 1", char.class, (char) 1, 'a');
        assertColumn("X > 1 ? 1 : null", int.class, null, 1);
        for (final String expr : List.of("X > 1 ? 'a' : 70000", "X > 1 ? 1 : 2L", "X > 1 ? 1 : 2.0",
                "X > 1 ? 'a' : (char) 1")) {
            assertFormulaAndFilter(source(), expr, formulaValues(source(), expr).toArray());
        }
    }

    // Overloads and concatenation bind the JLS char type.
    @Test
    public void overloadsSeeChar() {
        for (final String expr : List.of("String.valueOf(X > 1 ? 'a' : 1)", "(X > 1 ? 'a' : 1) + ``",
                "Character.toString(X > 1 ? 'a' : 1)", "java.util.Objects.toString(X > 1 ? 'a' : 1)")) {
            assertFormulaAndFilter(source(), expr, "\u0001", "a");
        }
    }

    // A generic return the parser infers from its argument carries the char or byte type; one it does not infer is
    // Object holding the Character.
    @Test
    public void genericReturns() {
        assertColumn("java.util.Objects.requireNonNull(X > 1 ? 'a' : 1)", char.class, (char) 1, 'a');
        assertColumn("java.util.Objects.requireNonNullElse(X > 1 ? 'a' : 1, 'b')", char.class, (char) 1, 'a');
        assertColumn("java.util.Objects.requireNonNull(X > 1 ? (byte) 1 : 1)", byte.class, (byte) 1, (byte) 1);
        assertColumn("java.util.Optional.of(X > 1 ? 'a' : 1).get()", Object.class, (char) 1, 'a');
        assertColumn("java.util.List.of(X > 1 ? 'a' : 1).get(0)", Object.class, (char) 1, 'a');
        assertEquals(List.of(1L),
                filterPositions(source(), "java.util.Optional.of(X > 1 ? 'a' : 1).get().equals('a')"));
        assertColumn("java.util.Objects.requireNonNull(X > 1 ? 'a' : 1) + 1", int.class, 2, 98);
    }

    // The parser infers the generic return as char from its argument and picks eq(int, int); javac sees a Character
    // and finds eq(Object, Object) too (open item 11: generic inference keeps primitives). Not decided for the new
    // backend.
    @Test
    public void genericIntoEqualityDoesNotCompile() {
        Assume.assumeTrue("not decided for the new backend", backend != Backend.HANDLES);
        assertFormulaAndFilterThrow(source(), "java.util.Objects.requireNonNull(X > 1 ? 'a' : 1) == 97",
                UncheckedDeephavenException.class, "Compilation failed");
    }

    // A short, byte or char branch beside an int constant keeps its type, so its null stays null, in the column as in a
    // filter. With a long branch the value widens plainly and loses the null.
    @Test
    public void constantBranchKeepsNull() {
        QueryScope.addParam("bns", Short.valueOf(NULL_SHORT));
        // row 1 holds each type's null
        final Table nulls = TableTools.newTable(shortCol("S", (short) 1, NULL_SHORT), byteCol("B", (byte) 1, NULL_BYTE),
                charCol("C", 'a', NULL_CHAR), intCol("I", 1, NULL_INT));
        assertEquals(Arrays.asList((short) 1, null), formulaValues(nulls, "true ? S : 0"));
        assertEquals(Arrays.asList((byte) 1, null), formulaValues(nulls, "true ? B : 0"));
        assertEquals(Arrays.asList('a', null), formulaValues(nulls, "true ? C : 0"));
        assertEquals(Arrays.asList(null, null), formulaValues(nulls, "true ? bns : 0"));
        for (final String expr : List.of("true ? S : 0", "true ? B : 0", "true ? C : 0")) {
            assertEquals("formula isNull(" + expr + ")", Arrays.asList(false, true),
                    formulaValues(nulls, "isNull(" + expr + ")"));
            assertEquals("filter isNull(" + expr + ")", List.of(1L), filterPositions(nulls, "isNull(" + expr + ")"));
        }
        assertEquals(Arrays.asList(1L, -32768L), formulaValues(nulls, "true ? S : 0L"));
        assertEquals(Arrays.asList(1L, -2147483648L), formulaValues(nulls, "true ? I : 0L"));
        assertEquals(List.of(), filterPositions(nulls, "isNull(true ? S : 0L)"));
        assertEquals(List.of(), filterPositions(nulls, "isNull(true ? I : 0L)"));
    }

    public static class Boxes {
        public static Integer box(final int x) {
            return x;
        }

        public static Integer nul() {
            return null;
        }
    }

    // A conditional of boxes used as a primitive argument or operand gives the chosen branch's primitive value, as
    // Java does (JLS 15.25 unboxes both branches when one is int), and a null chosen branch throws as a plain boxed
    // operand does. The parser prints `.intValue()` on the else branch only, which is right only by JLS 15.25; every
    // backend must give these results.
    @Test
    public void boxedConditionalAsPrimitive() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Boxes.class);
        assertColumn("Math.abs(X > 1 ? Boxes.box(-X) : Boxes.box(X))", int.class, 1, 2);
        assertColumn("(X > 1 ? Boxes.box(X) : Boxes.box(10)) + 1", int.class, 11, 3);
        assertColumn("Math.abs(X > 1 ? Boxes.box(-X) : 5)", int.class, 5, 2);
        for (final String expr : List.of("Math.abs(X > 1 ? Boxes.box(-X) : Boxes.box(X))",
                "(X > 1 ? Boxes.box(X) : Boxes.box(10)) + 1", "Math.abs(X > 1 ? Boxes.box(-X) : 5)")) {
            assertFormulaAndFilter(source(), expr, formulaValues(source(), expr).toArray());
        }
        // a null in the chosen branch, either side
        for (final String expr : List.of("Math.abs(X > 1 ? Boxes.nul() : Boxes.box(X))",
                "Math.abs(X > 1 ? Boxes.box(X) : Boxes.nul())", "(X > 1 ? Boxes.box(X) : Boxes.nul()) + 1")) {
            assertFormulaAndFilterThrow(source(), expr, NullPointerException.class);
        }
    }

    @Test
    public void boxedConditionalNegated() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Boxes.class);
        assertColumn("-(X > 1 ? Boxes.box(X) : Boxes.box(10))", int.class, -10, -2);
        assertFormulaAndFilterThrow(source(), "-(X > 1 ? Boxes.nul() : Boxes.box(X))", NullPointerException.class);
    }

    // Row 0 takes the else branch, row 1 the then branch, where Z is null.
    private static Table mixed() {
        return TableTools.newTable(intCol("X", 1, 2), booleanCol("Z", true, null),
                col("IA", new int[] {1}, new int[] {2}), col("IV", new IntVectorDirect(1), new IntVectorDirect(2)));
    }

    // Branches of unrelated reference types, or boxes of different numeric types, are rejected; Java types the first
    // as their least upper bound and unboxes and promotes the second. Not decided for the new backend.
    @Test
    public void mismatchedBranchesRejected() {
        Assume.assumeTrue("not decided for the new backend", backend != Backend.HANDLES);
        ExecutionContext.getContext().getQueryLibrary().importClass(Boxes.class);
        for (final String expr : List.of(
                // reference types
                "X > 1 ? Boxes.box(X) : `s`", "(X > 1 ? Boxes.box(X) : `s`).toString()",
                "X > 1 ? java.math.BigDecimal.ONE : X", "X > 1 ? java.time.Instant.EPOCH : `s`", "X > 1 ? 'a' : `s`",
                "X > 1 ? Z : `s`", "X > 1 ? IA : IV",
                // boxes of different numeric types
                "X > 1 ? Boxes.box(X) : Long.valueOf(2L)", "X > 1 ? Boxes.box(X) : 2L",
                "X > 1 ? Boxes.box(X) : 2.5")) {
            assertIncompatible("formula " + expr, formulaFailure(mixed(), expr));
            final String predicate = "java.util.Objects.equals((" + expr + "), null)";
            assertIncompatible("filter " + predicate, filterFailure(mixed(), predicate));
        }
    }

    // A null literal beside a box types the conditional as the primitive, holding the primitive's null, so a
    // primitive parameter receives NULL_INT where Java would unbox null and throw. A null box throws instead
    // (boxedConditionalAsPrimitive).
    @Test
    public void nullLiteralBesideBox() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Boxes.class);
        assertColumn("X > 1 ? Boxes.box(X) : null", int.class, null, 2);
        assertColumn("X > 1 ? null : Boxes.box(X)", int.class, 1, null);
        assertColumn("Integer.toString(X > 1 ? Boxes.box(X) : null)", String.class, "-2147483648", "2");
        assertColumn("X > 1 ? 1.5 : null", double.class, null, 1.5);
        assertColumn("X > 1 ? 'a' : null", char.class, null, 'a');
        assertColumn("X > 1 ? 7L : null", long.class, null, 7L);
        for (final String expr : List.of("X > 1 ? Boxes.box(X) : null", "X > 1 ? null : Boxes.box(X)",
                "Integer.toString(X > 1 ? Boxes.box(X) : null)", "X > 1 ? 1.5 : null", "X > 1 ? 'a' : null",
                "X > 1 ? 7L : null")) {
            assertFormulaAndFilter(source(), expr, formulaValues(source(), expr).toArray());
        }
        assertFormulaAndFilter(source(), "(X > 1 ? Boxes.box(X) : null) == null", true, false);
    }

    // A null branch is QueryConstants' null value even when a column or query-scope variable has its name.
    @Test
    public void nullBranchIgnoresUserNamedLikeNullConstant() {
        final Table column = source().update("NULL_INT = 42L");
        QueryScope.addParam("NULL_INT", 42L);
        final Table scope = source();
        final List<String> mismatches = new ArrayList<>();
        for (final Table t : List.of(column, scope)) {
            final String where = t == column ? "column: " : "scope: ";
            for (final String expr : List.of("X > 1 ? null : 1", "X > 1 ? 1 : null")) {
                final Class<?> type = formulaType(t, expr);
                if (type != int.class) {
                    mismatches.add(where + expr + " typed " + type);
                }
            }
            final List<Object> values = formulaValues(t, "X > 1 ? null : 1");
            if (!Arrays.asList(1, null).equals(values)) {
                mismatches.add(where + "X > 1 ? null : 1 gave " + values);
            }
            final List<Long> nulls = filterPositions(t, "(X > 1 ? null : 1) == null");
            if (!List.of(1L).equals(nulls)) {
                mismatches.add(where + "filter (X > 1 ? null : 1) == null kept " + nulls);
            }
        }
        // the column is also read, so the formula declares it
        final List<Object> sum = formulaValues(column, "NULL_INT + (X > 1 ? null : 1)");
        if (!Arrays.asList(43L, null).equals(sum)) {
            mismatches.add("column: NULL_INT + (X > 1 ? null : 1) gave " + sum);
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A null branch beside a number still compiles when the filter reads a column or query-scope variable named io,
    // the first name of a qualified QueryConstants. A filter, since the generated formula class already spells types
    // as io.deephaven... where such a column is in scope.
    @Test
    public void nullConstantNotCapturedByNameIo() {
        final Table column = source().update("io = 5");
        QueryScope.addParam("io", 5);
        final Table scope = source();
        final List<String> mismatches = new ArrayList<>();
        for (final Table t : List.of(column, scope)) {
            final String where = t == column ? "column: " : "scope: ";
            for (final Object[] c : new Object[][] {{"isNull(io + (X > 1 ? null : 1))", List.of(1L)},
                    {"isNull(io + (X > 1 ? 1.5 : null))", List.of(0L)}}) {
                try {
                    final List<Long> kept = filterPositions(t, (String) c[0]);
                    if (!c[1].equals(kept)) {
                        mismatches.add(where + c[0] + " kept " + kept);
                    }
                } catch (final RuntimeException e) {
                    Throwable root = e;
                    while (root.getCause() != null) {
                        root = root.getCause();
                    }
                    mismatches.add(where + c[0] + " threw " + String.valueOf(root.getMessage()).lines()
                            .filter(l -> l.contains("error:")).findFirst().orElse(root.toString()));
                }
            }
        }
        assertEquals("", String.join("\n", mismatches));
    }

    // A Boolean column or null beside a boolean keeps the nullable Boolean, and `!` passes its null through where
    // Java would unbox and throw. As a filter predicate a null result throws, as a plain Boolean column does.
    @Test
    public void booleanBranchStaysNullable() {
        final Table t = mixed();
        assertEquals(Boolean.class, formulaType(t, "X > 1 ? Z : false"));
        assertEquals(Boolean.class, formulaType(t, "X > 1 ? true : null"));
        assertFormulaAndFilter(t, "X > 1 ? Z : false", false, null);
        assertFormulaAndFilter(t, "!(X > 1 ? Z : true)", false, null);
        assertFormulaAndFilter(t, "X > 1 ? true : null", null, true);
        assertFormulaAndFilter(t, "(X > 1 ? Z : null) == null", true, true);
        for (final String expr : List.of("Z", "X > 1 ? Z : false", "!(X > 1 ? Z : true)", "X > 1 ? true : null")) {
            assertCause("filter " + expr, filterFailure(t, expr), NullPointerException.class, "");
        }
    }

    // A conditional of boxes binds String.valueOf(int), so a null chosen branch throws; Java binds
    // valueOf(Object) and gives "null". Not decided for the new backend.
    @Test
    public void boxedConditionalBindsPrimitiveOverload() {
        Assume.assumeTrue("not decided for the new backend", backend != Backend.HANDLES);
        ExecutionContext.getContext().getQueryLibrary().importClass(Boxes.class);
        assertFormulaAndFilter(source(), "String.valueOf(X > 1 ? Boxes.box(X) : Boxes.box(9))", "9", "2");
        assertFormulaAndFilterThrow(source(), "String.valueOf(X > 1 ? Boxes.nul() : Boxes.box(X))",
                NullPointerException.class);
    }

    private static void assertIncompatible(final String what, final Throwable failure) {
        assertCause(what, failure, QueryLanguageParser.QueryLanguageParseException.class,
                "Incompatible types in condition operation not supported");
    }
}
