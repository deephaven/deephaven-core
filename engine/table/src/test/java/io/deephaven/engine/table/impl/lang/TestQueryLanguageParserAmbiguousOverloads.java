//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.QueryLanguageParseException;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Calls whose overloads are equally specific for the argument: an {@code Integer} is both a {@code Number} and a
 * {@code Comparable}, so javac rejects {@code g(y)} as ambiguous. The parser should reject it too, rather than pick by
 * reflection order.
 */
public class TestQueryLanguageParserAmbiguousOverloads {
    @Rule
    public final EngineCleanup base = new EngineCleanup();

    public static class Amb {
        public static String g(Number a) {
            return "g(Number)";
        }

        public static String g(Comparable<?> a) {
            return "g(Comparable)";
        }
    }

    public static class AmbReversed {
        public static String g(Comparable<?> a) {
            return "g(Comparable)";
        }

        public static String g(Number a) {
            return "g(Number)";
        }
    }

    // The same signature from two static-imported classes: javac reports a call ambiguous.
    public static class AbsA {
        public static String abs(double x) {
            return "AbsA";
        }
    }

    public static class AbsB {
        public static double abs(double x) {
            return x;
        }
    }

    // D(String...) and D(String, String...) are equally specific for new D("a"): javac reports the call ambiguous.
    public static class AmbCtor {
        public AmbCtor(String... s) {}

        public AmbCtor(String a, String... s) {}
    }

    public static class AmbCtorReversed {
        public AmbCtorReversed(String a, String... s) {}

        public AmbCtorReversed(String... s) {}
    }

    private static void assertParserRejects(final String expression, final Class<?> scope, final boolean isStatic) {
        final QueryLanguageParser.Result result;
        try {
            result = new QueryLanguageParser(expression,
                    Set.of(Package.getPackage("java.lang")),
                    isStatic ? Set.of() : Set.of(scope),
                    isStatic ? Set.of(scope) : Set.of(),
                    Map.of("y", Integer.class),
                    Map.of()).getResult();
        } catch (QueryLanguageParseException e) {
            assertTrue("expected an ambiguity error for " + expression + ", got: " + e.getMessage(),
                    e.getMessage().toLowerCase().contains("ambiguous"));
            return;
        }
        fail("parser accepted ambiguous call " + expression + " on " + scope.getSimpleName()
                + ", resolved to " + result.formulaMethodInvocations().getUsedMethods());
    }

    @Test
    public void testParserRejectsAmbiguousScopedCall() {
        assertParserRejects("Amb.g(y)", Amb.class, false);
    }

    @Test
    public void testParserRejectsAmbiguousScopedCallReversedDeclarations() {
        assertParserRejects("AmbReversed.g(y)", AmbReversed.class, false);
    }

    @Test
    public void testParserRejectsAmbiguousStaticImportCall() {
        assertParserRejects("g(y)", Amb.class, true);
    }

    @Test
    public void testParserRejectsSameSignatureFromTwoStaticImports() {
        try {
            final QueryLanguageParser.Result result = new QueryLanguageParser("abs(1.5)",
                    Set.of(Package.getPackage("java.lang")), Set.of(), Set.of(AbsA.class, AbsB.class), Map.of(),
                    Map.of()).getResult();
            fail("parser accepted abs(1.5), resolved to " + result.formulaMethodInvocations().getUsedMethods());
        } catch (QueryLanguageParseException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("is ambiguous: both"));
        }
    }

    // A constructor call is reported ambiguous the way a method call is, in either declaration order.
    @Test
    public void testParserRejectsAmbiguousConstructor() {
        final List<String> failures = new ArrayList<>();
        for (final Class<?> scope : List.of(AmbCtor.class, AmbCtorReversed.class)) {
            final String expression = "new " + scope.getSimpleName() + "(\"a\")";
            try {
                new QueryLanguageParser(expression, Set.of(Package.getPackage("java.lang")), Set.of(scope),
                        Set.of(), Map.of(), Map.of()).getResult();
                failures.add(expression + ": accepted");
            } catch (QueryLanguageParseException e) {
                if (!e.getMessage().contains("is ambiguous: both")) {
                    failures.add(expression + ": " + e.getMessage().lines()
                            .filter(l -> l.contains("Exception type") || l.contains("Exception message"))
                            .map(String::strip).reduce((a, b) -> a + " / " + b).orElse(e.getMessage()));
                }
            }
        }
        assertEquals(List.of(), failures);
    }

    /** A cast on the argument picks the overload, in the parser and end to end. */
    @Test
    public void testCastSelectsOverload() throws Exception {
        final QueryLanguageParser.Result result = new QueryLanguageParser("Amb.g((Comparable) y)",
                Set.of(Package.getPackage("java.lang")), Set.of(Amb.class), Set.of(),
                Map.of("y", Integer.class), Map.of()).getResult();
        assertEquals(Set.of(Amb.class.getMethod("g", Comparable.class)),
                result.formulaMethodInvocations().getUsedMethods());

        ExecutionContext.getContext().getQueryLibrary().importClass(Amb.class);
        ExecutionContext.getContext().getQueryScope().putParam("y", (Integer) 5);
        final Table source = TableTools.emptyTable(1);
        final Table number = source.update("A = Amb.g((Number) y)");
        assertEquals("g(Number)", number.getColumnSource("A").get(number.getRowSet().firstRowKey()));
        final Table comparable = source.update("A = Amb.g((Comparable) y)");
        assertEquals("g(Comparable)", comparable.getColumnSource("A").get(comparable.getRowSet().firstRowKey()));
    }

    /** Today javac rejects the generated source; this must keep failing once javac is not the backend. */
    @Test
    public void testFormulaRejectsAmbiguousCall() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Amb.class);
        ExecutionContext.getContext().getQueryScope().putParam("y", (Integer) 5);
        final Table source = TableTools.emptyTable(1);
        try {
            final Table result = source.update(List.of(
                    io.deephaven.engine.table.impl.select.SelectColumnFactory.getExpression("A = Amb.g(y)")));
            fail("formula accepted ambiguous call Amb.g(y), value "
                    + result.getColumnSource("A").get(result.getRowSet().firstRowKey()));
        } catch (RuntimeException e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            assertTrue("expected an ambiguity error, got: " + root.getMessage(),
                    String.valueOf(root.getMessage()).contains("ambiguous"));
        }
    }
}
