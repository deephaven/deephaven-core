//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.QueryLanguageParseException;
import org.junit.Test;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The front end alone, with no javac: what a backend gets. */
public class TestFormulaFrontEnd {

    private static FormulaFrontEnd.Builder frontEnd(final String expression) {
        return FormulaFrontEnd.builder(expression)
                .imports(List.of(String.class.getPackage()), List.of(), List.of(QueryLanguageFunctionUtils.class))
                .variables(Map.of("X", int.class, "S", String.class), Map.of());
    }

    @Test
    public void typesAndUses() throws Exception {
        final TypedFormula typed = frontEnd("X + S.length() > '2020-01-01T00:00:00 UTC'.getEpochSecond()").analyze();
        assertEquals(boolean.class, typed.type());
        assertEquals(List.of("X", "S", "_instant0"), List.copyOf(typed.used().variables));
        assertEquals(List.of("length", "getEpochSecond"),
                typed.used().methods.stream().map(Method::getName).collect(Collectors.toList()));
        assertEquals("X + S.length() > _instant0.getEpochSecond()", typed.convertedExpression());
        assertTrue(typed.queryScopeVariables().containsKey("_instant0"));
    }

    // The javac shaping works on a copy: the front end's tree keeps no trace of it, here the Boolean wrap it adds.
    @Test
    public void javacShapingLeavesTheTreeAlone() throws Exception {
        final QueryLanguageParser parser = new QueryLanguageParser("B ? X == 1 : BO",
                List.of(String.class.getPackage()), List.of(), List.of(QueryLanguageFunctionUtils.class),
                Map.of("X", int.class, "B", boolean.class, "BO", Boolean.class), Map.of());
        assertEquals("B ? (Boolean) (eq(X, 1)) : BO", parser.getResult().getConvertedExpression());
        assertEquals("B ? eq(X, 1) : BO", parser.getTypedFormula().root().toString());
    }

    // A table's environment into the front end, as a backend without javac starts: a column hides a query-scope
    // variable of its name, and X_ is the column's array.
    @Test
    public void fromATablesEnvironment() throws Exception {
        final FormulaEnvironment environment = FormulaEnvironment.of(
                Map.of("X", ColumnDefinition.ofInt("X"), "S", ColumnDefinition.ofString("S")), Map.of(),
                List.of(String.class.getPackage()), List.of(), List.of(QueryLanguageFunctionUtils.class),
                Map.of("X", "hidden", "factor", 3));
        final TypedFormula typed = FormulaFrontEnd.builder("X * factor + X_.size() + i").environment(environment)
                .analyze();
        assertEquals(long.class, typed.type());
        assertEquals(Set.of("X", "factor", "X_", "i"), Set.copyOf(typed.used().variables));
        assertEquals(int.class, typed.variables().get("X"));
    }

    @Test
    public void failuresAreParseExceptions() {
        for (final String expression : List.of("X + 'ab'", "nope + 1", "X +")) {
            assertThrows(expression, QueryLanguageParseException.class, () -> frontEnd(expression).analyze());
        }
    }
}
