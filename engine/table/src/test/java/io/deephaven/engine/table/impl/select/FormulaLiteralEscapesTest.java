//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.List;

import static io.deephaven.engine.util.TableTools.stringCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins how string and char literal escapes decode. The parser passes them through escaped and javac decodes them, so a
 * backend without javac must decode them the same way. {@code MatchFilter} does not decode; that is pinned as today's
 * behavior until the filter work decides it.
 */
public class FormulaLiteralEscapesTest extends FormulaBackendTestBase {

    // Rows: a real newline, a literal backslash-n, "A", a literal backslash-u0041.
    private static Table strings() {
        return TableTools.newTable(stringCol("S", "a\nb", "a\\nb", "A", "\\u0041"));
    }

    @Test
    public void stringEscapesDecode() {
        final Table source = TableTools.emptyTable(1);
        assertFormulaAndFilter(source, "`a\\nb`", "a\nb");
        assertFormulaAndFilter(source, "`a\\tb\\\\c\\\"d`", "a\tb\\c\"d");
        assertFormulaAndFilter(source, "`\\u0041`", "A");
        assertFormulaAndFilter(source, "`\\101`", "A");
        assertFormulaAndFilter(source, "`a\\sb`", "a b");
    }

    @Test
    public void escapedQuoteChar() {
        assertFormulaAndFilter(TableTools.emptyTable(1), "'\\''", '\'');
    }

    // An unknown escape is a JavaParser lexical error; the unicode escape for a newline decodes before lexing in javac,
    // ending the literal.
    @Test
    public void badEscapesRejected() {
        final Table source = TableTools.emptyTable(1);
        assertFormulaAndFilterThrow(source, "`a\\qb`", Exception.class, "Lexical error");
        assertFormulaAndFilterThrow(source, "`a\\u000ab`", RuntimeException.class, "unclosed string literal");
    }

    // The formula path (ConditionFilter) decodes.
    @Test
    public void conditionFilterDecodes() {
        assertEquals(List.of(0L), filterPositions(strings(), "(S == `a\\nb`) && true"));
        assertEquals(List.of(2L), filterPositions(strings(), "(S == `\\u0041`) && true"));
    }

    // MatchFilter (where's fast path for Col == literal and Col in ...) compares the undecoded text.
    @Test
    public void matchFilterDoesNotDecode() {
        for (final String op : List.of("==", "in")) {
            assertEquals(List.of(1L), wherePositions(strings(), "S " + op + " `a\\nb`"));
            assertEquals(List.of(3L), wherePositions(strings(), "S " + op + " `\\u0041`"));
        }
    }
}
