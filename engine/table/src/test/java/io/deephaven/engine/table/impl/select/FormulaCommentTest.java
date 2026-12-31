//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertTrue;

/**
 * A comment is not code: a quote, backtick or {@code =} inside one does not change how the rest of the formula reads.
 */
public class FormulaCommentTest extends FormulaBackendTestBase {

    @Test
    public void quotesInCommentsDoNotChangeTheFormula() {
        final Table source = TableTools.emptyTable(1);
        final Object[][] cases = {
                {"/* \" */ `abc`", "abc"},
                {"/* \" */ 1 = 1", true},
                {"1 /* ` */ + `abc`", "1abc"},
                {"/* \" */ \"a=b\"", "a=b"},
                {"/* ` */ `a=b`", "a=b"},
                {"/* a = b */ 2", 2},
        };
        final List<String> mismatches = new ArrayList<>();
        for (final Object[] c : cases) {
            final String formula = (String) c[0];
            try {
                final List<Object> values = formulaValues(source, formula);
                if (!List.of(c[1]).equals(values)) {
                    mismatches.add(formula + "\n    expected " + c[1] + "\n    actual   " + values);
                }
            } catch (final RuntimeException e) {
                Throwable root = e;
                while (root.getCause() != null) {
                    root = root.getCause();
                }
                mismatches.add(formula + "\n    expected " + c[1] + "\n    threw    " + root);
            }
        }
        assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }
}
