//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Pins that a nested class created with {@code new} keeps the type arguments the user wrote, with or without the
 * diamond, in formulas and filters.
 */
public class FormulaNestedTypeTest extends FormulaBackendTestBase {

    private static Table source() {
        return TableTools.emptyTable(1);
    }

    @Test
    public void nestedClassWithTypeArguments() {
        final List<String> failures = new ArrayList<>();
        for (final String formula : List.of(
                "new java.util.AbstractMap.SimpleEntry<String, Integer>(`a`, 1).getKey()",
                "new java.util.AbstractMap.SimpleEntry<>(`a`, 1).getKey()",
                "new java.util.AbstractMap.SimpleEntry(`a`, 1).getKey()")) {
            try {
                assertFormulaAndFilter(source(), formula, "a");
            } catch (final AssertionError | RuntimeException e) {
                Throwable root = e;
                while (root.getCause() != null) {
                    root = root.getCause();
                }
                failures.add(formula + "\n    " + e.getMessage() + "\n    root: " + root);
            }
        }
        assertEquals(String.join("\n", failures), List.of(), failures);
    }
}
