//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Pins that a qualified class name is a class even when a query-scope param is named like its first segment, as
 * {@code import io} makes {@code io} in a Python session. Java reads the segment as the variable (JLS 6.4.2).
 */
public class FormulaClassNameScopeTest extends FormulaBackendTestBase {

    @Test
    public void classNameBeatsAParamNamedLikeItsPackage() {
        QueryScope.addParam("java", 5);
        QueryScope.addParam("io", "x");
        final Table source = TableTools.emptyTable(1);
        final List<String> failures = new ArrayList<>();
        for (final Object[] c : new Object[][] {{"java.lang.Math.abs(-3)", 3},
                {"io.deephaven.util.QueryConstants.NULL_INT == NULL_INT", true}}) {
            try {
                assertFormulaAndFilter(source, (String) c[0], c[1]);
            } catch (final AssertionError | RuntimeException e) {
                Throwable root = e;
                while (root.getCause() != null) {
                    root = root.getCause();
                }
                failures.add(c[0] + ": " + String.valueOf(root.getMessage()).lines()
                        .filter(l -> l.contains("dereferenced") || l.contains("cannot")).findFirst()
                        .orElse(String.valueOf(root.getMessage())));
            }
        }
        assertEquals(List.of(), failures);
    }
}
