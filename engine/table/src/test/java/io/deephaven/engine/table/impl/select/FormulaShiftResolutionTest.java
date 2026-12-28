//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.QueryLanguageParseException;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * Pins when {@code name_[i]} is a shifted read of column {@code name}: only when {@code name_} resolves to that
 * column's array, at top level or nested. A real column {@code name_} or a query-scope variable {@code name_} is read
 * as itself.
 */
public class FormulaShiftResolutionTest extends FormulaBackendTestBase {

    // Two rows; a three-element array, so index i + 1 is in range on both.
    private static final String ARRAY = "new int[]{100, 200, 300}";

    @Test
    public void shiftOnlyWhereTheNameIsAColumnArray() {
        QueryScope.addParam("Y_", new int[] {100, 200, 300});
        QueryScope.addParam("Z_", new int[] {100, 200, 300});
        QueryScope.addParam("foo", new int[] {1, 2, 3});
        QueryScope.addParam("foo_", new int[] {100, 200, 300});
        final Table pair = TableTools.emptyTable(2).update("X = 10 + i", "X_ = " + ARRAY);
        final Table arrayOnly = TableTools.emptyTable(2).update("X_ = " + ARRAY);
        final Table column = TableTools.emptyTable(2).update("Y = 10 + i");
        final Table plain = TableTools.emptyTable(2).update("A = i");

        final List<String> mismatches = new ArrayList<>();
        for (final Table t : List.of(pair, arrayOnly)) {
            final String where = t == pair ? "columns X, X_: " : "column X_ only: ";
            check(mismatches, where, t, "X_[i]", 100, 200);
            check(mismatches, where, t, "X_[i+1]", 200, 300);
            check(mismatches, where, t, "Math.abs(X_[i+1])", 200, 300);
            checkWhere(mismatches, where, t, "Math.abs(X_[i+1]) > 250", 1L);
        }
        // a query-scope array with no column of the shorter name
        check(mismatches, "scope Z_: ", plain, "Z_[i]", 100, 200);
        check(mismatches, "scope Z_: ", plain, "Math.abs(Z_[i+1])", 200, 300);
        checkWhere(mismatches, "scope Z_: ", plain, "Math.abs(Z_[i+1]) > 250", 1L);
        check(mismatches, "scope foo, foo_: ", plain, "foo[i+1]", 2, 3);
        check(mismatches, "scope foo, foo_: ", plain, "foo_[i+1]", 200, 300);
        // a column Y: Y_ is its array, which hides the query-scope Y_, so these are shifts
        check(mismatches, "column Y, scope Y_: ", column, "Y_[i-1]", null, 10);
        check(mismatches, "column Y, scope Y_: ", column, "Math.abs(Y_[i+1])", 11, null);
        checkWhere(mismatches, "column Y, scope Y_: ", column, "Math.abs(Y_[i-1]) == 10", 1L);
        // nothing named Q or Q_: an unknown variable, not a missing column
        final Throwable unknown = failure("formula Q_[i-1]", () -> formulaValues(plain, "Q_[i-1]"));
        if (!hasParseFailureNaming(unknown, "Q_")) {
            mismatches.add("unknown: Q_[i-1] threw " + unknown);
        }
        assertEquals("", String.join("\n", mismatches));
    }

    private static void check(final List<String> mismatches, final String where, final Table t, final String expr,
            final Object... expected) {
        try {
            final List<Object> values = formulaValues(t, expr);
            if (!Arrays.asList(expected).equals(values)) {
                mismatches.add(where + expr + " gave " + values);
            }
        } catch (final RuntimeException e) {
            mismatches.add(where + expr + " threw " + root(e));
        }
    }

    private static void checkWhere(final List<String> mismatches, final String where, final Table t,
            final String filter, final Long... expected) {
        try {
            final List<Long> kept = wherePositions(t, filter);
            if (!Arrays.asList(expected).equals(kept)) {
                mismatches.add(where + "where " + filter + " kept " + kept);
            }
        } catch (final RuntimeException e) {
            mismatches.add(where + "where " + filter + " threw " + root(e));
        }
    }

    private static boolean hasParseFailureNaming(final Throwable failure, final String name) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof QueryLanguageParseException && String.valueOf(t.getMessage()).contains(name)) {
                return true;
            }
        }
        return false;
    }

    private static String root(final Throwable e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + String.valueOf(root.getMessage()).lines().findFirst()
                .orElse("");
    }
}
