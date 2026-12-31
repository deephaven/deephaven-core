//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.exceptions.TableInitializationException;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Before;
import org.junit.Test;

import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins what a user sees when their own code throws inside a formula or filter: a {@link FormulaEvaluationException}
 * naming the formula, caused directly by the user's exception with the user's method as its top frame. A new backend
 * must give at least this much.
 */
public class FormulaEvaluationErrorTest extends FormulaBackendTestBase {

    public static class Boom {
        public static int boom(final int x) {
            if (x == 2) {
                throw new IllegalStateException("boom at " + x);
            }
            return x;
        }
    }

    @Before
    public void importBoom() {
        ExecutionContext.getContext().getQueryLibrary().importClass(Boom.class);
    }

    private static Table source() {
        return TableTools.newTable(intCol("X", 1, 2, 3));
    }

    // The kernel path leaves out the column name; the new backend must include it.
    private String formulaMessage() {
        return backend == Backend.JAVAC_KERNEL ? "In formula: Boom.boom(X)" : "In formula: R = Boom.boom(X)";
    }

    @Test
    public void updateFailureNamesFormulaAndKeepsUserException() {
        final RuntimeException failure = formulaFailure(source(), "Boom.boom(X)");
        assertEquals(TableInitializationException.class, failure.getClass());
        assertUserFailure("update", failure.getCause(), formulaMessage());
    }

    @Test
    public void viewGetFailureNamesFormulaAndKeepsUserException() {
        final ColumnSource<?> column = source().view("R = Boom.boom(X)").getColumnSource("R");
        assertUserFailure("view get", failure("view get", () -> column.get(1)), formulaMessage());
    }

    @Test
    public void filterFailureNamesFilterAndKeepsUserException() {
        final RuntimeException failure = filterFailure(source(), "Boom.boom(X) > 0");
        assertEquals(TableInitializationException.class, failure.getClass());
        assertUserFailure("where", failure.getCause(),
                "java.lang.IllegalStateException encountered in filter={ Boom.boom(X) > 0 }");
    }

    /** {@code wrapper} has {@code message} and is caused by Boom's exception, whose top frame is Boom.boom. */
    private static void assertUserFailure(final String what, final Throwable wrapper, final String message) {
        assertEquals(what + " wrapper", FormulaEvaluationException.class, wrapper.getClass());
        assertEquals(what + " message", message, wrapper.getMessage());
        final Throwable user = wrapper.getCause();
        assertEquals(what + " cause", IllegalStateException.class, user.getClass());
        assertEquals(what + " cause message", "boom at 2", user.getMessage());
        final StackTraceElement top = user.getStackTrace()[0];
        assertEquals(what + " top frame", Boom.class.getName() + ".boom",
                top.getClassName() + "." + top.getMethodName());
    }
}
