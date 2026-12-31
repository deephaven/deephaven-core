//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * Runs each test under every formula backend, checking an expression both as a column formula and as a
 * {@link ConditionFilter}.
 */
@RunWith(Parameterized.class)
public abstract class FormulaBackendTestBase {

    public enum Backend {
        JAVAC(false, true), JAVAC_KERNEL(true, true),
        /** The replacement backend; skipped until it exists. */
        HANDLES(false, false);

        private final boolean useKernelFormulas;
        private final boolean available;

        Backend(final boolean useKernelFormulas, final boolean available) {
            this.useKernelFormulas = useKernelFormulas;
            this.available = available;
        }
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> backends() {
        final List<Object[]> result = new ArrayList<>();
        for (final Backend backend : Backend.values()) {
            result.add(new Object[] {backend});
        }
        return result;
    }

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    @Parameterized.Parameter
    public Backend backend;

    private boolean savedUseKernelFormulas;

    @Before
    public void setUpBackend() {
        Assume.assumeTrue(backend + " is not built yet", backend.available);
        savedUseKernelFormulas = DhFormulaColumn.useKernelFormulasProperty;
        DhFormulaColumn.useKernelFormulasProperty = backend.useKernelFormulas;
    }

    @After
    public void tearDownBackend() {
        if (backend.available) {
            DhFormulaColumn.useKernelFormulasProperty = savedUseKernelFormulas;
        }
    }

    /** The values of {@code expr} as a column formula over {@code source}, boxed, in row order. */
    protected static List<Object> formulaValues(final Table source, final String expr) {
        final Table result = source.update("R = " + expr);
        final ColumnSource<?> column = result.getColumnSource("R");
        final List<Object> values = new ArrayList<>();
        result.getRowSet().forAllRowKeys(k -> values.add(column.get(k)));
        return values;
    }

    /** The column type of {@code expr} as a column formula over {@code source}. */
    protected static Class<?> formulaType(final Table source, final String expr) {
        return source.update("R = " + expr).getDefinition().getColumn("R").getDataType();
    }

    /** The row positions of {@code source} kept by {@code predicate} as a {@link ConditionFilter}. */
    protected static List<Long> filterPositions(final Table source, final String predicate) {
        return positions(source.update("__Pos = ii").where(ConditionFilter.createConditionFilter(predicate)));
    }

    /** The row positions of {@code source} kept by {@code where(filter)}, whichever filter the string becomes. */
    protected static List<Long> wherePositions(final Table source, final String filter) {
        return positions(source.update("__Pos = ii").where(filter));
    }

    private static List<Long> positions(final Table kept) {
        final ColumnSource<?> pos = kept.getColumnSource("__Pos");
        final List<Long> positions = new ArrayList<>();
        kept.getRowSet().forAllRowKeys(k -> positions.add(pos.getLong(k)));
        return positions;
    }

    /**
     * Asserts {@code expr} gives {@code expected} as a column formula, and the same values inside a
     * {@link ConditionFilter}. A {@code Boolean} expression without nulls is also checked as the predicate itself; a
     * null predicate result throws in a filter today, so tests assert that case separately.
     */
    protected static void assertFormulaAndFilter(final Table source, final String expr, final Object... expected) {
        final List<Object> values = formulaValues(source, expr);
        assertEquals("formula " + expr, Arrays.asList(expected), values);

        final List<Long> all = new ArrayList<>();
        for (long i = 0; i < source.size(); i++) {
            all.add(i);
        }
        assertEquals("filter java.util.Objects.equals((" + expr + "), R)", all,
                filterPositions(source.update("R = " + expr), "java.util.Objects.equals((" + expr + "), R)"));

        if (values.stream().allMatch(v -> v instanceof Boolean)) {
            final List<Long> kept = new ArrayList<>();
            for (int i = 0; i < values.size(); i++) {
                if (Boolean.TRUE.equals(values.get(i))) {
                    kept.add((long) i);
                }
            }
            assertEquals("filter " + expr, kept, filterPositions(source, expr));
        }
    }

    /**
     * Asserts {@code expr} throws with a cause of {@code causeType}, both as a column formula and inside a
     * {@link ConditionFilter}. Returns the formula's exception.
     */
    protected static RuntimeException assertFormulaAndFilterThrow(final Table source, final String expr,
            final Class<? extends Throwable> causeType) {
        return assertFormulaAndFilterThrow(source, expr, causeType, "");
    }

    /** As above, and the cause's message contains {@code messagePart} in both. */
    protected static RuntimeException assertFormulaAndFilterThrow(final Table source, final String expr,
            final Class<? extends Throwable> causeType, final String messagePart) {
        final RuntimeException formulaFailure = formulaFailure(source, expr);
        assertCause("formula " + expr, formulaFailure, causeType, messagePart);
        final String predicate = "java.util.Objects.equals((" + expr + "), null)";
        assertCause("filter " + predicate, filterFailure(source, predicate), causeType, messagePart);
        return formulaFailure;
    }

    /** The exception {@code expr} throws as a column formula over {@code source}. */
    protected static RuntimeException formulaFailure(final Table source, final String expr) {
        return failure("formula " + expr, () -> formulaValues(source, expr));
    }

    /** The exception {@code predicate} throws as a {@link ConditionFilter} over {@code source}. */
    protected static RuntimeException filterFailure(final Table source, final String predicate) {
        return failure("filter " + predicate, () -> filterPositions(source, predicate));
    }

    /**
     * Asserts {@code failure}'s cause chain holds some {@code causeType} whose message contains {@code messagePart}.
     */
    protected static void assertCause(final String what, final Throwable failure,
            final Class<? extends Throwable> causeType, final String messagePart) {
        Throwable sameType = null;
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (causeType.isInstance(t)) {
                if (String.valueOf(t.getMessage()).contains(messagePart)) {
                    return;
                }
                sameType = sameType == null ? t : sameType;
            }
        }
        if (sameType != null) {
            throw new AssertionError(what + ": " + causeType.getSimpleName() + " message lacks \"" + messagePart
                    + "\": " + sameType.getMessage(), failure);
        }
        throw new AssertionError(what + ": expected a " + causeType.getSimpleName() + " in the cause chain", failure);
    }

    /** The exception {@code action} throws; fails naming {@code what} if it throws nothing. */
    protected static RuntimeException failure(final String what, final Runnable action) {
        try {
            action.run();
        } catch (final RuntimeException e) {
            return e;
        }
        fail(what + ": nothing thrown");
        return null;
    }
}
