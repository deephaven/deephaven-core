//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.UncheckedDeephavenException;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import io.deephaven.time.DateTimeUtils;
import org.junit.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static io.deephaven.engine.util.TableTools.instantCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;

/**
 * Pins that a column or query-scope param named like a local of the javac-generated code fails to compile, for each
 * name the generators use; any other name computes correctly. The new backend has no generated locals, so there every
 * name must work.
 */
public class FormulaGeneratedNameCollisionTest extends FormulaBackendTestBase {

    // The double-underscore names in DhFormulaColumn, ConditionFilter and the codegen/formula templates.
    private static final List<String> NAMES = List.of("__dest", "__context", "__rowSequence", "__typedContext",
            "__my_i__", "__destination", "__chunkPos", "__chunkCapacity", "__rowSet", "__params", "__typedDestination",
            "__results", "__iChunk", "__newResult", "__iiChunk", "__count", "__chunk__col__X", "__chunkSize",
            "__columnName", "__subContext", "__sources", "__size", "__lazyKey", "__inputChunks", "__e",
            "__chunkPosHolder", "__intSize", "__indices", "__columnsToData", "__vectors", "__usePrev", "__unusedKey",
            "__table", "__rowSequenceRowSet", "__result", "__maxChunkSize", "__lazy", "__fullSet", "__columnChunk",
            "__temp0", "__temp1");

    // The names that fail to compile today, measured 2026-12-05.
    private static final Set<String> FORMULA_COLUMN = Set.of("__chunkCapacity", "__rowSet", "__params", "__columnName",
            "__e", "__columnsToData", "__lazy", "__temp0");
    private static final Set<String> FORMULA_PARAM = Set.of("__rowSet", "__params", "__columnName", "__columnsToData",
            "__lazy");
    private static final Set<String> KERNEL_COLUMN = Set.of("__e");
    private static final Set<String> KERNEL_PARAM = Set.of("__params", "__vectors");
    private static final Set<String> FILTER_COLUMN = Set.of("__context", "__my_i__", "__results", "__newResult",
            "__count", "__chunkSize", "__size", "__inputChunks", "__indices", "__result");
    private static final Set<String> FILTER_PARAM = Set.of("__context", "__results", "__newResult", "__inputChunks",
            "__indices", "__result");

    private Set<String> colliding(final Set<String> formula, final Set<String> kernel) {
        switch (backend) {
            case JAVAC:
                return formula;
            case JAVAC_KERNEL:
                return kernel;
            default:
                return Set.of();
        }
    }

    private Set<String> collidingInFilters(final Set<String> filter) {
        return backend == Backend.HANDLES ? Set.of() : filter;
    }

    /** Column {@code name} = 1, 2 when {@code asColumn}, else param {@code name} = 5; column X = 10, 20. */
    private static Table source(final String name, final boolean asColumn) {
        if (asColumn) {
            return TableTools.newTable(intCol(name, 1, 2), intCol("X", 10, 20));
        }
        QueryScope.addParam(name, 5);
        return TableTools.newTable(intCol("X", 10, 20));
    }

    /** For each name, either the compile error (when colliding) or {@code expected}; returns the mismatches. */
    private static List<String> check(final Set<String> colliding, final boolean asColumn,
            final Function<String, String> expr, final Function<Table, Function<String, Object>> eval,
            final Object expected) {
        final List<String> mismatches = new ArrayList<>();
        for (final String name : NAMES) {
            final Table source = source(name, asColumn);
            final String e = expr.apply(name);
            try {
                final Object got = eval.apply(source).apply(e);
                if (colliding.contains(name)) {
                    mismatches.add(e + ": expected a compile error, got " + got);
                } else if (!expected.equals(got)) {
                    mismatches.add(e + ": got " + got);
                }
            } catch (final RuntimeException failure) {
                if (!colliding.contains(name)) {
                    mismatches.add(e + ": threw " + failure);
                } else if (!isJava25CompletionFailure(failure)) {
                    assertCause(e, failure, UncheckedDeephavenException.class, "Error Compiling");
                }
            }
        }
        return mismatches;
    }

    /**
     * A javac 25 bug, irrelevant once formulas no longer compile with javac: for some of these collisions javac 25
     * throws {@code Symbol$CompletionFailure} out of {@code JavacTask.call()} instead of reporting an error, and that
     * exception's {@code getMessage()} throws (its diagnostic is null). The formula still fails to compile, which is
     * what this test pins, so on Java 25 that failure counts; its message is never read.
     */
    private static boolean isJava25CompletionFailure(final Throwable failure) {
        if (Runtime.version().feature() != 25) {
            return false;
        }
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t.getClass().getName().equals("com.sun.tools.javac.code.Symbol$CompletionFailure")) {
                return true;
            }
        }
        return false;
    }

    @Test
    public void formulaColumns() {
        assertEquals(List.of(), check(colliding(FORMULA_COLUMN, KERNEL_COLUMN), true, n -> n + " + X",
                t -> e -> formulaValues(t, e), List.of(11, 22)));
    }

    @Test
    public void formulaParams() {
        assertEquals(List.of(), check(colliding(FORMULA_PARAM, KERNEL_PARAM), false, n -> n + " + X",
                t -> e -> formulaValues(t, e), List.of(15, 25)));
    }

    @Test
    public void filterColumns() {
        assertEquals(List.of(), check(collidingInFilters(FILTER_COLUMN), true, n -> n + " + X > 12",
                t -> e -> filterPositions(t, e), List.of(1L)));
    }

    @Test
    public void filterParams() {
        assertEquals(List.of(), check(collidingInFilters(FILTER_PARAM), false, n -> n + " + X > 16",
                t -> e -> filterPositions(t, e), List.of(1L)));
    }

    // A time literal's variable (_instant0, ...) is named apart from the formula's own names, columns and params.
    @Test
    public void timeLiteralNamesDoNotCollide() {
        final Instant y2019 = DateTimeUtils.parseInstant("2019-01-01T00:00:00 UTC");
        final Instant y2021 = DateTimeUtils.parseInstant("2021-01-01T00:00:00 UTC");
        final String after2020 = " > '2020-01-01T00:00:00 UTC'";
        final List<String> mismatches = new ArrayList<>();
        final Table column = TableTools.newTable(instantCol("_instant0", y2019, y2021));
        expect(mismatches, "column", column, "_instant0" + after2020, List.of(false, true), List.of(1L));
        final Table unnamed = TableTools.newTable(instantCol("_instant0", y2021, y2021), instantCol("T", y2019, y2021));
        expect(mismatches, "unnamed column", unnamed, "T" + after2020, List.of(false, true), List.of(1L));
        QueryScope.addParam("_instant0", y2021);
        expect(mismatches, "param", TableTools.newTable(intCol("X", 1, 2)), "_instant0" + after2020,
                List.of(true, true), List.of(0L, 1L));
        assertEquals(List.of(), mismatches);
    }

    private static void expect(final List<String> mismatches, final String what, final Table source,
            final String expr, final List<Object> values, final List<Long> positions) {
        try {
            final List<Object> got = formulaValues(source, expr);
            if (!values.equals(got)) {
                mismatches.add(what + " formula " + expr + ": got " + got);
            }
            final List<Long> kept = filterPositions(source, expr);
            if (!positions.equals(kept)) {
                mismatches.add(what + " filter " + expr + ": kept " + kept);
            }
        } catch (final RuntimeException failure) {
            mismatches.add(what + " " + expr + ": threw " + failure);
        }
    }
}
