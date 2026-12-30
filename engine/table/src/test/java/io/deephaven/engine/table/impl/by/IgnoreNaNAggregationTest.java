//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.testutil.ColumnInfo;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.EvalNuggetInterface;
import io.deephaven.engine.testutil.generator.DoubleGenerator;
import io.deephaven.engine.testutil.generator.FloatGenerator;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.SetGenerator;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.TableTools;
import org.junit.Rule;
import org.junit.Test;

import java.util.List;
import java.util.Random;
import java.util.function.UnaryOperator;

import static io.deephaven.api.agg.Aggregation.AggMax;
import static io.deephaven.api.agg.Aggregation.AggMed;
import static io.deephaven.api.agg.Aggregation.AggMin;
import static io.deephaven.api.agg.Aggregation.AggPct;
import static io.deephaven.api.agg.Aggregation.PctOut;
import static io.deephaven.engine.testutil.TstUtils.addToTable;
import static io.deephaven.engine.testutil.TstUtils.assertTableEquals;
import static io.deephaven.engine.testutil.TstUtils.getTable;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.testutil.TstUtils.initColumnInfos;
import static io.deephaven.engine.testutil.TstUtils.removeRows;
import static io.deephaven.engine.testutil.TstUtils.testRefreshingTable;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_FLOAT;

/**
 * Checks the {@code ignoreNaN} option of the median, percentile, min and max aggregations, and the configuration
 * defaults that apply when a spec does not specify the option. Ignoring NaN must match aggregating a column whose NaN
 * values have been replaced with null, for every kind of input table.
 */
public class IgnoreNaNAggregationTest {

    private static final double NAN = Double.NaN;
    private static final float NAN_F = Float.NaN;

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    /**
     * The kinds of input table, which select different operators.
     */
    private enum InputKind {
        STATIC, ADD_ONLY, BLINK, REFRESHING
    }

    private static Table makeInput(final Table data, final InputKind kind) {
        final QueryTable result = new QueryTable(data.getRowSet().copy().toTracking(), data.getColumnSourceMap());
        if (kind == InputKind.STATIC) {
            return result;
        }
        result.setRefreshing(true);
        if (kind == InputKind.ADD_ONLY) {
            return result.assertAddOnly();
        }
        if (kind == InputKind.BLINK) {
            result.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);
        }
        return result;
    }

    private static List<Aggregation> aggregations(final boolean ignoreNaN) {
        return List.of(
                AggMin(ignoreNaN, "MnD=D", "MnF=F"),
                AggMax(ignoreNaN, "MxD=D", "MxF=F"),
                AggMed(true, ignoreNaN, "MedD=D", "MedF=F"),
                AggPct(0.0, false, ignoreNaN, "PD=D", "PF=F"));
    }

    private static Table mixedGroups() {
        return newTable(
                stringCol("K", "null", "null", "nan", "nan", "nanNull", "nanNull", "mixed", "mixed", "mixed", "mixed",
                        "nanFirst", "nanFirst", "real", "real", "real"),
                doubleCol("D", NULL_DOUBLE, NULL_DOUBLE, NAN, NAN, NAN, NULL_DOUBLE, 1, NULL_DOUBLE, 3, NAN,
                        NAN, -2, 4, 5, 6),
                floatCol("F", NULL_FLOAT, NULL_FLOAT, NAN_F, NAN_F, NAN_F, NULL_FLOAT, 1, NULL_FLOAT, 3, NAN_F,
                        NAN_F, -2, 4, 5, 6));
    }

    private static final String[] GROUPS = {"null", "nan", "nanNull", "mixed", "nanFirst", "real"};

    private static Table expected(final double[] min, final double[] max, final double[] med) {
        return newTable(
                stringCol("K", GROUPS),
                doubleCol("MnD", min), floatCol("MnF", toFloat(min)),
                doubleCol("MxD", max), floatCol("MxF", toFloat(max)),
                doubleCol("MedD", med), floatCol("MedF", toFloat(med)),
                doubleCol("PD", min), floatCol("PF", toFloat(min)));
    }

    private static float[] toFloat(final double[] values) {
        final float[] result = new float[values.length];
        for (int ii = 0; ii < values.length; ++ii) {
            result[ii] = values[ii] == NULL_DOUBLE ? NULL_FLOAT : (float) values[ii];
        }
        return result;
    }

    private static Table expectedIgnoring() {
        return expected(
                new double[] {NULL_DOUBLE, NULL_DOUBLE, NULL_DOUBLE, 1, -2, 4},
                new double[] {NULL_DOUBLE, NULL_DOUBLE, NULL_DOUBLE, 3, -2, 6},
                new double[] {NULL_DOUBLE, NULL_DOUBLE, NULL_DOUBLE, 2, -2, 5});
    }

    private static Table expectedPoisoned() {
        return expected(
                new double[] {NULL_DOUBLE, NAN, NAN, NAN, NAN, 4},
                new double[] {NULL_DOUBLE, NAN, NAN, NAN, NAN, 6},
                new double[] {NULL_DOUBLE, NAN, NAN, NAN, NAN, 5});
    }

    @Test
    public void testGroups() {
        for (final InputKind kind : InputKind.values()) {
            final Table input = makeInput(mixedGroups(), kind);
            assertTableEquals(kind + " ignoring", expectedIgnoring(), input.aggBy(aggregations(true), "K"));
            assertTableEquals(kind + " not ignoring", expectedPoisoned(), input.aggBy(aggregations(false), "K"));
        }
    }

    @Test
    public void testUnkeyed() {
        for (final InputKind kind : InputKind.values()) {
            for (final String group : GROUPS) {
                final Table data = mixedGroups().where("K = `" + group + "`");
                final Table input = makeInput(data, kind);
                assertTableEquals(kind + " ignoring " + group,
                        expectedIgnoring().where("K = `" + group + "`").dropColumns("K"),
                        input.aggBy(aggregations(true)));
                assertTableEquals(kind + " not ignoring " + group,
                        expectedPoisoned().where("K = `" + group + "`").dropColumns("K"),
                        input.aggBy(aggregations(false)));
            }
        }
    }

    @Test
    public void testPercentileOutputs() {
        final Table input = mixedGroups();
        assertTableEquals(
                input.aggBy(List.of(AggPct(0.25, true, true, "A=D"), AggPct(0.9, true, true, "B=D")), "K"),
                input.aggBy(AggPct("D", true, true, PctOut(0.25, "A"), PctOut(0.9, "B")), "K"));
    }

    private static void withDefaults(final boolean minMax, final boolean percentile, final Runnable runnable) {
        final boolean oldMinMax = AggregationProcessor.MIN_MAX_IGNORE_NAN;
        final boolean oldPercentile = AggregationProcessor.PERCENTILE_IGNORE_NAN;
        try {
            AggregationProcessor.MIN_MAX_IGNORE_NAN = minMax;
            AggregationProcessor.PERCENTILE_IGNORE_NAN = percentile;
            runnable.run();
        } finally {
            AggregationProcessor.MIN_MAX_IGNORE_NAN = oldMinMax;
            AggregationProcessor.PERCENTILE_IGNORE_NAN = oldPercentile;
        }
    }

    /**
     * Existing factories and operations follow the configuration defaults, and an explicit value overrides a default in
     * either direction. Each check makes a new input table, because an aggregation is memoized by its specs, which do
     * not reflect the defaults.
     */
    @Test
    public void testDefaults() {
        final List<Aggregation> minMax = List.of(AggMin("MnD=D", "MnF=F"), AggMax("MxD=D", "MxF=F"));
        final List<Aggregation> percentile = List.of(
                AggMed("MedD=D", "MedF=F"), AggMed(true, "Med2D=D"), AggPct(0.0, "PD=D", "PF=F"),
                AggPct(0.0, false, "P2D=D"), AggPct("D", PctOut(0.0, "P3D")), AggPct("D", false, PctOut(0.0, "P4D")));
        for (final InputKind kind : InputKind.values()) {
            for (final boolean minMaxDefault : new boolean[] {false, true}) {
                for (final boolean percentileDefault : new boolean[] {false, true}) {
                    withDefaults(minMaxDefault, percentileDefault, () -> {
                        final Table minMaxExpected = minMaxDefault ? expectedIgnoring() : expectedPoisoned();
                        final Table percentileExpected = percentileDefault ? expectedIgnoring() : expectedPoisoned();

                        assertTableEquals(minMaxExpected.view("K", "MnD", "MnF", "MxD", "MxF"),
                                makeInput(mixedGroups(), kind).aggBy(minMax, "K"));
                        assertTableEquals(
                                percentileExpected.view("K", "MedD", "MedF", "Med2D=MedD", "PD", "PF", "P2D=PD",
                                        "P3D=PD", "P4D=PD"),
                                makeInput(mixedGroups(), kind).aggBy(percentile, "K"));

                        final Table input = makeInput(mixedGroups(), kind);
                        assertTableEquals(minMaxExpected.view("K", "D=MnD", "F=MnF"), input.minBy("K"));
                        assertTableEquals(minMaxExpected.view("K", "D=MxD", "F=MxF"), input.maxBy("K"));
                        assertTableEquals(percentileExpected.view("K", "D=MedD", "F=MedF"), input.medianBy("K"));

                        assertTableEquals(expectedIgnoring(), input.aggBy(aggregations(true), "K"));
                        assertTableEquals(expectedPoisoned(), input.aggBy(aggregations(false), "K"));
                        assertTableEquals(expectedIgnoring().view("K", "D=MxD", "F=MxF"),
                                input.aggAllBy(AggSpec.max(true), "K"));
                        assertTableEquals(expectedPoisoned().view("K", "D=MxD", "F=MxF"),
                                input.aggAllBy(AggSpec.max(false), "K"));
                    });
                }
            }
        }
    }

    /**
     * A refreshing min and max of one column share sets, but only when both treat NaN alike.
     */
    @Test
    public void testMixedOptionsOnOneColumn() {
        final List<Aggregation> mixed = List.of(
                AggMin(true, "MnI=D"), AggMax(false, "MxP=D"), AggMax(true, "MxI=D"), AggMin(false, "MnP=D"));
        for (final InputKind kind : InputKind.values()) {
            assertTableEquals(
                    expectedIgnoring().view("K", "MnI=MnD", "MxI=MxD").naturalJoin(
                            expectedPoisoned().view("K", "MxP=MxD", "MnP=MnD"), "K")
                            .view("K", "MnI", "MxP", "MxI", "MnP"),
                    makeInput(mixedGroups(), kind).aggBy(mixed, "K"));
        }
    }

    /**
     * Step one group through updates that add, modify and remove NaN values.
     */
    @Test
    public void testNaNTransitions() {
        final QueryTable source = testRefreshingTable(i(10).toTracking(),
                stringCol("K", "a"), doubleCol("D", NAN), floatCol("F", NAN_F));
        final Table ignoring = source.aggBy(aggregations(true), "K");
        final Table poisoned = source.aggBy(aggregations(false), "K");
        checkGroup(ignoring, NULL_DOUBLE, NULL_DOUBLE, NULL_DOUBLE);
        checkGroup(poisoned, NAN, NAN, NAN);

        // modify NaN to a real value
        put(source, i(), i(10), 5);
        checkGroup(ignoring, 5, 5, 5);
        checkGroup(poisoned, 5, 5, 5);

        // add NaN next to a real value
        put(source, i(20), i(), NAN);
        checkGroup(ignoring, 5, 5, 5);
        checkGroup(poisoned, NAN, NAN, NAN);

        // add a real value next to NaN
        put(source, i(30), i(), 7);
        checkGroup(ignoring, 5, 7, 6);
        checkGroup(poisoned, NAN, NAN, NAN);

        // modify a real value to NaN
        put(source, i(), i(10), NAN);
        checkGroup(ignoring, 7, 7, 7);
        checkGroup(poisoned, NAN, NAN, NAN);

        // modify the last real value to null, leaving only NaN and null
        put(source, i(), i(30), NULL_DOUBLE);
        checkGroup(ignoring, NULL_DOUBLE, NULL_DOUBLE, NULL_DOUBLE);
        checkGroup(poisoned, NAN, NAN, NAN);

        // modify null to a real value
        put(source, i(), i(30), 9);
        checkGroup(ignoring, 9, 9, 9);
        checkGroup(poisoned, NAN, NAN, NAN);

        // remove every NaN
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(source, i(10, 20));
            source.notifyListeners(i(), i(10, 20), i());
        });
        checkGroup(ignoring, 9, 9, 9);
        checkGroup(poisoned, 9, 9, 9);
    }

    private static void put(final QueryTable source, final RowSet added, final RowSet modified, final double value) {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(source, added.union(modified), stringCol("K", "a"), doubleCol("D", value),
                    floatCol("F", value == NULL_DOUBLE ? NULL_FLOAT : (float) value));
            source.notifyListeners(added, i(), modified);
        });
    }

    private static void checkGroup(final Table actual, final double min, final double max, final double med) {
        assertTableEquals(newTable(
                stringCol("K", "a"),
                doubleCol("MnD", min), floatCol("MnF", toFloat(new double[] {min})),
                doubleCol("MxD", max), floatCol("MxF", toFloat(new double[] {max})),
                doubleCol("MedD", med), floatCol("MedF", toFloat(new double[] {med})),
                doubleCol("PD", min), floatCol("PF", toFloat(new double[] {min}))), actual);
    }

    private static Table replaceNaN(final Table table) {
        return table.updateView("D = isNaN(D) ? NULL_DOUBLE : D", "F = isNaN(F) ? NULL_FLOAT : F");
    }

    /**
     * Compares an operation on a refreshing table that ignores NaN with the same operation on a column whose NaN values
     * are replaced with null, both incrementally and on a static snapshot.
     */
    private static final class ReplacementComparison implements EvalNuggetInterface {
        private final QueryTable source;
        private final UnaryOperator<Table> operation;
        private final Table ignoring;
        private final Table replaced;

        private ReplacementComparison(final QueryTable source, final UnaryOperator<Table> operation) {
            this.source = source;
            this.operation = operation;
            ignoring = operation.apply(source);
            replaced = operation.apply(replaceNaN(source));
        }

        @Override
        public void validate(final String msg) {
            assertTableEquals(msg + " incremental", replaced, ignoring);
            assertTableEquals(msg + " static", operation.apply(replaceNaN(source.snapshot())), ignoring);
            assertTableEquals(msg + " static ignoring", operation.apply(source.snapshot()), ignoring);
        }

        @Override
        public void show() {
            TableTools.showWithRowSet(ignoring);
        }
    }

    /**
     * Compares the root and the first level of a refreshing two-key rollup with plain aggregations by the same specs.
     */
    private static final class RollupComparison implements EvalNuggetInterface {
        private static final List<Aggregation> AGGREGATIONS = List.of(
                AggMin(true, "MnI=D", "MnIF=F"), AggMax(true, "MxI=D", "MxIF=F"),
                AggMin(false, "MnP=D", "MnPF=F"), AggMax(false, "MxP=D", "MxPF=F"));
        private static final String[] VALUES = {"MnI", "MnIF", "MxI", "MxIF", "MnP", "MnPF", "MxP", "MxPF"};

        private final QueryTable source;
        private final Table root;

        private RollupComparison(final QueryTable source) {
            this.source = source;
            root = source.rollup(AGGREGATIONS, false, "K", "K2").getRoot();
        }

        @Override
        public void validate(final String msg) {
            if (source.isEmpty()) {
                return;
            }
            final Table snapshot = source.snapshot();
            assertTableEquals(msg + " root", snapshot.aggBy(AGGREGATIONS), root.view(VALUES));
            final Table level = (Table) root.getColumnSource(RollupConstants.ROLLUP_COLUMN_SUFFIX)
                    .get(root.getRowSet().firstRowKey());
            assertTableEquals(msg + " level", snapshot.aggBy(AGGREGATIONS, "K").sort("K").view(VALUES),
                    level.sort("K").view(VALUES));
        }

        @Override
        public void show() {
            TableTools.showWithRowSet(root);
        }
    }

    private void checkIncremental(final int size, final int steps, final int seed) {
        final Random random = new Random(seed);
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"K", "K2", "D", "F"},
                new SetGenerator<>("a", "b", "c", "d", "e", "f"),
                new IntGenerator(0, 5),
                new DoubleGenerator(-100, 100, 0.2, 0.5),
                new FloatGenerator(-100, 100, 0.2, 0.5));
        final QueryTable table = getTable(size, random, columnInfo);
        final EvalNuggetInterface[] nuggets = {
                new ReplacementComparison(table, t -> t.aggBy(aggregations(true), "K").sort("K")),
                new ReplacementComparison(table, t -> t.aggBy(aggregations(true), "K", "K2").sort("K", "K2")),
                new ReplacementComparison(table, t -> t.aggBy(aggregations(true))),
                new RollupComparison(table),
        };
        for (int step = 0; step < steps; ++step) {
            RefreshingTableTestCase.simulateShiftAwareStep(size, random, table, columnInfo, nuggets);
        }
    }

    @Test
    public void testIncremental() {
        for (int seed = 0; seed < 5; ++seed) {
            checkIncremental(20, 30, seed);
        }
        checkIncremental(2_000, 10, 0);
    }
}
