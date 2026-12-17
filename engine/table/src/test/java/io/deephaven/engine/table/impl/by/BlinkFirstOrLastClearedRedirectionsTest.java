//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.api.ColumnName;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.TableCreatorImpl;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.qst.table.EmptyTable;
import org.jetbrains.annotations.NotNull;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.lang.ref.SoftReference;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.deephaven.api.agg.Aggregation.AggFirst;
import static io.deephaven.api.agg.Aggregation.AggLast;
import static io.deephaven.api.agg.Aggregation.AggSortedFirst;
import static io.deephaven.api.agg.Aggregation.AggSortedLast;

/**
 * The blink first/last operators hold their per-step redirections through soft references, which the garbage collector
 * may clear between any two steps. These tests clear them before every step, and compare the results with the same
 * aggregation of a refreshing table that holds every row added so far.
 */
public class BlinkFirstOrLastClearedRedirectionsTest {

    private static final int INPUT_SIZE = 10_000;

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    private Table source;

    /**
     * The sort columns have many ties, so that the operators must also keep the right row among equal values.
     */
    @Before
    public void setUp() {
        source = TableCreatorImpl.create(EmptyTable.of(INPUT_SIZE).update(
                "Key = (int) (ii % 13)",
                "Sym = `S` + Key",
                "Order = (int) ((ii * 37) % 11)",
                "OrderS = `O` + ((ii * 53) % 7)",
                "Value = ii"));
    }

    @Test
    public void testSortedFirstAndLast() {
        testKeyedAndUnkeyed(List.of(AggSortedFirst("Order", "SF=Value"), AggSortedLast("Order", "SL=Value")));
        testKeyedAndUnkeyed(List.of(AggSortedFirst("OrderS", "SF=Value")));
        testKeyedAndUnkeyed(List.of(AggSortedLast("OrderS", "SL=Value")));
    }

    @Test
    public void testAllBlinkFirstOrLastOperators() {
        testKeyedAndUnkeyed(List.of(AggFirst("F=Value"), AggLast("L=Value"), AggSortedFirst("Order", "SF=Value"),
                AggSortedLast("OrderS", "SL=Value")));
    }

    @Test
    public void testInitialGroups() {
        testInitialGroups(false);
    }

    @Test
    public void testInitialGroupsPreserveEmpty() {
        testInitialGroups(true);
    }

    private void testInitialGroups(final boolean preserveEmpty) {
        final Table initialGroups = TableTools.newTable(TableTools.stringCol("Sym", "S3", "Missing", "S11"));
        for (final List<Aggregation> aggregations : List.of(
                List.<Aggregation>of(AggFirst("F=Value")),
                List.<Aggregation>of(AggLast("L=Value")),
                List.<Aggregation>of(AggSortedFirst("Order", "SF=Value")),
                List.of(AggFirst("F=Value"), AggLast("L=Value"), AggSortedFirst("Order", "SF=Value"),
                        AggSortedLast("OrderS", "SL=Value")))) {
            for (final long initialSize : new long[] {0, 300}) {
                doTest(aggregations, List.of(ColumnName.of("Sym")), preserveEmpty, initialGroups, initialSize);
            }
        }
    }

    @Test
    public void testUnkeyedPreserveEmpty() {
        for (final long initialSize : new long[] {0, 300}) {
            doTest(List.of(AggFirst("F=Value"), AggLast("L=Value"), AggSortedFirst("Order", "SF=Value"),
                    AggSortedLast("OrderS", "SL=Value")), List.of(), true, null, initialSize);
        }
    }

    private void testKeyedAndUnkeyed(@NotNull final List<? extends Aggregation> aggregations) {
        doTest(aggregations, List.of(ColumnName.of("Sym")), false, null, 0);
        doTest(aggregations, List.of(), false, null, 0);
    }

    /**
     * Add rows to a blink table in increasing row key order, a step at a time, clearing the soft references of every
     * blink first/last operator before each step, and compare after every step.
     *
     * @param initialSize The number of rows the tables hold when the aggregations are created
     */
    private void doTest(
            @NotNull final List<? extends Aggregation> aggregations,
            @NotNull final List<ColumnName> groupByColumns,
            final boolean preserveEmpty,
            final Table initialGroups,
            final long initialSize) {
        final RowSet initialRows = initialSize == 0 ? RowSetFactory.empty() : RowSetFactory.flat(initialSize);
        final QueryTable normal = new QueryTable(initialRows.copy().toTracking(), source.getColumnSourceMap());
        normal.setRefreshing(true);

        final QueryTable blink = new QueryTable(initialRows.copy().toTracking(), source.getColumnSourceMap());
        blink.setRefreshing(true);
        blink.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);

        final Table expected = normal.aggBy(aggregations, preserveEmpty, initialGroups, groupByColumns);
        final AggregationContextFactory factory = AggregationProcessor.forAggregation(aggregations);
        final List<AggregationContext> contexts = new ArrayList<>();
        final Table blinkResult = ChunkedOperatorAggregationHelper.aggregation(
                (table, requireStateChangeRecorder, groupByColumnNames) -> {
                    final AggregationContext context =
                            factory.makeAggregationContext(table, requireStateChangeRecorder, groupByColumnNames);
                    contexts.add(context);
                    return context;
                },
                blink, preserveEmpty, initialGroups, groupByColumns);
        TstUtils.assertTableEquals(expected, blinkResult);

        final Random random = new Random(0);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        long nextKey = initialSize;
        RowSet blinkLastInserted = initialRows;
        while (nextKey < INPUT_SIZE) {
            final long stepSize = random.nextInt(4) == 0 ? 0 : 1 + random.nextInt(200);
            final long lastKey = Math.min(INPUT_SIZE, nextKey + stepSize) - 1;
            final RowSet stepInserted =
                    lastKey < nextKey ? RowSetFactory.empty() : RowSetFactory.fromRange(nextKey, lastKey);
            nextKey = lastKey + 1;
            final RowSet finalBlinkLastInserted = blinkLastInserted;

            contexts.forEach(BlinkFirstOrLastClearedRedirectionsTest::clearSoftReferences);
            updateGraph.runWithinUnitTestCycle(() -> {
                if (stepInserted.isNonempty()) {
                    normal.getRowSet().writableCast().insert(stepInserted);
                    normal.notifyListeners(new TableUpdateImpl(stepInserted.copy(), RowSetFactory.empty(),
                            RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
                }
                if (stepInserted.isNonempty() || finalBlinkLastInserted.isNonempty()) {
                    blink.getRowSet().writableCast().update(stepInserted, finalBlinkLastInserted);
                    blink.notifyListeners(new TableUpdateImpl(stepInserted.copy(), finalBlinkLastInserted.copy(),
                            RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
                }
            });
            TstUtils.assertTableEquals(expected, blinkResult);
            blinkLastInserted = stepInserted;
        }
    }

    /**
     * Clear every soft reference that a blink first/last operator of {@code context} holds, as the garbage collector
     * may.
     */
    private static void clearSoftReferences(@NotNull final AggregationContext context) {
        for (final IterativeChunkedAggregationOperator operator : context.operators) {
            if (!(operator instanceof BaseBlinkFirstOrLastChunkedOperator)) {
                continue;
            }
            for (Class<?> type = operator.getClass(); type != Object.class; type = type.getSuperclass()) {
                for (final Field field : type.getDeclaredFields()) {
                    if (field.getType() != SoftReference.class) {
                        continue;
                    }
                    field.setAccessible(true);
                    try {
                        final SoftReference<?> reference = (SoftReference<?>) field.get(operator);
                        if (reference != null) {
                            reference.clear();
                        }
                    } catch (IllegalAccessException e) {
                        throw new IllegalStateException(e);
                    }
                }
            }
        }
    }
}
