//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.ColumnName;
import io.deephaven.api.SortColumn;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.object.UnionObject;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.hierarchical.HierarchicalTable;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.impl.hierarchical.RollupTableImpl;
import io.deephaven.engine.table.impl.by.AggregationProcessor;
import io.deephaven.engine.table.impl.by.AggregationRowLookup;
import io.deephaven.engine.table.impl.by.RollupConstants;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.generator.ByteGenerator;
import io.deephaven.engine.testutil.generator.DoubleGenerator;
import io.deephaven.engine.testutil.generator.FloatGenerator;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.SetGenerator;
import io.deephaven.engine.testutil.generator.ShortGenerator;
import io.deephaven.engine.table.impl.select.InitInputsCountingSelectColumn;
import io.deephaven.engine.table.impl.select.SelectColumnFactory;
import io.deephaven.engine.table.impl.select.WhereFilterFactory;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.ColumnFormatting;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.IntVectorDirect;
import io.deephaven.vector.LongVector;
import io.deephaven.vector.LongVectorDirect;
import io.deephaven.vector.ObjectVector;
import io.deephaven.vector.ObjectVectorDirect;
import org.jspecify.annotations.NonNull;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.deephaven.api.agg.Aggregation.*;
import static io.deephaven.engine.table.impl.by.AggregationProcessor.EXPOSED_GROUP_ROW_SETS;
import static io.deephaven.engine.testutil.HierarchicalTableTestTools.freeSnapshotTableChunks;
import static io.deephaven.engine.testutil.HierarchicalTableTestTools.snapshotToTable;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.engine.util.TableTools.byteCol;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class TestRollupTable extends RefreshingTableTestCase {
    // This is the list of supported aggregations for rollup, all using `intCol` as the column to aggregate. The
    // re-aggregation logic is *mostly* independent of the column type, but not entirely: see `instantAggs` for the
    // subset of these aggregations that accept an `Instant` column, whose re-aggregation reads a reinterpreted
    // `long` value column rather than an object one.
    private final Collection<Aggregation> aggs = List.of(
            AggAbsSum("absSum=intCol"),
            AggAvg("avg=intCol"),
            AggCount("count"),
            AggCountWhere("countWhere", "intCol > 50"),
            AggCountDistinct("countDistinct=intCol"),
            AggDistinct("distinct=intCol"),
            AggFirst("first=intCol"),
            AggLast("last=intCol"),
            AggMax("max=intCol"),
            AggMin("min=intCol"),
            AggSortedFirst("Sym", "firstSorted=intCol"),
            AggSortedLast("Sym", "lastSorted=intCol"),
            AggStd("std=intCol"),
            AggSum("sum=intCol"),
            AggUnique("unique=intCol"),
            AggVar("var=intCol"),
            AggWAvg("intCol", "wavg=intCol"),
            AggWSum("intCol", "wsum=intCol"),
            AggGroup("grp=intCol"));

    // Companion list of columns to compare between rollup root and the zero-key equivalent
    private final String[] columnsToCompare = new String[] {
            "absSum",
            "avg",
            "count",
            "countWhere",
            "countDistinct",
            "distinct",
            "first",
            "last",
            "max",
            "min",
            "firstSorted",
            "lastSorted",
            "std",
            "sum",
            "unique",
            "var",
            "wavg",
            "wsum",
            "grp"
    };

    // The five distinct instants the Instant tests draw from. A small set means buckets share values, so the
    // distinct/countDistinct/unique operators exercise their repeated-value and (at small sizes) singleton paths
    // instead of every bucket trivially collapsing to "non-unique".
    private static final Instant[] INSTANT_SET = new Instant[] {
            DateTimeUtils.parseInstant("2020-03-17T09:30:00 NY"),
            DateTimeUtils.parseInstant("2020-03-17T12:00:00 NY"),
            DateTimeUtils.parseInstant("2020-03-17T16:00:00 NY"),
            DateTimeUtils.parseInstant("2020-03-18T09:30:00 NY"),
            DateTimeUtils.parseInstant("2020-03-18T16:00:00 NY")};

    // The subset of `aggs` that accepts an `Instant` input column, aggregating `instantCol`. The numeric aggregations
    // (absSum, avg, std, sum, var, wavg, wsum) are not applicable to Instant and are omitted. Sorting *by* the
    // Instant column is not covered: rollup can only sort by a column each level re-exposes, which for these
    // aggregations means a key column, exactly as the `intCol` list sorts by `Sym`.
    private final Collection<Aggregation> instantAggs = List.of(
            AggCount("count"),
            AggCountWhere("countWhere", "instantCol >= '2020-03-17T16:00:00 NY'"),
            AggCountDistinct("countDistinct=instantCol"),
            AggDistinct("distinct=instantCol"),
            AggFirst("first=instantCol"),
            AggLast("last=instantCol"),
            AggMax("max=instantCol"),
            AggMin("min=instantCol"),
            AggSortedFirst("Sym", "firstSorted=instantCol"),
            AggSortedLast("Sym", "lastSorted=instantCol"),
            AggUnique("unique=instantCol"),
            AggGroup("grp=instantCol"));

    // Companion list of columns to compare between rollup root and the zero-key equivalent
    private final String[] instantColumnsToCompare = new String[] {
            "count",
            "countWhere",
            "countDistinct",
            "distinct",
            "first",
            "last",
            "max",
            "min",
            "firstSorted",
            "lastSorted",
            "unique",
            "grp"
    };

    // The incremental tests hold the table at this size regardless of their per-cycle update size, and sweep that
    // update size from a small fraction of the table up to a full replacement, so the table always spans several
    // aggregation chunks (4096 rows each) and the cycles cover both tiny deltas and multi-chunk ones. A table this
    // size also gets the update generator to emit shifts, which smaller ones rarely do; see
    // testRollupGroupWithUpstreamShift for what those used to break.
    private static final int INCREMENTAL_TABLE_SIZE = 10_000;

    /**
     * Perform a large table test, comparing the rollup table root to the zero-key equivalent table, incorporating all
     * supported aggregations.
     */
    @Test
    public void testRollupVsZeroKeyStatic() {
        final Random random = new Random(0);
        // Create the test table
        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new IntGenerator(10, 1_000));

        final Table testTable = getTable(false, 100_000, random, columnInfo);

        final RollupTable rollupTable = testTable.rollup(aggs, false, "Sym");

        final Table rootTable = rollupTable.getRoot();

        final Table actual = rootTable.select(columnsToCompare);
        final Table expected = testTable.aggBy(aggs);

        // Compare the zero-key equivalent table to the rollup table root
        TstUtils.assertTableEquals(actual, expected);
    }

    /**
     * Like {@link #testRollupVsZeroKeyStatic()}, but rolls up by two key columns. The extra key forces re-aggregation
     * through an intermediate aggregated level, which is where {@code SortedFirst}/{@code SortedLast} must still break
     * sort-value ties by the original source row key. The root aggregates every row, so it must equal the zero-key
     * {@code aggBy}.
     */
    @Test
    public void testRollupMultiKeyVsZeroKeyStatic() {
        final Random random = new Random(0);
        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "intCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>("u", "v", "w"),
                new IntGenerator(10, 1_000));

        final Table testTable = getTable(false, 100_000, random, columnInfo);

        final Table actual = testTable.rollup(aggs, false, "Sym", "Sym2").getRoot().select(columnsToCompare);
        final Table expected = testTable.aggBy(aggs);

        TstUtils.assertTableEquals(actual, expected);
    }

    /**
     * Perform a large table test, comparing the rollup table root to the zero-key equivalent table, incorporating all
     * supported aggregations.
     */
    @Test
    public void testRollupVsZeroKeyIncremental() {
        for (int size = 10; size <= INCREMENTAL_TABLE_SIZE; size *= 10) {
            testRollupIncrementalInternal("size-" + size, size);
        }
    }

    private void testRollupIncrementalInternal(final String ctxt, final int size) {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new IntGenerator(10, 1_000));

        final QueryTable testTable = getTable(true, INCREMENTAL_TABLE_SIZE, random, columnInfo);

        EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new QueryTableTest.TableComparator(
                        testTable.rollup(aggs, false, "Sym")
                                .getRoot().select(columnsToCompare),
                        testTable.aggBy(aggs))
        };

        final int steps = 100;
        for (int step = 0; step < steps; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep(ctxt + " step == " + step, size, random, testTable, columnInfo, en);
        }
    }

    /**
     * Like {@link #testRollupVsZeroKeyIncremental()}, but rolls up by two key columns. The extra key introduces an
     * intermediate aggregation level whose parents each hold multiple buckets, so the re-aggregation operators run
     * their bucketed paths, which a single key column never reaches. The root still aggregates every row, so it is
     * compared against the zero-key equivalent.
     */
    @Test
    public void testRollupMultiKeyVsZeroKeyIncremental() {
        for (int size = 10; size <= INCREMENTAL_TABLE_SIZE; size *= 10) {
            testRollupMultiKeyIncrementalInternal("size-" + size, size);
        }
    }

    private void testRollupMultiKeyIncrementalInternal(final String ctxt, final int size) {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "intCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>("u", "v", "w"),
                new IntGenerator(10, 1_000));

        final QueryTable testTable = getTable(true, INCREMENTAL_TABLE_SIZE, random, columnInfo);

        final Table agged = testTable.aggBy(aggs);

        final RollupTable rollup = testTable.rollup(aggs, false, "Sym", "Sym2");

        EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new RollupCompareNugget(
                        rollup,
                        agged,
                        columnsToCompare)
        };

        final int steps = 100;
        for (int step = 0; step < steps; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep(ctxt + " step == " + step, size, random, testTable, columnInfo, en);
        }
    }

    /**
     * Like {@link #testRollupMultiKeyVsZeroKeyIncremental()}, but counting distinct byte, short, float, and double
     * values, whose re-aggregation reads the changes to each child level's distinct-value sets.
     */
    @Test
    public void testRollupCountDistinctVsZeroKeyIncremental() {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "byteCol", "shortCol", "floatCol", "doubleCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>("u", "v", "w"),
                new ByteGenerator((byte) 0, (byte) 20, 0.1),
                new ShortGenerator((short) 0, (short) 30, 0.1),
                new FloatGenerator(0, 4, 0.1, 0.05),
                new DoubleGenerator(0, 4, 0.1, 0.05));

        final QueryTable testTable = getTable(true, INCREMENTAL_TABLE_SIZE, random, columnInfo);

        final List<Aggregation> countDistincts = List.of(
                AggCountDistinct("cdByte=byteCol", "cdShort=shortCol", "cdFloat=floatCol", "cdDouble=doubleCol"),
                AggCountDistinct(true, "cdnByte=byteCol", "cdnShort=shortCol", "cdnFloat=floatCol",
                        "cdnDouble=doubleCol"));
        final String[] countDistinctColumns = {"cdByte", "cdShort", "cdFloat", "cdDouble", "cdnByte", "cdnShort",
                "cdnFloat", "cdnDouble"};

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new RollupCompareNugget(
                        testTable.rollup(countDistincts, false, "Sym", "Sym2"),
                        testTable.aggBy(countDistincts),
                        countDistinctColumns)
        };

        final int steps = 100;
        for (int step = 0; step < steps; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep("step == " + step, 100, random, testTable, columnInfo, en);
        }
    }

    /**
     * Like {@link #testRollupVsZeroKeyStatic()}, but aggregating an {@link Instant} column with every aggregation that
     * accepts one. An Instant aggregation result is exposed as an {@code Instant} column backed by {@code long}
     * storage, so a re-aggregation that reads the child level's value column must reinterpret it back to {@code long}
     * before handing it to the primitive operator; failing to do so throws while building the rollup.
     */
    @Test
    public void testRollupInstantVsZeroKeyStatic() {
        final Random random = new Random(0);
        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "instantCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>(INSTANT_SET));

        final Table testTable = getTable(false, 100_000, random, columnInfo);

        final Table actual = testTable.rollup(instantAggs, false, "Sym").getRoot().select(instantColumnsToCompare);
        final Table expected = testTable.aggBy(instantAggs);

        TstUtils.assertTableEquals(actual, expected);
    }

    /**
     * Like {@link #testRollupInstantVsZeroKeyStatic()}, but rolls up by two key columns so the Instant re-aggregation
     * also runs against an intermediate aggregated level (and through its bucketed paths).
     */
    @Test
    public void testRollupInstantMultiKeyVsZeroKeyStatic() {
        final Random random = new Random(0);
        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "instantCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>("u", "v", "w"),
                new SetGenerator<>(INSTANT_SET));

        final Table testTable = getTable(false, 100_000, random, columnInfo);

        final Table actual =
                testTable.rollup(instantAggs, false, "Sym", "Sym2").getRoot().select(instantColumnsToCompare);
        final Table expected = testTable.aggBy(instantAggs);

        TstUtils.assertTableEquals(actual, expected);
    }

    /**
     * Ticking counterpart to {@link #testRollupInstantVsZeroKeyStatic()}. The small sizes leave many buckets holding a
     * single distinct instant, so the unique re-aggregation walks its empty/unique/non-unique transitions, and the
     * removes and modifies read previous values through the reinterpreted value column.
     */
    @Test
    public void testRollupInstantVsZeroKeyIncremental() {
        for (int size = 10; size <= INCREMENTAL_TABLE_SIZE; size *= 10) {
            testRollupInstantIncrementalInternal("size-" + size, size);
        }
    }

    private void testRollupInstantIncrementalInternal(final String ctxt, final int size) {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "instantCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>(INSTANT_SET));

        final QueryTable testTable = getTable(true, INCREMENTAL_TABLE_SIZE, random, columnInfo);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new RollupCompareNugget(
                        testTable.rollup(instantAggs, false, "Sym"),
                        testTable.aggBy(instantAggs),
                        instantColumnsToCompare)
        };

        final int steps = 100;
        for (int step = 0; step < steps; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep(ctxt + " step == " + step, size, random, testTable, columnInfo, en);
        }
    }

    /**
     * Ticking counterpart to {@link #testRollupInstantMultiKeyVsZeroKeyStatic()}, so the Instant re-aggregation
     * operators run their bucketed add/remove/modify paths against an intermediate aggregated level.
     */
    @Test
    public void testRollupInstantMultiKeyVsZeroKeyIncremental() {
        for (int size = 10; size <= INCREMENTAL_TABLE_SIZE; size *= 10) {
            testRollupInstantMultiKeyIncrementalInternal("size-" + size, size);
        }
    }

    private void testRollupInstantMultiKeyIncrementalInternal(final String ctxt, final int size) {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "instantCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>("u", "v", "w"),
                new SetGenerator<>(INSTANT_SET));

        final QueryTable testTable = getTable(true, INCREMENTAL_TABLE_SIZE, random, columnInfo);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new RollupCompareNugget(
                        testTable.rollup(instantAggs, false, "Sym", "Sym2"),
                        testTable.aggBy(instantAggs),
                        instantColumnsToCompare)
        };

        final int steps = 100;
        for (int step = 0; step < steps; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep(ctxt + " step == " + step, size, random, testTable, columnInfo, en);
        }
    }

    private class RollupCompareNugget extends QueryTableTestBase.TableComparator {

        private final RollupTable rollup;

        public RollupCompareNugget(RollupTable rollup, Table t2, String[] columns) {
            super(rollup.getRoot().select(columns), t2);
            this.rollup = rollup;
        }

        @Override
        public void show() {
            super.show();
            dumpRollup(rollup);
        }
    }

    void dumpRollup(HierarchicalTable ht) {
        final HierarchicalTable.SnapshotState ss1 = ht.makeSnapshotState();
        final Table keyTable = ht.getEmptyExpansionsTable();
        final List<ColumnHolder<?>> holders = new ArrayList<>();
        holders.add(intCol(ht.getRowDepthColumn().name(), 0));
        keyTable.getDefinition().getColumns().forEach(cd -> {
            if (cd.getName().equals(ht.getRowDepthColumn().name())) {
                return;
            }
            if (cd.getDataType() == int.class) {
                holders.add(intCol(cd.getName(), NULL_INT));
            } else if (cd.getDataType() == double.class) {
                holders.add(doubleCol(cd.getName(), NULL_DOUBLE));
            } else if (cd.getDataType() == String.class) {
                holders.add(stringCol(cd.getName(), new String[] {null}));
            } else {
                throw new IllegalArgumentException("Unsupported data type: " + cd.getDataType());
            }
        });
        holders.add(byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final ColumnHolder[] array = holders.toArray(ColumnHolder[]::new);
        final Table keyTableExpandAll = TableTools.newTable(array);
        final Table snapshot =
                snapshotToTable(ht, ss1, keyTableExpandAll, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot, 30);
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testRollupWithFilter() {
        final Table sourceUncounted = newTable(
                stringCol("GRP", "v1", "v1", "v2", "v2", "v3"),
                intCol("AVG", 1, 2, 3, 4, 5),
                intCol("CONST", 11, 12, 13, 14, 15));
        final AtomicInteger grpCount = new AtomicInteger(0);
        final Function<String, String> countingIdentity = (s) -> {
            grpCount.incrementAndGet();
            return s;
        };
        QueryScope.addParam("countingIdentity", countingIdentity);
        final Table source = sourceUncounted.updateView("GRP=(String)countingIdentity.apply(GRP)");

        final List<Aggregation> aggs = List.of(AggAvg("avg=AVG"));

        final RollupTable rollup1 = source.rollup(aggs, true, "GRP");
        final IllegalArgumentException ex1 = Assert.assertThrows(IllegalArgumentException.class,
                () -> rollup1.withFilter(WhereFilterFactory.getExpression("AVG >= 13")));
        assertEquals("Invalid filter found: RangeFilter(AVG greater than or equal to 13) may only use " +
                "non-aggregation columns, which are [GRP, CONST], but has used [AVG]", ex1.getMessage());
        final RuntimeException ex2 = Assert.assertThrows(RuntimeException.class,
                () -> rollup1.withFilter(WhereFilterFactory.getExpression("BOGUS = 13")));
        assertEquals("Column \"BOGUS\" doesn't exist in this table, available columns: [GRP, AVG, CONST]",
                ex2.getMessage());

        grpCount.set(0);
        final RollupTable rollup2 = rollup1.withFilter(WhereFilterFactory.getExpression("GRP = `v2`"));
        assertEquals(0, grpCount.get()); // Should not rebase
        final Table snapshot2 = snapshotFilteredRollup(rollup2);

        grpCount.set(0);
        final RollupTable rollup3 = rollup1.withFilter(WhereFilterFactory.getExpression("CONST >= 13 && CONST <= 14"));
        assertEquals(2, grpCount.get()); // Should rebase
        final Table snapshot3 = snapshotFilteredRollup(rollup3);
        assertTableEquals(snapshot2, snapshot3);

        grpCount.set(0);
        final RollupTable rollup4 = rollup1.withFilter(WhereFilterFactory.getExpression("CONST >= 13 && GRP = `v2`"));
        assertEquals(7, grpCount.get()); // Should rebase
        final Table snapshot4 = snapshotFilteredRollup(rollup4);
        assertTableEquals(snapshot2, snapshot4);

        // a filter may apply to the base level, one row per bucket, so a filter with cross-row dependencies would read
        // buckets rather than source rows; such a filter is refused, also after an earlier group-by filter
        for (final RollupTable rollup : List.of(rollup1, rollup2)) {
            for (final String formula : new String[] {"ii >= 2 && ii <= 3", "i + 0 < 2", "k + 0 < 2",
                    "CONST_[0] == 11", "CONST_[i - 1] == 11"}) {
                final IllegalArgumentException ex = Assert.assertThrows(formula, IllegalArgumentException.class,
                        () -> rollup.withFilter(WhereFilterFactory.getExpression(formula)));
                Assert.assertTrue(ex.getMessage(), ex.getMessage().contains(
                        "cannot use cross-row dependencies (virtual row variables or column arrays)"));
            }
        }

        freeSnapshotTableChunks(snapshot2);
        freeSnapshotTableChunks(snapshot3);
        freeSnapshotTableChunks(snapshot4);
    }

    /**
     * Filtering a rollup on its group-by columns filters its base level's row lookup, which has no state change step to
     * report, since the filtered rows change with the filter's result rather than the aggregation's hash table.
     */
    @Test
    public void testFilteredBaseLevelLookupHasNoStateChangeStep() {
        final Table source = emptyTable(12).update("Key = (int) (ii % 3)", "Value = ii");
        final RollupTableImpl rollup = (RollupTableImpl) source.rollup(List.of(AggSum("Value")), false, "Key");
        final AggregationRowLookup lookup = rollup.baseLevelRowLookup();
        assertTrue(lookup.get(2) >= 0);
        // the aggregation of a static source never changes
        assertEquals(QueryConstants.NULL_LONG, lookup.lastStateChangeStep());

        final RollupTableImpl filtered =
                (RollupTableImpl) rollup.withFilter(WhereFilterFactory.getExpression("Key = 1"));
        final AggregationRowLookup filteredLookup = filtered.baseLevelRowLookup();
        assertTrue(filteredLookup.get(1) >= 0);
        assertEquals(AggregationRowLookup.DEFAULT_UNKNOWN_ROW, filteredLookup.get(2));
        Assert.assertThrows(UnsupportedOperationException.class, filteredLookup::lastStateChangeStep);
    }

    private Table snapshotFilteredRollup(RollupTable rollup) {
        RollupTable.NodeOperationsRecorder recorder =
                rollup.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("GRP");
        final RollupTable rollupApply = rollup.withNodeOperations(recorder);
        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollupApply.getRowDepthColumn().name(), 0),
                stringCol("GRP", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollupApply.makeSnapshotState();
        return snapshotToTable(rollupApply, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
    }

    @Test
    public void testRecordedColumnsAreNotBoundToNodeTables() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), "Key");
        final InitInputsCountingSelectColumn recorded =
                new InitInputsCountingSelectColumn(SelectColumnFactory.getExpression("Doubled = Total * 2"));
        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView(List.of(recorded)));

        // computing node definitions and creating node tables in two snapshot states each bind their own copies
        assertTrue(rollup2.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumnNameSet().contains("Doubled"));
        rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("Total");
        final Table keyTable = newTable(
                intCol(rollup2.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        for (int ii = 0; ii < 2; ++ii) {
            final HierarchicalTable.SnapshotState ss = rollup2.makeSnapshotState();
            final Table snapshot =
                    snapshotToTable(rollup2, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
            assertTableEquals(newTable(longCol("Doubled", 12, 6, 6)), snapshot.view("Doubled"));
            freeSnapshotTableChunks(snapshot);
        }
        assertEquals(0, recorded.getInitInputsCount());
    }

    @Test
    public void testRebase() {
        final Table source1 = TableTools.newTable(stringCol("A", "Alpha", "Bravo", "Charlie", "Delta", "Charlie"),
                intCol("Sentinel", 1, 2, 3, 4, 5));

        final RollupTable rollup1a = source1.rollup(List.of(AggCount("Count")), "A")
                .withFilter(WhereFilterFactory.getExpression("A in `Bravo`, `Charlie`, `Echo`, `Golf`"));
        final RollupTable.NodeOperationsRecorder recorder =
                rollup1a.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("A");
        final RollupTable rollup1 = rollup1a.withNodeOperations(recorder);

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);
        assertTableEquals(snapshot.view("A", "Count"),
                TableTools.newTable(stringCol("A", null, "Charlie", "Bravo"), longCol("Count", 3, 2, 1)));
        freeSnapshotTableChunks(snapshot);

        final Table source2 =
                TableTools.newTable(stringCol("A", "Echo", "Foxtrot", "Golf", "Hotel"), intCol("Sentinel", 6, 7, 8, 9));

        final RollupTable attributeCheck = rollup1.withAttributes(Collections.singletonMap("Haustier", "Kammerhunde"));

        final RollupTable rebased = attributeCheck.rebase(source2);

        final HierarchicalTable.SnapshotState ss2 = rebased.makeSnapshotState();
        final Table snapshot2 =
                snapshotToTable(rebased, ss2, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);
        assertTableEquals(TableTools.newTable(stringCol("A", null, "Golf", "Echo"), longCol("Count", 2, 1, 1)),
                snapshot2.view("A", "Count"));
        freeSnapshotTableChunks(snapshot2);

        assertEquals("Kammerhunde", rebased.getAttribute("Haustier"));
    }

    @Test
    public void testRollupKeepsLockAfterEscalation() {
        final LockEscalationProbe probe = makeLockEscalationProbe();
        final QueryTable source = makeLockEscalationSource();
        probe.arm(2);
        makeLockEscalationRollup(source);
        probe.assertLockKept(0, 1);
    }

    @Test
    public void testRollupKeyFilterKeepsLockAfterEscalation() {
        final LockEscalationProbe probe = makeLockEscalationProbe();
        final RollupTable rollup = makeLockEscalationRollup(makeLockEscalationSource());
        probe.arm(-1);
        // filters the base level, then reaggregates it
        try (final SafeCloseable ignored = QueryTable.disableParallelWhereForThread()) {
            rollup.withFilter(WhereFilterFactory.getExpression("lockProbe.filter(-1, Key1)"));
        }
        probe.assertLockKept(0, 1);
    }

    @Test
    public void testRollupSourceFilterKeepsLockAfterEscalation() {
        final LockEscalationProbe probe = makeLockEscalationProbe();
        final RollupTable rollup = makeLockEscalationRollup(makeLockEscalationSource());
        probe.arm(-1);
        // filters the source, then rebases onto it
        try (final SafeCloseable ignored = QueryTable.disableParallelWhereForThread()) {
            rollup.withFilter(WhereFilterFactory.getExpression("lockProbe.filter(-1, Sentinel)"));
        }
        probe.assertLockKept(0, 1, 2);
    }

    @Test
    public void testRollupRebaseKeepsLockAfterEscalation() {
        final LockEscalationProbe probe = makeLockEscalationProbe();
        final RollupTable rollup = makeLockEscalationRollup(makeLockEscalationSource());
        final QueryTable newSource = makeLockEscalationSource();
        probe.arm(2);
        rollup.rebase(newSource);
        probe.assertLockKept(0, 1);
    }

    private static LockEscalationProbe makeLockEscalationProbe() {
        final LockEscalationProbe probe = new LockEscalationProbe();
        QueryScope.addParam("lockProbe", probe);
        return probe;
    }

    private static QueryTable makeLockEscalationSource() {
        return testRefreshingTable(
                stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie"),
                stringCol("Key2", "Delta", "Delta", "Echo", "Echo"),
                intCol("Sentinel", 1, 2, 3, 4));
    }

    private static RollupTable makeLockEscalationRollup(final Table source) {
        // The base level (depth 2) is built first, and each level above reaggregates the one below.
        return source.rollup(List.of(AggFormula("Probe", "lockProbe.call(__FORMULA_DEPTH__, sum(Sentinel))")),
                "Key1", "Key2");
    }

    @Test
    public void testRebaseBadDef() {
        final Table source1 = TableTools.newTable(stringCol("A", "Alpha", "Bravo", "Charlie", "Delta", "Charlie"),
                intCol("Sentinel", 1, 2, 3, 4, 5));

        final RollupTable rollup1 = source1.rollup(List.of(AggCount("Count")), "A");

        final Table source2 = source1.view("Sentinel", "A");
        final IllegalArgumentException iae =
                Assert.assertThrows(IllegalArgumentException.class, () -> rollup1.rebase(source2));
        assertEquals("Cannot rebase a RollupTable with a new source definition, column order is not identical",
                iae.getMessage());

        final Table source3 = source1.updateView("A", "Sentinel", "Extra=1");
        final IllegalArgumentException iae2 =
                Assert.assertThrows(IllegalArgumentException.class, () -> rollup1.rebase(source3));
        assertEquals(
                "Cannot rebase a RollupTable with a new source definition: new source column 'Extra' is missing in existing source",
                iae2.getMessage());
    }

    @Test
    public void testInvalidSort() {
        final Table source1 = TableTools.newTable(stringCol("A", "Alpha", "Bravo", "Charlie", "Delta", "Charlie"),
                intCol("Sentinel", 1, 2, 3, 4, 5)).update("ObjCol=new Object()");

        final RollupTable rollup1a = source1.rollup(List.of(AggLast("Sentinel", "ObjCol")), "A");
        final RollupTable.NodeOperationsRecorder recorder =
                rollup1a.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("A");
        final RollupTable rollup1 = rollup1a.withNodeOperations(recorder);

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);
        assertTableEquals(
                TableTools.newTable(stringCol("A", null, "Delta", "Charlie", "Bravo", "Alpha"),
                        intCol("Sentinel", 5, 4, 5, 2, 1)),
                snapshot.view("A", "Sentinel"));
        freeSnapshotTableChunks(snapshot);

        final NotSortableColumnException nse = Assert.assertThrows(NotSortableColumnException.class,
                () -> rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("ObjCol"));
        assertEquals("ObjCol is not a sortable type: class java.lang.Object", nse.getMessage());
        final NotSortableColumnException nse2 = Assert.assertThrows(NotSortableColumnException.class,
                () -> rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sort("ObjCol"));
        assertEquals("ObjCol is not a sortable type: class java.lang.Object", nse2.getMessage());
        final NotSortableColumnException nse3 = Assert.assertThrows(NotSortableColumnException.class,
                () -> rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .sort(List.of(SortColumn.asc(ColumnName.of("ObjCol")))));
        assertEquals("ObjCol is not a sortable type: class java.lang.Object", nse3.getMessage());
    }

    @Test
    public void testVectorKeyColumn() {
        final Table arr = emptyTable(6).update("I = i", "J = i % 3", "K = i % 2").groupBy("J");
        TableTools.showWithRowSet(arr);
        final RollupTable vectorRollup = arr.rollup(List.of(AggCount("Count")), List.of(ColumnName.of("I")));

        final IntVector[] arrayWithNull = new IntVector[1];
        final Table keyTable = newTable(
                intCol(vectorRollup.getRowDepthColumn().name(), 0),
                col("I", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = vectorRollup.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(vectorRollup, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);
        assertTableEquals(
                TableTools.newTable(
                        intCol(vectorRollup.getRowDepthColumn().name(), 1, 2, 2, 2),
                        booleanCol(vectorRollup.getRowExpandedColumn().name(), true, null, null, null),
                        col("I", null, (IntVector) new IntVectorDirect(0, 3), new IntVectorDirect(1, 4),
                                new IntVectorDirect(2, 5)),
                        longCol("Count", 3, 1, 1, 1)),
                snapshot);
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testRollupGroupStatic() {
        final Table source = TableTools.newTable(
                stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie", "Charlie", "Bravo", "Bravo"),
                stringCol("Key2", "Delta", "Delta", "Echo", "Echo", "Echo", "Echo", "Echo"),
                intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7));

        final RollupTable rollup1 =
                source.rollup(List.of(AggGroup("Sentinel"), AggSum("Sum=Sentinel")), "Key1", "Key2");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Key1", arrayWithNull),
                stringCol("Key2", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        final Table expected = initialExpectedGrouped(rollup1);
        assertTableEquals(expected, snapshot);
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testRollupFormulaStatic() {
        testRollupFormulaStatic(false);
        testRollupFormulaStatic(true);
    }

    private void testRollupFormulaStatic(boolean withGroup) {
        final Table source = TableTools.newTable(
                stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie", "Charlie", "Bravo", "Bravo"),
                stringCol("Key2", "Delta", "Delta", "Echo", "Echo", "Echo", "Echo", "Echo"),
                intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7));
        TableTools.show(source);

        final List<Aggregation> aggList = new ArrayList<>();
        if (withGroup) {
            aggList.add(AggGroup("Sentinel"));
        }
        aggList.add(AggSum("Sum=Sentinel"));
        aggList.add(AggFormula("FSum", "__FORMULA_DEPTH__ == 0 ? max(Sentinel) : 1 + sum(Sentinel)"));
        aggList.add(AggFormula("KeyColumns", "__FORMULA_KEYS__"));

        final RollupTable rollup1 =
                source.rollup(
                        aggList,
                        "Key1", "Key2");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Key1", arrayWithNull),
                stringCol("Key2", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        TableTools.show(snapshot.view(rollup1.getRowDepthColumn().name(), rollup1.getRowExpandedColumn().name(), "Key1",
                "Key2", "Sum", "FSum"));

        final Table expectedBase = initialExpectedGrouped(rollup1);
        final Table expectedSentinel = withGroup ? expectedBase : expectedBase.dropColumns("Sentinel");
        final Table expected = expectedSentinel.update("FSum=ii == 0 ? 7 : 1 + Sum").update(
                "KeyColumns=new io.deephaven.vector.ObjectVectorDirect(`Key1`, `Key2`).subVector(0, __DEPTH__ - 1)");
        assertTableEquals(expected, snapshot);
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testRollupFormulaStatic2() {
        final Table source = TableTools.newTable(
                stringCol("Account", "acct1", "acct1", "acct2", "acct2"),
                stringCol("Sym", "leg1", "leg2", "leg1", "leg2"),
                intCol("qty", 100, 100, 200, 200),
                doubleCol("Dollars", 1000, -500, 2000, -1000));

        final RollupTable rollup1 =
                source.updateView("qty=(long)qty").rollup(
                        List.of(AggFormula("qty", "__FORMULA_DEPTH__ > 0 ? first(qty) : sum(qty)").asReaggregating(),
                                AggSum("Dollars")),
                        "Account", "Sym");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Account", arrayWithNull),
                stringCol("Sym", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));

        final Table expected = TableTools.newTable(intCol(rollup1.getRowDepthColumn().name(), 1, 2, 3, 3, 2, 3, 3),
                booleanCol(rollup1.getRowExpandedColumn().name(), true, true, null, null, true, null, null),
                col("Account", null, "acct1", "acct1", "acct1", "acct2", "acct2", "acct2"),
                col("Sym", null, null, "leg1", "leg2", null, "leg1", "leg2"),
                longCol("qty", 300, 100, 100, 100, 200, 200, 200),
                doubleCol("Dollars", 1500, 500, 1000, -500, 1000, 2000, -1000));

        assertTableEquals(expected, snapshot);
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testRollupFormulaStatic3() {
        testRollupFormulaStatic3(false);
        testRollupFormulaStatic3(true);
    }

    private void testRollupFormulaStatic3(boolean hasGroup) {
        final Table source = TableTools.newTable(
                stringCol("Account", "Aardvark", "Aardvark", "Aardvark", "Aardvark", "Badger", "Badger", "Badger",
                        "Cobra", "Cobra", "Cobra", "Cobra"),
                stringCol("Sym", "Apple", "Banana", "Apple", "Apple", "Carrot", "Carrot", "Carrot", "Apple", "Apple",
                        "Apple", "Dragonfruit"),
                intCol("qty", 500, 100, 500, 200, 300, 300, 200, 100, 200, 300, 1500));
        TableTools.show(source);

        final List<Aggregation> aggList = new ArrayList<>();

        if (hasGroup) {
            aggList.add(AggGroup("gqty=qty"));
        }
        aggList.add(AggFormula("qty", "__FORMULA_DEPTH__ == 2 ? min(1000, sum(qty)) : sum(qty)").asReaggregating());
        aggList.add(AggSum("sqty=qty"));

        final RollupTable rollup1 =
                source.rollup(
                        aggList,
                        "Account", "Sym");

        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView("SumDiff=sqty-qty"));

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Account", arrayWithNull),
                stringCol("Sym", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup2.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup2, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        final List<ColumnHolder<?>> columnHolders = new ArrayList<>();
        columnHolders.add(intCol(rollup1.getRowDepthColumn().name(), 1, 2, 3, 3, 2, 3, 2, 3, 3));
        columnHolders.add(booleanCol(rollup1.getRowExpandedColumn().name(), true, true, null, null, true, null, true,
                null, null));
        columnHolders.add(stringCol("Account", null, "Aardvark", "Aardvark", "Aardvark", "Badger", "Badger", "Cobra",
                "Cobra", "Cobra"));
        columnHolders
                .add(stringCol("Sym", null, null, "Apple", "Banana", null, "Carrot", null, "Apple", "Dragonfruit"));
        columnHolders.add(col("gqty", iv(500, 100, 500, 200, 300, 300, 200, 100, 200, 300, 1500),
                /* aardvark */ iv(500, 100, 500, 200), iv(500, 500, 200), iv(100), /* badger */iv(300, 300, 200),
                iv(300, 300, 200), /* cobra */ iv(100, 200, 300, 1500), iv(100, 200, 300), iv(1500)));
        columnHolders.add(longCol("qty", 3500, /* aardvark */ 1100, 1000, 100, /* badger */800, 800, /* cobra */ 1600,
                600, 1000));
        final Table expected = TableTools.newTable(columnHolders.toArray(ColumnHolder[]::new))
                .update("sqty = sum(gqty)", "SumDiff=sqty-qty");

        TableTools.show(expected);

        assertTableEquals(hasGroup ? expected : expected.dropColumns("gqty"), snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testAccumulatedNodeOperations() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B", "B", "B"),
                intCol("I", 1, 2, 3, 4, 5));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), "Key");

        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView("Doubled=Total*2"));
        final RollupTable rollup3 = rollup2.withNodeOperations(
                rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("Doubled = Doubled > 10 ? `RED` : `GREEN`"));
        final RollupTable rollup4 = rollup3.withNodeOperations(
                rollup3.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("Total = Decimal(`0.00`)"));

        assertTrue(rollup4.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumnNameSet().containsAll(List.of(
                "Doubled",
                ColumnFormatting.getStyleFormatColumn("Doubled"),
                ColumnFormatting.getNumberFormatColumn("Total"))));

        // update views are applied before formats, so they cannot read formatting columns
        Assert.assertThrows(RuntimeException.class,
                () -> rollup4.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView(
                        "X = " + ColumnFormatting.getStyleFormatColumn("Doubled") + " + 1L"));

        // a recorder that adds a column and then sorts on it still applies to the table it was made from
        final RollupTable rollup5 = rollup4.withNodeOperations(
                rollup4.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("Tripled=Total*3")
                        .sortDescending("Tripled"));
        assertTrue(rollup5.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumnNameSet().contains("Tripled"));

        // a recorder made from a node definition without the update view does not apply to rollup2
        Assert.assertThrows(IllegalArgumentException.class, () -> rollup2.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("Total = Decimal(`0.00`)")));
        // nor does one made from rollup2 apply to rollup1, which has no node operations yet
        Assert.assertThrows(IllegalArgumentException.class, () -> rollup1.withNodeOperations(
                rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("Total")));

        final Table keyTable = newTable(
                intCol(rollup4.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup5.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup5, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertEquals(3, snapshot.size());
        assertTableEquals(snapshot.view("Doubled=Total*2", "Tripled=Total*3"), snapshot.view("Doubled", "Tripled"));
        // the base level is sorted descending by Tripled
        assertTableEquals(newTable(stringCol("Key", "B", "A")),
                snapshot.where(rollup5.getRowDepthColumn().name() + " == 2").view("Key"));
        assertTableEquals(snapshot.view(ColumnFormatting.getStyleFormatColumn("Doubled")
                + " = io.deephaven.engine.util.ColorUtil.toLong(Doubled > 10 ? `RED` : `GREEN`)"),
                snapshot.view(ColumnFormatting.getStyleFormatColumn("Doubled")));
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testAccumulatedNodeOperationCombinations() {
        // the source has its own formatting column, which constituent nodes have before their update views run
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B", "B", "B"),
                intCol("I", 1, 2, 3, 4, 5))
                .formatColumns("I = I > 2 ? `RED` : `GREEN`");
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), true, "Key");

        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Constituent)
                        .updateView("X = " + ColumnFormatting.getStyleFormatColumn("I") + " + 1L"));
        assertTrue(rollup2.getNodeDefinition(RollupTable.NodeType.Constituent).getColumnNameSet().contains("X"));

        // two recorders from the same table may both format the same column in one call
        final RollupTable rollup3 = rollup2.withNodeOperations(
                rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("Total = `RED`"),
                rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("Total = `GREEN`"));
        assertTrue(rollup3.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumnNameSet()
                .contains(ColumnFormatting.getStyleFormatColumn("Total")));

        // on a table with existing operations, a recorder may format a column that it adds
        final RollupTable rollup4 = rollup3.withNodeOperations(
                rollup3.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("Total"));
        final RollupTable rollup5 = rollup4.withNodeOperations(
                rollup4.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("Doubled = Total * 2")
                        .formatColumns("Doubled = Doubled > 10 ? `RED` : `GREEN`"));
        assertTrue(rollup5.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumnNameSet().containsAll(List.of(
                "Doubled", ColumnFormatting.getStyleFormatColumn("Doubled"))));

        final Table keyTable = newTable(
                intCol(rollup5.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup5.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup5, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertEquals(8, snapshot.size());
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testUpdateViewsBuildOnEarlierUpdateViews() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), "Key");
        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView("X = `abc`"));

        // X is a column of rollup2's aggregated nodes, so the query scope variable X does not apply
        ExecutionContext.getContext().getQueryScope().putParam("X", new StringBuilder("abcdefg"));
        final RollupTable rollup3 = rollup2.withNodeOperations(
                rollup2.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).updateView("Y = X.length()"));

        final Table keyTable = newTable(
                intCol(rollup3.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup3.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup3, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertTableEquals(newTable(intCol("Y", 3, 3, 3)), snapshot.view("Y"));
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testUpdateViewsRedefineColumns() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), "Key");
        // as in updateView, a column may read an earlier column of the same name, and replaces it
        final RollupTable rollup2 = rollup1.withNodeOperations(
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("X = 1", "X = X + 1", "Z = `abc`", "Z = Z.length() + X"));
        assertEquals(int.class,
                rollup2.getNodeDefinition(RollupTable.NodeType.Aggregated).getColumn("Z").getDataType());

        final Table keyTable = newTable(
                intCol(rollup2.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup2.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup2, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertTableEquals(newTable(intCol("X", 2, 2, 2), intCol("Z", 5, 5, 5)), snapshot.view("X", "Z"));
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testTranslateUpdateViewsInOrder() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), true, "Key");

        // each update view and format may read the columns of the update views before it
        final RollupTable.NodeOperationsRecorder aggregated =
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("X = 1", "X = X + 1", "Y = X * 10")
                        .formatColumns("Key = Y > 0 ? `RED` : `GREEN`");
        final RollupTable rollup2 = rollup1.withNodeOperations(
                aggregated, rollup1.translateAggregatedNodeOperationsForConstituentNodes(aggregated));
        assertTrue(rollup2.getNodeDefinition(RollupTable.NodeType.Constituent).getColumnNameSet().containsAll(List.of(
                "X", "Y", ColumnFormatting.getStyleFormatColumn("Key"))));

        final Table keyTable = newTable(
                intCol(rollup2.getRowDepthColumn().name(), 0),
                stringCol("Key", (String) null),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup2.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup2, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertEquals(6, snapshot.size());
        // snapshotToTable names the constituent node columns X0 and Y0; each row has either the aggregated node
        // columns or the constituent node columns
        assertTableEquals(TableTools.emptyTable(6).update("X = 2", "Y = 20"),
                snapshot.view("X = isNull(X) ? X0 : X", "Y = isNull(Y) ? Y0 : Y"));
        assertEquals(3, snapshot.where("!isNull(X0)").size());
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testTranslateUpdateViewsSkipsConstituentColumns() {
        // J is a constituent node column only
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3),
                intCol("J", 4, 5, 6));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), true, "Key");

        // J is already a constituent node column, so neither definition of J is translated, nor is K, which reads J,
        // nor the format that reads K
        final RollupTable.NodeOperationsRecorder aggregated =
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("J = 1", "J = J + 1", "K = J")
                        .formatColumns("Key = K > 0 ? `RED` : `GREEN`");
        final RollupTable rollup2 = rollup1.withNodeOperations(
                aggregated, rollup1.translateAggregatedNodeOperationsForConstituentNodes(aggregated));
        assertEquals(rollup1.getNodeDefinition(RollupTable.NodeType.Constituent),
                rollup2.getNodeDefinition(RollupTable.NodeType.Constituent));
    }

    @Test
    public void testTranslateUpdateViewsSkipsEveryDefinitionOfAColumn() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup1 = source.rollup(List.of(AggSum("Total=I")), true, "Key");

        // Total is an aggregated node column only, so the second definition of X is not translated; neither is the
        // first, nor W, which reads it
        final RollupTable.NodeOperationsRecorder aggregated =
                rollup1.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .updateView("X = 1", "W = X * 10", "X = X + Total", "V = 7");
        final RollupTable rollup2 = rollup1.withNodeOperations(
                aggregated, rollup1.translateAggregatedNodeOperationsForConstituentNodes(aggregated));
        final TableDefinition constituentDefinition = rollup2.getNodeDefinition(RollupTable.NodeType.Constituent);
        assertFalse(constituentDefinition.getColumnNameSet().contains("X"));
        assertFalse(constituentDefinition.getColumnNameSet().contains("W"));
        assertEquals(int.class, constituentDefinition.getColumn("V").getDataType());
    }

    @Test
    public void testFormatsRejectCrossRowDependencies() {
        final Table source = TableTools.newTable(
                stringCol("Key", "A", "A", "B"),
                intCol("I", 1, 2, 3));
        final RollupTable rollup = source.rollup(List.of(AggSum("Total=I")), true, "Key");
        for (final RollupTable.NodeType nodeType : RollupTable.NodeType.values()) {
            final String column = nodeType == RollupTable.NodeType.Aggregated ? "Total" : "I";
            for (final String format : List.of(
                    column + " = ii > 0 ? `RED` : `GREEN`",
                    column + " = " + column + "_[i - 1] > 0 ? `RED` : `GREEN`",
                    column + " = " + column + "_.size() > 1 ? `RED` : `GREEN`")) {
                final IllegalArgumentException ex = Assert.assertThrows(IllegalArgumentException.class,
                        () -> rollup.makeNodeOperationsRecorder(nodeType).formatColumns(format));
                assertTrue(ex.getMessage(), ex.getMessage().contains("cross-row dependencies"));
            }
        }
    }

    @Test
    public void testRollupFormulaGroupRenames() {
        final int[] allValues = {10, 10, 10, 20, 20, 30, 30};
        final Table source = newTable(
                stringCol("Key", "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Charlie", "Charlie"),
                intCol("Value", allValues));
        final RollupTable simpleSum =
                source.rollup(List.of(AggGroup("Values=Value"), AggFormula("Sum = sum(Value)")), "Key");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(simpleSum.getRowDepthColumn().name(), 0),
                stringCol("Key", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = simpleSum.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(simpleSum, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        assertTableEquals(TableTools.newTable(intCol(simpleSum.getRowDepthColumn().name(), 1, 2, 2, 2),
                booleanCol(simpleSum.getRowExpandedColumn().name(), true, null, null, null),
                stringCol("Key", null, "Alpha", "Bravo", "Charlie"),
                col("Values", iv(allValues), iv(10, 10, 10), iv(20, 20), iv(30, 30)), longCol("Sum", 130, 30, 40, 60)),
                snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    // used in testRollupFormulaInconsistentOutputTypes
    @SuppressWarnings("unused")
    public static long inconsistentFunction(IntVector input) {
        return 1L;
    }

    // used in testRollupFormulaInconsistentOutputTypes
    @SuppressWarnings("unused")
    public static int inconsistentFunction(LongVector input) {
        return 2;
    }

    // used in testRollupFormulaInconsistentOutputTypes
    @SuppressWarnings("unused")
    public static ObjectVector<Boolean> inconsistentFunction2(IntVector input) {
        return new ObjectVectorDirect<>(true);
    }

    // used in testRollupFormulaInconsistentOutputTypes
    @SuppressWarnings("unused")
    public static ObjectVector<String> inconsistentFunction2(ObjectVector input) {
        return new ObjectVectorDirect<>("Hi");
    }

    @Test
    public void testRollupFormulaInconsistentOutputTypes() {
        final int[] allValues = {10, 10, 10, 20, 20, 30, 30};
        final Table source = newTable(
                stringCol("Key", "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Charlie", "Charlie"),
                intCol("Value", allValues));
        final IllegalArgumentException iae = Assert.assertThrows(IllegalArgumentException.class,
                () -> source.rollup(
                        List.of(AggFormula("Value = " + getClass().getCanonicalName() + ".inconsistentFunction(Value)")
                                .asReaggregating()),
                        "Key"));
        assertEquals(
                "Inconsistent return type in rollup for Formula column 'Value': previous level was long, but level 0 is int",
                iae.getMessage());

        final IllegalArgumentException iae2 = Assert.assertThrows(IllegalArgumentException.class,
                () -> source.rollup(
                        List.of(AggFormula("Value = " + getClass().getCanonicalName() + ".inconsistentFunction2(Value)")
                                .asReaggregating()),
                        "Key"));
        assertTrue(
                iae2.getMessage().contains("Inconsistent return component type in rollup for Formula column 'Value':"));
    }

    private static Table initialExpectedGrouped(RollupTable rollup1) {
        return TableTools.newTable(intCol(rollup1.getRowDepthColumn().name(), 1, 2, 3, 3, 2, 3, 3, 2, 3),
                booleanCol(rollup1.getRowExpandedColumn().name(), true, true, null, null, true, null, null,
                        true, null),
                col("Key1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Charlie", "Charlie"),
                col("Key2", null, null, "Delta", "Echo", null, "Delta", "Echo", null, "Echo"),
                col("Sentinel", iv(1, 2, 3, 4, 5, 6, 7), iv(1, 3), iv(1), iv(3), iv(2, 6, 7), iv(2), iv(6, 7),
                        iv(4, 5), iv(4, 5)))
                .update("Sum=sum(Sentinel)");
    }

    private static Table secondExpectedGrouped(RollupTable rollup1) {
        return TableTools.newTable(intCol(rollup1.getRowDepthColumn().name(), 1, 2, 3, 3, 2, 3, 3, 2, 3),
                booleanCol(rollup1.getRowExpandedColumn().name(), true, true, null, null, true, null, null,
                        true, null),
                col("Key1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Charlie", "Charlie"),
                col("Key2", null, null, "Delta", "Echo", null, "Delta", "Echo", null, "Echo"),
                col("Sentinel", iv(1, 2, 3, 4, 5, 7, 8, 9), iv(1, 3, 8), iv(1), iv(3, 8), iv(2, 7), iv(2), iv(7),
                        iv(4, 5, 9), iv(4, 5, 9)))
                .update("Sum=sum(Sentinel)");
    }

    private static @NonNull IntVector iv(final int... ints) {
        return new IntVectorDirect(ints);
    }

    private static @NonNull LongVector lv(final long... ints) {
        return new LongVectorDirect(ints);
    }

    @Test
    public void testRollupGroupIncremental() {
        final QueryTable source = TstUtils.testRefreshingTable(
                stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie", "Charlie", "Bravo", "Bravo"),
                stringCol("Key2", "Delta", "Delta", "Echo", "Echo", "Echo", "Echo", "Echo"),
                intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7));

        final RollupTable rollup1 =
                source.rollup(List.of(AggGroup("Sentinel"), AggSum("Sum=Sentinel")), "Key1", "Key2");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Key1", arrayWithNull),
                stringCol("Key2", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        final Table expected = initialExpectedGrouped(rollup1);
        assertTableEquals(expected, snapshot);
        freeSnapshotTableChunks(snapshot);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(10, 11), stringCol("Key1", "Alpha", "Charlie"), stringCol("Key2", "Echo", "Echo"),
                    intCol("Sentinel", 8, 9));
            removeRows(source, i(5));
            source.notifyListeners(
                    new TableUpdateImpl(i(10, 11), i(5), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot2 =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);
        Table expected2 = secondExpectedGrouped(rollup1);
        assertTableEquals(expected2, snapshot2);
        freeSnapshotTableChunks(snapshot2);

        // remove a key from source, so that reaggregate has to do some removals
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(0));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(0), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot3 =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        Table expected3 = TableTools.newTable(intCol(rollup1.getRowDepthColumn().name(), 1, 2, 3, 2, 3, 3, 2, 3),
                booleanCol(rollup1.getRowExpandedColumn().name(), true, true, null, true, null, null,
                        true, null),
                col("Key1", null, "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Charlie", "Charlie"),
                col("Key2", null, null, "Echo", null, "Delta", "Echo", null, "Echo"),
                col("Sentinel", iv(2, 3, 4, 5, 7, 8, 9), iv(3, 8), iv(3, 8), iv(2, 7), iv(2), iv(7),
                        iv(4, 5, 9), iv(4, 5, 9)))
                .update("Sum=sum(Sentinel)");

        assertTableEquals(expected3, snapshot3);
        freeSnapshotTableChunks(snapshot3);

        // remove everything, we want to validate the zero key removals for the operator
        cug.runWithinUnitTestCycle(() -> {
            final RowSet toRemove = source.getRowSet().copy();
            System.out.println("To Remove: " + toRemove);
            removeRows(source, toRemove);
            source.notifyListeners(
                    new TableUpdateImpl(i(), toRemove, i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot4 =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        final Table expected4 = TableTools.newTable(intCol(rollup1.getRowDepthColumn().name()),
                booleanCol(rollup1.getRowExpandedColumn().name()),
                stringCol("Key1"),
                stringCol("Key2"),
                col("Sentinel", new IntVector[0]),
                longCol("Sum")).where("false");

        assertTableEquals(expected4, snapshot4);
        TableTools.showWithRowSet(snapshot4);
        freeSnapshotTableChunks(snapshot4);

        // we should make sure there are some additions in reaggregation, let's just add the whole original back
        cug.runWithinUnitTestCycle(() -> {
            final WritableRowSet toAdd = RowSetFactory.flat(7);
            TstUtils.addToTable(source, toAdd,
                    stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie", "Charlie", "Bravo", "Bravo"),
                    stringCol("Key2", "Delta", "Delta", "Echo", "Echo", "Echo", "Echo", "Echo"),
                    intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7));

            source.notifyListeners(
                    new TableUpdateImpl(toAdd, i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot5 =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));

        assertTableEquals(expected, snapshot5);
        freeSnapshotTableChunks(snapshot5);
    }

    /**
     * A rollup {@code AggGroup} must survive an upstream shift of the rows it groups.
     *
     * <p>
     * The group result for a level is a vector over the <em>source</em> table's rows, backed by the RowSet that level
     * accumulated. {@link io.deephaven.engine.table.impl.by.GroupByChunkedOperator GroupByChunkedOperator} keeps the
     * base level's RowSets in the post-shift keyspace (it applies a shift as a remove of the pre-shift keys plus an add
     * of the post-shift ones), but reports no modified destinations for a shift, since a shift leaves the grouped
     * <em>values</em> unchanged. The levels above hold their own RowSet per destination -- the union of their
     * children's, still in the source keyspace -- and
     * {@link io.deephaven.engine.table.impl.by.GroupByReaggregateOperator GroupByReaggregateOperator} neither shifts
     * that union nor is told to rebuild it, so it keeps pre-shift keys. Materializing the group vector then reads
     * source rows that have moved: against these test sources that throws, and against a production column source it
     * would silently return whatever value now occupies the vacated slot.
     *
     * <p>
     * The cycle below shifts two rows and simultaneously adds one, because a shift alone leaves the root unmodified and
     * so never re-materializes the vector that exposes the stale keys.
     */
    @Test
    public void testRollupGroupWithUpstreamShift() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3).toTracking(),
                stringCol("Sym", "a", "a", "b", "b"),
                intCol("Value", 10, 11, 20, 21));

        final RollupTable rollup = source.rollup(List.of(AggGroup("grp=Value")), "Sym");
        // select() materializes the group vector via getDirect(), which is where the stale keys are read
        final Table rootGroup = rollup.getRoot().select("grp");

        assertTableEquals(
                newTable(col("grp", (IntVector) new IntVectorDirect(10, 11, 20, 21))),
                rootGroup);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            // Move keys 2 and 3 up by 100, reported purely as a shift, and add a row so the root is modified.
            addToTable(source, i(102, 103), stringCol("Sym", "b", "b"), intCol("Value", 20, 21));
            removeRows(source, i(2, 3));
            addToTable(source, i(200), stringCol("Sym", "a"), intCol("Value", 12));
            final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
            shiftBuilder.shiftRange(2, 3, 100);
            source.notifyListeners(
                    new TableUpdateImpl(i(200), i(), i(), shiftBuilder.build(), ModifiedColumnSet.EMPTY));
        });

        // The group vector is in source row key order: 0, 1, 102, 103, 200.
        assertTableEquals(
                newTable(col("grp", (IntVector) new IntVectorDirect(10, 11, 20, 21, 12))),
                rootGroup);
    }

    /**
     * A shift must dirty the exposed group RowSet column and <em>nothing else</em>.
     *
     * <p>
     * Every rollup level has to rebuild the union of its children's RowSets when a shift moves the rows below it -- see
     * {@link #testRollupGroupWithUpstreamShift} for what goes wrong when it does not. But a shift relabels row keys
     * without changing the grouped values, so the grouped value columns are unchanged and marking them modified only
     * makes every consumer above re-materialize vectors that did not change. This asserts the narrow report, then
     * drives a second cycle to confirm the narrow report was still enough to rebuild the union.
     */
    @Test
    public void testRollupGroupShiftOnlyReportsRowSetColumn() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3).toTracking(),
                stringCol("Sym", "a", "a", "b", "b"),
                intCol("Value", 10, 11, 20, 21));

        final RollupTable rollup = source.rollup(List.of(AggGroup("grp=Value")), "Sym");
        final QueryTable root = (QueryTable) rollup.getRoot();
        final Table rootGroup = root.select("grp");

        assertTableEquals(newTable(col("grp", (IntVector) new IntVectorDirect(10, 11, 20, 21))), rootGroup);

        final SimpleListener listener = new SimpleListener(root);
        root.addUpdateListener(listener);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            // A pure shift: the same rows at new keys, with nothing added, removed, or modified.
            addToTable(source, i(102, 103), stringCol("Sym", "b", "b"), intCol("Value", 20, 21));
            removeRows(source, i(2, 3));
            final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
            shiftBuilder.shiftRange(2, 3, 100);
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(), i(), shiftBuilder.build(), ModifiedColumnSet.EMPTY));
        });

        Assert.assertEquals(1, listener.getCount());
        final TableUpdate update = listener.getUpdate();
        Assert.assertTrue(update.modified().isNonempty());
        // The union each level caches has to be rebuilt, so the RowSet column is dirty...
        Assert.assertTrue(update.modifiedColumnSet()
                .containsAny(root.newModifiedColumnSet(EXPOSED_GROUP_ROW_SETS.name())));
        // ...but the values in the group did not change, so the group column is not.
        Assert.assertFalse(update.modifiedColumnSet().containsAny(root.newModifiedColumnSet("grp")));

        // Correspondingly, the already-materialized vector is still correct without being recomputed.
        assertTableEquals(newTable(col("grp", (IntVector) new IntVectorDirect(10, 11, 20, 21))), rootGroup);

        // The narrow report still rebuilt the union, so the next real modification reads live keys.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(200), stringCol("Sym", "a"), intCol("Value", 12));
            source.notifyListeners(i(200), i(), i());
        });

        assertTableEquals(newTable(col("grp", (IntVector) new IntVectorDirect(10, 11, 20, 21, 12))), rootGroup);

        root.removeUpdateListener(listener);
        listener.close();
    }

    /**
     * The {@link #testRollupGroupWithUpstreamShift} cycle, for a non-reaggregating {@code AggFormula}.
     *
     * <p>
     * {@link io.deephaven.engine.table.impl.by.FormulaMultiColumnChunkedOperator FormulaMultiColumnChunkedOperator}
     * caches nothing keyed on source row keys, but its inputs are the group operator's
     * {@link io.deephaven.engine.table.impl.sources.aggregate.AggregateColumnSource AggregateColumnSource}s, so it
     * inherits the union's staleness in full: evaluating the formula against a stale union reads source rows that have
     * moved.
     */
    @Test
    public void testRollupFormulaWithUpstreamShift() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3).toTracking(),
                stringCol("Sym", "a", "a", "b", "b"),
                intCol("Value", 10, 11, 20, 21));

        final RollupTable rollup = source.rollup(List.of(AggFormula("FSum", "sum(Value)")), "Sym");
        final Table rootFormula = rollup.getRoot().select("FSum");

        assertTableEquals(newTable(longCol("FSum", 62)), rootFormula);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            // Move keys 2 and 3 up by 100, reported purely as a shift, and add a row so the root is modified.
            addToTable(source, i(102, 103), stringCol("Sym", "b", "b"), intCol("Value", 20, 21));
            removeRows(source, i(2, 3));
            addToTable(source, i(200), stringCol("Sym", "a"), intCol("Value", 12));
            final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
            shiftBuilder.shiftRange(2, 3, 100);
            source.notifyListeners(
                    new TableUpdateImpl(i(200), i(), i(), shiftBuilder.build(), ModifiedColumnSet.EMPTY));
        });

        assertTableEquals(newTable(longCol("FSum", 74)), rootFormula);
    }

    /**
     * A shift-only cycle must not recompute a rollup {@code AggFormula}.
     *
     * <p>
     * The formula is evaluated over the group vectors in destination space, so a shift of the source rows cannot change
     * its value -- and {@code i}, {@code ii}, and {@code k} refer to destination positions, not source keys.
     * Recomputing is therefore pure waste, which is what {@code hasModifications} excluding shifts avoids.
     */
    @Test
    public void testRollupFormulaShiftOnlyDoesNotRecompute() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3).toTracking(),
                stringCol("Sym", "a", "a", "b", "b"),
                intCol("Value", 10, 11, 20, 21));

        final RollupTable rollup = source.rollup(List.of(AggFormula("FSum", "sum(Value)")), "Sym");
        final QueryTable root = (QueryTable) rollup.getRoot();
        final Table rootFormula = root.select("FSum");

        assertTableEquals(newTable(longCol("FSum", 62)), rootFormula);

        final SimpleListener listener = new SimpleListener(root);
        root.addUpdateListener(listener);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(102, 103), stringCol("Sym", "b", "b"), intCol("Value", 20, 21));
            removeRows(source, i(2, 3));
            final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
            shiftBuilder.shiftRange(2, 3, 100);
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(), i(), shiftBuilder.build(), ModifiedColumnSet.EMPTY));
        });

        Assert.assertEquals(1, listener.getCount());
        Assert.assertFalse(listener.getUpdate().modifiedColumnSet()
                .containsAny(root.newModifiedColumnSet("FSum")));

        assertTableEquals(newTable(longCol("FSum", 62)), rootFormula);

        // The union was still rebuilt, so the next cycle's recompute reads live keys.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(200), stringCol("Sym", "a"), intCol("Value", 12));
            source.notifyListeners(i(200), i(), i());
        });

        assertTableEquals(newTable(longCol("FSum", 74)), rootFormula);

        root.removeUpdateListener(listener);
        listener.close();
    }

    /**
     * A rollup {@code AggFormula} level names its formula column in the {@link ModifiedColumnSet} it reports whenever
     * churn in a group makes it recompute that column.
     *
     * <p>
     * A direct read of the result {@code ColumnSource} is correct whatever was reported, so on its own it says nothing
     * about the report. Each cycle therefore also reads through a consumer that refreshes only what the reported set
     * marks dirty (a {@code sort} feeding a {@code select}), which holds the new value only if the column was named.
     *
     * <p>
     * Reporting is driven by the same condition that decides to recompute, so it holds for every kind of churn -- hence
     * the add, remove, and modify cycles -- and reaches no further: the last cycle touches a column the formula does
     * not read and expects silence, and {@link #testRollupFormulaShiftOnlyDoesNotRecompute} covers a shift, which
     * cannot change the formula's value.
     */
    @Test
    public void testRollupFormulaReportsModifiedFormulaColumn() {
        final QueryTable source = TstUtils.testRefreshingTable(
                i(0, 1, 2, 3).toTracking(),
                stringCol("Sym", "a", "a", "b", "b"),
                intCol("Value", 10, 11, 20, 21),
                intCol("Unrelated", 1, 2, 3, 4));

        final RollupTable rollup = source.rollup(List.of(AggFormula("FSum", "sum(Value)")), "Sym");
        final QueryTable root = (QueryTable) rollup.getRoot();

        // A direct read, correct whether or not the column is advertised, and one gated on the reported MCS.
        final Table direct = root.select("FSum");
        final Table mcsGated = root.sort("Sym").select("FSum");

        assertTableEquals(newTable(longCol("FSum", 62)), direct);
        assertTableEquals(newTable(longCol("FSum", 62)), mcsGated);

        final SimpleListener listener = new SimpleListener(root);
        root.addUpdateListener(listener);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();

        // A row joins the "b" group.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(4), stringCol("Sym", "b"), intCol("Value", 22), intCol("Unrelated", 5));
            source.notifyListeners(i(4), i(), i());
        });
        assertFormulaReported(root, listener, direct, mcsGated, 84);

        // A row leaves the "a" group.
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(0));
            source.notifyListeners(i(), i(0), i());
        });
        assertFormulaReported(root, listener, direct, mcsGated, 74);

        // A row keeps its group but changes value, so the group's membership is untouched.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(1), stringCol("Sym", "a"), intCol("Value", 111), intCol("Unrelated", 2));
            source.notifyListeners(new TableUpdateImpl(i(), i(), i(1), RowSetShiftData.EMPTY,
                    source.newModifiedColumnSet("Value")));
        });
        assertFormulaReported(root, listener, direct, mcsGated, 174);

        // Modifying a column the formula does not read must stay silent.
        final int updatesBefore = listener.getCount();
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(1), stringCol("Sym", "a"), intCol("Value", 111), intCol("Unrelated", 99));
            source.notifyListeners(new TableUpdateImpl(i(), i(), i(1), RowSetShiftData.EMPTY,
                    source.newModifiedColumnSet("Unrelated")));
        });
        Assert.assertEquals(updatesBefore, listener.getCount());

        root.removeUpdateListener(listener);
        listener.close();
    }

    /**
     * Assert that the update {@code listener} just captured off {@code root} marks its row modified and names
     * {@code FSum} in its {@link ModifiedColumnSet}, and that {@code FSum} reads as {@code expected} both directly and
     * through the gated consumer.
     */
    private static void assertFormulaReported(final QueryTable root, final SimpleListener listener, final Table direct,
            final Table mcsGated, final long expected) {
        final TableUpdate update = listener.getUpdate();
        Assert.assertTrue(update.modified().isNonempty());
        Assert.assertTrue("modifiedColumnSet " + update.modifiedColumnSet() + " should contain FSum",
                update.modifiedColumnSet().containsAny(root.newModifiedColumnSet("FSum")));

        assertTableEquals(newTable(longCol("FSum", expected)), direct);
        assertTableEquals(newTable(longCol("FSum", expected)), mcsGated);
    }

    /**
     * {@code AggUnique} routes {@link Instant} to the primitive ({@code long}) operator, but routes
     * {@link ZonedDateTime}, {@link Boolean}, and {@link String} to the object operator, so the value-column
     * reinterpret its re-aggregation performs must apply to Instant alone -- converting every type that has a primitive
     * representation would hand a primitive chunk to an operator reading an object one. Every group here is itself
     * unique, so the re-aggregation reads each group's value column for each type: the {@code same} columns hold one
     * value across all groups (so the root stays unique and the value has to survive the read), while the {@code mixed}
     * columns differ between groups (so the root becomes non-unique).
     */
    @Test
    public void testRollupUniqueValueTypes() {
        final Instant instant1 = DateTimeUtils.parseInstant("2020-03-17T09:30:00 NY");
        final Instant instant2 = DateTimeUtils.parseInstant("2020-03-18T16:00:00 NY");
        final ZonedDateTime zoned1 = instant1.atZone(ZoneId.of("America/New_York"));
        final ZonedDateTime zoned2 = instant2.atZone(ZoneId.of("America/New_York"));

        final Table source = newTable(
                stringCol("Sym", "a", "a", "b", "c"),
                longCol("sameLong", 10, 10, 10, 10),
                longCol("mixedLong", 10, 10, 10, 20),
                instantCol("sameInstant", instant1, instant1, instant1, instant1),
                instantCol("mixedInstant", instant1, instant1, instant1, instant2),
                col("sameZoned", zoned1, zoned1, zoned1, zoned1),
                col("mixedZoned", zoned1, zoned1, zoned1, zoned2),
                booleanCol("sameBool", true, true, true, true),
                booleanCol("mixedBool", true, true, true, false),
                stringCol("sameString", "x", "x", "x", "x"),
                stringCol("mixedString", "x", "x", "x", "y"));

        final String[] valueColumns = new String[] {
                "sameLong", "mixedLong",
                "sameInstant", "mixedInstant",
                "sameZoned", "mixedZoned",
                "sameBool", "mixedBool",
                "sameString", "mixedString"};
        final Collection<Aggregation> uniqueAggs = Arrays.stream(valueColumns)
                .map(Aggregation::AggUnique)
                .collect(Collectors.toList());

        assertTableEquals(
                source.aggBy(uniqueAggs),
                source.rollup(uniqueAggs, "Sym").getRoot().select(valueColumns));
    }

    /**
     * The smallest reproducer for the reported failure: a static, single-key rollup of {@code AggUnique} over an
     * {@link Instant} column. Every leaf holds five distinct instants and so is non-unique, but the root's
     * re-aggregation still has to read each leaf's Instant-typed value column, which is where it threw.
     */
    @Test
    public void testRollupUniqueInstantStatic() {
        final Table source = TableTools.emptyTable(20).update(
                "Grp = i % 4",
                "CheckoutInstant = epochNanosToInstant(1704067200000000000L + i * 3600000000000L)");

        final RollupTable rollup = source.rollup(List.of(AggUnique("CheckoutInstant")), "Grp");

        // Each of the four groups holds five distinct instants, so every level is non-unique; with no sentinel
        // supplied, non-unique reports null.
        assertTableEquals(
                newTable(instantCol("CheckoutInstant", new Instant[1])),
                rollup.getRoot().select("CheckoutInstant"));
    }

    /**
     * Directed coverage for the rollup "unique" re-aggregation operator (the bucketed and singleton paths that the
     * randomized tests reach only incidentally). Four leaf states roll up into two: {@code Alpha} = Apple + Banana and
     * {@code Bravo} = Carrot + Dragonfruit. The cycles walk a constituent through every classification the operator
     * cares about -- empty, unique, and non-unique -- and exercise the empty->unique, non-unique->unique, and
     * unique->non-unique modify transitions plus the add transitions that grow a singleton's count and that allocate an
     * SSM when a second distinct value appears.
     */
    @Test
    public void testRollupUniqueIncremental() {
        testRollupUniqueIncremental(INT_CODER);
    }

    /**
     * {@link #testRollupUniqueIncremental()} over an {@link Instant} value column. An Instant unique result is exposed
     * as an {@code Instant} column backed by {@code long} storage, so this walks the same transitions through the
     * primitive re-aggregation operator's reinterpreted value column, including the previous-value reads that its
     * remove and modify paths make.
     */
    @Test
    public void testRollupUniqueInstantIncremental() {
        testRollupUniqueIncremental(INSTANT_CODER);
    }

    private void testRollupUniqueIncremental(final UniqueValueCoder coder) {
        final int nonUnique = NON_UNIQUE;
        final QueryTable source = TstUtils.testRefreshingTable(
                stringCol("Level1", "Alpha", "Alpha", "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", "Apple", "Apple", "Banana", "Banana", "Banana", "Carrot", "Dragonfruit",
                        "Dragonfruit"),
                coder.col("Value", 100, 100, 100, 100, 100, NULL_INT, 200, 201));

        // Apple is unique(100) with two entries, Banana the same value with three; Carrot has only nulls (empty) and
        // Dragonfruit holds two distinct values (non-unique).
        final RollupTable rollup = source.rollup(
                List.of(AggUnique(false, coder.nonUniqueSentinel(), "Unique=Value")), "Level1", "Level2");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup.getRowDepthColumn().name(), 0),
                stringCol("Level1", arrayWithNull),
                stringCol("Level2", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final HierarchicalTable.SnapshotState ss = rollup.makeSnapshotState();

        // 1. Alpha is unique(100) (Apple and Banana share it); Bravo is non-unique (Dragonfruit forces it while Carrot
        // contributes nothing); the root is non-unique.
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit"),
                coder.col("Unique", nonUnique, 100, 100, 100, nonUnique, NULL_INT, nonUnique)));

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();

        // 2. A new row joins Apple at its existing value: Apple stays unique(100) but its singleton count grows, so the
        // Alpha re-aggregation runs its bucketed modifyChunk on a value-preserving constituent modify whose removal and
        // addition net to nothing. Nothing exposed changes.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(20), stringCol("Level1", "Alpha"), stringCol("Level2", "Apple"),
                    coder.col("Value", 100));
            source.notifyListeners(
                    new TableUpdateImpl(i(20), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit"),
                coder.col("Unique", nonUnique, 100, 100, 100, nonUnique, NULL_INT, nonUnique)));

        // 3. Dragonfruit drops a value and becomes a singleton(200), so Bravo collapses to unique(200).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(7));
            source.notifyListeners(new TableUpdateImpl(i(), i(7), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit"),
                coder.col("Unique", nonUnique, 100, 100, 100, 200, NULL_INT, 200)));

        // 4. Carrot gains the value Dragonfruit holds, so Bravo stays unique(200) while its singleton count grows.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(8), stringCol("Level1", "Bravo"), stringCol("Level2", "Carrot"),
                    coder.col("Value", 200));
            source.notifyListeners(new TableUpdateImpl(i(8), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit"),
                coder.col("Unique", nonUnique, 100, 100, 100, 200, 200, 200)));

        // 5. Banana gains a second distinct value and becomes non-unique, forcing Alpha non-unique.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(9), stringCol("Level1", "Alpha"), stringCol("Level2", "Banana"),
                    coder.col("Value", 101));
            source.notifyListeners(new TableUpdateImpl(i(9), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit"),
                coder.col("Unique", nonUnique, nonUnique, 100, nonUnique, 200, 200, 200)));

        // 6. A new Bravo constituent (Eggplant) holds Dragonfruit's value, so Bravo stays unique(200).
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(10), stringCol("Level1", "Bravo"), stringCol("Level2", "Eggplant"),
                    coder.col("Value", 200));
            source.notifyListeners(
                    new TableUpdateImpl(i(10), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit", "Eggplant"),
                coder.col("Unique", nonUnique, nonUnique, 100, nonUnique, 200, 200, 200, 200)));

        // 7. A new Bravo constituent (Fig) holds a distinct value, so Bravo becomes non-unique as its multiset gains a
        // second distinct value (allocating an SSM at the rollup level).
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(11), stringCol("Level1", "Bravo"), stringCol("Level2", "Fig"),
                    coder.col("Value", 300));
            source.notifyListeners(
                    new TableUpdateImpl(i(11), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit", "Eggplant", "Fig"),
                coder.col("Unique", nonUnique, nonUnique, 100, nonUnique, nonUnique, 200, 200, 200, 300)));

        // 8. Carrot loses its only non-null value (its null row keeps the leaf alive), so it modifies completely to
        // null/empty. The Bravo re-aggregation processes the unique->empty constituent modify, removing a 200 from its
        // SSM; Bravo stays non-unique.
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(8));
            source.notifyListeners(new TableUpdateImpl(i(), i(8), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit", "Eggplant", "Fig"),
                coder.col("Unique", nonUnique, nonUnique, 100, nonUnique, nonUnique, NULL_INT, 200, 200, 300)));

        // 9. Remove a unique state: Fig (the only holder of 300) goes away entirely, so Bravo's re-aggregation runs its
        // removeChunk, collapsing its SSM back to the singleton unique(200).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(11));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(11), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", "Banana", null, "Carrot", "Dragonfruit", "Eggplant"),
                coder.col("Unique", nonUnique, nonUnique, 100, nonUnique, 200, NULL_INT, 200, 200)));

        // 10. Remove a non-unique state: Banana goes away entirely, so Alpha's removeChunk drops its non-unique
        // constituent and collapses to the singleton unique(100).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(2, 3, 4, 9));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(2, 3, 4, 9), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", null, "Carrot", "Dragonfruit", "Eggplant"),
                coder.col("Unique", nonUnique, 100, 100, 200, NULL_INT, 200, 200)));

        // 11. Remove the null state: Carrot (which has held only nulls since step 8) goes away entirely, so Bravo's
        // removeChunk drops an empty constituent and is otherwise unchanged.
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(5));
            source.notifyListeners(new TableUpdateImpl(i(), i(5), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Bravo", "Bravo", "Bravo"),
                stringCol("Level2", null, null, "Apple", null, "Dragonfruit", "Eggplant"),
                coder.col("Unique", nonUnique, 100, 100, 200, 200, 200)));

        // 12. A brand-new parent (Charlie) appears in one cycle holding three new children at once: a null-only state
        // (Honeydew) plus two distinct values (Iceberg, Jicama). Its re-aggregation runs addChunk against an empty
        // destination that immediately takes two distinct values, allocating an SSM directly (without passing through
        // the singleton representation); Charlie is non-unique.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(12, 13, 14),
                    stringCol("Level1", "Charlie", "Charlie", "Charlie"),
                    stringCol("Level2", "Honeydew", "Iceberg", "Jicama"),
                    coder.col("Value", NULL_INT, 400, 500));
            source.notifyListeners(
                    new TableUpdateImpl(i(12, 13, 14), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Charlie", "Charlie", "Charlie",
                        "Charlie"),
                stringCol("Level2", null, null, "Apple", null, "Dragonfruit", "Eggplant", null, "Honeydew", "Iceberg",
                        "Jicama"),
                coder.col("Unique", nonUnique, 100, 100, 200, 200, 200, nonUnique, NULL_INT, 400, 500)));

        // 13. A further new child (Kale) joins Charlie while it already holds an SSM, so addChunk inserts straight into
        // the existing rollup SSM; Charlie stays non-unique.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(15), stringCol("Level1", "Charlie"), stringCol("Level2", "Kale"),
                    coder.col("Value", 600));
            source.notifyListeners(
                    new TableUpdateImpl(i(15), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Bravo", "Bravo", "Bravo", "Charlie", "Charlie", "Charlie",
                        "Charlie", "Charlie"),
                stringCol("Level2", null, null, "Apple", null, "Dragonfruit", "Eggplant", null, "Honeydew", "Iceberg",
                        "Jicama", "Kale"),
                coder.col("Unique", nonUnique, 100, 100, 200, 200, 200, nonUnique, NULL_INT, 400, 500, 600)));

        // 14. Remove every remaining child of Bravo (Dragonfruit and Eggplant), so Bravo itself disappears. The root is
        // a zero-key re-aggregation, so its singleton removeChunk drops the Bravo constituent; the root stays
        // non-unique (Alpha=100 and the non-unique Charlie remain).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(6, 10));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(6, 10), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Charlie", "Charlie", "Charlie", "Charlie", "Charlie"),
                stringCol("Level2", null, null, "Apple", null, "Honeydew", "Iceberg", "Jicama", "Kale"),
                coder.col("Unique", nonUnique, 100, 100, nonUnique, NULL_INT, 400, 500, 600)));

        // 15. A new parent (Delta) appears with a single null-only child (Lemon), so Delta is empty. The root is a
        // zero-key re-aggregation, so its singleton addChunk takes an empty (neither unique nor non-unique)
        // constituent; the root is unchanged.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(16), stringCol("Level1", "Delta"), stringCol("Level2", "Lemon"),
                    coder.col("Value", NULL_INT));
            source.notifyListeners(
                    new TableUpdateImpl(i(16), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Charlie", "Charlie", "Charlie", "Charlie", "Charlie",
                        "Delta", "Delta"),
                stringCol("Level2", null, null, "Apple", null, "Honeydew", "Iceberg", "Jicama", "Kale", null, "Lemon"),
                coder.col("Unique", nonUnique, 100, 100, nonUnique, NULL_INT, 400, 500, 600, NULL_INT, NULL_INT)));

        // 16. Remove every child of Charlie at once. Charlie's bucketed removeChunk strips all three values from its
        // SSM, emptying it; and because Charlie (a non-unique state) then disappears, the root's singleton removeChunk
        // drops a non-unique constituent, so the root collapses to unique(100).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(12, 13, 14, 15));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(12, 13, 14, 15), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Delta", "Delta"),
                stringCol("Level2", null, null, "Apple", null, "Lemon"),
                coder.col("Unique", 100, 100, 100, NULL_INT, NULL_INT)));

        // 17. Two new children with their own distinct values (700, 800) join the singleton Alpha (unique 100) in one
        // cycle, so Alpha's re-aggregation takes a singleton + multi-distinct addChunk: applyAdds seeds an SSM from the
        // held value plus the two-element batch. Alpha becomes non-unique.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(17, 18), stringCol("Level1", "Alpha", "Alpha"),
                    stringCol("Level2", "Mango", "Nectarine"), coder.col("Value", 700, 800));
            source.notifyListeners(
                    new TableUpdateImpl(i(17, 18), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Alpha", "Delta", "Delta"),
                stringCol("Level2", null, null, "Apple", "Mango", "Nectarine", null, "Lemon"),
                coder.col("Unique", nonUnique, nonUnique, 100, 700, 800, NULL_INT, NULL_INT)));

        // 18. Delta gains a non-null child (Melon=900), flipping it from only-nulls to unique. The root is a zero-key
        // re-aggregation, so its singleton modifyChunk processes a constituent whose previous state was empty.
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(19), stringCol("Level1", "Delta"), stringCol("Level2", "Melon"),
                    coder.col("Value", 900));
            source.notifyListeners(
                    new TableUpdateImpl(i(19), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Alpha", "Delta", "Delta", "Delta"),
                stringCol("Level2", null, null, "Apple", "Mango", "Nectarine", null, "Lemon", "Melon"),
                coder.col("Unique", nonUnique, nonUnique, 100, 700, 800, 900, NULL_INT, 900)));

        // 19. Removing Melon flips Delta back from unique to only-nulls, so the root's singleton modifyChunk now
        // processes a constituent whose new state is empty.
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(19));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(19), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Alpha", "Delta", "Delta"),
                stringCol("Level2", null, null, "Apple", "Mango", "Nectarine", null, "Lemon"),
                coder.col("Unique", nonUnique, nonUnique, 100, 700, 800, NULL_INT, NULL_INT)));

        // 20. Removing Delta's last child deletes the (empty) Delta node, so the root's singleton removeChunk drops an
        // empty constituent. The root stays non-unique (Alpha remains non-unique).
        cug.runWithinUnitTestCycle(() -> {
            removeRows(source, i(16));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(16), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });
        assertUniqueSnapshot(rollup, ss, keyTable, newTable(
                stringCol("Level1", null, "Alpha", "Alpha", "Alpha", "Alpha"),
                stringCol("Level2", null, null, "Apple", "Mango", "Nectarine"),
                coder.col("Unique", nonUnique, nonUnique, 100, 700, 800)));
    }

    /**
     * The sentinel {@link #testRollupUniqueIncremental(UniqueValueCoder)} expects wherever a state is non-unique. It is
     * distinct from every value the test uses, and (being negative) also distinct from the counts the operator encodes
     * internally.
     */
    private static final int NON_UNIQUE = -1;

    /**
     * A reaggregated leaf level (as a pivot table builds for its grid cells) replaces the rollup's partition with a
     * null column. The partition operator was the only other one requiring row keys, so without it the unique
     * re-aggregation operator must request the row keys it uses to read each constituent's {@code singletonCount}.
     * {@code Unique} holds one value per {@code Sym}, so those states are unique; {@code Spread} varies within each
     * {@code Sym}, so those are non-unique.
     */
    @Test
    public void testRollupUniqueReaggregatedLeafStatic() {
        final Table source = TableTools.emptyTable(1000).update(
                "Sym = `S` + (i % 4)",
                "Sym2 = `T` + (i % 3)",
                "Unique = (int) (i % 4)",
                "UniqueStr = `U` + (i % 4)",
                "Spread = i",
                "SpreadStr = `V` + i");
        final List<Aggregation> aggs = List.of(AggUnique("Unique", "UniqueStr", "Spread", "SpreadStr"));

        final QueryTable base = rollupBase(source, aggs, "Sym", "Sym2");
        assertTableEquals(
                source.aggBy(aggs, "Sym").sort("Sym"),
                reaggregatedLeaf(base, aggs, List.of("Sym2"), "Sym").view("Sym", "Unique", "UniqueStr", "Spread",
                        "SpreadStr").sort("Sym"));
        assertTableEquals(
                source.aggBy(aggs),
                reaggregatedLeaf(base, aggs, List.of("Sym", "Sym2")).view("Unique", "UniqueStr", "Spread",
                        "SpreadStr"));
    }

    /**
     * {@link #testRollupUniqueReaggregatedLeafStatic()} under random updates, reaggregating through both the bucketed
     * (keyed) and singleton (zero-key) paths. The flattened constituent table shifts rows whenever a constituent state
     * is removed, which delivers shifted constituents (with or without modifications) to the operator's shift path.
     */
    @Test
    public void testRollupUniqueReaggregatedLeafIncremental() {
        for (int size = 10; size <= 1_000; size *= 10) {
            testRollupUniqueReaggregatedLeafIncremental("size-" + size, size);
        }
    }

    private void testRollupUniqueReaggregatedLeafIncremental(final String ctxt, final int size) {
        final Random random = new Random(0);

        final ColumnInfo[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Sym2", "intCol", "strCol"},
                new SetGenerator<>("a", "b", "c", "d"),
                new IntGenerator(0, 50),
                new IntGenerator(0, 2),
                new SetGenerator<>("x", "y"));
        final QueryTable testTable = getTable(true, size, random, columnInfo);

        final List<Aggregation> aggs = List.of(AggUnique("intCol", "strCol"));
        final QueryTable base = rollupBase(testTable, aggs, "Sym", "Sym2");
        final QueryTable flatBase = (QueryTable) base.flatten();

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new QueryTableTest.TableComparator(
                        reaggregatedLeaf(base, aggs, List.of("Sym2"), "Sym").view("Sym", "intCol", "strCol")
                                .sort("Sym"),
                        testTable.aggBy(aggs, "Sym").sort("Sym")),
                new QueryTableTest.TableComparator(
                        reaggregatedLeaf(flatBase, aggs, List.of("Sym2"), "Sym").view("Sym", "intCol", "strCol")
                                .sort("Sym"),
                        testTable.aggBy(aggs, "Sym").sort("Sym")),
                new QueryTableTest.TableComparator(
                        reaggregatedLeaf(base, aggs, List.of("Sym", "Sym2")).view("intCol", "strCol"),
                        testTable.aggBy(aggs)),
                new QueryTableTest.TableComparator(
                        reaggregatedLeaf(flatBase, aggs, List.of("Sym", "Sym2")).view("intCol", "strCol"),
                        testTable.aggBy(aggs)),
        };

        for (int step = 0; step < 100; step++) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Step = " + step);
            }
            simulateShiftAwareStep(ctxt + " step == " + step, size, random, testTable, columnInfo, en);
        }
    }

    private static QueryTable rollupBase(final Table source, final Collection<? extends Aggregation> aggs,
            final String... groupByColumns) {
        return ((QueryTable) source.coalesce()).aggNoMemo(
                AggregationProcessor.forRollupBase(aggs, false, ColumnName.of(RollupConstants.ROLLUP_COLUMN_SUFFIX)),
                false, null, ColumnName.from(groupByColumns));
    }

    private static QueryTable reaggregatedLeaf(final QueryTable constituents,
            final Collection<? extends Aggregation> aggs, final List<String> nullColumnNames,
            final String... groupByColumns) {
        final List<ColumnDefinition<?>> nullColumns = nullColumnNames.stream()
                .map(constituents.getDefinition()::getColumn)
                .collect(Collectors.toList());
        return constituents.aggNoMemo(
                AggregationProcessor.forRollupReaggregatedLeaf(aggs, nullColumns,
                        ColumnName.of(RollupConstants.ROLLUP_COLUMN_SUFFIX)),
                false, null, ColumnName.from(groupByColumns));
    }

    /**
     * Maps the {@code int} values {@link #testRollupUniqueIncremental(UniqueValueCoder)} is written in terms of onto
     * the column type under test, so one transition sequence covers every such type. {@link #NULL_INT} means null.
     */
    private interface UniqueValueCoder {
        ColumnHolder<?> col(String name, int... values);

        UnionObject nonUniqueSentinel();
    }

    private static final UniqueValueCoder INT_CODER = new UniqueValueCoder() {
        @Override
        public ColumnHolder<?> col(final String name, final int... values) {
            return intCol(name, values);
        }

        @Override
        public UnionObject nonUniqueSentinel() {
            return UnionObject.of(NON_UNIQUE);
        }
    };

    private static final UniqueValueCoder INSTANT_CODER = new UniqueValueCoder() {
        @Override
        public ColumnHolder<?> col(final String name, final int... values) {
            final Instant[] instants = new Instant[values.length];
            for (int ii = 0; ii < values.length; ++ii) {
                instants[ii] = toInstant(values[ii]);
            }
            return instantCol(name, instants);
        }

        @Override
        public UnionObject nonUniqueSentinel() {
            return UnionObject.of(toInstant(NON_UNIQUE));
        }
    };

    /**
     * Scale an {@code int} test value into a distinct {@link Instant} (milliseconds past the epoch), mapping
     * {@link #NULL_INT} to null so a null {@code int} value stays null in the Instant column.
     */
    private static Instant toInstant(final int value) {
        return value == NULL_INT ? null : DateTimeUtils.epochNanosToInstant(value * 1_000_000L);
    }

    /**
     * Snapshot the whole {@code rollup} (every level expanded) and assert its {@code Level1}/{@code Level2}/
     * {@code Unique} columns, sorted by key so each parent precedes its children, equal {@code expected}.
     */
    private static void assertUniqueSnapshot(final RollupTable rollup, final HierarchicalTable.SnapshotState ss,
            final Table keyTable, final Table expected) {
        final Table snapshot =
                snapshotToTable(rollup, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        assertTableEquals(expected, snapshot.view("Level1", "Level2", "Unique").sort("Level1", "Level2"));
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testReusedGrouping() {
        final QueryTable source = TstUtils.testRefreshingTable(
                stringCol("Key1", "Alpha", "Bravo", "Alpha", "Charlie", "Charlie", "Bravo", "Bravo"),
                stringCol("Key2", "Delta", "Delta", "Echo", "Echo", "Echo", "Echo", "Echo"),
                intCol("Sentinel", 1, 2, 3, 4, 5, 6, 7));

        final RollupTable rollup1 =
                source.rollup(List.of(AggGroup("Sentinel"), AggSum("Sum=Sentinel"), AggGroup("S2=Sentinel")), "Key1",
                        "Key2");

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollup1.getRowDepthColumn().name(), 0),
                stringCol("Key1", arrayWithNull),
                stringCol("Key2", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ss1 = rollup1.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        final Table expected = initialExpectedGrouped(rollup1).update("S2=Sentinel");
        assertTableEquals(expected, snapshot);
        freeSnapshotTableChunks(snapshot);

        final ControlledUpdateGraph cug = source.getUpdateGraph().cast();
        cug.runWithinUnitTestCycle(() -> {
            addToTable(source, i(10, 11), stringCol("Key1", "Alpha", "Charlie"), stringCol("Key2", "Echo", "Echo"),
                    intCol("Sentinel", 8, 9));
            removeRows(source, i(5));
            source.notifyListeners(
                    new TableUpdateImpl(i(10, 11), i(5), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot2 =
                snapshotToTable(rollup1, ss1, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);
        Table expected2 = secondExpectedGrouped(rollup1).update("S2=Sentinel");
        TableTools.showWithRowSet(expected2);
        assertTableEquals(expected2, snapshot2);
        freeSnapshotTableChunks(snapshot2);
    }
}
