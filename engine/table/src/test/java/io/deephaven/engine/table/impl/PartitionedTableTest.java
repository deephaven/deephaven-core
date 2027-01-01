//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.ColumnName;
import io.deephaven.api.SortColumn;
import io.deephaven.api.agg.Partition;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.updateby.UpdateByOperation;
import io.deephaven.base.FileUtils;
import io.deephaven.base.SleepUtil;
import io.deephaven.base.log.LogOutput;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.exceptions.TableInitializationException;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.liveness.SingletonLivenessManager;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.PartitionedTable.Proxy;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.table.impl.select.DynamicWhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterFactory;
import io.deephaven.engine.table.impl.util.AsyncClientErrorNotifier;
import io.deephaven.engine.table.iterators.ChunkedColumnIterator;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.filters.RowSetCapturingFilter;
import io.deephaven.engine.testutil.generator.DoubleGenerator;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.SetGenerator;
import io.deephaven.engine.testutil.generator.SortedLongGenerator;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.updategraph.NotificationQueue;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.updategraph.UpdateGraphWaitForbiddenException;
import io.deephaven.engine.updategraph.UpdateGraphWaitGuard;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.util.systemicmarking.SystemicObjectTracker;
import io.deephaven.parquet.table.ParquetInstructions;
import io.deephaven.parquet.table.ParquetTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.mutable.MutableLong;
import io.deephaven.util.FindExceptionCause;
import io.deephaven.util.SafeCloseable;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.deephaven.api.agg.Aggregation.AggGroup;
import static io.deephaven.api.agg.Aggregation.AggLast;
import static io.deephaven.api.agg.Aggregation.AggSum;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class PartitionedTableTest extends RefreshingTableTestCase {

    @Override
    public void setUp() throws Exception {
        super.setUp();
        setExpectError(false);
    }

    @Test
    public void testMergeSimple() {
        final QueryTable queryTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("Sym", "aa", "bb", "aa", "bb"),
                col("intCol", 10, 20, 40, 60),
                col("doubleCol", 0.1, 0.2, 0.4, 0.6));

        final Table withK = queryTable.update("K=k");

        final PartitionedTable partitionedTable = withK.partitionBy("Sym");
        final Table merged = partitionedTable.merge();
        final Table mergedByK = merged.sort("K");

        if (printTableUpdates) {
            TableTools.show(withK);
            TableTools.show(mergedByK);
        }

        assertTableEquals(mergedByK, withK);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3, 9), col("Sym", "cc", "cc"), col("intCol", 30, 90), col("doubleCol", 2.3, 2.9));
            queryTable.notifyListeners(i(3, 9), i(), i());
        });

        if (printTableUpdates) {
            TableTools.show(withK);
            TableTools.show(merged);
            TableTools.show(mergedByK);
        }

        assertTableEquals(mergedByK, withK);
    }

    @Test
    public void testMergePopulate() {
        final QueryTable queryTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("Sym", "aa", "bb", "aa", "bb"), col("intCol", 10, 20, 40, 60),
                col("doubleCol", 0.1, 0.2, 0.4, 0.6));

        final Table withK = queryTable.update("K=k");

        final QueryTable keyTable = testTable(col("Sym", "cc", "dd"));
        final PartitionedTable partitionedTable = withK.partitionedAggBy(List.of(), true, keyTable, "Sym");

        final Table merged = partitionedTable.merge();
        final Table mergedByK = merged.sort("K");

        if (printTableUpdates) {
            TableTools.show(withK);
            TableTools.show(mergedByK);
        }

        assertTableEquals(mergedByK, withK);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3, 9), col("Sym", "cc", "cc"), col("intCol", 30, 90), col("doubleCol", 2.3, 2.9));
            queryTable.notifyListeners(i(3, 9), i(), i());
        });

        if (printTableUpdates) {
            TableTools.show(withK);
            TableTools.show(mergedByK);
        }

        assertTableEquals(mergedByK, withK);
    }

    @Test
    public void testMergeIncremental() {
        for (int seed = 1; seed < 2; ++seed) {
            testMergeIncremental(seed);
        }
    }

    private void testMergeIncremental(int seed) {
        final Random random = new Random(seed);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final String[] syms = {"aa", "bb", "cc", "dd"};
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>(syms),
                        new IntGenerator(0, 20),
                        new DoubleGenerator(0, 100)));

        final EvalNugget[] en = new EvalNugget[] {
                new EvalNugget() {
                    public Table e() {
                        return table.partitionedAggBy(List.of(), true, testTable(col("Sym", syms)), "Sym")
                                .merge().sort("Sym");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return table.partitionedAggBy(List.of(), true,
                                testTable(intCol("intCol", IntStream.rangeClosed(0, 20).toArray())), "intCol")
                                .merge().sort("intCol");
                    }
                },
        };

        for (int step = 0; step < 100; step++) {
            if (printTableUpdates) {
                System.out.println("Seed =" + seed + ", step = " + step);
            }
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    static class SizeNugget implements EvalNuggetInterface {
        final Table originalTable;
        final Table computedTable;

        SizeNugget(Table originalTable, Table computedTable) {
            this.originalTable = originalTable;
            this.computedTable = computedTable;
        }

        @Override
        public void validate(String msg) {
            Assert.equals(originalTable.size(), "originalTable.size()", computedTable.size(), "computedTable.size()");
        }

        @Override
        public void show() {
            TableTools.showWithRowSet(originalTable);
        }
    }

    @Test
    public void testProxy() {
        final Random random = new Random(0);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol", "Indices"},
                        new SetGenerator<>("aa", "bb", "cc", "dd"),
                        new IntGenerator(0, 20),
                        new DoubleGenerator(0, 100),
                        new SortedLongGenerator(0, Long.MAX_VALUE - 1)));

        final Table withK = table.update("K=Indices");

        final QueryTable rightTable = getTable(size, random, initColumnInfos(new String[] {"Sym", "RightCol"},
                new SetGenerator<>("aa", "bb", "cc", "dd"),
                new IntGenerator(100, 200)));

        final PartitionedTable leftPT =
                withK.partitionedAggBy(List.of(), true, testTable(col("Sym", "aa", "bb", "cc", "dd")), "Sym");
        final PartitionedTable.Proxy leftProxy = leftPT.proxy(false, false);

        final PartitionedTable rightPT =
                rightTable.partitionedAggBy(List.of(), true, testTable(col("Sym", "aa", "bb", "cc", "dd")), "Sym");
        final PartitionedTable.Proxy rightProxy = rightPT.proxy(false, false);

        final Table initialKeys = newTable(col("Sym", "cc", "dd", "aa", "bb"), intCol("intCol", 0, 2, 3, 4));
        final PartitionedTable.Proxy initialKeysProxy = initialKeys.partitionBy("Sym").proxy();

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new EvalNugget() {
                    public Table e() {
                        return table.update("K=Indices")
                                .partitionedAggBy(List.of(), true, testTable(col("Sym", "aa", "bb", "cc", "dd")), "Sym")
                                .proxy(false, false)
                                .update("K2=Indices*2")
                                .select("K", "K2", "Half=doubleCol/2", "Sq=doubleCol*doubleCol",
                                        "Weight=intCol*doubleCol", "Sym")
                                .target().merge().sort("K", "Sym");
                    }
                },
                new SizeNugget(table, leftProxy.target().merge()),
                new QueryTableTest.TableComparator(withK.naturalJoin(rightTable.lastBy("Sym"), "Sym").sort("K", "Sym"),
                        leftProxy.naturalJoin(rightTable.lastBy("Sym"), "Sym").target().merge().sort("K", "Sym")),
                new QueryTableTest.TableComparator(withK.naturalJoin(rightTable.lastBy("Sym"), "Sym").sort("K", "Sym"),
                        leftProxy.naturalJoin(rightProxy.lastBy(), "Sym").target().merge().sort("K", "Sym")),
                new QueryTableTest.TableComparator(
                        withK.aggBy(List.of(AggLast("K"), AggSum("doubleCol")), "Sym", "intCol").sort("Sym", "intCol"),
                        leftProxy.aggBy(List.of(AggLast("Sym", "K"), AggSum("doubleCol")), "intCol").target().merge()
                                .moveColumnsUp("Sym").sort("Sym", "intCol")),
                new QueryTableTest.TableComparator(
                        withK.aggBy(List.of(AggLast("K"), AggSum("doubleCol")), false, initialKeys,
                                ColumnName.from("Sym", "intCol")).sort("Sym", "intCol"),
                        leftProxy.aggBy(List.of(AggLast("K"), AggSum("doubleCol")), false, initialKeys,
                                ColumnName.from("Sym", "intCol")).target().merge().sort("Sym", "intCol")),
                new QueryTableTest.TableComparator(
                        withK.aggBy(List.of(AggLast("K"), AggSum("doubleCol")), false, initialKeys,
                                ColumnName.from("Sym", "intCol")).sort("Sym", "intCol"),
                        leftProxy.aggBy(List.of(AggLast("K"), AggSum("doubleCol")), false, initialKeysProxy,
                                ColumnName.from("Sym", "intCol")).target().merge().sort("Sym", "intCol")),
        };
        for (int i = 0; i < 100; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testTransformPartitionedTableThenMerge() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.resetForUnitTests(false, true, 0, 4, 10, 5);

        final QueryTable sourceTable = testRefreshingTable(i(1).toTracking(),
                intCol("Key", 1), intCol("Sentinel", 1), col("Sym", "a"), doubleCol("DoubleCol", 1.1));

        final PartitionedTable partitionedTable = sourceTable.partitionBy("Key");

        final ExecutionContext executionContext = ExecutionContext.makeExecutionContext(true);
        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return partitionedTable.merge().sort("Key");
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return partitionedTable
                                .transform(executionContext,
                                        t -> t.update("K2=Key * 2").update("K3=Key + K2").update("K5 = K3 + K2"), true)
                                .merge().sort("Key");
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return partitionedTable
                                .partitionedTransform(partitionedTable, executionContext,
                                        (l, r) -> l.naturalJoin(r.lastBy("Key"), "Key", "Sentinel2=Sentinel"), true)
                                .merge().sort("Key");
                    }
                }
        };

        final int iterations = SHORT_TESTS ? 40 : 100;
        for (int ii = 0; ii < iterations; ++ii) {
            final int iteration = ii + 1;
            updateGraph.runWithinUnitTestCycle(() -> {
                final long baseLocation = iteration * 10L;
                final RowSet addRowSet = RowSetFactory.fromRange(baseLocation, baseLocation + 4);
                final int[] sentinels =
                        {iteration * 5, iteration * 5 + 1, iteration * 5 + 2, iteration * 5 + 3, iteration * 5 + 4};
                addToTable(sourceTable, addRowSet, intCol("Key", 1, 3, iteration, iteration - 1, iteration * 2),
                        intCol("Sentinel", sentinels), col("Sym", "aa", "bb", "cc", "dd", "ee"),
                        doubleCol("DoubleCol", 2.2, 3.3, 4.4, 5.5, 6.6));
                sourceTable.notifyListeners(addRowSet, i(), i());
                if (printTableUpdates) {
                    System.out.println("Source Table, iteration=" + iteration + ", added=" + addRowSet);
                    TableTools.showWithRowSet(sourceTable);
                }
            });
            validate("iteration = " + iteration, en);
        }
    }

    @Test
    public void testAttributes() {
        final QueryTable queryTable = testTable(i(1, 2, 4, 6).toTracking(),
                col("Sym", "aa", "bb", "aa", "bb"),
                col("intCol", 10, 20, 40, 60),
                col("doubleCol", 0.1, 0.2, 0.4, 0.6));

        queryTable.setAttribute(Table.SORTABLE_COLUMNS_ATTRIBUTE, "bar");

        final PartitionedTable partitionedTable = queryTable.partitionBy("Sym");

        for (Table table : partitionedTable.constituents()) {
            ((QueryTable) table).setAttribute("quux", "baz");
        }

        Table merged = partitionedTable.merge();
        if (SystemicObjectTracker.isSystemicObjectMarkingEnabled()) {
            assertEquals(mapFromArray("quux", "baz",
                    Table.SORTABLE_COLUMNS_ATTRIBUTE, "bar", Table.MERGED_TABLE_ATTRIBUTE, true,
                    Table.SYSTEMIC_TABLE_ATTRIBUTE, Boolean.TRUE), merged.getAttributes());
        } else {
            assertEquals(
                    mapFromArray("quux", "baz",
                            Table.SORTABLE_COLUMNS_ATTRIBUTE, "bar", Table.MERGED_TABLE_ATTRIBUTE, true),
                    merged.getAttributes());
        }

        final AtomicInteger tableCounter = new AtomicInteger(1);
        final PartitionedTable transformed = partitionedTable.transform(
                t -> t.withAttributes(Map.of("differing", tableCounter.getAndIncrement())));

        // the merged table just takes the set that is consistent
        merged = transformed.merge();
        if (SystemicObjectTracker.isSystemicObjectMarkingEnabled()) {
            assertEquals(mapFromArray("quux", "baz",
                    Table.SORTABLE_COLUMNS_ATTRIBUTE, "bar", Table.MERGED_TABLE_ATTRIBUTE, true,
                    Table.SYSTEMIC_TABLE_ATTRIBUTE, Boolean.TRUE), merged.getAttributes());
        } else {
            assertEquals(
                    mapFromArray("quux", "baz",
                            Table.SORTABLE_COLUMNS_ATTRIBUTE, "bar", Table.MERGED_TABLE_ATTRIBUTE, true),
                    merged.getAttributes());
        }
    }

    @Test
    public void testMergeSortedColumnsAttribute() {
        final Table sorted = TableTools.newTable(intCol("Col0", 5, 3, 1)).sort("Col0");
        assertEquals("Col0=Ascending", sorted.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));

        // A merge of a single constituent is still sorted, so the attribute may be retained.
        final Table mergedOne = TableTools.merge(sorted);
        assertEquals("Col0=Ascending", mergedOne.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));

        // The concatenation of two sorted tables is not sorted; the claim must not be propagated.
        final Table mergedTwo = TableTools.merge(sorted, sorted);
        assertNull(mergedTwo.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));

        // Sorted-column pushdown against a false claim silently drops rows; verify we get them all.
        assertTableEquals(TableTools.newTable(intCol("Col0", 3, 5, 3, 5)), mergedTwo.where("Col0 >= 3"));

        // The same must hold for a partitionBy-produced PartitionedTable whose constituents are each sorted.
        final Table source = TableTools.newTable(
                col("Sym", "aa", "bb", "aa", "bb"),
                intCol("Col0", 5, 6, 3, 4));
        final PartitionedTable partitioned = source.partitionBy("Sym")
                .transform(t -> t.sort("Col0"));
        for (final Table constituent : partitioned.constituents()) {
            assertEquals("Col0=Ascending", constituent.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));
        }
        assertNull(partitioned.merge().getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));
    }

    @Test
    public void testJoinSanity() {
        final QueryTable left = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                col("Sym", "aa_1", "bb_1", "aa_2", "bb_2"),
                col("LeftSentinel", 10, 20, 40, 60));
        final QueryTable right = testRefreshingTable(i(3, 5, 7, 9).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                col("Sym", "aa_1", "bb_1", "aa_2", "bb_2"),
                col("RightSentinel", 30, 50, 70, 90));

        final PartitionedTable leftPT = left.partitionBy("USym");
        final PartitionedTable rightPT = right.partitionBy("USym");

        final PartitionedTable.Proxy leftProxy = leftPT.proxy(true, true);
        final PartitionedTable.Proxy rightProxy = rightPT.proxy(true, true);

        final PartitionedTable.Proxy result = leftProxy.join(rightProxy, "Sym", "RightSentinel");

        final Table mergedResult = result.target().merge();
        TableTools.show(mergedResult);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.startCycleForUnitTests();
        addToTable(left, i(8), col("USym", "bb"), col("Sym", "aa_1"), col("LeftSentinel", 80));

        allowingError(() -> {
            left.notifyListeners(i(8), i(), i());
            updateGraph.completeCycleForUnitTests();
        }, throwables -> {
            // We should deliver a failure to every dependent node
            assertTrue(getUpdateErrors().size() > 0);
            final Throwable throwable = throwables.get(0);
            assertEquals(IllegalArgumentException.class, throwable.getClass());
            assertTrue(throwable.getMessage().contains("has join keys found in multiple constituents"));
            return true;
        });

    }

    /**
     * A join key moving from one constituent to another within a single update cycle momentarily appears in both
     * constituents (the destination may claim it before the source releases it). The sanity check must treat this as a
     * clean hand-off rather than an overlap. Two rows swap partitions each cycle, so one key is claimed before the
     * other releases it regardless of listener order; a randomized delay reading the {@code Sym} column varies the
     * interleaving so that, repeated over several cycles, both the immediate (release-first) and deferred (claim-first)
     * paths of the sanity check are exercised.
     */
    @Test
    public void testJoinSanityConcurrentHandoff() {
        // A small randomized delay on each Sym read, to vary how the constituents' validator listeners interleave.
        QueryScope.addParam("delayedSym", (java.util.function.Function<String, String>) (final String sym) -> {
            java.util.concurrent.locks.LockSupport
                    .parkNanos(java.util.concurrent.ThreadLocalRandom.current().nextLong(500_000L));
            return sym;
        });

        final QueryTable left = testRefreshingTable(i(1, 2).toTracking(),
                col("USym", "c1", "c2"),
                col("RawSym", "k1", "k2"),
                col("LeftSentinel", 10, 20));
        final QueryTable right = testRefreshingTable(i(3, 4).toTracking(),
                col("USym", "c1", "c2"),
                col("Sym", "k1", "k2"),
                col("RightSentinel", 30, 40));

        final Table leftDelayed = left.updateView("Sym = (String) delayedSym.apply(RawSym)");

        // requireMatchingKeys=false (partition-key sets may differ); sanityCheckJoins=true to exercise the join-key
        // overlap validation.
        final PartitionedTable.Proxy leftProxy = leftDelayed.partitionBy("USym").proxy(false, true);
        final PartitionedTable.Proxy rightProxy = right.partitionBy("USym").proxy(false, true);

        final Table mergedResult = leftProxy.naturalJoin(rightProxy, "Sym", "RightSentinel").target().merge();
        // Before any swap each key matches its right-side row within the same constituent.
        assertTrue(mergedResult.where("isNull(RightSentinel)").isEmpty());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        // Repeat the hand-off several times (cheap; bounded well under ten seconds) for higher confidence that both
        // interleavings occur. Each cycle swaps the two rows' partitions: k1 and k2 each move to the other constituent.
        for (int iteration = 0; iteration < 10; ++iteration) {
            final boolean swapped = (iteration & 1) == 0;
            final String usym1 = swapped ? "c2" : "c1";
            final String usym2 = swapped ? "c1" : "c2";
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(left, i(1, 2), col("USym", usym1, usym2), col("RawSym", "k1", "k2"),
                        col("LeftSentinel", 10, 20));
                left.notifyListeners(i(), i(), i(1, 2));
            });

            // The hand-off must not be mistaken for an overlap (setExpectError(false) would otherwise fail the test).
            assertEquals(0, getUpdateErrors().size());
            assertEquals(2, mergedResult.size());
            // When swapped, each key sits in the opposite constituent from its right-side row, so nothing matches; when
            // restored, everything matches. Either way confirms the rows moved and the validation let the cycle pass.
            final String unmatchedFilter = swapped ? "!isNull(RightSentinel)" : "isNull(RightSentinel)";
            assertTrue(mergedResult.where(unmatchedFilter).isEmpty());
        }
    }

    /**
     * The join-key sanity check builds its keys from a {@link io.deephaven.engine.table.TupleSource}, which is
     * exercised here with a primitive (non-{@code String}) join key. The initial join validates with no overlap, then a
     * row is added that puts the same {@code int} key in a second constituent and the overlap must be reported.
     */
    @Test
    public void testJoinSanityIntKey() {
        final QueryTable left = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                intCol("KeyId", 11, 21, 12, 22),
                col("LeftSentinel", 10, 20, 40, 60));
        final QueryTable right = testRefreshingTable(i(3, 5, 7, 9).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                intCol("KeyId", 11, 21, 12, 22),
                col("RightSentinel", 30, 50, 70, 90));

        final PartitionedTable.Proxy leftProxy = left.partitionBy("USym").proxy(true, true);
        final PartitionedTable.Proxy rightProxy = right.partitionBy("USym").proxy(true, true);

        // No overlap initially (each KeyId is in exactly one USym constituent): the join builds successfully.
        final Table mergedResult = leftProxy.join(rightProxy, "KeyId", "RightSentinel").target().merge();
        TableTools.show(mergedResult);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.startCycleForUnitTests();
        // KeyId 11 already lives in the "aa" constituent; adding it to "bb" puts the same key in two constituents.
        addToTable(left, i(8), col("USym", "bb"), intCol("KeyId", 11), col("LeftSentinel", 80));
        allowingError(() -> {
            left.notifyListeners(i(8), i(), i());
            updateGraph.completeCycleForUnitTests();
        }, throwables -> {
            assertTrue(getUpdateErrors().size() > 0);
            final Throwable throwable = throwables.get(0);
            assertEquals(IllegalArgumentException.class, throwable.getClass());
            assertTrue(throwable.getMessage().contains("has join keys found in multiple constituents"));
            return true;
        });
    }

    @Test
    public void testDependencies() {
        final QueryTable sourceTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                col("Sentinel", 10, 20, 40, 60));

        final PartitionedTable result = sourceTable.partitionBy("USym");
        final Table aa = result.constituentFor("aa");
        final Table aa2 = aa.update("S2=Sentinel * 2");
        TableTools.show(aa2);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> assertTrue(aa2.satisfied(updateGraph.clock().currentStep())));

        // We need to flush one notification: one for the source table because we do not require an intermediate
        // view table in this case
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(sourceTable, i(8), col("USym", "bb"), col("Sentinel", 80));
            sourceTable.notifyListeners(i(8), i(), i());
            assertFalse(aa2.satisfied(updateGraph.clock().currentStep()));
            // We need to flush one notification: one for the source table because we do not require an intermediate
            // view table in this case
            final boolean flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(aa2.satisfied(updateGraph.clock().currentStep()));
        });
    }

    @Test
    public void testTransformDependencies() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final QueryTable sourceTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                col("Sentinel", 10, 20, 40, 60));

        final QueryTable extraTable = testRefreshingTable(i(0).toTracking(),
                col("Value", "0.2"));
        final MutableBoolean extraParentSatisfied = new MutableBoolean(false);
        final NotificationQueue.Dependency extraParentDependency = new NotificationQueue.Dependency() {
            @Override
            public boolean satisfied(long step) {
                return extraParentSatisfied.booleanValue();
            }

            @Override
            public UpdateGraph getUpdateGraph() {
                return updateGraph;
            }

            @Override
            public LogOutput append(LogOutput logOutput) {
                return logOutput.append("extra dependency");
            }
        };
        extraTable.addParentReference(extraParentDependency);

        final PartitionedTable partitioned = sourceTable.partitionBy("USym");
        final PartitionedTable transformed = partitioned.transform(t -> t.join(extraTable), extraTable);

        // We need to flush one notification: one for the source table because we do not require an intermediate
        // view table in this case
        updateGraph.runWithinUnitTestCycle(() -> {
            // Add "dd" to source
            addToTable(sourceTable, i(8), col("USym", "dd"), col("Sentinel", 80));
            sourceTable.notifyListeners(i(8), i(), i());
            assertTrue(updateGraph.flushOneNotificationForUnitTests());

            // PartitionBy has processed "dd"
            assertTrue(partitioned.table().satisfied(updateGraph.clock().currentStep()));
            assertNotNull(partitioned.constituentFor("dd"));

            // Transform has not processed "dd" yet
            assertFalse(transformed.table().satisfied(updateGraph.clock().currentStep()));
            assertNull(transformed.constituentFor("dd"));

            // Flush the notification for transform's internal copy() of partitioned.table()
            assertTrue(updateGraph.flushOneNotificationForUnitTests());

            // Add a row to extra
            addToTable(extraTable, i(1), col("Value", "0.3"));
            extraTable.notifyListeners(i(1), i(), i());
            assertFalse(updateGraph.flushOneNotificationForUnitTests(true)); // Fail to update anything

            extraParentSatisfied.setTrue(); // Allow updates to propagate
            updateGraph.flushAllNormalNotificationsForUnitTests();

            assertTrue(transformed.table().satisfied(updateGraph.clock().currentStep()));
            final Table transformedDD = transformed.constituentFor("dd");
            assertTrue(transformedDD.satisfied(updateGraph.clock().currentStep()));
            assertEquals(2, transformedDD.size());
        });
    }

    public static class PauseHelper {
        private final long start = System.currentTimeMillis();
        private volatile boolean released = false;

        @SuppressWarnings("unused")
        public <T> T pauseValue(T retVal) {
            System.out.println((System.currentTimeMillis() - start) / 1000.0 + ": Reading: " + retVal);

            synchronized (this) {
                while (!released) {
                    try {
                        System.out.println(
                                (System.currentTimeMillis() - start) / 1000.0 + ": Waiting for release of: " + retVal);
                        wait(5000);
                        if (!released) {
                            fail("Not released!");
                        }
                        System.out.println((System.currentTimeMillis() - start) / 1000.0 + ": Release of: " + retVal);
                    } catch (InterruptedException e) {
                        fail("Interrupted!");
                    }
                }
            }

            return retVal;
        }

        synchronized void release() {
            System.out.println((System.currentTimeMillis() - start) / 1000.0 + ": Releasing.");
            released = true;
            notifyAll();
        }

        synchronized void pause() {
            released = false;
        }
    }

    @Test
    public void testCrossDependencies() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.resetForUnitTests(false, true, 0, 2, 0, 0);

        final QueryTable sourceTable = testRefreshingTable(i(1, 2).toTracking(),
                col("USym", "aa", "bb"),
                col("Sentinel", 10, 20));

        final QueryTable sourceTable2 = testRefreshingTable(i(3, 5).toTracking(),
                col("USym2", "aa", "bb"),
                col("Sentinel2", 30, 50));

        final PartitionedTable result = sourceTable.partitionBy("USym");

        final PauseHelper pauseHelper = new PauseHelper();
        final PauseHelper pauseHelper2 = new PauseHelper();
        QueryScope.addParam("pauseHelper", pauseHelper);
        QueryScope.addParam("pauseHelper2", pauseHelper);

        pauseHelper.release();
        pauseHelper2.release();

        final ExecutionContext executionContext = ExecutionContext.newBuilder()
                .captureQueryScopeVars("pauseHelper2")
                .captureQueryLibrary()
                .captureQueryCompiler()
                .build();
        final PartitionedTable result2 =
                sourceTable2.update("SlowItDown=pauseHelper.pauseValue(k)").partitionBy("USym2").transform(
                        executionContext, t -> t.withAttributes(Map.of(BaseTable.TEST_SOURCE_TABLE_ATTRIBUTE, "true"))
                                .update("SlowItDown2=pauseHelper2.pauseValue(2 * k)"),
                        true);

        // pauseHelper.pause();
        pauseHelper2.pause();

        final PartitionedTable joined = result.partitionedTransform(result2, (l, r) -> {
            System.out.println("Doing naturalJoin");
            return l.naturalJoin(r, "USym=USym2");
        });
        final Table merged = joined.merge();

        updateGraph.startCycleForUnitTests();
        addToTable(sourceTable, i(3), col("USym", "cc"), col("Sentinel", 30));
        addToTable(sourceTable2, i(7, 9), col("USym2", "cc", "dd"), col("Sentinel2", 70, 90));
        System.out.println("Launching Notifications");
        sourceTable.notifyListeners(i(3), i(), i());
        sourceTable2.notifyListeners(i(7, 9), i(), i());

        System.out.println("Waiting for notifications");

        new Thread(() -> {
            System.out.println("Sleeping before release.");
            SleepUtil.sleep(1000);
            System.out.println("Doing release.");
            pauseHelper.release();
            pauseHelper2.release();
            System.out.println("Released.");
        }).start();

        updateGraph.completeCycleForUnitTests();

        pauseHelper2.pause();

        System.out.println("Before second cycle.");
        TableTools.showWithRowSet(sourceTable);
        TableTools.showWithRowSet(sourceTable2);

        updateGraph.startCycleForUnitTests();
        addToTable(sourceTable, i(4, 5), col("USym", "cc", "dd"), col("Sentinel", 40, 50));
        addToTable(sourceTable2, i(8, 10), col("USym2", "cc", "dd"), col("Sentinel2", 80, 100));
        removeRows(sourceTable2, i(7, 9));

        System.out.println("Launching Notifications");
        sourceTable.notifyListeners(i(4, 5), i(), i());
        sourceTable2.notifyListeners(i(8, 10), i(7, 9), i());

        System.out.println("Waiting for notifications");

        new Thread(() -> {
            System.out.println("Sleeping before release.");
            SleepUtil.sleep(1000);
            System.out.println("Doing release.");
            pauseHelper.release();
            pauseHelper2.release();
            System.out.println("Released.");
        }).start();

        updateGraph.completeCycleForUnitTests();

        TableTools.showWithRowSet(merged);
    }

    @Test
    public void testCrossDependencies2() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.resetForUnitTests(false, true, 0, 2, 0, 0);

        final QueryTable sourceTable = testRefreshingTable(i(1, 2).toTracking(),
                col("USym", "aa", "bb"),
                col("Sentinel", 10, 20));

        final QueryTable sourceTable2 = testRefreshingTable(i(3, 5, 9).toTracking(),
                col("USym2", "aa", "bb", "dd"),
                col("Sentinel2", 30, 50, 90));

        final PartitionedTable result = sourceTable.partitionBy("USym");

        final PauseHelper pauseHelper = new PauseHelper();
        QueryScope.addParam("pauseHelper", pauseHelper);

        pauseHelper.release();

        final ExecutionContext executionContext = ExecutionContext.newBuilder()
                .captureQueryScopeVars("pauseHelper")
                .captureQueryLibrary()
                .captureQueryCompiler()
                .build();
        final PartitionedTable result2 = sourceTable2.partitionBy("USym2").transform(executionContext,
                t -> t.withAttributes(Map.of(BaseTable.TEST_SOURCE_TABLE_ATTRIBUTE, "true"))
                        .update("SlowItDown2=pauseHelper.pauseValue(2 * k)"),
                true);

        final PartitionedTable joined = result.partitionedTransform(result2, (l, r) -> {
            System.out.println("Doing naturalJoin");
            return l.naturalJoin(r, "USym=USym2");
        });
        final Table merged = joined.merge();

        pauseHelper.pause();
        updateGraph.startCycleForUnitTests();
        addToTable(sourceTable, i(5), col("USym", "dd"), col("Sentinel", 50));
        addToTable(sourceTable2, i(10), col("USym2", "dd"), col("Sentinel2", 100));
        removeRows(sourceTable2, i(9));

        System.out.println("Launching Notifications");
        sourceTable.notifyListeners(i(5), i(), i());
        sourceTable2.notifyListeners(i(10), i(9), i());

        System.out.println("Waiting for notifications");

        new Thread(() -> {
            System.out.println("Sleeping before release.");
            SleepUtil.sleep(1000);
            System.out.println("Doing release.");
            pauseHelper.release();
            System.out.println("Released.");
        }).start();

        updateGraph.completeCycleForUnitTests();

        TableTools.showWithRowSet(merged);
    }

    @Test
    public void testPartitionedTableScope() {
        testPartitionedTableScope(true);
        testPartitionedTableScope(false);
    }

    private void testPartitionedTableScope(boolean refreshing) {
        final Table table = TableTools.newTable(TableTools.col("Key", "A", "B"), intCol("Value", 1, 2));
        if (refreshing) {
            table.setRefreshing(true);
        }

        final SafeCloseable scopeCloseable = LivenessScopeStack.open();

        final PartitionedTable partitionedTable = table.partitionBy("Key");
        final Table value = partitionedTable.constituentFor("A");
        assertNotNull(value);

        final SingletonLivenessManager manager = new SingletonLivenessManager(partitionedTable);

        ExecutionContext.getContext().getUpdateGraph().exclusiveLock().doLocked(scopeCloseable::close);

        if (refreshing) {
            org.junit.Assert.assertTrue(partitionedTable.tryRetainReference());
            org.junit.Assert.assertTrue(value.tryRetainReference());

            partitionedTable.dropReference();
            value.dropReference();
        }

        final SafeCloseable scopeCloseable2 = LivenessScopeStack.open();
        final Table valueAgain = partitionedTable.constituentFor("A");
        assertSame(value, valueAgain);
        ExecutionContext.getContext().getUpdateGraph().exclusiveLock().doLocked(scopeCloseable2::close);

        ExecutionContext.getContext().getUpdateGraph().exclusiveLock().doLocked(manager::release);

        org.junit.Assert.assertFalse(value.tryRetainReference());
        org.junit.Assert.assertFalse(partitionedTable.tryRetainReference());
    }

    private void testMemoize(Table source, Function<Table, PartitionedTable> op) {
        testMemoize(source, op, op);
    }

    private void testMemoize(Table source, Function<Table, PartitionedTable> op,
            Function<Table, PartitionedTable> op2) {
        final PartitionedTable result = op.apply(source);
        final PartitionedTable result2 = op2.apply(source);
        org.junit.Assert.assertSame(result, result2);
    }

    private void testNoMemoize(Table source, Function<Table, PartitionedTable> op,
            Function<Table, PartitionedTable> op2) {
        final PartitionedTable result = op.apply(source);
        final PartitionedTable result2 = op2.apply(source);
        org.junit.Assert.assertNotSame(result, result2);
    }

    @Test
    public void testMemoize() {
        final QueryTable sourceTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("USym", "aa", "bb", "aa", "bb"),
                col("Sentinel", 10, 20, 40, 60));

        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            testMemoize(sourceTable, t -> t.partitionBy("USym"));
            testMemoize(sourceTable, t -> t.partitionBy("Sentinel"));
            testMemoize(sourceTable, t -> t.partitionBy(true, "USym"));
            testMemoize(sourceTable, t -> t.partitionBy(true, "Sentinel"));
            testMemoize(sourceTable, t -> t.partitionBy(false, "Sentinel"), t -> t.partitionBy("Sentinel"));
            testNoMemoize(sourceTable, t -> t.partitionBy(true, "Sentinel"), t -> t.partitionBy("Sentinel"));
            testNoMemoize(sourceTable, t -> t.partitionBy("USym"), t -> t.partitionBy("Sentinel"));
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    @Test
    public void testMergeUpdating() {
        final int seed = 0;
        final Random random = new Random(seed);

        final int size = 8_000;
        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sym", "IntCol", "DoubleCol"},
                        new SetGenerator<>("aa", "bb", "bc", "cc", "dd"),
                        new IntGenerator(0, 100),
                        new DoubleGenerator(0, 10)));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy().merge();
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy("Sym")
                                .sort(List.of(SortColumn.asc(ColumnName.of("Sym"))))
                                .merge();
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy("Sym", "IntCol")
                                .sort(List.of(
                                        SortColumn.asc(ColumnName.of("Sym")),
                                        SortColumn.asc(ColumnName.of("IntCol"))))
                                .merge();
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy().merge().flatten().select();
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy("Sym")
                                .sort(List.of(SortColumn.asc(ColumnName.of("Sym"))))
                                .merge()
                                .flatten()
                                .select();
                    }
                },
                new EvalNugget() {
                    @Override
                    protected Table e() {
                        return table.partitionBy("Sym", "IntCol")
                                .sort(List.of(
                                        SortColumn.asc(ColumnName.of("Sym")),
                                        SortColumn.asc(ColumnName.of("IntCol"))))
                                .merge()
                                .flatten()
                                .select();
                    }
                },

                new UpdateValidatorNugget(table.partitionBy().merge()),
                new UpdateValidatorNugget(table.partitionBy("Sym").merge()),
                new UpdateValidatorNugget(table.partitionBy("Sym", "IntCol").merge()),
        };

        for (int step = 0; step < 100; ++step) {
            if (RefreshingTableTestCase.printTableUpdates) {
                System.out.println("Seed=" + seed + ", step=" + step + ", size=" + table.size());
            }
            RefreshingTableTestCase.simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testMergeConstituentChanges() {
        final QueryTable base = (QueryTable) emptyTable(10).update("II=ii");
        base.setRefreshing(true);

        final MutableLong step = new MutableLong(0);
        QueryScope.addParam("step", step);
        ExecutionContext.getContext().getQueryLibrary().importStatic(TableTools.class);

        final Table underlying;
        try (final SafeCloseable ignored = ExecutionContext.makeExecutionContext(false).open()) {
            underlying = base.update(
                    "Constituent=emptyTable(1000 * step.get()).update(\"JJ=ii * \" + II + \" * step.get()\")");
        }

        final PartitionedTable partitioned = PartitionedTableFactory.of(underlying);
        final Table merged = partitioned.merge();

        final RowSet evenModifies = RowSetFactory.fromKeys(0, 2, 4, 6, 8);
        final RowSet oddModifies = RowSetFactory.fromKeys(1, 3, 5, 7, 9);
        final ModifiedColumnSet modifiedColumnSet = base.getModifiedColumnSetForUpdates();
        modifiedColumnSet.clear();
        modifiedColumnSet.setAll("II");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        while (step.incrementAndGet() <= 100) {
            final boolean evenStep = step.get() % 2 == 0;
            updateGraph.runWithinUnitTestCycle(() -> {
                base.notifyListeners(new TableUpdateImpl(
                        RowSetFactory.empty(),
                        RowSetFactory.empty(),
                        evenStep ? evenModifies.copy() : oddModifies.copy(),
                        RowSetShiftData.EMPTY,
                        modifiedColumnSet));
            });

            final Table[] tables = LongStream.range(0, 10).mapToObj((final long II) -> {
                final boolean evenPos = II % 2 == 0;
                if (evenStep == evenPos) {
                    return emptyTable(1000 * step.get())
                            .updateView("JJ = ii * " + II + " * step.get()");
                } else {
                    return emptyTable(1000 * (step.get() - 1))
                            .updateView("JJ = ii * " + II + " * (step.get() - 1)");
                }
            }).toArray(Table[]::new);
            final Table matching = TableTools.merge(tables);
            assertTableEquals(matching, merged);
        }
    }

    @Test
    public void testMergeConstituentListenersShareCallsite() {
        final List<String> callerLines = new ArrayList<>();
        final QueryTable underlying = testRefreshingTable(i(0).toTracking(),
                col("Constituent", callerLineCapturingConstituent(callerLines, 1)));

        final PartitionedTable partitioned = PartitionedTableFactory.of(underlying);
        final Table merged;
        try (final SafeCloseable ignored = QueryPerformanceRecorder.setCallsiteWithCloseable("MergeCallsite")) {
            assertNotNull("callsite was already set", ignored);
            merged = partitioned.merge();
        }
        assertEquals(List.of("MergeCallsite"), callerLines);

        final Table added = callerLineCapturingConstituent(callerLines, 2);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(underlying, i(1), col("Constituent", added));
            underlying.notifyListeners(i(1), i(), i());
        });
        assertEquals(List.of("MergeCallsite", "MergeCallsite"), callerLines);
        assertTableEquals(TableTools.newTable(intCol("Value", 1, 2)), merged);
    }

    /**
     * Make a refreshing single-row table that records the performance entry caller line of each listener added to it.
     */
    private static Table callerLineCapturingConstituent(final List<String> callerLines, final int value) {
        final QueryTable source = testRefreshingTable(i(0).toTracking(), intCol("Value", value));
        final QueryTable capturing = new QueryTable(source.getRowSet(), source.getColumnSourceMap()) {
            @Override
            public void addUpdateListener(@NotNull final TableUpdateListener listener) {
                callerLines.add(((InstrumentedTableListenerBase) listener).getEntry().getCallerLine());
                super.addUpdateListener(listener);
            }
        };
        capturing.setRefreshing(true);
        return capturing;
    }

    @Test
    public void testMergeStaticAndRefreshing() {
        final Table staticTable;
        try (final SafeCloseable ignored = LivenessScopeStack.open()) {
            staticTable = emptyTable(100).update("II=ii");
        }
        final Table refreshingTable = emptyTable(100).update("II=100 + ii");
        refreshingTable.setRefreshing(true);
        final Table mergedTable = PartitionedTableFactory.ofTables(staticTable, refreshingTable).merge();
        assertTableEquals(mergedTable, emptyTable(200).update("II=ii"));
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            mergedTable.getRowSet().writableCast().removeRange(0, 1);
            ((BaseTable<?>) mergedTable).notifyListeners(i(), RowSetFactory.fromRange(0, 1), i());
        });
    }

    @Test
    public void testSnapshotWhen() {
        final Random random = new Random(0);
        final Table testTable = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));
        final PartitionedTable partitionedTable = testTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();
        final Table triggerTable = timeTable("PT00:00:01");
        final Proxy ptProxy = selfPtProxy.snapshotWhen(triggerTable);
        assertThat(ptProxy.target().constituentDefinition().numColumns()).isEqualTo(6);
        for (Table constituent : ptProxy.target().constituents()) {
            System.out.println(constituent);
        }
    }

    private EvalNugget newExecutionContextNugget(
            String name,
            QueryTable table,
            Function<PartitionedTable.Proxy, PartitionedTable.Proxy> op) {
        return new EvalNugget() {
            @Override
            protected Table e() {
                // note we cannot reuse the execution context and remove the values as the table is built each iteration
                try (final SafeCloseable ignored = ExecutionContext.newBuilder()
                        .newQueryScope()
                        .captureQueryCompiler()
                        .captureQueryLibrary()
                        .build().open()) {

                    ExecutionContext.getContext().getQueryScope().putParam("queryScopeVar", "queryScopeValue");
                    ExecutionContext.getContext().getQueryScope().putParam("queryScopeFilter", 50000);

                    final PartitionedTable.Proxy proxy = table
                            .partitionedAggBy(List.of(Partition.of(name + "Constituent")), true, null, "intCol")
                            .proxy(false, false);
                    final Table result = op.apply(proxy).target().merge().sort("intCol");

                    ExecutionContext.getContext().getQueryScope().putParam("queryScopeVar", null);
                    ExecutionContext.getContext().getQueryScope().putParam("queryScopeFilter", null);
                    return result;
                }
            }
        };
    }

    @Test
    public void testExecutionContext() {
        final Random random = new Random(0);

        final int size = 100;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"intCol", "indices"},
                        new IntGenerator(0, 100000),
                        new SortedLongGenerator(0, Long.MAX_VALUE - 1)));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                newExecutionContextNugget("UpdateNugget1", table, src -> src.update("K = queryScopeVar")),
                newExecutionContextNugget("UpdateViewNugget", table, src -> src.updateView("K = queryScopeVar")),
                newExecutionContextNugget("SelectNugget", table,
                        src -> src.select("K = queryScopeVar", "indices", "intCol")),
                newExecutionContextNugget("ViewNugget", table,
                        src -> src.view("K = queryScopeVar", "indices", "intCol")),
                newExecutionContextNugget("WhereNugget", table, src -> src.where("intCol > queryScopeFilter")),
                newExecutionContextNugget("UpdateNugget2", table, src -> src.update("X = 0", "Y = X")),
        };

        for (int i = 0; i < 100; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testTransformDependencyCorrectness() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.resetForUnitTests(false, true, 0, 2, 0, 0);

        final Table input = emptyTable(2).update("First=ii", "Second=100*ii");
        input.setRefreshing(true);

        final Table filter = emptyTable(2).update("Only=ii");
        filter.setRefreshing(true);
        filter.getRowSet().writableCast().remove(1);

        final PartitionedTable partitioned = input.partitionBy("First");
        final ExecutionContext executionContext = ExecutionContext.newBuilder()
                .emptyQueryScope()
                .newQueryLibrary()
                .captureQueryCompiler()
                .build();
        final PartitionedTable transformed = partitioned.transform(executionContext, tableIn -> {
            final QueryTable tableOut = (QueryTable) tableIn.getSubTable(tableIn.getRowSet());
            tableIn.addUpdateListener(new BaseTable.ListenerImpl("Slow Listener", tableIn, tableOut) {
                @Override
                public void onUpdate(TableUpdate upstream) {
                    try {
                        // This is lame, but a better approach requires very strict notification execution ordering,
                        // and will *break* correct implementations since the requisite ordering to trigger the desired
                        // error case is prevented by correct constituent dependency management.
                        Thread.sleep(100);
                    } catch (InterruptedException ignored) {
                    }
                    super.onUpdate(upstream);
                }
            });
            return tableOut;
        }, true);

        final PartitionedTable filtered = PartitionedTableFactory.of(transformed.table().whereIn(filter, "First=Only"),
                transformed.keyColumnNames(), transformed.uniqueKeys(), transformed.constituentColumnName(),
                transformed.constituentDefinition(), transformed.constituentChangesPermitted());
        // If we (incorrectly) deliver PT notifications ahead of constituent notifications, we will cause a
        // notification-on-instantiation-step error for this update.
        final PartitionedTable filteredTransformed = filtered.transform(executionContext,
                t -> t.update("Third=22.2*Second"), true);

        assertEquals(1, filteredTransformed.table().size());

        updateGraph.startCycleForUnitTests();
        try {
            ((BaseTable<?>) input).notifyListeners(i(), i(), i(1));
            filter.getRowSet().writableCast().insert(1);
            ((BaseTable<?>) filter).notifyListeners(i(1), i(), i());
        } finally {
            updateGraph.completeCycleForUnitTests();
        }

        assertEquals(2, filteredTransformed.table().size());
    }

    @Test
    public void testTransformStaticToRefreshing() {
        final Random random = new Random(0);
        final Table staticInput = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));
        final Table refreshingInput = staticInput.withAttributes(Map.of("refreshingClone", true));
        refreshingInput.setRefreshing(true);

        final PartitionedTable partitionedTable = staticInput.partitionBy("c");
        assertFalse(partitionedTable.table().isRefreshing());

        final PartitionedTable.Proxy staticProxy = partitionedTable.proxy();

        final PartitionedTable.Proxy joinedProxy = staticProxy.join(refreshingInput, "c", "c2=c");
        assertTrue(joinedProxy.target().table().isRefreshing());
        assertEquals(staticProxy.target().constituents().length, joinedProxy.target().constituents().length);

        final PartitionedTable partitionedTransformResult = partitionedTable.partitionedTransform(partitionedTable,
                null, (t, u) -> t.join(refreshingInput, "c", "c2=c"), true);
        assertTrue(partitionedTransformResult.table().isRefreshing());
        assertEquals(partitionedTable.constituents().length, partitionedTransformResult.constituents().length);

        try {
            partitionedTable.transform(t -> t.join(refreshingInput, "c", "c2=c"));
            fail("Expected exception");
        } catch (TableInitializationException expected) {
            Assert.eqTrue(expected.getCause().getClass() == IllegalStateException.class,
                    "expected.getCause().getClass() instanceof IllegalStateException");
        }

        try {
            partitionedTable.partitionedTransform(partitionedTable, (t, u) -> t.join(refreshingInput, "c", "c2=c"));
            fail("Expected exception");
        } catch (TableInitializationException expected) {
            Assert.eqTrue(expected.getCause().getClass() == IllegalStateException.class,
                    "expected.getCause().getClass() instanceof IllegalStateException");
        }
    }

    /**
     * Partition only the current update's rows of a blink table, then restore the blink attribute on each constituent.
     * {@code transform} applies its function to an empty static table to find the result's constituent definition, so
     * {@code assertBlink} must accept that table.
     */
    @Test
    public void testTransformAssertBlink() {
        final QueryTable source = testRefreshingTable(i(0, 1).toTracking(),
                intCol("X", 0, 1), stringCol("Group", "A", "B"));
        source.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);

        final PartitionedTable partitioned = source.removeBlink().partitionBy("Group");
        final PartitionedTable transformed = partitioned.transform(Table::assertBlink);
        assertTrue(transformed.table().isRefreshing());
        assertEquals(source.getDefinition(), transformed.constituentDefinition());
        assertEquals(2, transformed.constituents().length);
        for (final Table constituent : transformed.constituents()) {
            assertTrue(BlinkTableTools.isBlink(constituent));
        }

        final PartitionedTable proxied = transformed.proxy().update("Y = X * 2").target();
        assertEquals(2, proxied.constituents().length);
        for (final Table constituent : proxied.constituents()) {
            assertTrue(BlinkTableTools.isBlink(constituent));
        }

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(source, i(0, 1));
            addToTable(source, i(2, 3), intCol("X", 2, 3), stringCol("Group", "B", "C"));
            source.notifyListeners(i(2, 3), i(0, 1), i());
        });

        final Table merged = transformed.merge();
        assertTableEquals(source, merged.sort("X"));
        // Group A emptied and was removed; group C is a new constituent
        assertEquals(2, transformed.constituents().length);
        for (final Table constituent : transformed.constituents()) {
            assertTrue(BlinkTableTools.isBlink(constituent));
            assertFalse(((BaseTable<?>) constituent).isFailed());
        }
        assertTableEquals(source.update("Y = X * 2"), proxied.merge().sort("X"));
    }

    @Test
    public void testPartitionedTableSort() throws IOException {
        final File tmpDir = Files.createTempDirectory("PartitionedTableTest-").toFile();
        try {
            final ParquetInstructions instructions = ParquetInstructions.builder().useDictionary("I", true).build();
            Table a = emptyTable(200).update("I = `` + (50 + (ii % 100))", "K = ii");
            Table b = emptyTable(200).update("I = `` + (ii % 100)", "K = ii");
            ParquetTools.writeTable(a, tmpDir + "/Partition=p0/data.parquet", instructions);
            ParquetTools.writeTable(b, tmpDir + "/Partition=p1/data.parquet", instructions);
            a = a.updateView("Partition = `p0`").moveColumnsUp("Partition");
            b = b.updateView("Partition = `p1`").moveColumnsUp("Partition");

            final Table fromDisk = ParquetTools.readTable(tmpDir.getPath());

            // Assert non-partitioned table sorts.
            final Table diskOuterSort = fromDisk.sort("I");
            final Table exOuterSort = TableTools.merge(a, b).sort("I");
            assertTableEquals(exOuterSort, diskOuterSort);

            // Assert partitioned table sorts.
            final Table diskInnerSort = fromDisk.partitionBy("Partition").proxy().sort("I").target().merge();
            final Table exInnerSort = TableTools.merge(a.sort("I"), b.sort("I"));
            assertTableEquals(exInnerSort, diskInnerSort);
        } finally {
            FileUtils.deleteRecursively(tmpDir);
        }
    }

    @Test
    public void testMergeWhereWithConstituentChangeGap() {
        // Regression test for ArrayIndexOutOfBoundsException in UnionSourcePushdownFilterContext.initialize.
        // The bug was triggered when constituentChangesPermitted=true, a constituent is removed (creating a gap
        // in constituentRows row keys), and a new constituent is added (whose row key exceeds the count-1).
        // initialize() incorrectly used row keys as slot positions for unionRedirection lookups.
        //
        // With N=15 initial constituents (row keys 0..14) and array length 16:
        // remove key 8, add key 15 -> constituentRows = {0..7, 9..14, 15}
        // buggy code: tableSlots.get(14) = 15 -> currLastRowKeyForSlot(15) -> currFirstRowKeys[16] -> AIOOBE
        final int N = 15;
        final Table[] initialConstituents = new Table[N];
        for (int i = 0; i < N; i++) {
            initialConstituents[i] = TableTools.newTable(intCol("Value", i * 10));
        }

        // PartitionedTableFactory.of(refreshingTable) sets constituentChangesPermitted = true
        final QueryTable underlying = testRefreshingTable(
                RowSetFactory.flat(N).toTracking(),
                col("Constituent", initialConstituents));

        final PartitionedTable partitioned = PartitionedTableFactory.of(underlying);
        final Table merged = partitioned.merge();

        // A single-column where filter on the merged table routes through UnionColumnSource.estimatePushdownFilterCost
        // -> UnionSourceManager.estimatePushdownFilterCost -> UnionSourcePushdownFilterContext.initialize.
        final Table filtered = merged.where("Value >= 0");
        assertEquals(N, filtered.size());

        // Attach an ErrorListener to capture any exception propagated via notifyListenersOnError. Without the fix,
        // the AIOOBE propagates via errorUpdate -> notifyListenersOnError and is delivered to downstream listeners
        // of filtered; it does NOT reach RefreshingTableTestCase.reportUpdateError (and thus does not call
        // TestCase.fail) because filtered has no further downstream error propagation.
        final ErrorListener errorListener = new ErrorListener(filtered);
        filtered.addUpdateListener(errorListener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Remove constituent at row key 8, add a new one at row key 15 (past previous max key 14).
        // constituentRows becomes {0..7, 9..14, 15}: 15 rows but max row key = 15.
        final Table newConstituent = TableTools.newTable(intCol("Value", 150));
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(underlying, i(8));
            addToTable(underlying, i(15), col("Constituent", newConstituent));
            underlying.notifyListeners(i(15), i(8), i());
        });

        assertThat(errorListener.originalException())
                .describedAs("Expected no exception during pushdown filter update after constituent row-key gap")
                .isNull();
        assertFalse("filter update set isFailed", filtered.isFailed());
        // Verify correctness: 15 constituent tables, one row each, all Value >= 0.
        assertEquals(N, filtered.size());
    }

    @Test
    public void testWhereKeyPrioritization() {
        final Random random = new Random(0);
        final Table testTable = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));

        final long partCount = testTable.selectDistinct("c").size();
        final long passPartRows = testTable.where("c > 500").size();
        final long passRowsD = testTable.where("d < 500").size();

        final PartitionedTable partitionedTable = testTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));
        final Proxy result = selfPtProxy.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());

        assertTableEquals(testTable.where("c > 500").sort("c"), result.target().merge().sort("c"));

        // let's do the same thing, but have "d" get filtered too
        filter.reset();
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(WhereFilterFactory.getExpression("d < 500"));

        final Proxy result2 = selfPtProxy.where(Filter.and(filter2, filter));
        assertEquals(partCount, filter.numRowsProcessed());
        assertEquals(passPartRows, filter2.numRowsProcessed());

        assertTableEquals(testTable.where("c > 500", "d < 500").sort("c"), result2.target().merge().sort("c"));

        // if D is serial, we can't move it forward
        filter.reset();
        filter2.reset();
        final Proxy result3 = selfPtProxy.where(Filter.and(filter2.withSerial(), filter));
        assertEquals(testTable.size(), filter2.numRowsProcessed());
        assertEquals(passRowsD, filter.numRowsProcessed());
        assertTableEquals(testTable.where("c > 500", "d < 500").sort("c"), result3.target().merge().sort("c"));

        // if C is serial, we can't move it forward before D
        filter.reset();
        filter2.reset();
        final Proxy result4 = selfPtProxy.where(Filter.and(filter2, filter.withSerial()));
        assertEquals(testTable.size(), filter2.numRowsProcessed());
        assertEquals(passRowsD, filter.numRowsProcessed());
        assertTableEquals(testTable.where("c > 500", "d < 500").sort("c"), result4.target().merge().sort("c"));

        // if D declares a barrier that C respects, we can't move it forward
        final Object barrier = new Object();
        filter.reset();
        filter2.reset();
        final Proxy result5 = selfPtProxy
                .where(Filter.and(filter2.withDeclaredBarriers(barrier), filter.withRespectedBarriers(barrier)));
        assertEquals(testTable.size(), filter2.numRowsProcessed());
        assertEquals(passRowsD, filter.numRowsProcessed());
        assertTableEquals(testTable.where("c > 500", "d < 500").sort("c"), result5.target().merge().sort("c"));

        // if we move C forward with a barrier, we must include it in the set of barriers
        filter.reset();
        filter2.reset();
        final RowSetCapturingFilter filter3 = new RowSetCapturingFilter(WhereFilterFactory.getExpression("e % 2 == 0"));

        final Proxy result6 = selfPtProxy.where(
                Filter.and(filter2, filter.withDeclaredBarriers(barrier), filter3.withRespectedBarriers(barrier)));
        assertEquals(passPartRows, filter2.numRowsProcessed());
        assertEquals(partCount, filter.numRowsProcessed());

        final long rowsForE = testTable.where("c > 500", "d < 500").size();
        assertEquals(rowsForE, filter3.numRowsProcessed());

        assertTableEquals(testTable.where("c > 500", "d < 500", "e % 2 == 0").sort("c"),
                result6.target().merge().sort("c"));

        filter.reset();
        filter2.reset();
        filter3.reset();

        // we cannot prioritize a filter using arrays
        final RowSetCapturingFilter filter4 =
                new RowSetCapturingFilter(WhereFilterFactory.getExpression("c != c_[i - 1]"));
        final Proxy result7 = selfPtProxy.where(filter4);
        assertEquals(testTable.size(), filter4.numRowsProcessed());
        assertTableEquals(testTable.sort("c").where(filter4), result7.target().merge().sort("c"));
    }

    @Test
    public void testWhereKeyPrioritizationWithChangedColumns() {
        final Random random = new Random(0);
        final Table testTable = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));

        final long partCount = testTable.selectDistinct("c").size();

        final PartitionedTable partitionedTable = testTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));
        final Proxy result = selfPtProxy.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.where("c > 500").sort("c"), result.target().merge().sort("c"));
        filter.reset();

        // if we update one of the non-key columns we can still be optimized
        final Proxy updatedD = selfPtProxy.update("d = d * 2");
        final Proxy resultUpdatedD = updatedD.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.update("d = d * 2").where("c > 500").sort("c"),
                resultUpdatedD.target().merge().sort("c"));
        filter.reset();

        // but if we update a key column, we cannot
        final Proxy updatedC = selfPtProxy.update("c = c * 2");
        final Proxy resultUpdatedC = updatedC.where(filter);
        assertEquals(testTable.size(), filter.numRowsProcessed());
        assertTableEquals(testTable.update("c = c * 2").where("c > 500").sort("c"),
                resultUpdatedC.target().merge().sort("c"));
        filter.reset();

        // we can view a subset of columns, including the key as a result and still be optimized
        final Proxy viewRetainC = selfPtProxy.view("d = 1", "c", "a = a * 2");
        final Proxy resultRetainC = viewRetainC.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.view("d = 1", "c", "a = a * 2").where("c > 500").sort("c"),
                resultRetainC.target().merge().sort("c"));
        filter.reset();

        // but if we change C, then we can't do that anymore
        final Proxy selectChangeC = selfPtProxy.select("d = 1", "c = a", "a = a * 2");
        final Proxy resultSelectC = selectChangeC.where(filter);
        assertEquals(testTable.size(), filter.numRowsProcessed());
        assertTableEquals(testTable.select("d = 1", "c = a", "a = a * 2").where("c > 500").sort("c"),
                resultSelectC.target().merge().sort("c"));
        filter.reset();

        // we can drop D
        final Proxy dropD = selfPtProxy.dropColumns("d");
        final Proxy resultDropD = dropD.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.dropColumns("d").where("c > 500").sort("c"),
                resultDropD.target().merge().sort("c"));
        filter.reset();

        // we can call selectDistinct on all columns w/o changing anything
        final Proxy selectDistinctAll = selfPtProxy.selectDistinct();
        final Proxy resultSDAll = selectDistinctAll.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.selectDistinct().where("c > 500").sort("c"),
                resultSDAll.target().merge().sort("c"));
        filter.reset();

        // we can call selectDistinct on "c" and a non-constant column "d" w/o changing anything
        final Proxy selectDistinctCD = selfPtProxy.selectDistinct("c", "d");
        final Proxy resultSDCD = selectDistinctCD.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.selectDistinct("c", "d").where("c > 500").sort("c", "d"),
                resultSDCD.target().merge().sort("c", "d"));
        filter.reset();

        // if we call selectDistinct with a formula, we can't do better anymore
        final Proxy selectDistinctCFormula = selfPtProxy.selectDistinct("c=a*2");
        final Proxy resultSDCF = selectDistinctCFormula.where(filter);
        assertEquals(testTable.size(), filter.numRowsProcessed());
        assertTableEquals(testTable.selectDistinct("c=a*2").where("c > 500").sort("c").selectDistinct("c"),
                resultSDCF.target().merge().sort("c").selectDistinct("c"));
        filter.reset();
    }

    @Test
    public void testWhereKeyPrioritizationUngroup() {
        final Random random = new Random(0);
        final int size = 100;
        final Table testTable = newTable(
                getRandomIntCol("a", size, random),
                getRandomIntCol("b", size, random),
                getRandomIntCol("c", size, random),
                getRandomIntCol("d", size, random),
                getRandomIntCol("e", size, random));

        final Table grouped = testTable.groupBy("a", "c");

        final long partCount = grouped.selectDistinct("c").size();
        assertFalse(grouped.size() == partCount);

        final PartitionedTable partitionedTable = grouped.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));
        final Proxy result = selfPtProxy.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(grouped.where("c > 500").sort("c"), result.target().merge().sort("c"));
        filter.reset();

        final RowSetCapturingFilter filterB =
                new RowSetCapturingFilter(WhereFilterFactory.getExpression("sum(b) > 500"));
        final Proxy result2 = selfPtProxy.where(filterB);
        assertEquals(grouped.size(), filterB.numRowsProcessed());
        assertTableEquals(grouped.where("sum(b) > 500").sort("c"), result2.target().merge().sort("c"));
        filterB.reset();

        // we are not changing anything related to "c" here, because it is already a key column
        final Proxy ungrouped = selfPtProxy.ungroup();
        final Proxy result3 = ungrouped.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(grouped.ungroup().where("c > 500").sort("c"), result3.target().merge().sort("c"));
        filter.reset();

        // let's only ungroup by "b", which also preserves "b"
        final Proxy ungroupedB = selfPtProxy.ungroup("b");
        final Proxy result4 = ungroupedB.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(grouped.ungroup("b").where("c > 500").sort("c"), result4.target().merge().sort("c"));
        filter.reset();

        final Table groupedByA = testTable.groupBy("a");

        // the number of distinct "c" values in our groupedByA table (computed differently for validation)
        final long partCountByA = grouped.selectDistinct("c").size();
        assertFalse(groupedByA.size() == partCountByA);

        final PartitionedTable partitionedTableByA = groupedByA.partitionBy("c");
        final Proxy ptProxyByA = partitionedTableByA.proxy();

        // now let's ungroup by "c", which changes "c"
        final RowSetCapturingFilter filterC2 =
                new RowSetCapturingFilter(WhereFilterFactory.getExpression("sum(c) > 500"));
        final Proxy ungroupedC = ptProxyByA.ungroup("c");
        final Proxy result5 = ungroupedC.where(filterC2);
        assertEquals(testTable.size(), filterC2.numRowsProcessed());
        assertTableEquals(groupedByA.ungroup("c").where("sum(c) > 500").sort("c"), result5.target().merge().sort("c"));
        filterC2.reset();
    }

    @Test
    public void testWhereKeyPrioritizationUpdateBy() {
        final Random random = new Random(0);
        final int size = 100;
        final Table testTable = newTable(
                getRandomIntCol("a", size, random),
                getRandomIntCol("b", size, random),
                getRandomIntCol("c", size, random),
                getRandomIntCol("d", size, random),
                getRandomIntCol("e", size, random));

        final long partCount = testTable.selectDistinct("c").size();

        final PartitionedTable partitionedTable = testTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));
        final Proxy result = selfPtProxy.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.where("c > 500").sort("c"), result.target().merge().sort("c"));
        filter.reset();

        // doesn't change c
        final Proxy updateByOthers = selfPtProxy.updateBy(UpdateByOperation.CumSum("d"), "a");
        final Proxy result2 = updateByOthers.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.updateBy(UpdateByOperation.CumSum("d"), "a").where("c > 500").sort("c").view("c"),
                result2.target().merge().sort("c").view("c"));
        filter.reset();

        // doesn't change c either
        final Proxy updateByKey = selfPtProxy.updateBy(UpdateByOperation.CumSum("d"), "c");
        final Proxy result3 = updateByKey.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.updateBy(UpdateByOperation.CumSum("d"), "c").where("c > 500").sort("c"),
                result3.target().merge().sort("c"));
        filter.reset();

        // change c now
        final RowSetCapturingFilter filter2 = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));
        final Proxy sumKey = selfPtProxy.updateBy(UpdateByOperation.CumSum("c"), "a");
        final Proxy result4 = sumKey.where(filter2);
        assertEquals(testTable.size(), filter2.numRowsProcessed());
        assertTableEquals(testTable.partitionBy("c").transform(t -> t.updateBy(UpdateByOperation.CumSum("c"), "a"))
                .merge().sort("c").where("c > 500"), result4.target().merge().sort("c"));
        filter2.reset();
    }

    @Test
    public void testWhereKeyPrioritizationComplexTransforms() {
        final Random random = new Random(0);
        final int size = 100;
        final Table testTable = newTable(
                getRandomIntCol("a", size, random),
                getRandomIntCol("b", size, random),
                getRandomIntCol("c", size, random),
                getRandomIntCol("d", size, random),
                getRandomIntCol("e", size, random));

        // Right table for joins on 'a': unique 'a' values (so no row multiplication) plus added column 'x'
        final Table rightTableOnA = testTable.selectDistinct("a").update("x = a * 2");
        // Right table for joins on 'c': unique 'c' values plus added column 'y'
        final Table rightTableOnC = testTable.selectDistinct("c").update("y = c * 3");
        // Set table for whereIn / whereNotIn on non-key column 'b'
        final Table setTableB = newTable(getRandomIntCol("B_p", size, random));

        final long partCount = testTable.selectDistinct("c").size();

        final PartitionedTable partitionedTable = testTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));

        // naturalJoin on non-key column 'a': adds column 'x' but leaves LHS 'c' unchanged -> key preserved
        final Proxy naturalJoinedOnA = selfPtProxy.naturalJoin(rightTableOnA, "a", "x");
        final Proxy resultNaturalJoinA = naturalJoinedOnA.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.naturalJoin(rightTableOnA, "a", "x").where("c > 500").sort("c"),
                resultNaturalJoinA.target().merge().sort("c"));
        filter.reset();

        // naturalJoin on the partition key column 'c' itself: 'c' is still a consistent LHS column -> preserved
        final Proxy naturalJoinedOnC = selfPtProxy.naturalJoin(rightTableOnC, "c", "y");
        final Proxy resultNaturalJoinC = naturalJoinedOnC.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.naturalJoin(rightTableOnC, "c", "y").where("c > 500").sort("c"),
                resultNaturalJoinC.target().merge().sort("c"));
        filter.reset();

        // exactJoin on non-key column 'a': LHS 'c' unmodified -> key preserved
        final Proxy exactJoined = selfPtProxy.exactJoin(rightTableOnA, "a", "x");
        final Proxy resultExactJoin = exactJoined.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.exactJoin(rightTableOnA, "a", "x").where("c > 500").sort("c"),
                resultExactJoin.target().merge().sort("c"));
        filter.reset();

        // join on non-key column 'a': LHS 'c' unmodified; rightTableOnA has unique 'a' so no row multiplication
        final Proxy joined = selfPtProxy.join(rightTableOnA, "a", "x");
        final Proxy resultJoin = joined.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.join(rightTableOnA, "a", "x").where("c > 500").sort("c"),
                resultJoin.target().merge().sort("c"));
        filter.reset();

        // whereIn on non-key column 'b': isValidAgainstKeyColumns returns false -> falls back to
        // complexLhsColumnPreservingTransform, which preserves LHS key column 'c'
        final Proxy whereInFallback = selfPtProxy.whereIn(setTableB, "b=B_p");
        final Proxy resultWhereIn = whereInFallback.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.whereIn(setTableB, "b=B_p").where("c > 500").sort("c"),
                resultWhereIn.target().merge().sort("c"));
        filter.reset();

        // whereNotIn on non-key column 'b': same fallback, LHS key column 'c' preserved
        final Proxy whereNotInFallback = selfPtProxy.whereNotIn(setTableB, "b=B_p");
        final Proxy resultWhereNotIn = whereNotInFallback.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(testTable.whereNotIn(setTableB, "b=B_p").where("c > 500").sort("c"),
                resultWhereNotIn.target().merge().sort("c"));
        filter.reset();

        // Cover the isEmpty() early-return in getResultConsistentColumns / computePreservedKeyColumnsFromChanges:
        // updating the partition key column 'c' clears the proxy's consistent key column set. When
        // naturalJoin is then called on that proxy, complexLhsColumnPreservingTransform finds no
        // consistent key columns to propagate, so the result also has none and where("c > 500")
        // is NOT accelerated -- it must scan every row across all constituents.
        final Proxy updatedKeyProxy = selfPtProxy.update("c = c * 2");
        final Table testTableUpdatedC = testTable.update("c = c * 2");

        // naturalJoin on non-key column 'a' after the key column was changed: consistent key columns
        // are empty going into complexLhsColumnPreservingTransform, so nothing is preserved and
        // where("c > 500") processes all rows instead of just the partCount outer-table rows.
        final Proxy naturalJoinAfterKeyUpdate = updatedKeyProxy.naturalJoin(rightTableOnA, "a", "x");
        final Proxy resultNaturalJoinKeyUpdate = naturalJoinAfterKeyUpdate.where(filter);
        assertEquals(testTableUpdatedC.size(), filter.numRowsProcessed());
        assertTableEquals(testTableUpdatedC.naturalJoin(rightTableOnA, "a", "x").where("c > 500").sort("c"),
                resultNaturalJoinKeyUpdate.target().merge().sort("c"));
        filter.reset();

        // exactJoin after the key column was changed: same empty-consistent-columns path
        final Proxy exactJoinAfterKeyUpdate = updatedKeyProxy.exactJoin(rightTableOnA, "a", "x");
        final Proxy resultExactJoinKeyUpdate = exactJoinAfterKeyUpdate.where(filter);
        assertEquals(testTableUpdatedC.size(), filter.numRowsProcessed());
        assertTableEquals(testTableUpdatedC.exactJoin(rightTableOnA, "a", "x").where("c > 500").sort("c"),
                resultExactJoinKeyUpdate.target().merge().sort("c"));
        filter.reset();
    }

    @Test
    public void testWhereKeyPrioritizationAsOfJoin() {
        final Random random = new Random(0);
        final int size = 100;
        final Table testTable = newTable(
                getRandomIntCol("a", size, random),
                getRandomIntCol("b", size, random),
                getRandomIntCol("c", size, random),
                getRandomIntCol("d", size, random),
                getRandomIntCol("e", size, random));

        // asOfJoin requires data sorted on the as-of column; sort both sides by 'a'
        final Table sortedTestTable = testTable.sort("a");
        final Table rightTableSortedOnA = testTable.selectDistinct("a").sort("a").update("x = a * 2");

        final long partCount = sortedTestTable.selectDistinct("c").size();

        final PartitionedTable partitionedTable = sortedTestTable.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));

        // asOfJoin uses complexLhsColumnPreservingTransform: LHS column 'c' is not modified by adding
        // RHS columns, so 'c' remains a consistent key column in the result and where("c > 500") IS
        // accelerated -- the filter only processes the partCount outer-table rows.
        final Proxy ajResult = selfPtProxy.aj(rightTableSortedOnA, "a>=a", "x");
        final Proxy resultAj = ajResult.where(filter);
        assertEquals(partCount, filter.numRowsProcessed());
        assertTableEquals(sortedTestTable.aj(rightTableSortedOnA, "a>=a", "x").where("c > 500").sort("c"),
                resultAj.target().merge().sort("c"));
        filter.reset();
    }

    @Test
    public void testWhereKeyPrioritizationRangeJoin() {
        final Random random = new Random(0);
        final int size = 100;
        final Table testTable = newTable(
                getRandomIntCol("a", size, random),
                getRandomIntCol("b", size, random),
                getRandomIntCol("c", size, random),
                getRandomIntCol("d", size, random),
                getRandomIntCol("e", size, random));

        // LHS: add range-bound columns around 'b'
        final Table lhsWithBounds = testTable.update("b_lo = b - 100", "b_hi = b + 100");
        // RHS: sorted by exact-match column 'a', then range-value column 'b_val'
        final Table rhsForRangeJoin = testTable.view("a", "b_val = b").sort("a", "b_val");

        final long partCount = lhsWithBounds.selectDistinct("c").size();

        final PartitionedTable partitionedTable = lhsWithBounds.partitionBy("c");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final RowSetCapturingFilter filter = new RowSetCapturingFilter(WhereFilterFactory.getExpression("c > 500"));

        // rangeJoin explicitly passes Collections.emptySet() for retained columns, so no consistent
        // key columns are propagated to the result. where("c > 500") is NOT accelerated and must
        // scan every row across all constituents.
        final Proxy rangeJoined = selfPtProxy.rangeJoin(rhsForRangeJoin,
                List.of("a", "b_lo <= b_val <= b_hi"), List.of(AggGroup("b_val")));
        final Proxy resultRangeJoin = rangeJoined.where(filter);
        assertEquals(lhsWithBounds.size(), filter.numRowsProcessed());
        assertTableEquals(
                lhsWithBounds.rangeJoin(rhsForRangeJoin,
                        List.of("a", "b_lo <= b_val <= b_hi"), List.of(AggGroup("b_val")))
                        .where("c > 500").sort("c"),
                resultRangeJoin.target().merge().sort("c"));
        filter.reset();
    }

    @Test
    public void testWhereIn() {
        final Random random = new Random(0);
        final Table toFilter = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));

        final Table setTableA = newTable(getRandomIntCol("A_p", 100, random));
        final Table setTableB = newTable(getRandomIntCol("B_p", 100, random));

        final PartitionedTable partitionedTable = toFilter.partitionBy("a");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final Proxy filteredA = selfPtProxy.whereIn(setTableA, "a=A_p");
        assertTableEquals(toFilter.whereIn(setTableA, "a=A_p").sort("a"), filteredA.target().merge().sort("a"));

        final Proxy filteredB = selfPtProxy.whereIn(setTableB, "b=B_p");
        assertTableEquals(toFilter.whereIn(setTableB, "b=B_p").sort("a"), filteredB.target().merge().sort("a"));

        Table someOfADoubled = toFilter.where("a % 2 == 0").update("x =a * 2");
        final PartitionedTable apart2 = someOfADoubled.partitionBy("a");
        final Proxy apart2PtProxy = apart2.proxy(false, false);

        final Proxy withoutMatchingKeys = partitionedTable.proxy(false, false);

        final Proxy filteredComboA = withoutMatchingKeys.whereIn(apart2PtProxy, "a");
        assertTableEquals(toFilter.whereIn(someOfADoubled, "a=a").sort("a"), filteredComboA.target().merge().sort("a"));

        // since we don't have matching keys enabled; this is the kind of thing that can get you in trouble ... notice
        // how we only have values where a *and* b match; not just "b"
        final Proxy filteredComboB = withoutMatchingKeys.whereIn(apart2PtProxy, "b");
        assertTableEquals(toFilter.whereIn(someOfADoubled, "a", "b").sort("a"),
                filteredComboB.target().merge().sort("a"));
    }

    /**
     * A whereIn or whereNotIn of a proxy against another proxy, on key columns, filters each constituent against the
     * other's constituent for the same key, so a key whose other constituent is empty matches nothing, whether the
     * other proxy is static or refreshing.
     */
    @Test
    public void testWhereInAgainstProxyWithEmptyConstituent() {
        final Table left = newTable(intCol("A", 1, 2, 3), intCol("B", 10, 20, 30));
        final Proxy leftProxy = left.partitionBy("A").proxy(false, false);
        final Table staticRight = newTable(intCol("A", 1, 2, 3), intCol("B", 100, 200, 300));
        final Table refreshingRight = testRefreshingTable(intCol("A", 1, 2, 3), intCol("B", 100, 200, 300));
        for (final Table right : new Table[] {staticRight, refreshingRight}) {
            // the right constituent for A=1 is empty
            final Proxy rightProxy = right.partitionBy("A").proxy(false, false).where("B > 150");
            final Table rightMerged = rightProxy.target().merge();

            assertProxyWhereInOnA(left, rightMerged, leftProxy.whereIn(rightProxy, "A").target().merge(),
                    leftProxy.whereNotIn(rightProxy, "A").target().merge());
        }
    }

    /**
     * Asserts that the merged results of a proxy whereIn and whereNotIn on {@code A} match a whereIn and whereNotIn of
     * the unpartitioned {@code left} table against {@code right}.
     */
    private static void assertProxyWhereInOnA(final Table left, final Table right, final Table whereIn,
            final Table whereNotIn) {
        assertTableEquals(left.whereIn(right, "A").sort("A"), whereIn.sort("A"));
        assertTableEquals(left.whereNotIn(right, "A").sort("A"), whereNotIn.sort("A"));
    }

    /**
     * A proxy where copies its filters for each constituent that appears later, so the result keeps the filters it was
     * given live after the scope that built it releases them, with or without a filter on the key columns.
     */
    @Test
    public void testWhereFiltersLaterConstituentAfterFilterReleased() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (final boolean withKeyFilter : new boolean[] {false, true}) {
            final QueryTable source = testRefreshingTable(i().toTracking(), intCol("P"), intCol("K"));
            final QueryTable setTable = testRefreshingTable(i(10).toTracking(), intCol("K", 1));

            final PartitionedTable result = updateGraph.sharedLock().computeLocked(
                    () -> LivenessScopeStack.computeEnclosed(() -> {
                        final Filter inSet = new DynamicWhereFilter(setTable, true, new MatchPair("K", "K"));
                        return source.partitionBy("P").proxy()
                                .where(withKeyFilter ? Filter.and(WhereFilterFactory.getExpression("P > 0"), inSet)
                                        : inSet)
                                .target();
                    }, true, ignored -> true));
            final Table merged = updateGraph.sharedLock().computeLocked(result::merge);

            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(source, i(1, 2), intCol("P", 5, 5), intCol("K", 1, 2));
                source.notifyListeners(i(1, 2), i(), i());
            });
            assertFalse(result.table().isFailed());
            assertTableEquals(source.where("K in 1"), merged);
        }
    }

    /**
     * A whereIn or whereNotIn of a proxy against a refreshing proxy, on key columns, follows the keys whose other
     * constituents hold rows as they change, and a whereNotIn keeps the rows of keys the other proxy lacks.
     */
    @Test
    public void testWhereInAgainstRefreshingProxyFollowsKeys() {
        final Table left = newTable(intCol("A", 1, 2, 3), intCol("B", 10, 20, 30));
        final Proxy leftProxy = left.partitionBy("A").proxy(false, false);
        final QueryTable right = testRefreshingTable(i(0).toTracking(), intCol("A", 1), intCol("B", 100));
        final Proxy rightProxy = right.partitionBy("A").proxy(false, false);
        final Table rightMerged = rightProxy.target().merge();
        final Table whereIn = leftProxy.whereIn(rightProxy, "A").target().merge();
        final Table whereNotIn = leftProxy.whereNotIn(rightProxy, "A").target().merge();

        assertProxyWhereInOnA(left, rightMerged, whereIn, whereNotIn);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(right, i(0));
            addToTable(right, i(1), intCol("A", 2), intCol("B", 200));
            right.notifyListeners(i(1), i(0), i());
        });
        assertProxyWhereInOnA(left, rightMerged, whereIn, whereNotIn);
    }

    /**
     * A whereIn or whereNotIn of a static proxy against a refreshing table, on key columns, gains and loses
     * constituents as keys enter and leave the table.
     */
    @Test
    public void testWhereInAgainstRefreshingTableChangesConstituents() {
        final Table left = newTable(intCol("A", 1, 2, 3), intCol("B", 10, 20, 30));
        final Proxy leftProxy = left.partitionBy("A").proxy(false, false);
        final QueryTable right = testRefreshingTable(i(0).toTracking(), intCol("A", 1));
        final Table whereIn = leftProxy.whereIn(right, "A").target().merge();
        final Table whereNotIn = leftProxy.whereNotIn(right, "A").target().merge();

        assertProxyWhereInOnA(left, right, whereIn, whereNotIn);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(right, i(0));
            addToTable(right, i(1), intCol("A", 2));
            right.notifyListeners(i(1), i(0), i());
        });
        assertProxyWhereInOnA(left, right, whereIn, whereNotIn);
    }

    @Test
    public void testWhereNotIn() {
        final Random random = new Random(0);
        final Table toFilter = newTable(
                getRandomIntCol("a", 100, random),
                getRandomIntCol("b", 100, random),
                getRandomIntCol("c", 100, random),
                getRandomIntCol("d", 100, random),
                getRandomIntCol("e", 100, random));

        final Table setTableA = newTable(getRandomIntCol("A_p", 100, random));
        final Table setTableB = newTable(getRandomIntCol("B_p", 100, random));

        final PartitionedTable partitionedTable = toFilter.partitionBy("a");
        final Proxy selfPtProxy = partitionedTable.proxy();

        final Proxy filteredA = selfPtProxy.whereNotIn(setTableA, "a=A_p");
        assertTableEquals(toFilter.whereNotIn(setTableA, "a=A_p").sort("a"), filteredA.target().merge().sort("a"));

        final Proxy filteredB = selfPtProxy.whereNotIn(setTableB, "b=B_p");
        assertTableEquals(toFilter.whereNotIn(setTableB, "b=B_p").sort("a"), filteredB.target().merge().sort("a"));

        Table someOfADoubled = toFilter.where("a % 2 == 0").update("x =a * 2");
        final PartitionedTable apart2 = someOfADoubled.partitionBy("a");
        final Proxy apart2PtProxy = apart2.proxy(false, false);

        final Proxy withoutMatchingKeys = partitionedTable.proxy(false, false);

        final Proxy filteredComboA = withoutMatchingKeys.whereNotIn(apart2PtProxy, "a");
        assertTableEquals(toFilter.whereNotIn(someOfADoubled, "a=a").sort("a"),
                filteredComboA.target().merge().sort("a"));

        // since we don't have matching keys enabled; this is the kind of thing that can get you in trouble ...
        // we can't possibly have any results, because the "a" values we operate on must match ... therefore you cannot
        // actually get any answers
        final Proxy filteredComboB = withoutMatchingKeys.whereNotIn(apart2PtProxy, "b");
        assertEquals(0, filteredComboB.target().merge().size());
    }

    @SuppressWarnings("unchecked")
    public static <K, V> Map<K, V> mapFromArray(Object... data) {
        Map<K, V> map = new LinkedHashMap<K, V>();
        for (int nIndex = 0; nIndex < data.length; nIndex += 2) {
            map.put((K) data[nIndex], (V) data[nIndex + 1]);
        }
        return map;
    }

    @Test
    public void testTransformConstituentsFollowCreatorSystemicMarking() {
        for (final boolean systemic : new boolean[] {true, false}) {
            checkTransformConstituentsFollowCreatorSystemicMarking(systemic);
        }
    }

    /**
     * Create transformations with the current thread's systemic marking set to {@code systemic}, then add and fail a
     * constituent in cycles run with the opposite marking. The new result constituents must match the creator of the
     * transformation, and so must whether their failures reach the {@link AsyncClientErrorNotifier}.
     */
    private void checkTransformConstituentsFollowCreatorSystemicMarking(final boolean systemic) {
        final QueryTable source = testRefreshingTable(i(1).toTracking(), col("Sym", "aa"), col("intCol", 10));
        final PartitionedTable partitioned = source.partitionBy("Sym");
        final String checkedFormula = "Checked = java.util.Objects.checkIndex(intCol, 100)";
        final ExecutionContext executionContext = ExecutionContext.makeExecutionContext(true);
        final List<PartitionedTable> results = SystemicObjectTracker.executeSystemically(systemic, () -> List.of(
                partitioned.transform(executionContext, t -> t.update(checkedFormula), true),
                partitioned.partitionedTransform(partitioned, executionContext, (l, r) -> l.update(checkedFormula),
                        true)));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        SystemicObjectTracker.executeSystemically(!systemic, () -> {
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(source, i(2), col("Sym", "bb"), col("intCol", 20));
                source.notifyListeners(i(2), i(), i());
            });
            return null;
        });
        for (final PartitionedTable result : results) {
            assertEquals(2, result.table().size());
            for (final Table constituent : result.constituents()) {
                assertEquals(systemic, Boolean.TRUE.equals(constituent.getAttribute(Table.SYSTEMIC_TABLE_ATTRIBUTE)));
            }
        }

        final AtomicInteger reportCount = new AtomicInteger();
        final UpdateErrorReporter oldReporter =
                AsyncClientErrorNotifier.setReporter(t -> reportCount.incrementAndGet());
        try {
            SystemicObjectTracker.executeSystemically(!systemic, () -> {
                updateGraph.runWithinUnitTestCycle(() -> {
                    addToTable(source, i(2), col("Sym", "bb"), col("intCol", 500));
                    source.notifyListeners(i(), i(), i(2));
                });
                return null;
            });
        } finally {
            AsyncClientErrorNotifier.setReporter(oldReporter);
        }
        for (final PartitionedTable result : results) {
            assertTrue(result.constituentFor("bb").isFailed());
        }
        if (systemic) {
            assertTrue(reportCount.get() > 0);
        } else {
            assertEquals(0, reportCount.get());
        }
    }

    @Test
    public void testPartitionByConstituentsFollowCreatorSystemicMarking() {
        for (final boolean systemic : new boolean[] {true, false}) {
            final QueryTable source = testRefreshingTable(i(1).toTracking(), col("Sym", "aa"), col("intCol", 10));
            final PartitionedTable partitioned =
                    SystemicObjectTracker.executeSystemically(systemic, () -> source.partitionBy("Sym"));

            // Add a new key in a cycle started with the opposite systemic marking. Its constituent is made on whichever
            // thread processes the aggregation's notification, and the update graph's worker threads are systemic, so
            // only a non-systemic creator is guaranteed to differ from the thread that makes it.
            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            SystemicObjectTracker.executeSystemically(!systemic, () -> {
                updateGraph.runWithinUnitTestCycle(() -> {
                    addToTable(source, i(2), col("Sym", "bb"), col("intCol", 20));
                    source.notifyListeners(i(2), i(), i());
                });
                return null;
            });

            assertEquals(2, partitioned.table().size());
            for (final Table constituent : partitioned.constituents()) {
                assertEquals(systemic, Boolean.TRUE.equals(constituent.getAttribute(Table.SYSTEMIC_TABLE_ATTRIBUTE)));
            }
        }
    }

    /**
     * A transform called from a systemic context, such as a console, records no ExecutionContext. A sort by two or more
     * columns compiles its kernel the first time the JVM sees the sort's shape, so the transform of the initial
     * constituents must be able to compile. No other test sorts by this shape.
     */
    @Test
    public void testStaticTransformMultiColumnSortFromSystemicContext() {
        final Table source = newTable(
                intCol("K", 1, 1, 1, 2),
                shortCol("S", (short) 1, (short) 2, (short) 2, (short) 3),
                byteCol("Y", (byte) 4, (byte) 5, (byte) 6, (byte) 7),
                charCol("C", 'a', 'b', 'c', 'd'));
        final PartitionedTable transformed;
        try (final SafeCloseable ignored = ExecutionContext.getContext().withSystemic(true).open()) {
            transformed = source.partitionBy("K").transform(t -> t.sortDescending("S", "Y", "C"));
        }
        assertTableEquals(
                newTable(intCol("K", 1, 1, 1),
                        shortCol("S", (short) 2, (short) 2, (short) 1),
                        byteCol("Y", (byte) 6, (byte) 5, (byte) 4),
                        charCol("C", 'c', 'b', 'a')),
                transformed.constituentFor(1));
    }

    /**
     * A transform called from a systemic context, such as a console, records no ExecutionContext. A sort by two or more
     * columns compiles its kernel the first time the JVM sees the sort's shape, so the transform of a constituent that
     * appears in a later update graph cycle must be able to compile. The source starts empty, and the transformer does
     * not sort an empty constituent such as the one transform uses to find the result definition, so that the update
     * graph cycle is the first to sort by this shape; no other test sorts by it.
     */
    @Test
    public void testRefreshingTransformMultiColumnSortFromSystemicContext() {
        final QueryTable source = testRefreshingTable(i().toTracking(),
                intCol("K"), shortCol("S"), byteCol("Y"), charCol("C"));
        final PartitionedTable transformed;
        try (final SafeCloseable ignored = ExecutionContext.getContext().withSystemic(true).open()) {
            transformed = source.partitionBy("K").transform(t -> t.isEmpty() ? t : t.sortDescending("Y", "C", "S"));
        }

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 1, 2),
                    intCol("K", 1, 1, 1),
                    shortCol("S", (short) 1, (short) 2, (short) 3),
                    byteCol("Y", (byte) 4, (byte) 4, (byte) 5),
                    charCol("C", 'a', 'b', 'b'));
            source.notifyListeners(i(0, 1, 2), i(), i());
        });

        assertTableEquals(
                newTable(intCol("K", 1, 1, 1),
                        shortCol("S", (short) 3, (short) 2, (short) 1),
                        byteCol("Y", (byte) 5, (byte) 4, (byte) 4),
                        charCol("C", 'b', 'b', 'a')),
                transformed.constituentFor(1));
    }

    // More than one chunk, so that the last constituent is never in the first chunk that validation reads
    private static final int MULTI_CHUNK_SIZE = ChunkedColumnIterator.DEFAULT_CHUNK_SIZE + 1;

    /**
     * Make an array of {@link #MULTI_CHUNK_SIZE} constituents with a single int column {@code X}, except for the last
     * constituent, which is {@code last}.
     */
    private static Table[] constituentsEndingWith(final Table last) {
        final Table[] constituents = new Table[MULTI_CHUNK_SIZE];
        Arrays.fill(constituents, newTable(intCol("X", 1)));
        constituents[MULTI_CHUNK_SIZE - 1] = last;
        return constituents;
    }

    @Test
    public void testValidateAllConstituentDefinitions() {
        assertEquals(MULTI_CHUNK_SIZE,
                PartitionedTableFactory.ofTables(constituentsEndingWith(newTable(intCol("X", 2)))).table().size());

        final Table[] extraColumn = constituentsEndingWith(newTable(intCol("X", 2), intCol("W", 3)));
        assertThrows(TableDefinition.IncompatibleTableDefinitionException.class,
                () -> PartitionedTableFactory.ofTables(extraColumn));

        final Table[] missingColumn = constituentsEndingWith(newTable(intCol("W", 3)));
        assertThrows(TableDefinition.IncompatibleTableDefinitionException.class,
                () -> PartitionedTableFactory.ofTables(missingColumn));
    }

    @Test
    public void testValidateAllConstituentsNonNull() {
        final Table underlying = newTable(col("Constituent", constituentsEndingWith(null)));
        final IllegalStateException exception =
                assertThrows(IllegalStateException.class, () -> PartitionedTableFactory.of(underlying));
        assertThat(exception).hasMessageContaining("null constituent");
    }

    @Test
    public void testValidateAllConstituentsStaticWhenParentIsStatic() {
        final Table refreshing = testRefreshingTable(i(0).toTracking(), intCol("X", 2));
        final Table underlying = newTable(col("Constituent", constituentsEndingWith(refreshing)));
        final IllegalStateException exception =
                assertThrows(IllegalStateException.class, () -> PartitionedTableFactory.of(underlying));
        assertThat(exception).hasMessageContaining("may not be refreshing");
    }

    @Test
    public void testValidateAllAddedConstituents() {
        checkValidateAllUpdatedConstituents(false);
    }

    @Test
    public void testValidateAllModifiedConstituents() {
        checkValidateAllUpdatedConstituents(true);
    }

    private void checkValidateAllUpdatedConstituents(final boolean modify) {
        final Table matching = newTable(intCol("X", 1));
        final RowSet updatedRows = RowSetFactory.flat(MULTI_CHUNK_SIZE);
        final QueryTable underlying;
        if (modify) {
            underlying = testRefreshingTable(RowSetFactory.flat(MULTI_CHUNK_SIZE).toTracking(),
                    col("Constituent", constituentsEndingWith(matching)));
        } else {
            underlying = testRefreshingTable(i(MULTI_CHUNK_SIZE).toTracking(), col("Constituent", matching));
        }
        final PartitionedTable partitionedTable = PartitionedTableFactory.of(underlying);
        assertFalse(partitionedTable.table().isFailed());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        allowingError(() -> updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(underlying, updatedRows,
                    col("Constituent", constituentsEndingWith(newTable(intCol("W", 3)))));
            underlying.notifyListeners(
                    modify ? i() : updatedRows.copy(), i(), modify ? updatedRows.copy() : i());
        }), errors -> errors.stream().anyMatch(
                error -> FindExceptionCause.isOrCausedBy(error,
                        TableDefinition.IncompatibleTableDefinitionException.class).isPresent()));
        assertTrue(partitionedTable.table().isFailed());
    }

    /**
     * A partitioned table created before its underlying table has notified in a cycle starts from the previous row set,
     * so validation must read the previous constituents. Row 1 has no current constituent when validation runs. A
     * failed validation makes creation wait for the update graph lock, which is forbidden here.
     */
    @Test
    public void testValidatePreviousConstituentsRemoved() {
        final Table matching = newTable(intCol("X", 1));
        final QueryTable underlying =
                testRefreshingTable(i(0, 1).toTracking(), col("Constituent", matching, matching));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final MutableObject<PartitionedTable> partitionedTable = new MutableObject<>();
        updateGraph.runWithinUnitTestCycle(() -> {
            try (final SafeCloseable ignored = UpdateGraphWaitGuard.forbidWaits()) {
                removeRows(underlying, i(1));
                partitionedTable.setValue(PartitionedTableFactory.of(underlying));
                assertEquals(2, partitionedTable.getValue().table().getRowSet().sizePrev());
            } finally {
                underlying.notifyListeners(i(), i(1), i());
                updateGraph.markSourcesRefreshedForUnitTests();
            }
        }, false);

        assertFalse(partitionedTable.getValue().table().isFailed());
        assertEquals(1, partitionedTable.getValue().table().size());
    }

    /**
     * Row 1 changes from a mismatched constituent to a matching one in the cycle that creates the partitioned table.
     * Validation rejects the previous constituent, so creation can only succeed after the cycle, and must wait for the
     * update graph lock.
     */
    @Test
    public void testValidatePreviousConstituentsMismatched() {
        final Table matching = newTable(intCol("X", 1));
        final Table mismatched = newTable(intCol("W", 1));
        final QueryTable underlying =
                testRefreshingTable(i(0, 1).toTracking(), col("Constituent", matching, mismatched));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            try (final SafeCloseable ignored = UpdateGraphWaitGuard.forbidWaits()) {
                addToTable(underlying, i(1), col("Constituent", matching));
                assertThrows(UpdateGraphWaitForbiddenException.class, () -> PartitionedTableFactory.of(underlying));
            } finally {
                underlying.notifyListeners(i(), i(), i(1));
                updateGraph.markSourcesRefreshedForUnitTests();
            }
        }, false);

        assertEquals(2, PartitionedTableFactory.of(underlying).table().size());
    }

    @Test
    public void testInferConstituentColumnErrors() {
        final Table constituent = newTable(intCol("X", 1));

        final Table noTableColumn = newTable(intCol("K", 1), intCol("V", 2));
        final IllegalArgumentException noneException =
                assertThrows(IllegalArgumentException.class, () -> PartitionedTableFactory.of(noTableColumn));
        assertThat(noneException)
                .hasMessageContaining("has no possible constituent columns")
                .hasMessageContaining("K,V");

        final Table twoTableColumns = newTable(col("First", constituent), col("Second", constituent));
        final IllegalArgumentException multipleException =
                assertThrows(IllegalArgumentException.class, () -> PartitionedTableFactory.of(twoTableColumns));
        assertThat(multipleException)
                .hasMessageContaining("has multiple possible constituent columns: First, Second");
    }
}
