//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.ColumnName;
import io.deephaven.api.Selectable;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.dataindex.TableBackedDataIndex;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.select.*;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.generator.*;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.PrintListener;
import io.deephaven.engine.util.TableTools;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.util.mutable.MutableLong;
import io.deephaven.test.types.OutOfBandTest;
import org.junit.*;
import org.jetbrains.annotations.NotNull;
import org.junit.experimental.categories.Category;

import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_FLOAT;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class QueryTableWhereInTest {
    private final Logger log = LoggerFactory.getLogger(QueryTableWhereInTest.class);

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    private boolean oldParallel;
    private boolean oldDisable;
    private int oldSegments;
    private long oldSize;

    @Before
    public void setUp() throws Exception {
        oldParallel = QueryTable.FORCE_PARALLEL_WHERE;
        oldDisable = QueryTable.DISABLE_PARALLEL_WHERE;
        oldSegments = QueryTable.PARALLEL_WHERE_SEGMENTS;
        oldSize = QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT;

        // we'll run this in parallel
        QueryTable.FORCE_PARALLEL_WHERE = true;
        QueryTable.DISABLE_PARALLEL_WHERE = false;
    }

    @After
    public void tearDown() throws Exception {
        QueryTable.FORCE_PARALLEL_WHERE = oldParallel;
        QueryTable.DISABLE_PARALLEL_WHERE = oldDisable;
        QueryTable.PARALLEL_WHERE_SEGMENTS = oldSegments;
        QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT = oldSize;
    }

    @Test
    public void testWhereInDependency() {
        testWhereInDependencyInternal(false, false, true, true);
        testWhereInDependencyInternal(false, false, true, false);
        testWhereInDependencyInternal(false, false, false, true);
        testWhereInDependencyInternal(false, false, false, false);
    }

    @Test
    public void testWhereInDependencyIndexed() {
        testWhereInDependencyInternal(true, false, true, true);
        testWhereInDependencyInternal(true, false, true, false);
        testWhereInDependencyInternal(true, false, false, true);
        testWhereInDependencyInternal(true, false, false, false);

        testWhereInDependencyInternal(false, true, true, true);
        testWhereInDependencyInternal(false, true, true, false);
        testWhereInDependencyInternal(false, true, false, true);
        testWhereInDependencyInternal(false, true, false, false);

        testWhereInDependencyInternal(true, true, true, true);
        testWhereInDependencyInternal(true, true, true, false);
        testWhereInDependencyInternal(true, true, false, true);
        testWhereInDependencyInternal(true, true, false, false);
    }

    private void testWhereInDependencyInternal(
            boolean filterIndexed,
            boolean setIndexed,
            boolean sourceRefreshing,
            boolean setRefreshing) {

        final QueryTable tableToFilter = sourceRefreshing
                ? testRefreshingTable(i(10, 11, 12, 13, 14, 15).toTracking(), col("A", 1, 2, 3, 4, 5, 6),
                        col("B", 2, 4, 6, 8, 10, 12), col("C", 'a', 'b', 'c', 'd', 'e', 'f'))
                : testTable(i(10, 11, 12, 13, 14, 15).toTracking(), col("A", 1, 2, 3, 4, 5, 6),
                        col("B", 2, 4, 6, 8, 10, 12), col("C", 'a', 'b', 'c', 'd', 'e', 'f'));
        if (filterIndexed) {
            DataIndexer.getOrCreateDataIndex(tableToFilter, "A");
            DataIndexer.getOrCreateDataIndex(tableToFilter, "B");
        }

        final QueryTable setTable = setRefreshing
                ? testRefreshingTable(i(100, 101, 102).toTracking(), col("A", 1, 2, 3), col("B", 2, 4, 6))
                : testTable(i(100, 101, 102).toTracking(), col("A", 1, 2, 3), col("B", 2, 4, 6));
        final Table setTable1 = setTable.where("A > 2");
        final Table setTable2 = setTable.where("B > 6");
        if (setIndexed) {
            DataIndexer.getOrCreateDataIndex(setTable, "A");
            DataIndexer.getOrCreateDataIndex(setTable, "B");

            DataIndexer.getOrCreateDataIndex(setTable1, "A");
            DataIndexer.getOrCreateDataIndex(setTable1, "B");

            DataIndexer.getOrCreateDataIndex(setTable2, "A");
            DataIndexer.getOrCreateDataIndex(setTable2, "B");
        }

        final DynamicWhereFilter dynamicFilter1 =
                new DynamicWhereFilter((QueryTable) setTable1, true, MatchPairFactory.getExpressions("A"));
        final DynamicWhereFilter dynamicFilter2 =
                new DynamicWhereFilter((QueryTable) setTable2, true, MatchPairFactory.getExpressions("B"));

        final WhereFilter composedFilter = DisjunctiveFilter.makeDisjunctiveFilter(dynamicFilter1, dynamicFilter2);
        final Table composed = tableToFilter.where(composedFilter);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            assertTrue(dynamicFilter1.satisfied(updateGraph.clock().currentStep()));
            assertTrue(dynamicFilter2.satisfied(updateGraph.clock().currentStep()));
            assertTrue(composed.satisfied(updateGraph.clock().currentStep()));
        });

        if (setRefreshing) {
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(setTable, i(103), col("A", 5), col("B", 8));
                setTable.notifyListeners(i(103), i(), i());
            });

            TableTools.show(composed);

            final Table expected =
                    TableTools.newTable(intCol("A", 3, 4, 5), intCol("B", 6, 8, 10), charCol("C", 'c', 'd', 'e'));

            assertTableEquals(composed, expected);
        }
    }

    @Test
    public void testWhereInOptimalIndexSelectionWithNoneAvailable() {
        final Table lhs = emptyTable(10).update("Part=ii % 2 == 0 ? `Apple` : `Pie`", "Hello=ii", "Goodbye = `A`+ii");
        DataIndexer.getOrCreateDataIndex(lhs, "Part");
        final Table rhs = emptyTable(2).update("Hello=ii", "Goodbye = `A`+ii");
        final Table result = lhs.whereIn(rhs, "Goodbye");
        assertTableEquals(lhs.head(2), result);
    }

    /**
     * A whereIn on a refreshing table that is empty when the operation begins has no rows to filter, but its result
     * follows the source's data index table, so the operation builds that table.
     */
    @Test
    public void testWhereInBuildsDataIndexTableOfEmptyRefreshingSource() {
        final QueryTable setTable = testRefreshingTable(i(2, 4).toTracking(), col("X", "A", "B"));
        final QueryTable filteredTable = testRefreshingTable(i().toTracking(), col("X", new String[0]));
        final DataIndex dataIndex = new TableBackedDataIndex(filteredTable, "X");
        DataIndexer.of(filteredTable.getRowSet()).addDataIndex(dataIndex);
        assertFalse(dataIndex.tableIsCached());

        final Table result = filteredTable.whereIn(setTable, "X");
        assertTrue(dataIndex.tableIsCached());
        assertEquals(0, result.size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(filteredTable, i(1, 2, 3), col("X", "A", "C", "B"));
            filteredTable.notifyListeners(i(1, 2, 3), i(), i());
        });
        assertArrayEquals(new String[] {"A", "B"}, ColumnVectors.ofObject(result, "X", String.class).toArray());
    }

    @Test
    public void testPartialOutOfOrderDataIndex() {
        final Table toFilter = TableTools.newTable(
                stringCol("SC", "Alpha", "Bravo", "Charlie", "Alpha", "Bravo", "Charlie", "Delta", "Echo", "Foxtrot",
                        "Golf", "Hotel", "India", "Lima", "Kilo"),
                intCol("IC", 1, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3));
        DataIndexer.getOrCreateDataIndex(toFilter, "IC");
        final Table setTable = TableTools.newTable(stringCol("S1", "Alpha", "Bravo"), intCol("IC", 1, 2));
        final Table result = toFilter.whereIn(setTable, "SC=S1", "IC=IC");
        assertTableEquals(toFilter.head(2), result);
    }

    @Test
    public void testWhereDynamicIn() {
        final QueryTable setTable = testRefreshingTable(i(2, 4, 6, 8).toTracking(), col("X", "A", "B", "C", "B"));
        final QueryTable filteredTable = testRefreshingTable(i(1, 2, 3, 4, 5).toTracking(),
                col("X", "A", "B", "C", "D", "E"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final Table result = updateGraph.exclusiveLock().computeLocked(
                () -> filteredTable.whereIn(setTable, "X"));
        final Table resultInverse = updateGraph.exclusiveLock().computeLocked(
                () -> filteredTable.whereNotIn(setTable, "X"));
        show(result);
        assertEquals(3, result.size());
        assertArrayEquals(new String[] {"A", "B", "C"}, ColumnVectors.ofObject(result, "X", String.class).toArray());
        assertEquals(2, resultInverse.size());
        assertArrayEquals(new String[] {"D", "E"}, ColumnVectors.ofObject(resultInverse, "X", String.class).toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(filteredTable, i(6), col("X", "A"));
            filteredTable.notifyListeners(i(6), i(), i());
        });
        show(result);
        assertEquals(4, result.size());
        assertArrayEquals(new String[] {"A", "B", "C", "A"},
                ColumnVectors.ofObject(result, "X", String.class).toArray());
        assertEquals(2, resultInverse.size());
        assertArrayEquals(new String[] {"D", "E"}, ColumnVectors.ofObject(resultInverse, "X", String.class).toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(setTable, i(7), col("X", "D"));
            setTable.notifyListeners(i(7), i(), i());
        });
        showWithRowSet(result);
        assertEquals(5, result.size());
        assertArrayEquals(new String[] {"A", "B", "C", "D", "A"},
                ColumnVectors.ofObject(result, "X", String.class).toArray());
        assertEquals(1, resultInverse.size());
        assertArrayEquals(new String[] {"E"}, ColumnVectors.ofObject(resultInverse, "X", String.class).toArray());

        // Real modification to set table, followed by spurious modification to set table
        IntStream.range(0, 2).forEach(ri -> {
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(setTable, i(7), col("X", "C"));
                setTable.notifyListeners(i(), i(), i(7));
            });
            showWithRowSet(result);
            assertEquals(4, result.size());
            assertArrayEquals(new String[] {"A", "B", "C", "A"},
                    ColumnVectors.ofObject(result, "X", String.class).toArray());
            assertEquals(2, resultInverse.size());
            assertArrayEquals(new String[] {"D", "E"},
                    ColumnVectors.ofObject(resultInverse, "X", String.class).toArray());
        });
    }

    @Test
    public void testWhereInStaticSet() {
        final Table setTable = testTable(i(2, 4, 6, 8).toTracking(), col("X", "A", "B", "C", "B"));
        assertFalse(setTable.isRefreshing());

        final QueryTable filteredTable = testRefreshingTable(i(1, 2, 3, 4, 5).toTracking(),
                col("X", "A", "B", "C", "D", "E"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final Table result = updateGraph.exclusiveLock().computeLocked(
                () -> filteredTable.whereIn(setTable, "X"));
        show(result);
        assertEquals(3, result.size());
        assertArrayEquals(new String[] {"A", "B", "C"}, ColumnVectors.ofObject(result, "X", String.class).toArray());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(filteredTable, i(6), col("X", "A"));
            filteredTable.notifyListeners(i(6), i(), i());
        });
        show(result);
        assertEquals(4, result.size());
        assertArrayEquals(new String[] {"A", "B", "C", "A"},
                ColumnVectors.ofObject(result, "X", String.class).toArray());

        final DynamicWhereFilter dynamicWhereFilter =
                new DynamicWhereFilter((QueryTable) setTable, true, MatchPairFactory.getExpressions("X"));
        final WhereFilter invert = WhereFilterInvertedImpl.of(dynamicWhereFilter);

        final Table filteredInvert = updateGraph.exclusiveLock().computeLocked(() -> filteredTable.where(invert));
        assertEquals(2, filteredInvert.size());
        assertArrayEquals(new String[] {"D", "E"},
                ColumnVectors.ofObject(filteredInvert, "X", String.class).toArray());
    }

    @Test
    public void testWhereDynamicInIncremental() {
        testWhereDynamicIncrementalInternal(false, false, true, true);
        testWhereDynamicIncrementalInternal(false, false, true, false);
        testWhereDynamicIncrementalInternal(false, false, false, true);
        testWhereDynamicIncrementalInternal(false, false, false, false);
    }

    @Test
    public void testWhereDynamicInIncrementalIndexed() {
        testWhereDynamicIncrementalInternal(true, false, true, true);
        testWhereDynamicIncrementalInternal(true, false, true, false);
        testWhereDynamicIncrementalInternal(true, false, false, true);
        testWhereDynamicIncrementalInternal(true, false, false, false);

        testWhereDynamicIncrementalInternal(false, true, true, true);
        testWhereDynamicIncrementalInternal(false, true, true, false);
        testWhereDynamicIncrementalInternal(false, true, false, true);
        testWhereDynamicIncrementalInternal(false, true, false, false);

        testWhereDynamicIncrementalInternal(true, true, true, true);
        testWhereDynamicIncrementalInternal(true, true, true, false);
        testWhereDynamicIncrementalInternal(true, true, false, true);
        testWhereDynamicIncrementalInternal(true, true, false, false);
    }

    private static void testWhereDynamicIncrementalInternal(
            boolean filterIndexed,
            boolean setIndexed,
            boolean sourceRefreshing,
            boolean setRefreshing) {
        final ColumnInfo<?, ?>[] setInfo;
        final ColumnInfo<?, ?>[] filteredInfo;

        final int setSize = 100;
        final int filteredSize = 5000;
        final Random random = new Random(0);

        final String[] columnNames =
                new String[] {"Sym", "intCol", "doubleCol", "charCol", "byteCol", "floatCol", "longCol", "shortCol"};

        final QueryTable setTable = getTable(setRefreshing, setSize, random, setInfo = initColumnInfos(
                columnNames,
                new SetGenerator<>("aa", "bb"),
                new IntGenerator(0, 10),
                new DoubleGenerator(0, 100),
                new SetGenerator<>('a', 'b', 'c', 'd', 'e', 'f'),
                new ByteGenerator((byte) 0, (byte) 64),
                new SetGenerator<>(1.0f, 2.0f, 3.3f, null),
                new LongGenerator(0, 1000),
                new ShortGenerator((short) 500, (short) 600)));
        if (setIndexed) {
            // Add an index on every column but "doubleCol"
            for (final String columnName : columnNames) {
                if (!columnName.equals("doubleCol")) {
                    DataIndexer.getOrCreateDataIndex(setTable, columnName);
                }
            }
            // Add the multi-column index for "Sym", "intCol"
            DataIndexer.getOrCreateDataIndex(setTable, "Sym", "intCol");
        }

        final QueryTable filteredTable = getTable(sourceRefreshing, filteredSize, random,
                filteredInfo = initColumnInfos(
                        columnNames,
                        new SetGenerator<>("aa", "bb", "cc", "dd"),
                        new IntGenerator(0, 20),
                        new DoubleGenerator(0, 100),
                        new CharGenerator('a', 'z'),
                        new ByteGenerator((byte) 0, (byte) 127),
                        new SetGenerator<>(1.0f, 2.0f, 3.3f, null, 4.4f, 5.5f, 6.6f),
                        new LongGenerator(1500, 2500),
                        new ShortGenerator((short) 400, (short) 700)));

        if (filterIndexed) {
            // Add an index on every column but "doubleCol"
            for (final String columnName : columnNames) {
                if (!columnName.equals("doubleCol")) {
                    DataIndexer.getOrCreateDataIndex(filteredTable, columnName);
                }
            }
            // Add the multi-column index for "Sym", "intCol"
            DataIndexer.getOrCreateDataIndex(filteredTable, "Sym", "intCol");
        }

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "Sym")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "Sym")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "Sym", "intCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "intCol", "Sym")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "charCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "byteCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "shortCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "intCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "longCol")),
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "floatCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "Sym", "intCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "intCol", "Sym")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "charCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "byteCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "shortCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "intCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "longCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "floatCol")),
        };

        validate(en);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < 100; step++) {
            final boolean modSet = random.nextInt(10) < 1;
            final boolean modFiltered = random.nextBoolean();

            if (setRefreshing) {
                updateGraph.runWithinUnitTestCycle(() -> {
                    if (modSet) {
                        GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE,
                                setSize, random, setTable, setInfo);
                    }
                });
                validate(en);
            }

            if (sourceRefreshing) {
                updateGraph.runWithinUnitTestCycle(() -> {
                    if (modFiltered) {
                        GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE,
                                filteredSize, random, filteredTable, filteredInfo);
                    }
                });
                validate(en);
            }
        }
    }

    @Test
    public void testWhereInDynamicPartial() {
        testWhereInDynamicPartialIndexedInternal(true);
        testWhereInDynamicPartialIndexedInternal(false);
    }

    private void testWhereInDynamicPartialIndexedInternal(final boolean setRefreshing) {
        final ColumnInfo<?, ?>[] setInfo;
        final ColumnInfo<?, ?>[] filteredInfo;

        final int setSize = 100;
        final int filteredSize = 5000;
        final Random random = new Random(0);

        final String[] columnNames =
                new String[] {"Sym", "intCol", "doubleCol", "charCol", "byteCol", "floatCol", "longCol", "shortCol"};

        final QueryTable setTable = getTable(setRefreshing, setSize, random, setInfo = initColumnInfos(
                columnNames,
                new SetGenerator<>("aa", "bb"),
                new IntGenerator(0, 10),
                new DoubleGenerator(0, 100),
                new SetGenerator<>('a', 'b', 'c', 'd', 'e', 'f'),
                new ByteGenerator((byte) 0, (byte) 64),
                new SetGenerator<>(1.0f, 2.0f, 3.3f, null),
                new LongGenerator(0, 1000),
                new ShortGenerator((short) 500, (short) 600)));

        final QueryTable filteredTable = getTable(filteredSize, random, filteredInfo = initColumnInfos(
                columnNames,
                new SetGenerator<>("aa", "bb", "cc", "dd"),
                new IntGenerator(0, 20),
                new DoubleGenerator(0, 100),
                new CharGenerator('a', 'z'),
                new ByteGenerator((byte) 0, (byte) 127),
                new SetGenerator<>(1.0f, 2.0f, 3.3f, null, 4.4f, 5.5f, 6.6f),
                new LongGenerator(1500, 2500),
                new ShortGenerator((short) 400, (short) 700)));

        DataIndexer.getOrCreateDataIndex(filteredTable, "Sym");
        DataIndexer.getOrCreateDataIndex(filteredTable, "Sym", "charCol");
        DataIndexer.getOrCreateDataIndex(filteredTable, "Sym", "charCol", "longCol");
        DataIndexer.getOrCreateDataIndex(filteredTable, "Sym", "charCol", "longCol", "shortCol");

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> filteredTable.whereIn(setTable, "Sym", "intCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "Sym", "intCol")),

                EvalNugget.from(() -> filteredTable.whereIn(setTable, "intCol", "Sym")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "intCol", "Sym")),

                EvalNugget.from(() -> filteredTable.whereIn(setTable, "Sym", "charCol", "intCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "Sym", "charCol", "intCol")),

                EvalNugget.from(() -> filteredTable.whereIn(setTable, "intCol", "charCol", "Sym")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "intCol", "charCol", "Sym")),

                EvalNugget.from(() -> filteredTable.whereIn(setTable, "Sym", "charCol", "longCol", "byteCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "Sym", "charCol", "longCol", "byteCol")),

                EvalNugget.from(() -> filteredTable.whereIn(setTable, "charCol", "Sym", "byteCol", "longCol")),
                EvalNugget.from(() -> filteredTable.whereNotIn(setTable, "charCol", "Sym", "byteCol", "longCol")),

                EvalNugget.from(
                        () -> filteredTable.whereIn(setTable, "Sym", "charCol", "longCol", "shortCol", "byteCol")),
                EvalNugget.from(
                        () -> filteredTable.whereNotIn(setTable, "Sym", "charCol", "longCol", "shortCol", "byteCol")),

                EvalNugget.from(
                        () -> filteredTable.whereIn(setTable, "charCol", "Sym", "byteCol", "longCol", "shortCol")),
                EvalNugget.from(
                        () -> filteredTable.whereNotIn(setTable, "charCol", "Sym", "byteCol", "longCol", "shortCol")),

        };

        validate(en);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < 100; step++) {
            final boolean modSet = random.nextInt(10) < 1;
            final boolean modFiltered = random.nextBoolean();

            if (setRefreshing) {
                updateGraph.runWithinUnitTestCycle(() -> {
                    if (modSet) {
                        GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE,
                                setSize, random, setTable, setInfo);
                    }
                });
                validate(en);
            }

            updateGraph.runWithinUnitTestCycle(() -> {
                if (modFiltered) {
                    GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE,
                            filteredSize, random, filteredTable, filteredInfo);
                }
            });
            validate(en);
        }
    }

    @Test
    public void testWhereRefresh() {
        final Table t1 = TableTools.newTable(col("A", "b", "c", "d"));
        assertFalse(t1.isRefreshing());
        final Table t2 = ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                .computeLocked(() -> t1.where("A in `b`"));
        assertFalse(t2.isRefreshing());
        final Table t3 =
                ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(() -> t1.whereIn(t1, "A"));
        assertFalse(t3.isRefreshing());

        final Random random = new Random(0);
        final QueryTable t4 = getTable(10, random, initColumnInfos(new String[] {"B"}, new SetGenerator<>("a", "b")));
        assertTrue(t4.isRefreshing());
        final Table t5 = ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                .computeLocked(() -> t4.where("B in `b`"));
        assertTrue(t5.isRefreshing());
        final Table t6 = ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                .computeLocked(() -> t4.whereIn(t1, "B=A"));
        assertTrue(t6.isRefreshing());

        final Table t7 = ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                .computeLocked(() -> t1.whereIn(t4, "A=B"));
        assertTrue(t7.isRefreshing());
    }

    @Test
    public void testWhereInDiamond() {
        final ColumnInfo<?, ?>[] filteredInfo;

        final int size = 500;
        final Random random = new Random(0);

        final QueryTable table = getTable(size, random,
                filteredInfo = initColumnInfos(new String[] {"Sym", "intCol", "intCol2"},
                        new SetGenerator<>("aa", "bb", "bc", "cc", "dd", "ee", "ff", "gg", "hh", "ii"),
                        new IntGenerator(0, 100),
                        new IntGenerator(0, 100)));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> updateGraph.exclusiveLock().computeLocked(
                        () -> table.whereIn(table.where("intCol % 25 == 0"), "intCol2=intCol"))),
        };

        try {
            for (int step = 0; step < 1000; step++) {
                updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                        GenerateTableUpdates.DEFAULT_PROFILE, size, random, table, filteredInfo));
                validate(en);
            }
        } catch (Exception e) {
            fail(e.getClass().getName() + ": " + e.getMessage());
        }
    }

    @Test
    public void testWhereInDiamond2() {
        final QueryTable table = testRefreshingTable(i(1, 2, 3).toTracking(), col("x", 1, 2, 3), col("y", 2, 4, 6));
        final Table setTable = table.where("x % 2 == 0").dropColumns("y");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final Table filteredTable = updateGraph.exclusiveLock().computeLocked(
                () -> table.whereIn(setTable, "y=x"));

        TableTools.show(filteredTable);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(4), col("x", 4), col("y", 8));
            table.notifyListeners(i(4), i(), i());
        });

        TableTools.show(setTable);
        TableTools.show(filteredTable);
    }

    private static class TestUncoalescedTable extends UncoalescedTableImpl<TestUncoalescedTable> {
        private final Table delegate;
        private final List<Collection<? extends Selectable>> selectDistinctColumns = new ArrayList<>();

        public TestUncoalescedTable(final Table delegate) {
            super(delegate.getDefinition(), "TestUncoalescedTable");
            this.delegate = delegate;
        }

        @Override
        protected Table doCoalesce() {
            return delegate.coalesce();
        }

        @Override
        protected TestUncoalescedTable copy(final Map<String, Object> attributes) {
            return this;
        }

        @Override
        public Table selectDistinct(final Collection<? extends Selectable> columns) {
            selectDistinctColumns.add(columns);
            return super.selectDistinct(columns);
        }
    }

    @Test
    public void testWhereInUncoalesced() {
        final Table table = TableTools.newTable(intCol("x", 1, 2, 3), intCol("y", 2, 4, 6));
        final Table setTable = TableTools.newTable(intCol("x", 3));

        final Table expected = table.whereIn(setTable, "x");
        final Table result = table.whereIn(new TestUncoalescedTable(setTable), "x");
        assertTableEquals(expected, result);
    }

    @Test
    public void testWhereInUncoalescedPartitioned() {
        final Table table = TableTools.newTable(intCol("x", 1, 2, 3), intCol("y", 2, 4, 6));
        final Table setTableRaw = TableTools.newTable(intCol("x", 3), intCol("y", 2));
        final TableDefinition definition =
                TableDefinition.of(setTableRaw.getDefinition().getColumn("x").withPartitioning(),
                        setTableRaw.getDefinition().getColumn("y"));
        final Table setTable = new QueryTable(definition, setTableRaw.getRowSet(), setTableRaw.getColumnSourceMap());

        final Table expected1 = table.whereIn(setTable, "x");
        final Table expected2 = table.whereIn(setTable, "y");

        final TestUncoalescedTable uncoalesced = new TestUncoalescedTable(setTable);
        final Table resultPart = table.whereIn(uncoalesced, "x");
        assertTableEquals(expected1, resultPart);
        assertEquals(1, uncoalesced.selectDistinctColumns.size());
        assertEquals(List.of(ColumnName.of("x")), uncoalesced.selectDistinctColumns.get(0));
        uncoalesced.selectDistinctColumns.clear();

        final Table resultNoPart = table.whereIn(uncoalesced, "y");
        assertTableEquals(expected2, resultNoPart);
        assertEquals(0, uncoalesced.selectDistinctColumns.size());
    }

    /**
     * When filtering through a data index, the set keys are iterated rather than the source rows, and the kernel's
     * generation is checked once per chunk of those keys rather than once per key. A set larger than that chunk
     * therefore exercises the mid-iteration check as well as the final one.
     */
    @Test
    public void testWhereInSetLargerThanOneKernelChunk() {
        // More set keys than the 1 << 16 the filter checks the kernel's generation at.
        final int setSize = (1 << 16) + 100;
        // Few enough distinct source keys that the source is more than 1 / DATA_INDEX_FOR_WHERE_THRESHOLD times the
        // size of its index table, which is what makes the filter use the index rather than filtering linearly.
        final int distinctSourceKeys = 100;
        final Table source = TableTools.emptyTable(10_000).update("Z = (int) (ii % " + distinctSourceKeys + ")");
        final Table sourceIndexTable = DataIndexer.getOrCreateDataIndex(source, "Z").table();
        // Only the even keys, so that half of the source's keys are in the set and half are not. A set that covered
        // every source key would pass even if the filter ignored the keys entirely.
        final Table setTable = TableTools.emptyTable(setSize).update("Z = (int) (ii * 2)");

        final boolean oldUseDataIndex = QueryTable.USE_DATA_INDEX_FOR_WHERE;
        final double oldThreshold = QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD;
        QueryTable.USE_DATA_INDEX_FOR_WHERE = true;
        try {
            // Assert the conditions the filter itself tests, so that this cannot quietly become a linear filter test.
            assertTrue("the source must be large enough relative to its index for the index path to be taken",
                    source.size() > sourceIndexTable.size() / QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD);
            assertTrue("the set must be larger than one kernel chunk", setTable.size() > (1 << 16));

            final Table expectedIncluded = source.where("Z % 2 == 0");
            final Table expectedExcluded = source.where("Z % 2 != 0");
            assertEquals(source.size(), expectedIncluded.size() + expectedExcluded.size());
            assertTrue("both sides must be non-empty for this to test anything",
                    expectedIncluded.size() > 0 && expectedExcluded.size() > 0);

            final Table included = source.whereIn(setTable, "Z");
            assertTableEquals(expectedIncluded, included);

            final Table excluded = source.whereNotIn(setTable, "Z");
            assertTableEquals(expectedExcluded, excluded);
        } finally {
            QueryTable.USE_DATA_INDEX_FOR_WHERE = oldUseDataIndex;
            QueryTable.DATA_INDEX_FOR_WHERE_THRESHOLD = oldThreshold;
        }
    }

    @Test
    public void testWhereNotInEmpty() {
        final Table x = newTable(intCol("X", 1, 2, 3));
        final Table emptyX = newTable(intCol("X"));
        final Table xWhereNotIn = x.whereNotIn(emptyX, "X");
        assertTableEquals(x, xWhereNotIn);

        final int[] emptyArray = new int[0];
        QueryScope.addParam("emptyArray", emptyArray);
        final Table expressionNot = x.where("X not in emptyArray");
        assertTableEquals(x, expressionNot);

        final Table xWhereIn = x.whereIn(emptyX, "X");
        assertTableEquals(emptyX, xWhereIn);

        final Table expressionIn = x.where("X in emptyArray");
        assertTableEquals(emptyX, expressionIn);
        QueryScope.addParam("emptyArray", null);
    }

    @Test
    public void testAddAndRemoveRefilter() {
        final QueryTable source = testRefreshingTable(i(10, 20, 30).toTracking(), stringCol("FV", "A", "B", "C"),
                intCol("Sentinel", 10, 20, 30));
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final QueryTable setTable = testRefreshingTable(i(10, 30).toTracking(), stringCol("FV", "A", "C"));

        final Table result = source.whereIn(setTable, "FV");
        final SimpleListener listener = new SimpleListener(result);
        result.addUpdateListener(listener);

        final PrintListener plResult = new PrintListener("testAddAndRemoveRefilter-result", result);
        assertTableEquals(source.where("FV in `A`, `C`"), result);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(20), stringCol("FV", "B"));
            TstUtils.removeRows(setTable, i(30));
            setTable.notifyListeners(i(20), i(30), i());
            TstUtils.addToTable(source, i(10), stringCol("FV", "A"), intCol("Sentinel", 40));
            source.notifyListeners(i(10), i(10), i());
        });

        assertEquals(i(10, 20), listener.update.added());
        assertEquals(i(10, 30), listener.update.removed());
        assertEquals(i(), listener.update.modified());

        assertTableEquals(source.where("FV in `A`, `B`"), result);
    }

    @Test
    public void testSetKeyLeavesAndReturns() {
        final QueryTable rawSource = testRefreshingTable(i(10, 20, 30).toTracking(), stringCol("FV", "A", "B", "C"),
                intCol("Sentinel", 10, 20, 30));
        final QueryTable source = withReadCounting(rawSource, "FV");
        final ReadCountingColumnSource<?> sourceReads = (ReadCountingColumnSource<?>) source.getColumnSource("FV");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final QueryTable rawSetTable = testRefreshingTable(i(10, 30).toTracking(), stringCol("FV", "A", "C"));
        final QueryTable setTable = withReadCounting(rawSetTable, "FV");
        final ReadCountingColumnSource<?> setReads = (ReadCountingColumnSource<?>) setTable.getColumnSource("FV");

        final Table inResult = source.whereIn(setTable, "FV");
        final Table notInResult = source.whereNotIn(setTable, "FV");
        // Each filter builds its own set from the set table's two rows, and matches the source's three rows.
        assertReads("initial source", sourceReads, 6, 0);
        assertReads("initial set", setReads, 4, 0);
        final SimpleListener inListener = new SimpleListener(inResult);
        inResult.addUpdateListener(inListener);
        final SimpleListener notInListener = new SimpleListener(notInResult);
        notInResult.addUpdateListener(notInListener);

        // The row holding A goes away, and another row holding A arrives, so the set's keys are unchanged.
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(rawSetTable, i(10));
            TstUtils.addToTable(rawSetTable, i(40), stringCol("FV", "A"));
            setTable.notifyListeners(i(40), i(10), i());
        });
        // Each set reads the removed row's previous key and the added row's key; A returns, so the removed row is not
        // read again to drop it, and no source row is matched again.
        assertReads("A returns, source", sourceReads, 0, 0);
        assertReads("A returns, set", setReads, 2, 2);
        assertEquals(0, inListener.getCount());
        assertEquals(0, notInListener.getCount());
        assertTableEquals(source.where("FV in `A`, `C`"), inResult);
        assertTableEquals(source.where("FV not in `A`, `C`"), notInResult);
        sourceReads.reset();

        // The last row holding A goes away, while a second row holding C arrives.
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(rawSetTable, i(40));
            TstUtils.addToTable(rawSetTable, i(50), stringCol("FV", "C"));
            setTable.notifyListeners(i(50), i(40), i());
        });
        // Each set reads the removed row's previous key twice, to count it out and then to drop A, which emptied. With
        // a key removed, whereIn matches its two result rows again, and whereNotIn the two rows it excludes.
        assertReads("A leaves, source", sourceReads, 4, 0);
        assertReads("A leaves, set", setReads, 2, 4);
        assertEquals(1, inListener.getCount());
        assertEquals(i(), inListener.getUpdate().added());
        assertEquals(i(10), inListener.getUpdate().removed());
        assertEquals(1, notInListener.getCount());
        assertEquals(i(10), notInListener.getUpdate().added());
        assertEquals(i(), notInListener.getUpdate().removed());
        assertTableEquals(source.where("FV in `C`"), inResult);
        assertTableEquals(source.where("FV not in `C`"), notInResult);
        sourceReads.reset();

        // A modification that rewrites a set row's key with the same value leaves the keys unchanged.
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(rawSetTable, i(30), stringCol("FV", "C"));
            setTable.notifyListeners(i(), i(), i(30));
        });
        // Each set reads the modified row's previous and current key; C is revived, so nothing more is read.
        assertReads("C rewritten, source", sourceReads, 0, 0);
        assertReads("C rewritten, set", setReads, 2, 2);
        assertEquals(1, inListener.getCount());
        assertEquals(1, notInListener.getCount());

        // A modification that changes a set row's key from C to B, with C still held by row 50.
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(rawSetTable, i(30), stringCol("FV", "B"));
            setTable.notifyListeners(i(), i(), i(30));
        });
        // C keeps a row, so no key empties. With a key added, whereIn matches the two rows it excludes, and whereNotIn
        // its two result rows.
        assertReads("B added, source", sourceReads, 4, 0);
        assertReads("B added, set", setReads, 2, 2);
        assertTableEquals(source.where("FV in `B`, `C`"), inResult);
        assertTableEquals(source.where("FV not in `B`, `C`"), notInResult);
    }

    /**
     * A copy of {@code table} sharing its row set and column sources, except that the named columns count the rows read
     * from them. The copy is refreshing; updates are made to {@code table} and notified through the copy.
     */
    private static QueryTable withReadCounting(final QueryTable table, final String... countedColumns) {
        final Map<String, ColumnSource<?>> sources = new LinkedHashMap<>(table.getColumnSourceMap());
        for (final String name : countedColumns) {
            sources.put(name, new ReadCountingColumnSource<>(sources.get(name)));
        }
        final QueryTable result = new QueryTable(table.getRowSet(), sources);
        result.setRefreshing(true);
        return result;
    }

    /**
     * Counts the rows read, by single element and by chunk, from current and previous values.
     */
    private static void assertReads(
            final String description,
            final ReadCountingColumnSource<?> source,
            final long expectedReads,
            final long expectedPrevReads) {
        assertEquals(description + ", current rows read", expectedReads, source.reads.sum());
        assertEquals(description + ", previous rows read", expectedPrevReads, source.prevReads.sum());
        source.reset();
    }

    private static final class ReadCountingColumnSource<T> extends NoPushdownColumnSourceWrapper<T> {
        // Filters sharing an update cycle read concurrently.
        private final LongAdder reads = new LongAdder();
        private final LongAdder prevReads = new LongAdder();

        private ReadCountingColumnSource(final ColumnSource<T> delegate) {
            super(delegate);
        }

        void reset() {
            reads.reset();
            prevReads.reset();
        }

        @Override
        public Chunk<? extends Values> getChunk(@NotNull final GetContext context,
                @NotNull final RowSequence rowSequence) {
            reads.add(rowSequence.size());
            return super.getChunk(context, rowSequence);
        }

        @Override
        public Chunk<? extends Values> getChunk(@NotNull final GetContext context, final long firstKey,
                final long lastKey) {
            reads.add(lastKey - firstKey + 1);
            return super.getChunk(context, firstKey, lastKey);
        }

        @Override
        public void fillChunk(@NotNull final FillContext context,
                @NotNull final WritableChunk<? super Values> destination,
                @NotNull final RowSequence rowSequence) {
            reads.add(rowSequence.size());
            super.fillChunk(context, destination, rowSequence);
        }

        @Override
        public Chunk<? extends Values> getPrevChunk(@NotNull final GetContext context,
                @NotNull final RowSequence rowSequence) {
            prevReads.add(rowSequence.size());
            return super.getPrevChunk(context, rowSequence);
        }

        @Override
        public Chunk<? extends Values> getPrevChunk(@NotNull final GetContext context, final long firstKey,
                final long lastKey) {
            prevReads.add(lastKey - firstKey + 1);
            return super.getPrevChunk(context, firstKey, lastKey);
        }

        @Override
        public void fillPrevChunk(@NotNull final FillContext context,
                @NotNull final WritableChunk<? super Values> destination, @NotNull final RowSequence rowSequence) {
            prevReads.add(rowSequence.size());
            super.fillPrevChunk(context, destination, rowSequence);
        }

        @Override
        public T get(final long rowKey) {
            reads.increment();
            return super.get(rowKey);
        }

        @Override
        public T getPrev(final long rowKey) {
            prevReads.increment();
            return super.getPrev(rowKey);
        }
    }

    @Test
    public void testSetKeyChurn() {
        // The set holds a window of ids that slides far past the source's ids, so the set's hash table must replace
        // departed keys with tombstones, reuse them, and rehash, many times over.
        final int sourceIds = 20_000;
        final int windowSize = 3_000;
        final int slide = 700;
        final QueryTable source = (QueryTable) TableTools.emptyTable(sourceIds)
                .update("Id = (int) ii", "Key1 = (long) (Id / 7)", "Key2 = Id % 7", "KeyS = `S` + (int) (Id / 3)",
                        "KeyL = (long) (Id % 3)");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Set row key r holds id r, so the window [first, first + windowSize) is also its row set.
        final QueryTable setTable = testRefreshingTable(RowSetFactory.empty().toTracking(),
                intCol("Id"), longCol("Key1"), intCol("Key2"), stringCol("KeyS"), longCol("KeyL"));
        final MutableLong first = new MutableLong(0);
        addSetIds(setTable, 0, windowSize);

        final Table singleIn = source.whereIn(setTable, "Id");
        final Table singleNotIn = source.whereNotIn(setTable, "Id");
        final Table multiIn = source.whereIn(setTable, "Key1", "Key2");
        final Table multiNotIn = source.whereNotIn(setTable, "Key1", "Key2");
        final Table objectIn = source.whereIn(setTable, "KeyS", "KeyL");
        final Table objectNotIn = source.whereNotIn(setTable, "KeyS", "KeyL");

        for (int cycle = 0; cycle < 60; ++cycle) {
            final long oldFirst = first.get();
            final long newFirst = oldFirst + slide;
            updateGraph.runWithinUnitTestCycle(() -> {
                final WritableRowSet removed = RowSetFactory.fromRange(oldFirst, newFirst - 1);
                final WritableRowSet added =
                        RowSetFactory.fromRange(oldFirst + windowSize, newFirst + windowSize - 1);
                TstUtils.removeRows(setTable, removed);
                addSetIds(setTable, oldFirst + windowSize, slide);
                setTable.notifyListeners(added, removed, i());
            });
            first.set(newFirst);

            final String inWindow = "Id >= " + newFirst + " && Id < " + (newFirst + windowSize);
            final Table expectedIn = source.where(inWindow);
            final Table expectedNotIn = source.where("!(" + inWindow + ")");
            assertTableEquals(expectedIn, singleIn);
            assertTableEquals(expectedNotIn, singleNotIn);
            assertTableEquals(expectedIn, multiIn);
            assertTableEquals(expectedNotIn, multiNotIn);
            assertTableEquals(expectedIn, objectIn);
            assertTableEquals(expectedNotIn, objectNotIn);
        }
    }

    private static void addSetIds(final QueryTable setTable, final long firstId, final int count) {
        final int[] ids = new int[count];
        final long[] key1 = new long[count];
        final int[] key2 = new int[count];
        final String[] keyS = new String[count];
        final long[] keyL = new long[count];
        for (int ii = 0; ii < count; ++ii) {
            final int id = Math.toIntExact(firstId + ii);
            ids[ii] = id;
            key1[ii] = id / 7;
            key2[ii] = id % 7;
            keyS[ii] = "S" + (id / 3);
            keyL[ii] = id % 3;
        }
        TstUtils.addToTable(setTable, RowSetFactory.fromRange(firstId, firstId + count - 1),
                intCol("Id", ids), longCol("Key1", key1), intCol("Key2", key2), stringCol("KeyS", keyS),
                longCol("KeyL", keyL));
    }

    @Test
    public void testNoKeyColumns() {
        // With no key columns, every row matches while the set table has any row, and none matches while it is empty.
        final QueryTable source = testRefreshingTable(i(10, 20, 30).toTracking(), intCol("Sentinel", 10, 20, 30));
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final QueryTable setTable = testRefreshingTable(i(1, 2).toTracking(), intCol("X", 1, 2));
        final Table empty = source.where("false");

        final Table inResult = source.whereIn(setTable);
        final Table notInResult = source.whereNotIn(setTable);
        assertTableEquals(source, inResult);
        assertTableEquals(empty, notInResult);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(1));
            setTable.notifyListeners(i(), i(1), i());
        });
        assertTableEquals(source, inResult);
        assertTableEquals(empty, notInResult);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(2));
            setTable.notifyListeners(i(), i(2), i());
        });
        assertTableEquals(empty, inResult);
        assertTableEquals(source, notInResult);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(3), intCol("X", 3));
            setTable.notifyListeners(i(3), i(), i());
        });
        assertTableEquals(source, inResult);
        assertTableEquals(empty, notInResult);

        final Table staticIn = source.whereIn(TableTools.emptyTable(1));
        final Table staticNotIn = source.whereNotIn(TableTools.emptyTable(1));
        assertTableEquals(source, staticIn);
        assertTableEquals(empty, staticNotIn);
        assertTableEquals(empty, source.whereIn(TableTools.emptyTable(0)));
        assertTableEquals(source, source.whereNotIn(TableTools.emptyTable(0)));
    }

    @Test
    public void testBlinkSetAccumulates() {
        final QueryTable source = testRefreshingTable(i(10, 20, 30).toTracking(), stringCol("FV", "A", "B", "C"),
                intCol("Sentinel", 10, 20, 30));
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        final QueryTable setTable = testRefreshingTable(i(10).toTracking(), stringCol("FV", "A"));
        setTable.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);

        // A blink set holds every key it has ever held, as a selectDistinct of it does.
        final Table inResult = source.whereIn(setTable, "FV");
        final Table notInResult = source.whereNotIn(setTable, "FV");
        assertTableEquals(source.where("FV in `A`"), inResult);
        assertTableEquals(source.where("FV not in `A`"), notInResult);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(10));
            TstUtils.addToTable(setTable, i(20), stringCol("FV", "C"));
            setTable.notifyListeners(i(20), i(10), i());
        });
        assertTableEquals(source.where("FV in `A`, `C`"), inResult);
        assertTableEquals(source.where("FV not in `A`, `C`"), notInResult);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(setTable, i(20));
            setTable.notifyListeners(i(), i(20), i());
        });
        assertTableEquals(source.where("FV in `A`, `C`"), inResult);
        assertTableEquals(source.where("FV not in `A`, `C`"), notInResult);
    }

    @Test
    public void testNanNegZero() {
        final Table table = TableTools.newTable(
                floatCol("floatCol",
                        NULL_FLOAT,
                        Float.NEGATIVE_INFINITY,
                        -1.0f,
                        -0.0f,
                        0.0f,
                        1.0f,
                        Float.POSITIVE_INFINITY,
                        Float.NaN),
                doubleCol("doubleCol",
                        NULL_DOUBLE,
                        Double.NEGATIVE_INFINITY,
                        -1.0,
                        -0.0,
                        0.0,
                        1.0,
                        Double.POSITIVE_INFINITY,
                        Double.NaN));

        final Table expected = TableTools.newTable(
                floatCol("floatCol",
                        -0.0f,
                        0.0f,
                        Float.NaN),
                doubleCol("doubleCol",
                        -0.0,
                        0.0,
                        Double.NaN));

        Table setTable;
        // NaN should be included and -0.0 should match both -0.0 and 0.0
        setTable = TableTools.newTable(
                floatCol("F", Float.NaN, -0.0f),
                doubleCol("D", Double.NaN, -0.0));

        assertTableEquals(expected, table.whereIn(setTable, "floatCol=F"));
        assertTableEquals(expected, table.whereIn(setTable, "doubleCol=D"));
    }

    @Test
    public void testTupleTables() {
        Table table;

        // verify that a table whereIn itself returns itself for interesting tables.
        table = TableTools.newTable(
                doubleCol("doubleCol", Double.NaN),
                floatCol("floatCol", Float.NaN));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", Double.NaN),
                floatCol("floatCol", -0.0f));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", Double.NaN),
                floatCol("floatCol", 0.0f));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", -0.0),
                floatCol("floatCol", 0.0f));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", NULL_DOUBLE),
                floatCol("floatCol", NULL_FLOAT));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", NULL_DOUBLE),
                floatCol("floatCol", Float.NaN));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));

        table = TableTools.newTable(
                doubleCol("doubleCol", -0.0, 0.0),
                floatCol("floatCol", 0.0f, -0.0f));
        assertTableEquals(table, table.whereIn(table, "doubleCol", "floatCol"));
    }
}
