//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.ColumnName;
import io.deephaven.api.SortColumn;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.csv.CsvTools;
import io.deephaven.csv.util.CsvReaderException;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.hierarchical.HierarchicalTable;
import io.deephaven.engine.table.hierarchical.HierarchicalTable.SnapshotState;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.hierarchical.TreeTable;
import io.deephaven.engine.table.impl.select.WhereFilterFactory;
import io.deephaven.engine.table.impl.sources.ByteAsBooleanColumnSource;
import io.deephaven.engine.table.impl.sources.LongAsInstantColumnSource;
import io.deephaven.engine.table.impl.sources.chunkcolumnsource.ChunkColumnSource;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.io.ByteArrayInputStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static io.deephaven.api.agg.Aggregation.AggMax;
import static io.deephaven.api.agg.Aggregation.*;
import static io.deephaven.engine.table.impl.sources.ReinterpretUtils.byteToBooleanSource;
import static io.deephaven.engine.table.impl.sources.ReinterpretUtils.longToInstantSource;
import static io.deephaven.engine.table.impl.sources.ReinterpretUtils.maybeConvertToPrimitiveChunkType;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static io.deephaven.util.QueryConstants.NULL_LONG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.*;

/**
 * Tests for {@link HierarchicalTable#snapshot(SnapshotState, Table, ColumnName, BitSet, RowSequence, WritableChunk[])
 * hierarchical table snapshots}.
 */
@Category(OutOfBandTest.class)
public class TestHierarchicalTableSnapshots {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    @Test
    public void testRollupSnapshotSatisfaction() throws ExecutionException, InterruptedException, TimeoutException {
        // noinspection resource
        final QueryTable source = testRefreshingTable(
                RowSetFactory.fromKeys(10).toTracking(),
                intCol("A", 1),
                intCol("B", 2),
                intCol("C", 3));
        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxC=C")), "A", "B");

        final SnapshotState snapshotState = rollupTable.makeSnapshotState();

        final Table expandAllKeys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                intCol("A", NULL_INT),
                intCol("B", NULL_INT),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final Table initialSnapshot = snapshotToTable(rollupTable, snapshotState,
                expandAllKeys, ColumnName.of("Action"), null, RowSetFactory.flat(4) /* Ask for 1 extra. */);
        final Table initialExpected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 1, 2, 3),
                booleanCol(rollupTable.getRowExpandedColumn().name(), true, true, null),
                intCol("A", NULL_INT, 1, 1),
                intCol("B", NULL_INT, NULL_INT, 2),
                intCol("MaxC", 3, 3, 3));
        assertTableEquals(initialExpected, initialSnapshot);
        freeSnapshotTableChunks(initialSnapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final ExecutorService concurrentExecutor = Executors.newSingleThreadScheduledExecutor();

        updateGraph.startCycleForUnitTests();
        addToTable(source, RowSetFactory.fromKeys(20), intCol("A", 1), intCol("B", 2), intCol("C", 4));
        source.notifyListeners(new TableUpdateImpl(RowSetFactory.fromKeys(20),
                RowSetFactory.empty(), RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        final Future<Table> snapshotFuture = concurrentExecutor.submit(() -> snapshotToTable(
                rollupTable, snapshotState, expandAllKeys, ColumnName.of("Action"), null, RowSetFactory.flat(4)));
        // We need to deliver 3 notifications to ensure that the rollup's 3 aggregation layers are satisfied.
        // The future cannot complete before that happens.
        for (int ni = 0; ni < 3; ++ni) {
            assertThat(snapshotFuture.isDone()).isFalse();
            updateGraph.flushOneNotificationForUnitTests();
        }
        /* @formatter off:
         * The snapshot thread will be racing to see that the rollup root is satisfied.
         * There are 2 scenarios:
         * 1. Snapshot sees that the input is satisfied or waits for it successfully before the cycle is complete, thus
         *    allowing it to complete concurrently.
         * 2. Snapshot fails to wait for structural satisfaction before the cycle finishes, and has to re-try, which
         *    is guaranteed to succeed against the idle cycle.
         * We cannot control which of these outcomes happens without instrumenting the snapshot to let us gate progress
         * through its structural satisfaction checks.
         * @formatter:on */
        updateGraph.completeCycleForUnitTests();

        final Table updatedSnapshot = snapshotFuture.get(30, TimeUnit.SECONDS);
        final Table updatedExpected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 1, 2, 3),
                booleanCol(rollupTable.getRowExpandedColumn().name(), true, true, null),
                intCol("A", NULL_INT, 1, 1),
                intCol("B", NULL_INT, NULL_INT, 2),
                intCol("MaxC", 4, 4, 4));
        assertTableEquals(updatedExpected, updatedSnapshot);
        freeSnapshotTableChunks(updatedSnapshot);

        concurrentExecutor.shutdown();
    }

    @Test
    public void testTreeSnapshotSatisfaction() throws ExecutionException, InterruptedException, TimeoutException {
        // noinspection resource
        final QueryTable source = testRefreshingTable(
                RowSetFactory.fromKeys(10, 11, 12).toTracking(),
                intCol("CID", 0, 1, 2),
                intCol("PID", NULL_INT, 0, 1),
                intCol("Other", 50, 60, 70));
        final TreeTable treeTable = source.tree("CID", "PID");

        final SnapshotState snapshotState = treeTable.makeSnapshotState();

        final Table expandAllKeys = newTable(
                intCol(treeTable.getRowDepthColumn().name(), 0),
                intCol("CID", NULL_INT),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final Table initialSnapshot = snapshotToTable(treeTable, snapshotState,
                expandAllKeys, ColumnName.of("Action"), null, RowSetFactory.flat(4));
        final Table initialExpected = newTable(
                intCol(treeTable.getRowDepthColumn().name(), 1, 2, 3),
                booleanCol(treeTable.getRowExpandedColumn().name(), true, true, null),
                intCol("CID", 0, 1, 2),
                intCol("PID", NULL_INT, 0, 1),
                intCol("Other", 50, 60, 70));
        assertTableEquals(initialExpected, initialSnapshot);
        freeSnapshotTableChunks(initialSnapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final ExecutorService concurrentExecutor = Executors.newSingleThreadScheduledExecutor();

        updateGraph.startCycleForUnitTests();
        addToTable(source, RowSetFactory.fromKeys(20), intCol("CID", 3), intCol("PID", 2), intCol("Other", 800));
        source.notifyListeners(new TableUpdateImpl(RowSetFactory.fromKeys(20),
                RowSetFactory.empty(), RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        final Future<Table> snapshotFuture = concurrentExecutor.submit(() -> snapshotToTable(
                treeTable, snapshotState, expandAllKeys, ColumnName.of("Action"), null, RowSetFactory.flat(5)));
        // We need to deliver 2 notifications to ensure that the tree's partition and lookup aggregations are satisfied.
        // The future cannot complete before that happens.
        for (int ni = 0; ni < 2; ++ni) {
            assertThat(snapshotFuture.isDone()).isFalse();
            updateGraph.flushOneNotificationForUnitTests();
        }
        /* @formatter off:
         * The snapshot thread will be racing to see that the tree and sourceRowLookup are satisfied.
         * There are 2 scenarios:
         * 1. Snapshot sees that any combination of the two inputs are satisfied, and waits for any unsatisfied input(s)
         *    successfully before the cycle is complete, thus allowing it to complete concurrently.
         * 2. Snapshot fails to wait for structural satisfaction before the cycle finishes, and has to re-try, which
         *    is guaranteed to succeed against the idle cycle.
         * We cannot control which of these outcomes happens without instrumenting the snapshot to let us gate progress
         * through its structural satisfaction checks.
         * @formatter:on */
        updateGraph.completeCycleForUnitTests();

        final Table updatedSnapshot = snapshotFuture.get(30, TimeUnit.SECONDS);
        final Table updatedExpected = newTable(
                intCol(treeTable.getRowDepthColumn().name(), 1, 2, 3, 4),
                booleanCol(treeTable.getRowExpandedColumn().name(), true, true, true, null),
                intCol("CID", 0, 1, 2, 3),
                intCol("PID", NULL_INT, 0, 1, 2),
                intCol("Other", 50, 60, 70, 800));
        assertTableEquals(updatedExpected, updatedSnapshot);
        freeSnapshotTableChunks(updatedSnapshot);

        concurrentExecutor.shutdown();
    }

    @Test
    public void testSortedExpandAll() throws CsvReaderException {
        testSortedExpandAll(false);
        testSortedExpandAll(true);
    }

    private void testSortedExpandAll(final boolean absolute) throws CsvReaderException {
        final String data = "A,B,C,N\n" +
                "Apple,One,Alpha,1\n" +
                "Apple,One,Alpha,2\n" +
                "Apple,One,Bravo,3\n" +
                "Apple,One,Bravo,4\n" +
                "Apple,One,Bravo,5\n" +
                "Apple,One,Bravo,6\n" +
                "Banana,Two,Alpha,7\n" +
                "Banana,Two,Alpha,8\n" +
                "Banana,Two,Bravo,3\n" +
                "Banana,Two,Bravo,4\n" +
                "Banana,Three,Bravo,1\n" +
                "Banana,Three,Bravo,1\n";

        Table source = CsvTools.readCsv(new ByteArrayInputStream(data.getBytes()));
        if (absolute) {
            source = source.update("N=-N");
        }

        TableTools.show(source);
        final RollupTable rollupTable = source.rollup(List.of(Aggregation.of(AggSpec.sum(), "N")), "A", "B", "C");
        final RollupTable sortedRollup = rollupTable.withNodeOperations(
                rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .sortDescending(absolute ? "__ABS__N" : "N"));

        final String[] arrayWithNull = new String[1];
        final Table keyTable = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                stringCol("B", arrayWithNull),
                stringCol("C", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final SnapshotState ss = rollupTable.makeSnapshotState();
        final Table snapshot =
                snapshotToTable(rollupTable, ss, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot);

        final SnapshotState ssSort = sortedRollup.makeSnapshotState();

        final Table snapshotSort =
                snapshotToTable(sortedRollup, ssSort, keyTable, ColumnName.of("Action"), null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshotSort);

        // first we know that the size of the tables must be the same
        assertEquals(snapshot.size(), snapshotSort.size());
        // and the first row must be the same, because it is the parent
        assertTableEquals(snapshot.head(1), snapshotSort.head(1));
        // then we have six rows of banana, and that should be identical
        assertTableEquals(snapshot.slice(5, 11), snapshotSort.slice(1, 7));
        // then we need to check on the apple rows, but those are not actually identical because of sorting
        final Table appleRows = snapshot.where("A=`Apple`");
        final Table appleExpected;
        if (absolute) {
            appleExpected = appleRows.update("NA=-N").sortDescending("NA").dropColumns("NA");
        } else {
            appleExpected = appleRows.sortDescending("N");
        }
        assertTableEquals(appleExpected, snapshotSort.slice(7, 11));

        freeSnapshotTableChunks(snapshot);
        freeSnapshotTableChunks(snapshotSort);
    }

    @Test
    public void testMissingKey() {
        final QueryTable source = TstUtils.testRefreshingTable(intCol("Key1", 1), intCol("Key2", 10),
                intCol("SortColumn", 0), intCol("Sentinel", 100));

        final Table expect1 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2),
                booleanCol("__EXPANDED__", true, false),
                intCol("Key1", NULL_INT, 1),
                intCol("Key2", NULL_INT, NULL_INT),
                intCol("Sentinel", 100, 100),
                intCol("SortColumn", 0, 0));

        TableTools.show(source);
        final RollupTable rollupTable =
                source.rollup(List.of(Aggregation.of(AggSpec.last(), "Sentinel", "SortColumn")), "Key1", "Key2");
        final RollupTable sortedRollup = rollupTable.withNodeOperations(
                rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("SortColumn"));

        final Table emptyExpansions = sortedRollup.getEmptyExpansionsTable();
        TableTools.show(emptyExpansions);

        final SnapshotState ss = sortedRollup.makeSnapshotState();
        final Table snapshot1 =
                snapshotToTable(sortedRollup, ss, emptyExpansions, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot1);
        assertTableEquals(expect1, snapshot1);

        final Table expand1 = TableTools.merge(emptyExpansions, TableTools.newTable(
                intCol(sortedRollup.getRowDepthColumn().name(), 2), intCol("Key1", 1), intCol("Key2", NULL_INT)));

        final Table snapshot2 =
                snapshotToTable(sortedRollup, ss, expand1, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);

        final Table expect2 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2, 3),
                booleanCol("__EXPANDED__", true, true, null),
                intCol("Key1", NULL_INT, 1, 1),
                intCol("Key2", NULL_INT, NULL_INT, 10),
                intCol("Sentinel", 100, 100, 100),
                intCol("SortColumn", 0, 0, 0));
        assertTableEquals(expect2, snapshot2);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(0), intCol("Key1", 2), intCol("Key2", 10), intCol("SortColumn", 0),
                    intCol("Sentinel", 100));
            source.notifyListeners(new TableUpdateImpl(i(), i(), i(0), RowSetShiftData.EMPTY, ModifiedColumnSet.ALL));
        });

        TableTools.show(source);

        final Table snapshot3 =
                snapshotToTable(sortedRollup, ss, expand1, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot3);
        final Table expect3 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2),
                booleanCol("__EXPANDED__", true, false),
                intCol("Key1", NULL_INT, 2),
                intCol("Key2", NULL_INT, NULL_INT),
                intCol("Sentinel", 100, 100),
                intCol("SortColumn", 0, 0));
        assertTableEquals(expect3, snapshot3);

        freeSnapshotTableChunks(snapshot1);
        freeSnapshotTableChunks(snapshot2);
        freeSnapshotTableChunks(snapshot3);
    }

    @Test
    public void testMissingKeyNotFirstSlot() {
        final QueryTable source = TstUtils.testRefreshingTable(intCol("Key1", 1, 2), intCol("Key2", 10, 20),
                intCol("SortColumn", 0, 0), intCol("Sentinel", 100, 200));

        final RollupTable rollupTable =
                source.rollup(List.of(Aggregation.of(AggSpec.last(), "Sentinel", "SortColumn")), "Key1", "Key2");
        final RollupTable sortedRollup = rollupTable.withNodeOperations(
                rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sortDescending("SortColumn"));

        final Table emptyExpansions = sortedRollup.getEmptyExpansionsTable();
        // expand node Key1=2, whose aggregation slot follows Key1=1's
        final Table expand2 = TableTools.merge(emptyExpansions, TableTools.newTable(
                intCol(sortedRollup.getRowDepthColumn().name(), 2), intCol("Key1", 2), intCol("Key2", NULL_INT)));

        final SnapshotState ss = sortedRollup.makeSnapshotState();
        final Table snapshot1 =
                snapshotToTable(sortedRollup, ss, expand2, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot1);
        final Table expect1 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2, 2, 3),
                booleanCol("__EXPANDED__", true, false, true, null),
                intCol("Key1", NULL_INT, 1, 2, 2),
                intCol("Key2", NULL_INT, NULL_INT, NULL_INT, 20),
                intCol("Sentinel", 200, 100, 200, 200),
                intCol("SortColumn", 0, 0, 0, 0));
        assertTableEquals(expect1, snapshot1);

        // remove the group whose node is expanded; the group with the earlier aggregation slot survives
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(source, i(1));
            source.notifyListeners(
                    new TableUpdateImpl(i(), i(1), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY));
        });

        final Table snapshot2 =
                snapshotToTable(sortedRollup, ss, expand2, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);
        final Table expect2 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2),
                booleanCol("__EXPANDED__", true, false),
                intCol("Key1", NULL_INT, 1),
                intCol("Key2", NULL_INT, NULL_INT),
                intCol("Sentinel", 100, 100),
                intCol("SortColumn", 0, 0));
        assertTableEquals(expect2, snapshot2);

        freeSnapshotTableChunks(snapshot1);
        freeSnapshotTableChunks(snapshot2);
    }

    @Test
    public void testTreeNodeSortByArrayColumn() {
        final Table source = newTable(
                intCol("ID", 1, 2, 3, 4),
                intCol("Parent", NULL_INT, 1, 1, 1),
                col("Arr", new int[] {9}, new int[] {3}, new int[] {1, 2}, new int[] {1}));
        final TreeTable treeTable = source.tree("ID", "Parent");
        final TreeTable sortedTree = treeTable.withNodeOperations(treeTable.makeNodeOperationsRecorder().sort("Arr"));

        final Table expandAllKeys = newTable(
                intCol(sortedTree.getRowDepthColumn().name(), 0),
                intCol("ID", NULL_INT),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final Table snapshot = snapshotToTable(sortedTree, sortedTree.makeSnapshotState(), expandAllKeys,
                ColumnName.of("Action"), null, RowSetFactory.flat(4));
        assertTableEquals(newTable(intCol("ID", 1, 4, 3, 2)), snapshot.view("ID"));
        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testMissingKeyTree() {
        final QueryTable source = TstUtils.testRefreshingTable(intCol("ID", 1, 2, 3), intCol("Parent", NULL_INT, 1, 2),
                intCol("SortColumn", 0, 0, 0), intCol("Sentinel", 100, 200, 300));

        TableTools.show(source);
        final TreeTable treeTable = source.tree("ID", "Parent");
        final TreeTable sortedTree =
                treeTable.withNodeOperations(treeTable.makeNodeOperationsRecorder().sortDescending("SortColumn"));

        final Table emptyExpansions = sortedTree.getEmptyExpansionsTable();
        TableTools.show(emptyExpansions);

        final SnapshotState ss = sortedTree.makeSnapshotState();
        final Table snapshot1 =
                snapshotToTable(sortedTree, ss, emptyExpansions, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot1);
        final Table expect1 = TableTools.newTable(
                intCol("__DEPTH__", 1),
                booleanCol("__EXPANDED__", false),
                intCol("ID", 1),
                intCol("Parent", NULL_INT),
                intCol("SortColumn", 0),
                intCol("Sentinel", 100));
        assertTableEquals(expect1, snapshot1);

        final Table expand1 = TableTools.newTable(intCol("ID", 1));

        final Table snapshot2 =
                snapshotToTable(sortedTree, ss, expand1, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot2);
        final Table expect2 = TableTools.newTable(
                intCol("__DEPTH__", 1, 2),
                booleanCol("__EXPANDED__", true, false),
                intCol("ID", 1, 2),
                intCol("Parent", NULL_INT, 1),
                intCol("SortColumn", 0, 0),
                intCol("Sentinel", 100, 200));
        assertTableEquals(expect2, snapshot2);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(0), intCol("ID", 4), intCol("Parent", NULL_INT), intCol("SortColumn", 0),
                    intCol("Sentinel", 400));
            source.notifyListeners(new TableUpdateImpl(i(), i(), i(0), RowSetShiftData.EMPTY, ModifiedColumnSet.ALL));
        });

        TableTools.show(source);

        final Table snapshot3 =
                snapshotToTable(sortedTree, ss, expand1, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot3);

        final Table expect3 = TableTools.newTable(
                intCol("__DEPTH__", 1),
                booleanCol("__EXPANDED__", new Boolean[] {null}),
                intCol("ID", 4),
                intCol("Parent", NULL_INT),
                intCol("SortColumn", 0),
                intCol("Sentinel", 400));
        assertTableEquals(expect3, snapshot3);

        freeSnapshotTableChunks(snapshot1);
        freeSnapshotTableChunks(snapshot2);
        freeSnapshotTableChunks(snapshot3);
    }

    @Test
    public void testMissingKeyTreeFiltered() {
        final QueryTable source = TstUtils.testRefreshingTable(intCol("ID", 1, 2, 3), intCol("Parent", NULL_INT, 1, 2),
                intCol("SortColumn", 0, 0, 0), intCol("Sentinel", 100, 200, 300));

        final TreeTable treeTable = source.tree("ID", "Parent");
        // the filter excludes IDs 2 and 3, but the tree's source row lookup still knows them; ID 2's source row key
        // follows ID 1's
        final TreeTable sortedFilteredTree = treeTable
                .withNodeOperations(treeTable.makeNodeOperationsRecorder().sortDescending("SortColumn"))
                .withFilter(WhereFilterFactory.getExpression("Sentinel < 150"));

        final Table expand1 = TableTools.newTable(intCol("ID", 1, 2));

        final SnapshotState ss = sortedFilteredTree.makeSnapshotState();
        final Table snapshot1 =
                snapshotToTable(sortedFilteredTree, ss, expand1, null, null, RowSetFactory.flat(30));
        TableTools.showWithRowSet(snapshot1);
        final Table expect1 = TableTools.newTable(
                intCol("__DEPTH__", 1),
                booleanCol("__EXPANDED__", new Boolean[] {null}),
                intCol("ID", 1),
                intCol("Parent", NULL_INT),
                intCol("SortColumn", 0),
                intCol("Sentinel", 100));
        assertTableEquals(expect1, snapshot1);

        freeSnapshotTableChunks(snapshot1);
    }

    @Test
    public void testRollupMultipleOps() throws CsvReaderException {
        final String data = "A,B,C,N\n" +
                "Apple,One,Alpha,1\n" +
                "Apple,One,Alpha,2\n" +
                "Apple,One,Bravo,3\n" +
                "Apple,One,Bravo,4\n" +
                "Apple,One,Bravo,5\n" +
                "Apple,One,Bravo,6\n" +
                "Banana,Two,Alpha,7\n" +
                "Banana,Two,Alpha,8\n" +
                "Banana,Two,Bravo,3\n" +
                "Banana,Two,Bravo,4\n" +
                "Banana,Three,Bravo,1\n" +
                "Banana,Three,Bravo,1\n";
        final Table source = CsvTools.readCsv(new ByteArrayInputStream(data.getBytes()));

        // Make a simple rollup
        final Collection<Aggregation> aggs = List.of(
                AggCount("count"),
                AggSum("sumN=N"));

        final String[] arrayWithNull = new String[1];

        final RollupTable rollupTable = source.rollup(aggs, false, "A", "B", "C");

        // format, update multiple times, then sort by the final updateView column
        final RollupTable customRollup = rollupTable.withNodeOperations(
                rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .formatColumns("sumN=`#00FF00`")
                        .updateView("sumNPlus1 = sumN + 1")
                        .formatColumns("sumNPlus1=`#FF0000`")
                        .updateView("sumNPlus2 = sumNPlus1 + 1")
                        .sort("sumNPlus2"));

        final Table customKeyTable = newTable(
                intCol(customRollup.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                stringCol("B", arrayWithNull),
                stringCol("C", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final HierarchicalTable.SnapshotState ssCustom = customRollup.makeSnapshotState();
        final Table customSnapshot =
                snapshotToTable(customRollup, ssCustom, customKeyTable, ColumnName.of("Action"), null,
                        RowSetFactory.flat(30));
        TableTools.showWithRowSet(customSnapshot);

        final Table expected = newTable(
                stringCol("A", null, "Apple", "Apple", "Apple", "Apple", "Banana", "Banana", "Banana", "Banana",
                        "Banana", "Banana"),
                stringCol("B", null, null, "One", "One", "One", null, "Three", "Three", "Two", "Two", "Two"),
                stringCol("C", null, null, null, "Alpha", "Bravo", null, null, "Bravo", null, "Bravo", "Alpha"),
                longCol("count", 12, 6, 6, 2, 4, 6, 2, 2, 4, 2, 2),
                longCol("sumN", 45, 21, 21, 3, 18, 24, 2, 2, 22, 7, 15),
                longCol("sumNPlus1", 46, 22, 22, 4, 19, 25, 3, 3, 23, 8, 16),
                longCol("sumNPlus2", 47, 23, 23, 5, 20, 26, 4, 4, 24, 9, 17));

        // Truncate the table and compare to expected.
        assertTableEquals(expected, customSnapshot.view("A", "B", "C", "count", "sumN", "sumNPlus1", "sumNPlus2"));

        freeSnapshotTableChunks(customSnapshot);
    }

    @Test
    public void testRollupUpdateViewError() throws CsvReaderException {
        final String data = "A,B,C,N\n" +
                "Apple,One,Alpha,1\n" +
                "Apple,One,Alpha,2\n" +
                "Apple,One,Bravo,3\n" +
                "Apple,One,Bravo,4\n" +
                "Apple,One,Bravo,5\n" +
                "Apple,One,Bravo,6\n" +
                "Banana,Two,Alpha,7\n" +
                "Banana,Two,Alpha,8\n" +
                "Banana,Two,Bravo,3\n" +
                "Banana,Two,Bravo,4\n" +
                "Banana,Three,Bravo,1\n" +
                "Banana,Three,Bravo,1\n";
        final Table source = CsvTools.readCsv(new ByteArrayInputStream(data.getBytes()));

        // Make a simple rollup
        final Collection<Aggregation> aggs = List.of(
                AggCount("count"),
                AggSum("sumN=N"));

        final String[] arrayWithNull = new String[1];

        final RollupTable rollupTable = source.rollup(aggs, false, "A", "B", "C");

        try {
            // Perform an illegal updateView using the virtual row variable "ii"
            final RollupTable customRollup = rollupTable.withNodeOperations(
                    rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                            .updateView("iPlus1 = ii + 1"));
            fail("Expected exception not thrown");
        } catch (Exception ex) {
            if (!(ex instanceof IllegalArgumentException)
                    || !ex.toString().contains("updateView does not support virtual row variables")) {
                fail("Expected IllegalArgumentException, got " + ex.getClass().getSimpleName() + ": " + ex);
            }
        }
    }

    @Test
    public void testExpandAllRollup() {
        // A rollup with 3 group-by levels: A, B, C
        final Table source = newTable(
                stringCol("A", "X", "X", "X", "Y", "Y"),
                stringCol("B", "P", "P", "Q", "P", "Q"),
                stringCol("C", "m", "n", "m", "m", "m"),
                intCol("V", 1, 2, 3, 4, 5));

        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxV=V")), "A", "B", "C");
        final SnapshotState ss = rollupTable.makeSnapshotState();

        final String[] arrayWithNull = new String[1];
        final Table expandAllKeys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                stringCol("B", arrayWithNull),
                stringCol("C", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final Table snapshot = snapshotToTable(rollupTable, ss, expandAllKeys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // DFS expand-all: root, X, X-P, X-P-m, X-P-n, X-Q, X-Q-m, Y, Y-P, Y-P-m, Y-Q, Y-Q-m
        final Table expected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(),
                        1, 2, 3, 4, 4, 3, 4, 2, 3, 4, 3, 4),
                booleanCol(rollupTable.getRowExpandedColumn().name(),
                        true, true, true, null, null, true, null, true, true, null, true, null),
                stringCol("A",
                        null, "X", "X", "X", "X", "X", "X", "Y", "Y", "Y", "Y", "Y"),
                stringCol("B",
                        null, null, "P", "P", "P", "Q", "Q", null, "P", "P", "Q", "Q"),
                stringCol("C",
                        null, null, null, "m", "n", null, "m", null, null, "m", null, "m"),
                intCol("MaxV",
                        5, 3, 2, 1, 2, 3, 3, 5, 4, 4, 5, 5));
        assertTableEquals(expected, snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    /**
     * Node operations run during the snapshot, under the server's snapshot context, which has no QueryCompiler. A node
     * sort by several columns whose kernel no earlier sort compiled must still sort.
     */
    @Test
    public void testRollupMultiColumnNodeSortWithoutQueryCompiler() {
        final Table source = newTable(
                stringCol("Side", "L", "L", "L", "L", "S", "S"),
                stringCol("Bucket", "EUR", "EUR", "EUR", "USD", "EUR", "EUR"),
                longCol("Account", 1, 1, 1, 1, 1, 2),
                stringCol("Isin", "I1", "I2", "I3", "I1", "I1", "I2"),
                doubleCol("Notional", 10, 30, 20, 5, 7, 8));
        final RollupTable rollupTable =
                source.rollup(List.of(AggSum("Notional")), "Side", "Bucket", "Account", "Isin");
        // shapes that no other test compiles; each depth sorts by its own shape, as the parent's key columns are
        // constant within a node and dropped from the sort
        final RollupTable sortedRollup = rollupTable.withNodeOperations(
                rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated).sort(List.of(
                        SortColumn.asc(ColumnName.of("Side")),
                        SortColumn.asc(ColumnName.of("Bucket")),
                        SortColumn.asc(ColumnName.of("Account")),
                        SortColumn.desc(ColumnName.of("Notional")))));
        final SnapshotState ss = sortedRollup.makeSnapshotState();

        final String[] arrayWithNull = new String[1];
        final Table expandAllKeys = newTable(
                intCol(sortedRollup.getRowDepthColumn().name(), 0),
                stringCol("Side", arrayWithNull),
                stringCol("Bucket", arrayWithNull),
                longCol("Account", NULL_LONG),
                stringCol("Isin", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        final Table snapshot;
        // the context HierarchicalTableViewSubscription snapshots under
        try (final SafeCloseable ignored = ExecutionContext.newBuilder().build().open()) {
            snapshot = snapshotToTable(sortedRollup, ss, expandAllKeys,
                    ColumnName.of("Action"), null, RowSetFactory.flat(30));
        }

        // each account's ISINs come by Notional descending
        final Table expected = newTable(
                intCol(sortedRollup.getRowDepthColumn().name(),
                        1, 2, 3, 4, 5, 5, 5, 3, 4, 5, 2, 3, 4, 5, 4, 5),
                booleanCol(sortedRollup.getRowExpandedColumn().name(),
                        true, true, true, true, null, null, null, true, true, null, true, true, true, null, true,
                        null),
                stringCol("Side",
                        null, "L", "L", "L", "L", "L", "L", "L", "L", "L", "S", "S", "S", "S", "S", "S"),
                stringCol("Bucket",
                        null, null, "EUR", "EUR", "EUR", "EUR", "EUR", "USD", "USD", "USD", null, "EUR", "EUR", "EUR",
                        "EUR", "EUR"),
                longCol("Account",
                        NULL_LONG, NULL_LONG, NULL_LONG, 1, 1, 1, 1, NULL_LONG, 1, 1, NULL_LONG, NULL_LONG, 1, 1, 2,
                        2),
                stringCol("Isin",
                        null, null, null, null, "I2", "I3", "I1", null, null, "I1", null, null, null, "I1", null,
                        "I2"),
                doubleCol("Notional",
                        80, 65, 60, 60, 30, 20, 10, 5, 5, 5, 15, 15, 7, 7, 8, 8));
        assertTableEquals(expected, snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testExpandToDepthRollup() {
        // A rollup with 3 group-by levels: A, B, C
        final Table source = newTable(
                stringCol("A", "X", "X", "X", "Y", "Y"),
                stringCol("B", "P", "P", "Q", "P", "Q"),
                stringCol("C", "m", "n", "m", "m", "m"),
                intCol("V", 1, 2, 3, 4, 5));

        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxV=V")), "A", "B", "C");
        final SnapshotState ss = rollupTable.makeSnapshotState();

        // ExpandToDepth(2) at root: should expand root + one more level (A groups), but NOT B or C.
        final String[] arrayWithNull = new String[1];
        final Table depthKeys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                stringCol("B", arrayWithNull),
                stringCol("C", arrayWithNull),
                byteCol("Action", HierarchicalTable.expandToDepthAction(2)));

        final Table depthSnapshot = snapshotToTable(rollupTable, ss, depthKeys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // ExpandToDepth(2): root expanded (depth remaining=1), EMPTY_KEY visited with default Expand
        // (resets depth remaining=0), A-level visible but NOT expanded
        final Table expected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(),
                        1, 2, 2),
                booleanCol(rollupTable.getRowExpandedColumn().name(),
                        true, false, false),
                stringCol("A",
                        null, "X", "Y"),
                stringCol("B",
                        null, null, null),
                stringCol("C",
                        null, null, null),
                intCol("MaxV",
                        5, 3, 5));
        assertTableEquals(expected, depthSnapshot);

        freeSnapshotTableChunks(depthSnapshot);
    }

    @Test
    public void testExpandToDepthDeepRollup() {
        // ExpandToDepth deeper than the tree should match ExpandAll
        final Table source = newTable(
                stringCol("A", "X", "Y"),
                intCol("V", 1, 2));

        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxV=V")), "A");
        final SnapshotState ss = rollupTable.makeSnapshotState();

        final String[] arrayWithNull = new String[1];

        // ExpandAll
        final Table expandAllKeys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));
        final Table expandAllSnapshot = snapshotToTable(rollupTable, ss, expandAllKeys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // ExpandToDepth(10) — much deeper than actual tree
        final Table depthKeys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0),
                stringCol("A", arrayWithNull),
                byteCol("Action", HierarchicalTable.expandToDepthAction(10)));
        final Table depthSnapshot = snapshotToTable(rollupTable, ss, depthKeys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // Both should produce the same fully-expanded result
        final Table expected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 1, 2, 2),
                booleanCol(rollupTable.getRowExpandedColumn().name(), true, null, null),
                stringCol("A", null, "X", "Y"),
                intCol("MaxV", 2, 1, 2));
        assertTableEquals(expected, expandAllSnapshot);
        assertTableEquals(expected, depthSnapshot);

        freeSnapshotTableChunks(expandAllSnapshot);
        freeSnapshotTableChunks(depthSnapshot);
    }

    @Test
    public void testExpandToDepthWithContraction() {
        // ExpandToDepth(3) at root, but Contract on a specific depth-2 child
        final Table source = newTable(
                stringCol("A", "X", "X", "Y", "Y"),
                stringCol("B", "P", "Q", "P", "Q"),
                intCol("V", 1, 2, 3, 4));

        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxV=V")), "A", "B");
        final SnapshotState ss = rollupTable.makeSnapshotState();

        // ExpandToDepth(3) on root: expands all 3 levels (root, A, B leaf)
        // Contract on A=X: prevents X's children from appearing
        final String[] arrayWithNull = new String[1];
        final Table keys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0, 2),
                stringCol("A", arrayWithNull[0], "X"),
                stringCol("B", arrayWithNull[0], null),
                byteCol("Action",
                        HierarchicalTable.expandToDepthAction(3),
                        HierarchicalTable.KEY_TABLE_ACTION_CONTRACT));

        final Table snapshot = snapshotToTable(rollupTable, ss, keys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // ExpandToDepth(3) shows all levels, but Contract on X hides X's children (X-P, X-Q)
        final Table expected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 1, 2, 2, 3, 3),
                booleanCol(rollupTable.getRowExpandedColumn().name(), true, false, true, null, null),
                stringCol("A", null, "X", "Y", "Y", "Y"),
                stringCol("B", null, null, null, "P", "Q"),
                intCol("MaxV", 4, 2, 4, 3, 4));
        assertTableEquals(expected, snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    @Test
    public void testExpandToDepthWithNestedExpand() {
        // ExpandToDepth(3) at root, but Expand (depth-1) on a specific depth-2 child
        // The Expand stops further auto-expansion in that subtree
        final Table source = newTable(
                stringCol("A", "X", "X", "Y", "Y"),
                stringCol("B", "P", "Q", "P", "Q"),
                stringCol("C", "m", "m", "m", "m"),
                intCol("V", 1, 2, 3, 4));

        final RollupTable rollupTable = source.rollup(List.of(AggMax("MaxV=V")), "A", "B", "C");
        final SnapshotState ss = rollupTable.makeSnapshotState();

        // ExpandToDepth(3) at root
        // Expand (plain) on X at depth 2 — stops further auto-expansion in the X subtree
        final String[] arrayWithNull = new String[1];
        final Table keys = newTable(
                intCol(rollupTable.getRowDepthColumn().name(), 0, 2),
                stringCol("A", arrayWithNull[0], "X"),
                stringCol("B", arrayWithNull[0], null),
                stringCol("C", arrayWithNull[0], null),
                byteCol("Action",
                        HierarchicalTable.expandToDepthAction(3),
                        HierarchicalTable.KEY_TABLE_ACTION_EXPAND));

        final Table snapshot = snapshotToTable(rollupTable, ss, keys,
                ColumnName.of("Action"), null, RowSetFactory.flat(30));

        // ExpandToDepth(3) at root: expandingDepthRemaining = 2 (after fix)
        // EMPTY_KEY visited with default Expand (resets expandingDepthRemaining=0):
        // Expand on A=X overrides depth expansion for that subtree (expandingDepthRemaining=0):
        // X's children (X-P, X-Q) shown but not expanded further
        // Y via Linkage would require depth remaining > 0, but Expand reset it to 0,
        // so Y's children (Y-P, Y-Q) are visible but not expanded
        final Table expected = newTable(
                intCol(rollupTable.getRowDepthColumn().name(),
                        1, 2, 3, 3, 2, 3, 3),
                booleanCol(rollupTable.getRowExpandedColumn().name(),
                        true, true, false, false, true, false, false),
                stringCol("A",
                        null, "X", "X", "X", "Y", "Y", "Y"),
                stringCol("B",
                        null, null, "P", "Q", null, "P", "Q"),
                stringCol("C",
                        null, null, null, null, null, null, null),
                intCol("MaxV",
                        4, 2, 1, 2, 4, 3, 4));
        assertTableEquals(expected, snapshot);

        freeSnapshotTableChunks(snapshot);
    }

    @SuppressWarnings("SameParameterValue")
    static Table snapshotToTable(
            @NotNull final HierarchicalTable<?> hierarchicalTable,
            @NotNull final SnapshotState snapshotState,
            @NotNull final Table keyTable,
            @Nullable final ColumnName keyTableActionColumn,
            @Nullable final BitSet columns,
            @NotNull final RowSequence rows) {
        final ColumnDefinition<?>[] availableColumns =
                hierarchicalTable.getAvailableColumnDefinitions().toArray(ColumnDefinition[]::new);
        final ColumnDefinition<?>[] includedColumns = columns == null
                ? availableColumns
                : columns.stream().mapToObj(ci -> availableColumns[ci]).toArray(ColumnDefinition[]::new);

        assertThat(rows.isContiguous()).isTrue();
        final int rowsSize = rows.intSize();
        // noinspection rawtypes
        final WritableChunk[] chunks = Arrays.stream(includedColumns)
                .map(cd -> maybeConvertToPrimitiveChunkType(cd.getDataType()))
                .map(ct -> ct.makeWritableChunk(rowsSize))
                .toArray(WritableChunk[]::new);

        // noinspection unchecked
        final long expandedSize =
                hierarchicalTable.snapshot(snapshotState, keyTable, keyTableActionColumn, columns, rows, chunks);
        final int snapshotSize = chunks.length == 0 ? 0 : chunks[0].size();
        final long expectedSnapshotSize = rows.isEmpty()
                ? 0
                : Math.min(rows.lastRowKey() + 1, expandedSize) - rows.firstRowKey();
        assertThat(snapshotSize).isEqualTo(expectedSnapshotSize);

        final LinkedHashMap<String, ColumnSource<?>> sources = new LinkedHashMap<>(includedColumns.length);
        for (int ci = 0; ci < includedColumns.length; ++ci) {
            final ColumnDefinition<?> columnDefinition = includedColumns[ci];
            // noinspection unchecked
            final WritableChunk<? extends Values> chunk = chunks[ci];
            final ChunkColumnSource<?> chunkColumnSource = ChunkColumnSource.make(
                    chunk.getChunkType(), columnDefinition.getDataType(), columnDefinition.getComponentType());
            chunkColumnSource.addChunk(chunk);
            final ColumnSource<?> source;
            if (columnDefinition.getDataType() == Boolean.class && chunkColumnSource.getType() == byte.class) {
                // noinspection unchecked
                source = byteToBooleanSource((ColumnSource<Byte>) chunkColumnSource);
            } else if (columnDefinition.getDataType() == Instant.class && chunkColumnSource.getType() == long.class) {
                // noinspection unchecked
                source = longToInstantSource((ColumnSource<Long>) chunkColumnSource);
            } else {
                source = chunkColumnSource;
            }
            sources.put(columnDefinition.getName(), source);
        }

        // noinspection resource
        return new QueryTable(
                TableDefinition.of(includedColumns),
                RowSetFactory.flat(snapshotSize).toTracking(),
                sources);
    }

    static void freeSnapshotTableChunks(@NotNull final Table snapshotTable) {
        snapshotTable.getColumnSources().forEach(cs -> {
            if (cs instanceof ByteAsBooleanColumnSource) {
                ((ChunkColumnSource<?>) cs.reinterpret(byte.class)).clear();
            } else if (cs instanceof LongAsInstantColumnSource) {
                ((ChunkColumnSource<?>) cs.reinterpret(long.class)).clear();
            } else {
                ((ChunkColumnSource<?>) cs).clear();
            }
        });
    }
}
