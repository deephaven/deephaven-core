//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.indexer;

import com.google.common.collect.Sets;
import io.deephaven.base.verify.Require;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.table.BasicDataIndex;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.DataIndexTransformer;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.dataindex.AbstractDataIndex;
import io.deephaven.engine.table.impl.dataindex.TableBackedDataIndex;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.testutil.ColumnInfo;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.SetGenerator;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.testutil.EvalNugget;
import io.deephaven.engine.util.TableTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.mutable.MutableInt;

import org.apache.commons.lang3.mutable.MutableObject;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import static io.deephaven.engine.testutil.GenerateTableUpdates.generateTableUpdates;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class TestDataIndexer extends RefreshingTableTestCase {

    @Override
    public void setUp() throws Exception {
        super.setUp();
    }

    private static List<List<String>> powerSet(Set<String> originalSet) {
        final List<List<String>> setList = new ArrayList<>();
        final Set<Set<String>> powerSet = Sets.powerSet(originalSet);
        for (final Set<String> set : powerSet) {
            if (set.isEmpty()) {
                continue;
            }
            setList.add(new ArrayList<>(set));
        }
        return setList;
    }

    /**
     * Add a {@link TableBackedDataIndex} to {@code source}'s DataIndexer without creating its table, as
     * {@link DataIndexer#getOrCreateDataIndex(Table, String...)} would.
     */
    private static DataIndex addIndexWithoutTable(final QueryTable source, final String... keyColumnNames) {
        final DataIndex dataIndex = new TableBackedDataIndex(source, keyColumnNames);
        DataIndexer.of(source.getRowSet()).addDataIndex(dataIndex);
        assertFalse(dataIndex.tableIsCached());
        return dataIndex;
    }

    /**
     * Looking up a refreshing data index whose table has not been created does not create it, but getting it with
     * getOrCreateDataIndex does.
     */
    @Test
    public void testLookupDoesNotCreateIndexTable() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(), intCol("Key", 0, 1, 0, 1));
        final DataIndex added = addIndexWithoutTable(source, "Key");

        assertTrue(DataIndexer.hasDataIndex(source, "Key"));
        assertSame(added, DataIndexer.getDataIndex(source, "Key"));
        assertFalse(added.tableIsCached());

        assertSame(added, DataIndexer.getOrCreateDataIndex(source, "Key"));
        assertTrue(added.tableIsCached());
        assertEquals(2, added.table().size());
    }

    /**
     * getOrCreateDataIndex creates the table of the index it creates, and the index keeps that table up to date.
     */
    @Test
    public void testGetOrCreateCreatesIndexTable() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(), intCol("Key", 0, 1, 0, 1));
        final DataIndex created = DataIndexer.getOrCreateDataIndex(source, "Key");
        assertTrue(created.tableIsCached());
        final Table indexTable = created.table();
        assertEquals(2, indexTable.size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(4), intCol("Key", 2));
            source.notifyListeners(i(4), i(), i());
        });
        assertSame(indexTable, created.table());
        assertEquals(3, indexTable.size());

        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final DataIndex staticIndex = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        assertTrue(staticIndex.tableIsCached());
        assertEquals(2, staticIndex.table().size());
    }

    /**
     * An index from getOrCreateDataIndex is held for the source until the index is released, whether or not the caller
     * keeps a reference to it; once released, the index can be collected.
     */
    @Test
    public void testGetOrCreateRetainsIndexWhileLive() throws InterruptedException {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(), intCol("Key", 0, 1, 0, 1));
        final LivenessScope indexScope = new LivenessScope();
        final WeakReference<DataIndex> indexReference = createIndexInScope(source, indexScope);

        collectGarbageUntil(() -> indexReference.get() == null);
        assertNotNull(indexReference.get());
        assertTrue(DataIndexer.hasDataIndex(source, "Key"));

        indexScope.release();
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));
        collectGarbageUntil(() -> indexReference.get() == null);
        assertNull(indexReference.get());
    }

    /**
     * Releasing a refreshing index from getOrCreateDataIndex destroys it. A destroyed index holds no table and cannot
     * create one, and getOrCreateDataIndex then creates a new index.
     */
    @Test
    public void testReleasedIndexHoldsNoTable() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(), intCol("Key", 0, 1, 0, 1));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex released;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            released = DataIndexer.getOrCreateDataIndex(source, "Key");
        }
        assertTrue(released.tableIsCached());

        indexScope.release();
        assertFalse(released.tableIsCached());
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));
        assertThrows(IllegalStateException.class, released::table);

        final DataIndex replacement = DataIndexer.getOrCreateDataIndex(source, "Key");
        assertNotSame(released, replacement);
        assertEquals(2, replacement.table().size());
    }

    /**
     * Operations that use a static index do not manage it, so releasing the scope that created a static index leaves it
     * usable, both directly and by a whereIn that used it while the scope was live.
     */
    @Test
    public void testReleasedStaticIndexRemainsUsable() {
        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol("Key", 1));
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex released;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            released = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        }
        final Table result = staticSource.whereIn(setTable, "Key");
        assertEquals(1, result.size());

        indexScope.release();
        assertTrue(released.tableIsCached());
        assertSame(released, DataIndexer.getDataIndex(staticSource, "Key"));
        assertEquals(2, released.table().size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(1), intCol("Key", 0));
            setTable.notifyListeners(i(1), i(), i());
        });
        assertEquals(3, result.size());
    }

    /**
     * A static index from getOrCreateDataIndex is held for the source for as long as the source is reachable, after the
     * scope that created the index is released and with no other reference to it.
     */
    @Test
    public void testStaticIndexRetainedAfterRelease() throws InterruptedException {
        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final LivenessScope indexScope = new LivenessScope();
        final WeakReference<DataIndex> indexReference = createIndexInScope(staticSource, indexScope);

        indexScope.release();
        collectGarbageUntil(() -> indexReference.get() == null);
        final DataIndex retained = indexReference.get();
        assertNotNull(retained);
        assertTrue(retained.tableIsCached());
        assertSame(retained, DataIndexer.getDataIndex(staticSource, "Key"));
        assertEquals(2, retained.table().size());
    }

    /**
     * A removed static index is no longer found, and a whereIn that used it, and a reference to it, can still use it.
     * getOrCreateDataIndex then creates a new index.
     */
    @Test
    public void testRemovedStaticIndexRemainsUsable() {
        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final QueryTable setTable = TstUtils.testRefreshingTable(i(0).toTracking(), intCol("Key", 1));
        final DataIndex removed = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        final Table result = staticSource.whereIn(setTable, "Key");
        assertEquals(1, result.size());

        assertTrue(DataIndexer.removeDataIndex(staticSource, "Key"));
        assertFalse(DataIndexer.hasDataIndex(staticSource, "Key"));
        assertFalse(DataIndexer.removeDataIndex(staticSource, "Key"));
        assertEquals(2, removed.table().size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(setTable, i(1), intCol("Key", 0));
            setTable.notifyListeners(i(1), i(), i());
        });
        assertEquals(3, result.size());

        final DataIndex replacement = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        assertNotSame(removed, replacement);
        assertSame(replacement, DataIndexer.getDataIndex(staticSource, "Key"));
    }

    /**
     * The source's DataIndexer no longer holds a removed static index, so it is reclaimed once nothing else references
     * it.
     */
    @Test
    public void testRemovedStaticIndexIsReclaimed() throws InterruptedException {
        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final LivenessScope indexScope = new LivenessScope();
        final WeakReference<DataIndex> indexReference = createIndexInScope(staticSource, indexScope);
        indexScope.release();

        assertTrue(DataIndexer.removeDataIndex(staticSource, "Key"));
        collectGarbageUntil(() -> indexReference.get() == null);
        assertNull(indexReference.get());
    }

    /**
     * A static index of a derived table that shares its parent's row set, and so its parent's DataIndexer, is reclaimed
     * once the derived table is, and leaves nothing in the parent's DataIndexer.
     */
    @Test
    public void testDerivedStaticIndexIsReclaimed() throws InterruptedException {
        final QueryTable parent = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final WeakReference<DataIndex> indexReference = createDerivedIndex(parent, "X");
        collectGarbageUntil(() -> indexReference.get() == null);
        assertNull(indexReference.get());
        collectGarbageUntil(() -> DataIndexer.of(parent.getRowSet()).dataIndexes(false).isEmpty());
        assertTrue(DataIndexer.of(parent.getRowSet()).dataIndexes(false).isEmpty());
    }

    /**
     * A static index retained for two derived tables that share their parent's row set remains held while either is
     * reachable, and is reclaimed once neither is, even though the parent, and so the DataIndexer, remains reachable.
     */
    @Test
    public void testStaticIndexHeldWhileAnyTableReachable() throws InterruptedException {
        final QueryTable parent = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final List<Table> derivedTables = new ArrayList<>();
        final WeakReference<DataIndex> indexReference = createIndexForDerivedTables(parent, derivedTables);

        final WeakReference<Table> firstReference = new WeakReference<>(derivedTables.remove(0));
        collectGarbageUntil(() -> firstReference.get() == null && indexReference.get() == null);
        assertNull(firstReference.get());
        assertNotNull(indexReference.get());
        assertSame(indexReference.get(), DataIndexer.getDataIndex(parent, "Key"));

        final WeakReference<Table> secondReference = new WeakReference<>(derivedTables.remove(0));
        collectGarbageUntil(() -> secondReference.get() == null && indexReference.get() == null);
        assertNull(secondReference.get());
        assertNull(indexReference.get());
        collectGarbageUntil(() -> DataIndexer.of(parent.getRowSet()).dataIndexes(false).isEmpty());
        assertTrue(DataIndexer.of(parent.getRowSet()).dataIndexes(false).isEmpty());
    }

    /**
     * Creates, in a scope that is released before returning, two derived tables of {@code parent} that share its row
     * set, adds them to {@code derivedTables}, and retains an index on {@code Key} for both.
     */
    private static WeakReference<DataIndex> createIndexForDerivedTables(
            final QueryTable parent,
            final List<Table> derivedTables) {
        final LivenessScope derivedScope = new LivenessScope();
        final WeakReference<DataIndex> indexReference;
        try (final SafeCloseable ignored = LivenessScopeStack.open(derivedScope, false)) {
            final Table first = parent.update("X = Key * 2");
            final Table second = parent.update("Y = Key * 3");
            assertSame(parent.getRowSet(), first.getRowSet());
            assertSame(parent.getRowSet(), second.getRowSet());
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(first, "Key");
            assertSame(dataIndex, DataIndexer.getOrCreateDataIndex(second, "Key"));
            derivedTables.add(first);
            derivedTables.add(second);
            indexReference = new WeakReference<>(dataIndex);
        }
        derivedScope.release();
        return indexReference;
    }

    /**
     * A static index whose key column sources reference the indexed table, as a merged table's do, does not keep that
     * table reachable.
     */
    @Test
    public void testStaticIndexOfMergedTableIsReclaimed() throws InterruptedException {
        final List<WeakReference<?>> references = createMergedIndex();
        collectGarbageUntil(() -> references.stream().allMatch(reference -> reference.get() == null));
        for (final WeakReference<?> reference : references) {
            assertNull(reference.get());
        }
    }

    /**
     * A merged table, whose key column sources reference it, is collected along with its static index while a table
     * that shares its row set, and so its DataIndexer, but none of its column sources stays reachable.
     */
    @Test
    public void testStaticIndexOfMergedTableIsReclaimedWhileRowSetShared() throws InterruptedException {
        final List<Table> sharingTables = new ArrayList<>();
        final List<WeakReference<?>> references = createMergedIndexSharingRowSet(sharingTables);
        collectGarbageUntil(() -> references.stream().allMatch(reference -> reference.get() == null));
        for (final WeakReference<?> reference : references) {
            assertNull(reference.get());
        }
        final QueryTable sharingTable = (QueryTable) sharingTables.get(0);
        assertEquals(4, sharingTable.size());
        assertTrue(DataIndexer.of(sharingTable.getRowSet()).dataIndexes(false).isEmpty());
    }

    /**
     * Creates, in a scope that is released before returning, a merged table, an index of it on {@code Key}, and a table
     * that shares the merged table's row set but none of its columns.
     *
     * @param sharingTables The list to which to add the table that shares the merged table's row set
     * @return Weak references to the merged table and the index
     */
    private static List<WeakReference<?>> createMergedIndexSharingRowSet(final List<Table> sharingTables) {
        final LivenessScope mergedScope = new LivenessScope();
        final List<WeakReference<?>> references;
        try (final SafeCloseable ignored = LivenessScopeStack.open(mergedScope, false)) {
            final QueryTable merged = (QueryTable) TableTools.merge(
                    TstUtils.testTable(i(0, 1).toTracking(), intCol("Key", 0, 1)),
                    TstUtils.testTable(i(0, 1).toTracking(), intCol("Key", 1, 2)));
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(merged, "Key");
            assertTrue(dataIndex.tableIsCached());
            final QueryTable sharingTable = (QueryTable) merged.dropColumns("Key");
            assertSame(merged.getRowSet(), sharingTable.getRowSet());
            sharingTables.add(sharingTable);
            references = List.of(new WeakReference<>(merged), new WeakReference<>(dataIndex));
        }
        mergedScope.release();
        return references;
    }

    /**
     * Creates, in a scope that is released before returning, a merged table and an index of it on {@code Key}.
     *
     * @return Weak references to the merged table and the index
     */
    private static List<WeakReference<?>> createMergedIndex() {
        final LivenessScope mergedScope = new LivenessScope();
        final List<WeakReference<?>> references;
        try (final SafeCloseable ignored = LivenessScopeStack.open(mergedScope, false)) {
            final Table merged = TableTools.merge(
                    TstUtils.testTable(i(0, 1).toTracking(), intCol("Key", 0, 1)),
                    TstUtils.testTable(i(0, 1).toTracking(), intCol("Key", 1, 2)));
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(merged, "Key");
            assertTrue(dataIndex.tableIsCached());
            references = List.of(new WeakReference<>(merged), new WeakReference<>(dataIndex));
        }
        mergedScope.release();
        return references;
    }

    /**
     * Removing a static index for one of two tables that share a row set, and for which it was retained, leaves it held
     * for the other, and both still find it. Removing it for a table for which it was not retained has no effect while
     * it is held for another table. Removing it for the last table removes it for all of them.
     */
    @Test
    public void testRemoveIsPerTable() {
        final QueryTable parent = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(parent, "Key");
        final Table derived = parent.update("X = Key * 2");
        assertSame(dataIndex, DataIndexer.getOrCreateDataIndex(derived, "Key"));
        final Table other = parent.update("Y = Key * 3");

        assertTrue(DataIndexer.removeDataIndex(derived, "Key"));
        assertSame(dataIndex, DataIndexer.getDataIndex(parent, "Key"));
        assertSame(dataIndex, DataIndexer.getDataIndex(derived, "Key"));
        assertFalse(DataIndexer.removeDataIndex(derived, "Key"));
        assertFalse(DataIndexer.removeDataIndex(other, "Key"));
        assertSame(dataIndex, DataIndexer.getDataIndex(parent, "Key"));

        assertTrue(DataIndexer.removeDataIndex(parent, "Key"));
        assertFalse(DataIndexer.hasDataIndex(parent, "Key"));
        assertFalse(DataIndexer.hasDataIndex(derived, "Key"));
        assertFalse(DataIndexer.hasDataIndex(other, "Key"));
    }

    /**
     * A static index retained for two tables that share a row set survives GC after it is removed for one of them, and
     * is collected once it is removed for the other, while both tables remain reachable.
     */
    @Test
    public void testRemoveForEachTableReleasesStaticIndex() throws InterruptedException {
        final QueryTable parent = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final Table derived = parent.update("X = Key * 2");
        final WeakReference<DataIndex> dataIndex = createIndexForTables(parent, derived);

        assertTrue(DataIndexer.removeDataIndex(parent, "Key"));
        collectGarbageUntil(() -> dataIndex.get() == null);
        assertNotNull(dataIndex.get());
        assertTrue(DataIndexer.hasDataIndex(parent, "Key"));

        assertTrue(DataIndexer.removeDataIndex(derived, "Key"));
        collectGarbageUntil(() -> dataIndex.get() == null);
        assertNull(dataIndex.get());
        assertFalse(DataIndexer.hasDataIndex(derived, "Key"));
        Reference.reachabilityFence(parent);
        Reference.reachabilityFence(derived);
    }

    /**
     * Creates, in a scope that is released before returning, an index on {@code Key} retained for each of
     * {@code tables}.
     *
     * @return A weak reference to the index
     */
    private static WeakReference<DataIndex> createIndexForTables(final Table... tables) {
        final LivenessScope indexScope = new LivenessScope();
        final WeakReference<DataIndex> result;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(tables[0], "Key");
            for (final Table table : tables) {
                assertSame(dataIndex, DataIndexer.getOrCreateDataIndex(table, "Key"));
            }
            result = new WeakReference<>(dataIndex);
        }
        indexScope.release();
        return result;
    }

    /**
     * Removing a refreshing index for one of two tables that share a row set leaves it in the DataIndexer, live and
     * updating; removing it for the other removes it from the DataIndexer without destroying it.
     */
    @Test
    public void testRemoveRefreshingIndexIsPerTable() {
        final QueryTable parent = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(parent, "Key");
        final Table derived = parent.update("X = Key * 2");
        assertSame(dataIndex, DataIndexer.getOrCreateDataIndex(derived, "Key"));

        assertTrue(DataIndexer.removeDataIndex(parent, "Key"));
        assertSame(dataIndex, DataIndexer.getDataIndex(derived, "Key"));
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(parent, i(3), intCol("Key", 2));
            parent.notifyListeners(i(3), i(), i());
        });
        assertEquals(3, dataIndex.table().size());

        assertTrue(DataIndexer.removeDataIndex(derived, "Key"));
        assertFalse(DataIndexer.hasDataIndex(parent, "Key"));
        assertFalse(DataIndexer.hasDataIndex(derived, "Key"));
        assertTrue(((AbstractDataIndex) dataIndex).isValid());
        assertEquals(3, dataIndex.table().size());
    }

    /**
     * Creates, in a scope that is released before returning, a derived table of {@code parent} that shares its row set,
     * and an index of the derived table on {@code keyColumn}.
     */
    private static WeakReference<DataIndex> createDerivedIndex(final QueryTable parent, final String keyColumn) {
        final LivenessScope derivedScope = new LivenessScope();
        final WeakReference<DataIndex> indexReference;
        try (final SafeCloseable ignored = LivenessScopeStack.open(derivedScope, false)) {
            final Table derived = parent.update("X = Key * 2");
            assertSame(parent.getRowSet(), derived.getRowSet());
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(derived, keyColumn);
            assertTrue(dataIndex.tableIsCached());
            indexReference = new WeakReference<>(dataIndex);
        }
        derivedScope.release();
        return indexReference;
    }

    /**
     * A removed refreshing index is no longer found, but remains live and up to date while its scope is.
     */
    @Test
    public void testRemovedRefreshingIndexRemainsLive() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final DataIndex removed = DataIndexer.getOrCreateDataIndex(source, "Key");

        assertTrue(DataIndexer.removeDataIndex(source, "Key"));
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(3), intCol("Key", 2));
            source.notifyListeners(i(3), i(), i());
        });
        assertTrue(removed.tableIsCached());
        assertEquals(3, removed.table().size());
        assertNotSame(removed, DataIndexer.getOrCreateDataIndex(source, "Key"));
    }

    /**
     * A lookup obtained before a refreshing index is released keeps working afterward, whether or not its lookup
     * columns are in the index's order.
     */
    @Test
    public void testLookupOutlivesReleasedIndex() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(),
                intCol("A", 0, 1, 0), intCol("B", 10, 11, 12));
        final ColumnSource<?> aSource = source.getColumnSource("A");
        final ColumnSource<?> bSource = source.getColumnSource("B");
        final LivenessScope indexScope = new LivenessScope();
        final DataIndex.RowKeyLookup sameOrder;
        final DataIndex.RowKeyLookup reordered;
        try (final SafeCloseable ignored = LivenessScopeStack.open(indexScope, false)) {
            final DataIndex dataIndex = DataIndexer.getOrCreateDataIndex(source, "A", "B");
            sameOrder = dataIndex.rowKeyLookup(new ColumnSource<?>[] {aSource, bSource});
            reordered = dataIndex.rowKeyLookup(new ColumnSource<?>[] {bSource, aSource});
        }
        final long expected = sameOrder.apply(new Object[] {1, 11}, false);
        assertNotEquals(RowSequence.NULL_ROW_KEY, expected);

        indexScope.release();
        assertEquals(expected, sameOrder.apply(new Object[] {1, 11}, false));
        assertEquals(expected, reordered.apply(new Object[] {11, 1}, false));
        assertEquals(sameOrder.lastStateChangeStep(), reordered.lastStateChangeStep());
    }

    /**
     * Releasing the scope that created a static index does not destroy it, so the index that the table holds can be
     * managed again when it is returned.
     */
    @Test
    public void testStaticIndexCanBeManagedAfterItsCreatingScopeIsReleased() {
        final QueryTable staticSource = TstUtils.testTable(i(0, 1, 2).toTracking(), intCol("Key", 0, 1, 0));
        final LivenessScope createScope = new LivenessScope();
        final DataIndex created;
        try (final SafeCloseable ignored = LivenessScopeStack.open(createScope, false)) {
            created = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        }
        createScope.release();

        final DataIndex returned = DataIndexer.getOrCreateDataIndex(staticSource, "Key");
        assertSame(created, returned);
        final LivenessScope useScope = new LivenessScope();
        useScope.manage(returned);
        useScope.release();
        assertSame(returned, DataIndexer.getDataIndex(staticSource, "Key"));
        assertEquals(2, returned.table().size());
    }

    /**
     * A transform of a refreshing index keeps its parent live until the transform's table is built, so the table can be
     * built after the scope that created the parent is released. Once built, the transformed table keeps updating
     * without the parent index.
     */
    @Test
    public void testTransformOutlivesReleasedParent() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(), intCol("Key", 3, 1, 3));
        final LivenessScope parentScope = new LivenessScope();
        final TableBackedDataIndex parent;
        try (final SafeCloseable ignored = LivenessScopeStack.open(parentScope, false)) {
            parent = (TableBackedDataIndex) DataIndexer.getOrCreateDataIndex(source, "Key");
        }
        final LivenessScope transformScope = new LivenessScope();
        final BasicDataIndex transformed;
        try (final SafeCloseable ignored = LivenessScopeStack.open(transformScope, false)) {
            transformed = parent.transform(DataIndexTransformer.builder().sortByFirstRowKey(true).build());
        }

        parentScope.release();
        assertTrue(parent.isValid());
        assertFalse(transformed.tableIsCached());
        final Table transformedTable = transformed.table();
        assertEquals(2, transformedTable.size());
        assertFalse(parent.isValid());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(3), intCol("Key", 2));
            source.notifyListeners(i(3), i(), i());
        });
        assertEquals(3, transformedTable.size());
        transformScope.release();
    }

    /**
     * A transform that never builds its table releases a refreshing parent index when the transform itself is released.
     */
    @Test
    public void testUnbuiltTransformReleasesParent() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(), intCol("Key", 3, 1, 3));
        final LivenessScope parentScope = new LivenessScope();
        final TableBackedDataIndex parent;
        try (final SafeCloseable ignored = LivenessScopeStack.open(parentScope, false)) {
            parent = (TableBackedDataIndex) DataIndexer.getOrCreateDataIndex(source, "Key");
        }
        final LivenessScope transformScope = new LivenessScope();
        try (final SafeCloseable ignored = LivenessScopeStack.open(transformScope, false)) {
            parent.transform(DataIndexTransformer.builder().sortByFirstRowKey(true).build());
        }

        parentScope.release();
        assertTrue(parent.isValid());
        transformScope.release();
        assertFalse(parent.isValid());
    }

    /**
     * Once a transform has built its table, it no longer references its parent index, which can then be collected.
     */
    @Test
    public void testBuiltTransformDropsParent() throws InterruptedException {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2).toTracking(), intCol("Key", 3, 1, 3));
        final LivenessScope transformScope = new LivenessScope();
        final MutableObject<BasicDataIndex> transformed = new MutableObject<>();
        final WeakReference<DataIndex> parentRef = createTransformInScope(source, transformScope, transformed);

        assertEquals(2, transformed.getValue().table().size());
        collectGarbageUntil(() -> parentRef.get() == null);
        assertNull(parentRef.get());
        transformScope.release();
    }

    /**
     * Creates an index of {@code source} in a scope that is released before returning, and a transform of it in
     * {@code transformScope}.
     */
    private static WeakReference<DataIndex> createTransformInScope(
            final QueryTable source,
            final LivenessScope transformScope,
            final MutableObject<BasicDataIndex> transformed) {
        final LivenessScope parentScope = new LivenessScope();
        final DataIndex parent;
        try (final SafeCloseable ignored = LivenessScopeStack.open(parentScope, false)) {
            parent = DataIndexer.getOrCreateDataIndex(source, "Key");
        }
        try (final SafeCloseable ignored = LivenessScopeStack.open(transformScope, false)) {
            transformed.setValue(parent.transform(DataIndexTransformer.builder().sortByFirstRowKey(true).build()));
        }
        parentScope.release();
        return new WeakReference<>(parent);
    }

    private static WeakReference<DataIndex> createIndexInScope(final QueryTable source, final LivenessScope scope) {
        try (final SafeCloseable ignored = LivenessScopeStack.open(scope, false)) {
            return new WeakReference<>(DataIndexer.getOrCreateDataIndex(source, "Key"));
        }
    }

    private static void collectGarbageUntil(final BooleanSupplier done) throws InterruptedException {
        for (int ii = 0; ii < 20 && !done.getAsBoolean(); ++ii) {
            System.gc();
            Thread.sleep(10);
        }
    }

    /**
     * A listener sorts its refreshing source during an update cycle, after the source has notified. The sort creates
     * the table of the source's data index on the update thread, and that table is satisfied, so the sort uses the
     * index.
     */
    @Test
    public void testSortOnUpdateThreadCreatesSatisfiedIndexTable() {
        final QueryTable source = TstUtils.testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                intCol("Key", 3, 1, 3, 1), intCol("Sentinel", 0, 1, 2, 3));
        final DataIndex dataIndex = addIndexWithoutTable(source, "Key");

        final ExecutionContext executionContext = ExecutionContext.getContext();
        final MutableObject<Table> sorted = new MutableObject<>();
        source.addUpdateListener(new InstrumentedTableUpdateListenerAdapter("sort on update", source, false) {
            @Override
            public void onUpdate(final TableUpdate upstream) {
                try (final SafeCloseable ignored = executionContext.open()) {
                    sorted.setValue(source.sort("Key"));
                }
            }
        });
        final ControlledUpdateGraph updateGraph = executionContext.getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(source, i(4), intCol("Key", 2), intCol("Sentinel", 4));
            source.notifyListeners(i(4), i(), i());
        });

        assertTrue(dataIndex.tableIsCached());
        TstUtils.assertTableEquals(
                TableTools.newTable(intCol("Key", 1, 1, 2, 3, 3), intCol("Sentinel", 1, 3, 4, 0, 2)),
                sorted.get());
    }

    /**
     * One thread computes a refreshing data index's table during an update cycle without the update graph lock. Its key
     * column cannot be read in previous space, so the computation needs the shared lock. Another thread, already
     * waiting for the exclusive lock when that happens, holds it once the cycle completes, then looks up the index and
     * uses its table. Both complete with the same table.
     */
    @Test
    public void testIndexTableComputedWhileExclusiveLockHolderUsesIndex() throws Exception {
        final QueryTable source = new QueryTable(i(0, 1, 2, 3).toTracking(),
                Collections.singletonMap("Key", new PrevRejectingIntSource()));
        source.setRefreshing(true);
        final DataIndex dataIndex = addIndexWithoutTable(source, "Key");

        final ExecutionContext executionContext = ExecutionContext.getContext();
        final ControlledUpdateGraph updateGraph = executionContext.getUpdateGraph().cast();
        final CompletableFuture<Table> exclusiveResult = new CompletableFuture<>();
        final Thread exclusiveThread = new Thread(() -> {
            try (final SafeCloseable ignored = executionContext.open()) {
                exclusiveResult.complete(updateGraph.exclusiveLock().computeLocked(
                        () -> DataIndexer.getDataIndex(source, "Key").table()));
            } catch (final Throwable failure) {
                exclusiveResult.completeExceptionally(failure);
            }
        }, "exclusive-index-user");
        final CompletableFuture<Table> lockFreeResult = new CompletableFuture<>();
        final Thread lockFreeThread = new Thread(() -> {
            try (final SafeCloseable ignored = executionContext.open()) {
                lockFreeResult.complete(dataIndex.table());
            } catch (final Throwable failure) {
                lockFreeResult.completeExceptionally(failure);
            }
        }, "lock-free-index-builder");
        exclusiveThread.setDaemon(true);
        lockFreeThread.setDaemon(true);

        updateGraph.startCycleForUnitTests(false);
        try {
            exclusiveThread.start();
            awaitWaitingForUpdateGraphLock(exclusiveThread, exclusiveResult);
            lockFreeThread.start();
            awaitWaitingForUpdateGraphLock(lockFreeThread, lockFreeResult);
        } finally {
            updateGraph.markSourcesRefreshedForUnitTests();
            updateGraph.completeCycleForUnitTests();
        }

        final Table exclusiveTable = exclusiveResult.get(30, TimeUnit.SECONDS);
        final Table lockFreeTable = lockFreeResult.get(30, TimeUnit.SECONDS);
        assertSame(exclusiveTable, lockFreeTable);
        assertEquals(2, exclusiveTable.size());
    }

    /**
     * One thread gets an existing refreshing index with getOrCreateDataIndex, and computes its table during an update
     * cycle, which needs the shared lock. While it waits, the index is removed. Once the cycle completes, the index is
     * installed again and held for the table, rather than returned neither cached nor held.
     */
    @Test
    public void testIndexRemovedWhileGetOrCreateBuildsItsTableIsInstalledAgain() throws Exception {
        final QueryTable source = new QueryTable(i(0, 1, 2, 3).toTracking(),
                Collections.singletonMap("Key", new PrevRejectingIntSource()));
        source.setRefreshing(true);
        final DataIndex dataIndex = addIndexWithoutTable(source, "Key");

        final ExecutionContext executionContext = ExecutionContext.getContext();
        final ControlledUpdateGraph updateGraph = executionContext.getUpdateGraph().cast();
        final CompletableFuture<DataIndex> result = new CompletableFuture<>();
        final Thread getOrCreateThread = new Thread(() -> {
            try (final SafeCloseable ignored = executionContext.open()) {
                result.complete(DataIndexer.getOrCreateDataIndex(source, "Key"));
            } catch (final Throwable failure) {
                result.completeExceptionally(failure);
            }
        }, "get-or-create-index");
        getOrCreateThread.setDaemon(true);

        updateGraph.startCycleForUnitTests(false);
        try {
            getOrCreateThread.start();
            awaitWaitingForUpdateGraphLock(getOrCreateThread, result);
            assertTrue(DataIndexer.removeDataIndex(source, "Key"));
            assertFalse(DataIndexer.hasDataIndex(source, "Key"));
        } finally {
            updateGraph.markSourcesRefreshedForUnitTests();
            updateGraph.completeCycleForUnitTests();
        }

        assertSame(dataIndex, result.get(30, TimeUnit.SECONDS));
        assertSame(dataIndex, DataIndexer.getDataIndex(source, "Key"));
        assertTrue(dataIndex.tableIsCached());
        // Held for the table: removing it for the table now removes it.
        assertTrue(DataIndexer.removeDataIndex(source, "Key"));
        assertFalse(DataIndexer.hasDataIndex(source, "Key"));
    }

    /**
     * An int column, {@code rowKey % 2}, that rejects snapshots reading its previous values.
     */
    private static class PrevRejectingIntSource extends AbstractColumnSource<Integer>
            implements MutableColumnSourceGetDefaults.ForInt {

        private PrevRejectingIntSource() {
            super(int.class);
        }

        @Override
        public int getInt(final long rowKey) {
            return (int) (rowKey % 2);
        }

        @Override
        public int getPrevInt(final long rowKey) {
            throw new ConstructSnapshot.NoSnapshotAllowedException();
        }
    }

    /**
     * Wait until {@code thread} is parked waiting for the update graph lock. If {@code thread} completes first, its
     * result or failure is reported instead.
     */
    private static void awaitWaitingForUpdateGraphLock(
            final Thread thread,
            final CompletableFuture<?> result) throws Exception {
        final ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
        final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            if (result.isDone()) {
                throw new AssertionError(thread.getName() + " completed without waiting for the update graph lock: "
                        + result.get());
            }
            final ThreadInfo threadInfo = threadMXBean.getThreadInfo(thread.getId());
            if (threadInfo != null && threadInfo.getLockInfo() != null
                    && threadInfo.getLockInfo().getClassName().startsWith(ReentrantReadWriteLock.class.getName())) {
                return;
            }
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError(thread.getName() + " is not waiting for the update graph lock: " + threadInfo);
            }
            Thread.sleep(10);
        }
    }

    @Test
    public void testIndex() {
        testIndex(false, new Random(0), new MutableInt(50));
    }

    @Test
    public void testIndexWithImmutableColumns() {
        testIndex(true, new Random(0), new MutableInt(50));
    }

    private void testIndex(final boolean immutableColumns, final Random random, final MutableInt numSteps) {
        int size = 100;

        ColumnInfo<?, ?>[] columnInfo = new ColumnInfo[3];
        if (immutableColumns) {
            columnInfo[0] = new ColumnInfo<>(new SetGenerator<>("a", "b", "c", "d", "e", "f"), "Sym",
                    ColumnInfo.ColAttributes.Immutable);
            columnInfo[1] = new ColumnInfo<>(new IntGenerator(10, 100), "intCol",
                    ColumnInfo.ColAttributes.Immutable);
        } else {
            columnInfo[0] = new ColumnInfo<>(new SetGenerator<>("a", "b", "c", "d", "e", "f"), "Sym");
            columnInfo[1] = new ColumnInfo<>(new IntGenerator(10, 100), "intCol");
        }
        columnInfo[2] = new ColumnInfo<>(new SetGenerator<>(10.1, 20.1, 30.1), "doubleCol");

        final QueryTable queryTable = TstUtils.getTable(size, random, columnInfo);
        queryTable.setRefreshing(true);

        // Create indexes for every column combination; they will be retained by our parent class's LivenessScope
        for (final List<String> set : powerSet(queryTable.getColumnSourceMap().keySet())) {
            System.out.println("Creating index for " + set);
            DataIndexer.getOrCreateDataIndex(queryTable, set.toArray(String[]::new));
        }

        addIndexValidator(queryTable, "queryTable");

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.head(0))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.head(1))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.update("intCol2 = intCol + 1"))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.update("intCol2 = intCol + 1").select())),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.view("Sym", "intCol2 = intCol + 1"))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.avgBy("Sym").sort("Sym"))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.groupBy("Sym", "intCol")
                                .sort("Sym", "intCol")
                                .view("doubleCol=max(doubleCol)"))),
                EvalNugget.from(() -> ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                        () -> queryTable.avgBy("Sym", "doubleCol")
                                .sort("Sym", "doubleCol")
                                .view("intCol=min(intCol)"))),
        };

        for (int ii = 0; ii < en.length; ++ii) {
            addIndexValidator(en[ii].originalValue, "en[" + ii + "]");
        }

        Table by = ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                () -> queryTable.avgBy("Sym"));
        addIndexValidator(by, "groupBy");
        Table avgBy = ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                () -> queryTable.avgBy("Sym"));
        addIndexValidator(avgBy, "avgBy");
        Table avgBy1 = ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                () -> queryTable.avgBy("Sym", "intCol"));
        addIndexValidator(avgBy1, "avgBy1");

        Table merged = Require.neqNull(ExecutionContext.getContext().getUpdateGraph().exclusiveLock().computeLocked(
                () -> TableTools.merge(queryTable)), "TableTools.merge(queryTable)");
        addIndexValidator(merged, "merged");
        Table updated = ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                .computeLocked(() -> merged.update("HiLo = intCol > 50 ? `Hi` : `Lo`"));
        addIndexValidator(updated, "updated");

        final int maxSteps = numSteps.get(); // 8;

        if (RefreshingTableTestCase.printTableUpdates) {
            System.out.println("Initial QueryTable: ");
            TableTools.showWithRowSet(queryTable);
        }

        for (numSteps.set(0); numSteps.get() < maxSteps; numSteps.increment()) {
            ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().runWithinUnitTestCycle(() -> {
                generateTableUpdates(size, random, queryTable, columnInfo);
            });
            TstUtils.validate("Table", en);
        }
    }

    private void addIndexValidator(final Table originalValue, final String context) {
        final List<List<String>> columnSets = powerSet(originalValue.getColumnSourceMap().keySet());
        // Rely on the parent class's LivenessScope to retain the index
        new IndexValidator(context, originalValue, columnSets);
    }

    @Test
    public void testCombinedGrouping() {
        Random random = new Random(0);
        int size = 100;

        ColumnInfo<?, ?>[] columnInfo = new ColumnInfo[4];
        columnInfo[0] = new ColumnInfo<>(new SetGenerator<>("a", "b", "c", "d", "e", "f"), "Sym",
                ColumnInfo.ColAttributes.Immutable, ColumnInfo.ColAttributes.Indexed);
        columnInfo[1] = new ColumnInfo<>(new SetGenerator<>("q", "r", "s", "t"), "Sym2",
                ColumnInfo.ColAttributes.Immutable, ColumnInfo.ColAttributes.Indexed);
        columnInfo[2] = new ColumnInfo<>(new IntGenerator(10, 100), "intCol",
                ColumnInfo.ColAttributes.Immutable, ColumnInfo.ColAttributes.Indexed);
        columnInfo[3] = new ColumnInfo<>(new SetGenerator<>(10.1, 20.1, 30.1), "doubleCol");

        final QueryTable nonCountingTable = TstUtils.getTable(size, random, columnInfo);

        final QueryTable countingTable = CountingTable.getCountingTable(nonCountingTable);

        final ColumnSource<?> symColumnSource = countingTable.getColumnSource("Sym");
        final ColumnSource<?> sym2ColumnSource = countingTable.getColumnSource("Sym2");
        final ColumnSource<?> intColumnSource = countingTable.getColumnSource("intCol");
        final ColumnSource<?> doubleColumnSource = countingTable.getColumnSource("doubleCol");

        final DataIndexer indexer = DataIndexer.of(countingTable.getRowSet());

        assertTrue(indexer.hasDataIndex(symColumnSource));
        assertTrue(indexer.hasDataIndex(sym2ColumnSource));
        assertTrue(indexer.hasDataIndex(intColumnSource));
        assertFalse(indexer.hasDataIndex(intColumnSource, symColumnSource));
        assertFalse(indexer.hasDataIndex(intColumnSource, symColumnSource, sym2ColumnSource));
        assertFalse(indexer.hasDataIndex(intColumnSource, symColumnSource, doubleColumnSource));

        // Add the multi-column indexes; they will be retained by our parent class's LivenessScope
        DataIndexer.getOrCreateDataIndex(countingTable, "intCol", "Sym");
        DataIndexer.getOrCreateDataIndex(countingTable, "intCol", "Sym", "Sym2");
        DataIndexer.getOrCreateDataIndex(countingTable, "intCol", "Sym", "doubleCol");
        DataIndexer.getOrCreateDataIndex(countingTable, "intCol", "Sym", "Sym2", "doubleCol");

        assertTrue(indexer.hasDataIndex(intColumnSource, symColumnSource));
        assertTrue(indexer.hasDataIndex(intColumnSource, symColumnSource, sym2ColumnSource));
        assertTrue(indexer.hasDataIndex(intColumnSource, symColumnSource, doubleColumnSource));
        assertTrue(indexer.hasDataIndex(intColumnSource, symColumnSource, sym2ColumnSource, doubleColumnSource));

        assertEquals(0, ((CountingTable.MethodCounter) symColumnSource).getMethodCount("get"));

        IndexValidator.validateIndex(countingTable, new String[] {"Sym"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());

        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("getInt"));
        IndexValidator.validateIndex(countingTable, new String[] {"intCol"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());

        assertEquals(0, ((CountingTable.MethodCounter) symColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("getInt"));
        IndexValidator.validateIndex(countingTable, new String[] {"intCol", "Sym"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());

        assertEquals(0, ((CountingTable.MethodCounter) symColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) sym2ColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("getInt"));
        IndexValidator.validateIndex(countingTable, new String[] {"intCol", "Sym", "Sym2"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());

        assertEquals(0, ((CountingTable.MethodCounter) symColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("getInt"));
        assertEquals(0, ((CountingTable.MethodCounter) doubleColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) doubleColumnSource).getMethodCount("getDouble"));
        IndexValidator.validateIndex(countingTable, new String[] {"intCol", "Sym", "doubleCol"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());

        assertEquals(0, ((CountingTable.MethodCounter) symColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) sym2ColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) intColumnSource).getMethodCount("getInt"));
        assertEquals(0, ((CountingTable.MethodCounter) doubleColumnSource).getMethodCount("get"));
        assertEquals(0, ((CountingTable.MethodCounter) doubleColumnSource).getMethodCount("getDouble"));
        IndexValidator.validateIndex(countingTable, new String[] {"intCol", "Sym", "Sym2", "doubleCol"}, false);
        countingTable.getColumnSources().forEach(x -> ((CountingTable.MethodCounter) x).clear());
    }
}
