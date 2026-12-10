//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.indexer;

import io.deephaven.base.reference.HardSimpleReference;
import io.deephaven.base.reference.SimpleReference;
import io.deephaven.base.reference.WeakSimpleReference;
import io.deephaven.base.verify.Require;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.TrackingRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.UncoalescedTable;
import io.deephaven.engine.table.impl.dataindex.AbstractDataIndex;
import io.deephaven.engine.table.impl.dataindex.TableBackedDataIndex;
import io.deephaven.engine.table.impl.util.FieldUtils;
import io.deephaven.engine.updategraph.UpdateGraph;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.ref.WeakReference;
import java.util.*;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Indexer that provides single and multi-column clustering indexes for a table, linked to a {@link TrackingRowSet}.
 * 
 * @apiNote DataIndexers should not be used after the host {@link TrackingRowSet} has been {@link RowSet#close()
 *          closed}.
 */
public class DataIndexer implements TrackingRowSet.Indexer {

    /**
     * DataIndexer lookup method. Use this call when you will query from the returned DataIndexer but not add new ones.
     *
     * @param rowSet The row set to index
     * @return The DataIndexer for {@code rowSet}, or null if none exists
     */
    public static DataIndexer existingOf(@NotNull final TrackingRowSet rowSet) {
        return rowSet.indexer();
    }

    /**
     * DataIndexer factory method. Use this call when you will add indexes to the returned DataIndexer.
     *
     * @param rowSet The row set to index
     * @return The DataIndexer for {@code rowSet}, created by this call if necessary
     */
    public static DataIndexer of(@NotNull final TrackingRowSet rowSet) {
        return rowSet.indexer((final TrackingRowSet indexedRowSet) -> new DataIndexer());
    }

    /**
     * The root of a pseudo-trie of index caches. This is a complicated structure but has the strong benefit of allowing
     * lookup without interfering with garbage collection of indexes or their indexed column sources.
     */
    private final DataIndexCache rootCache = new DataIndexCache();

    /**
     * Cache priority assignments, which allows us to provide an arbitrary total ordering over all indexed column
     * sources. This helps us to ensure that the "path" to any DataIndex is always the same, regardless of the order in
     * which column sources are provided.
     */
    private final Map<ColumnSource<?>, Integer> priorityAssignments = Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * The next priority to assign to a column source. This is incremented each time a new column source is indexed.
     */
    private int nextPriority = 0;

    /**
     * Create a new DataIndexer.
     */
    private DataIndexer() {}

    private List<ColumnSource<?>> pathFor(@NotNull final Collection<ColumnSource<?>> keyColumns) {
        return keyColumns.stream()
                .sorted(Comparator.comparingInt(this::priorityOf))
                .collect(Collectors.toList());
    }

    private int priorityOf(@NotNull final ColumnSource<?> keyColumn) {
        return priorityAssignments.computeIfAbsent(keyColumn, ignoredMissingKeyColumn -> nextPriority++);
    }

    @NotNull
    private static Collection<ColumnSource<?>> getColumnSources(
            @NotNull final Table table,
            @NotNull final Collection<String> keyColumnNames) {
        return keyColumnNames.stream()
                .map(table::getColumnSource)
                .collect(Collectors.toList());
    }

    /**
     * Test whether {@code table} has a DataIndexer with a usable {@link DataIndex} for the given key columns. Note that
     * a result from this method is a snapshot of current state, and does not guarantee anything about future calls to
     * {@link #hasDataIndex}, {@link #getDataIndex}, or {@link #getOrCreateDataIndex(Table, String...)}.
     *
     * @param table The {@link Table} to check
     * @param keyColumnNames The key column names to check
     * @return Whether {@code table} has a DataIndexer with a {@link DataIndex} for the given key columns
     */
    public static boolean hasDataIndex(@NotNull final Table table, @NotNull final String... keyColumnNames) {
        return hasDataIndex(table, Arrays.asList(keyColumnNames));
    }

    /**
     * Test whether {@code table} has a DataIndexer with a usable {@link DataIndex} for the given key columns. Note that
     * a result from this method is a snapshot of current state, and does not guarantee anything about future calls to
     * {@link #hasDataIndex}, {@link #getDataIndex}, or {@link #getOrCreateDataIndex(Table, String...)}.
     *
     * @param table The {@link Table} to check
     * @param keyColumnNames The key column names to check
     * @return Whether {@code table} has a DataIndexer with a {@link DataIndex} for the given key columns
     */
    public static boolean hasDataIndex(@NotNull final Table table, @NotNull final Collection<String> keyColumnNames) {
        if (keyColumnNames.isEmpty()) {
            return false;
        }
        final Table tableToUse = table.coalesce();
        final DataIndexer indexer = DataIndexer.existingOf(tableToUse.getRowSet());
        if (indexer == null) {
            return false;
        }
        return indexer.hasDataIndex(getColumnSources(tableToUse, keyColumnNames));
    }

    /**
     * Test whether this DataIndexer has a usable {@link DataIndex} for the given key columns. Note that a result from
     * this method is a snapshot of current state, and does not guarantee anything about future calls to
     * {@link #hasDataIndex}, {@link #getDataIndex}, or {@link #getOrCreateDataIndex(Table, String...)}.
     *
     * @param keyColumns The key columns to check
     * @return Whether this DataIndexer has a {@link DataIndex} for the given key columns
     */
    public boolean hasDataIndex(@NotNull final ColumnSource<?>... keyColumns) {
        return hasDataIndex(Arrays.asList(keyColumns));
    }

    /**
     * Test whether this DataIndexer has a usable {@link DataIndex} for the given key columns. Note that a result from
     * this method is a snapshot of current state, and does not guarantee anything about future calls to
     * {@link #hasDataIndex}, {@link #getDataIndex}, or {@link #getOrCreateDataIndex(Table, String...)}.
     *
     * @param keyColumns The key columns to check
     * @return Whether this DataIndexer has a {@link DataIndex} for the given key columns
     */
    public boolean hasDataIndex(@NotNull final Collection<ColumnSource<?>> keyColumns) {
        if (keyColumns.isEmpty()) {
            return false;
        }
        return rootCache.contains(pathFor(keyColumns));
    }

    /**
     * If {@code table} has a DataIndexer, return a {@link DataIndex} for the given key columns, or {@code null} if no
     * such index exists, if the cached index is invalid, or if the {@link DataIndex#isRefreshing() refreshing} cached
     * index is no longer live.
     *
     * @param table The {@link Table} to check
     * @param keyColumnNames The key columns for which to retrieve a DataIndex
     * @return The {@link DataIndex}, or {@code null} if one does not exist
     */
    @Nullable
    public static DataIndex getDataIndex(@NotNull final Table table, final String... keyColumnNames) {
        return getDataIndex(table, Arrays.asList(keyColumnNames));
    }

    /**
     * If {@code table} has a DataIndexer, return a {@link DataIndex} for the given key columns, or {@code null} if no
     * such index exists, if the cached index is invalid, or if the {@link DataIndex#isRefreshing() refreshing} cached
     * index is no longer live.
     *
     * @param table The {@link Table} to check
     * @param keyColumnNames The key columns for which to retrieve a DataIndex
     * @return The {@link DataIndex}, or {@code null} if one does not exist
     */
    @Nullable
    public static DataIndex getDataIndex(@NotNull final Table table, final Collection<String> keyColumnNames) {
        if (keyColumnNames.isEmpty()) {
            return null;
        }
        final Table tableToUse = table.coalesce();
        final DataIndexer indexer = DataIndexer.existingOf(tableToUse.getRowSet());
        if (indexer == null) {
            return null;
        }
        return indexer.getDataIndex(getColumnSources(tableToUse, keyColumnNames));
    }

    /**
     * Return a {@link DataIndex} for the given key columns, or {@code null} if no such index exists, if the cached
     * index is invalid, or if the {@link DataIndex#isRefreshing() refreshing} cached index is no longer live.
     *
     * @param keyColumns The {@link ColumnSource column sources} for which to retrieve a {@link DataIndex}
     * @return The {@link DataIndex}, or {@code null} if one does not exist
     */
    public DataIndex getDataIndex(@NotNull final ColumnSource<?>... keyColumns) {
        return getDataIndex(Arrays.asList(keyColumns));
    }

    /**
     * Return a {@link DataIndex} for the given key columns, or {@code null} if no such index exists, if the cached
     * index is invalid, or if the {@link DataIndex#isRefreshing() refreshing} cached index is no longer live.
     *
     * @param keyColumns The {@link ColumnSource column sources} for which to retrieve a {@link DataIndex}
     * @return The {@link DataIndex}, or {@code null} if one does not exist
     */
    public DataIndex getDataIndex(@NotNull final Collection<ColumnSource<?>> keyColumns) {
        if (keyColumns.isEmpty()) {
            return null;
        }
        return rootCache.get(pathFor(keyColumns));
    }

    /**
     * Get a list of all the {@link DataIndex DataIndexes} in this DataIndexer that contain the supplied key columns.
     * This will return indexes with key columns that are supersets of the supplied key columns.
     *
     * @param keyColumns The {@link ColumnSource column sources} for which to retrieve {@link DataIndex data indexes}
     * @return All the {@link DataIndex DataIndexes} in this DataIndexer
     */
    @NotNull
    public List<DataIndex> getCompatibleDataIndexes(@NotNull final Collection<ColumnSource<?>> keyColumns) {
        if (keyColumns.isEmpty()) {
            return List.of();
        }

        final List<DataIndex> result = new ArrayList<>();
        rootCache.getAll(result, true);

        return result.stream()
                .filter(di -> di.keyColumnNamesByIndexedColumn().keySet().containsAll(keyColumns))
                .collect(Collectors.toList());
    }

    /**
     * Create a {@link DataIndex} for {@code table} indexing {@code keyColumns}, if no valid, live data index already
     * exists for these inputs.
     * <p>
     * Operations such as {@link Table#where(io.deephaven.api.filter.Filter) where} use a data index only once its
     * {@link DataIndex#table() table} is {@link DataIndex#tableIsCached() cached}. This method creates the returned
     * index's table before returning it, so operations can use the index right away. The exception is an index that its
     * source retains, such as the index of an indexed parquet column: its table is created when an operation first
     * requests it.
     * <p>
     * The caller does not need to hold a reference to the returned index to keep it available to other operations: the
     * index is held for {@code table}, and for every other table for which this method returned it, until
     * {@link #removeDataIndex(Table, Collection) removeDataIndex} stops holding it for that table. A refreshing index
     * and its table are kept up to date until the liveness managers that manage the index release the index; the index
     * then releases its internal {@link DataIndex#table() table}, and other operations no longer use it. To limit how
     * long that is, create the index within a {@link io.deephaven.engine.liveness.LivenessScope LivenessScope}. A
     * static index is held for as long as one of the tables for which it is held is reachable.
     * <p>
     * A DataIndexer belongs to a row set, which some derived tables, such as the results of {@link Table#update update}
     * and {@link Table#view view}, share with their parent. Every table that shares the row set and has the index's key
     * columns finds the index, whether or not it is held for that table, for as long as it is held for any of them.
     *
     * @param table The {@link Table} to index
     * @param keyColumnNames The key column names to include
     * @return The existing or newly created {@link DataIndex}
     * @apiNote This method causes the returned {@link DataIndex} to be managed by the enclosing liveness manager if it
     *          is {@link DataIndex#isRefreshing() refreshing}. Releasing liveness managers never destroys a static
     *          index, which remains usable, and can be managed, for as long as it is reachable.
     */
    public static DataIndex getOrCreateDataIndex(
            @NotNull final Table table,
            @NotNull final String... keyColumnNames) {
        return getOrCreateDataIndex(table, Arrays.asList(keyColumnNames));
    }

    /**
     * Create a {@link DataIndex} for {@code table} indexing {@code keyColumns}, if no valid, live data index already
     * exists for these inputs.
     * <p>
     * Operations such as {@link Table#where(io.deephaven.api.filter.Filter) where} use a data index only once its
     * {@link DataIndex#table() table} is {@link DataIndex#tableIsCached() cached}. This method creates the returned
     * index's table before returning it, so operations can use the index right away. The exception is an index that its
     * source retains, such as the index of an indexed parquet column: its table is created when an operation first
     * requests it.
     * <p>
     * The caller does not need to hold a reference to the returned index to keep it available to other operations: the
     * index is held for {@code table}, and for every other table for which this method returned it, until
     * {@link #removeDataIndex(Table, Collection) removeDataIndex} stops holding it for that table. A refreshing index
     * and its table are kept up to date until the liveness managers that manage the index release the index; the index
     * then releases its internal {@link DataIndex#table() table}, and other operations no longer use it. To limit how
     * long that is, create the index within a {@link io.deephaven.engine.liveness.LivenessScope LivenessScope}. A
     * static index is held for as long as one of the tables for which it is held is reachable.
     * <p>
     * A DataIndexer belongs to a row set, which some derived tables, such as the results of {@link Table#update update}
     * and {@link Table#view view}, share with their parent. Every table that shares the row set and has the index's key
     * columns finds the index, whether or not it is held for that table, for as long as it is held for any of them.
     *
     * @param table The {@link Table} to index
     * @param keyColumnNames The key column names to include
     * @return The existing or newly created {@link DataIndex}
     * @apiNote This method causes the returned {@link DataIndex} to be managed by the enclosing liveness manager if it
     *          is {@link DataIndex#isRefreshing() refreshing}. Releasing liveness managers never destroys a static
     *          index, which remains usable, and can be managed, for as long as it is reachable.
     */
    public static DataIndex getOrCreateDataIndex(
            @NotNull final Table table,
            @NotNull final Collection<String> keyColumnNames) {
        return getOrCreateDataIndex(table, keyColumnNames, true);
    }

    /**
     * Get the {@link DataIndex} for {@code table} indexing {@code keyColumns}, creating it if no valid, live data index
     * already exists for these inputs, for a caller that needs the index only while it references it, such as an
     * operation that reads the index once.
     * <p>
     * Unlike {@link #getOrCreateDataIndex(Table, Collection) getOrCreateDataIndex}, this method does not create the
     * index's table, and an index that this method creates is not held for any table: a static index can be reclaimed
     * once the caller no longer references it, and a refreshing index remains live while it is referenced, until the
     * liveness managers that manage it release it. Other operations may use the index while it remains reachable. An
     * index that already exists is returned without changing the tables for which it is held.
     *
     * @param table The {@link Table} to index
     * @param keyColumnNames The key column names to include
     * @return The existing or newly created {@link DataIndex}
     * @apiNote This method causes the returned {@link DataIndex} to be managed by the enclosing liveness manager if it
     *          is {@link DataIndex#isRefreshing() refreshing}. Releasing liveness managers never destroys a static
     *          index, which remains usable, and can be managed, for as long as it is reachable.
     */
    public static DataIndex getOrCreateTransientDataIndex(
            @NotNull final Table table,
            @NotNull final Collection<String> keyColumnNames) {
        return getOrCreateDataIndex(table, keyColumnNames, false);
    }

    private static DataIndex getOrCreateDataIndex(
            @NotNull final Table table,
            @NotNull final Collection<String> keyColumnNames,
            final boolean hold) {
        if (keyColumnNames.isEmpty()) {
            throw new IllegalArgumentException("Cannot create a DataIndex without any key columns");
        }
        final QueryTable tableToUse = (QueryTable) table.coalesce();
        final DataIndexer dataIndexer = DataIndexer.of(tableToUse.getRowSet());
        final List<ColumnSource<?>> keyColumns = dataIndexer.pathFor(getColumnSources(tableToUse, keyColumnNames));
        while (true) {
            final DataIndex dataIndex = dataIndexer.rootCache.computeIfAbsent(keyColumns,
                    () -> new TableBackedDataIndex(tableToUse, keyColumnNames.toArray(String[]::new)));
            if (!hold) {
                return dataIndex;
            }
            if (!RetainableDataIndex.shouldRetain(dataIndex)) {
                // where uses an index only once its table exists. An index that its source retains creates its table
                // when an operation first needs it, since creating a merged index's table reads every location's
                // index. The cache's lock is not held here, since creating a refreshing index's table may wait for
                // the update graph.
                dataIndex.table();
            }
            if (dataIndexer.rootCache.retain(keyColumns, dataIndex, tableToUse)) {
                return dataIndex;
            }
            // Another index replaced this one after it was selected, or it was destroyed; select again.
        }
    }

    /**
     * Add a {@link DataIndex} to this DataIndexer.
     *
     * @param dataIndex The {@link DataIndex} to add
     * @throws IllegalStateException If a valid, live {@link DataIndex} already exists for the given key columns
     */
    public void addDataIndex(@NotNull final DataIndex dataIndex) {
        if (dataIndex.keyColumnNamesByIndexedColumn().isEmpty()) {
            throw new IllegalArgumentException("DataIndex must have at least one key column");
        }
        if (!rootCache.add(pathFor(dataIndex.keyColumnNamesByIndexedColumn().keySet()), dataIndex)) {
            throw new IllegalStateException(String.format("Attempted to add a duplicate index %s for key columns %s",
                    dataIndex, dataIndex.keyColumnNamesByIndexedColumn().values()));
        }
    }

    /**
     * Stop holding the {@link DataIndex} for the given key columns for {@code table}, for which
     * {@link #getOrCreateDataIndex(Table, Collection) getOrCreateDataIndex} returned it, and remove it from
     * {@code table}'s DataIndexer if it is no longer held for any table. An uncoalesced table has a DataIndexer only
     * once it has been coalesced; this method does not coalesce it.
     * <p>
     * The DataIndexer belongs to {@code table}'s row set, which some derived tables, such as the results of
     * {@link Table#update update} and {@link Table#view view}, share with their parent. While the index is still held
     * for another such table, it remains in the DataIndexer, and every table that shares the row set, {@code table}
     * included, still finds it. Otherwise the index is removed: lookups no longer find it, and
     * {@link #getOrCreateDataIndex(Table, Collection) getOrCreateDataIndex} creates a new one. Operations that already
     * use a removed index continue to use it. A removed static index is reclaimed once nothing else references it, and
     * a removed refreshing index remains live, with its table kept up to date, while it is referenced, until the
     * liveness managers that manage it release it.
     *
     * @param table The {@link Table} for which to stop holding the index
     * @param keyColumnNames The key column names of the index
     * @return Whether {@code table} had a usable {@link DataIndex} for the given key columns that is no longer held for
     *         it: either one held for {@code table}, or one held for no table, which this method removes
     * @throws IllegalArgumentException If the index is one that its source retains
     * @see #removeDataIndex(Collection)
     */
    public static boolean removeDataIndex(@NotNull final Table table, @NotNull final String... keyColumnNames) {
        return removeDataIndex(table, Arrays.asList(keyColumnNames));
    }

    /**
     * Stop holding the {@link DataIndex} for the given key columns for {@code table}, for which
     * {@link #getOrCreateDataIndex(Table, Collection) getOrCreateDataIndex} returned it, and remove it from
     * {@code table}'s DataIndexer if it is no longer held for any table. An uncoalesced table has a DataIndexer only
     * once it has been coalesced; this method does not coalesce it.
     * <p>
     * The DataIndexer belongs to {@code table}'s row set, which some derived tables, such as the results of
     * {@link Table#update update} and {@link Table#view view}, share with their parent. While the index is still held
     * for another such table, it remains in the DataIndexer, and every table that shares the row set, {@code table}
     * included, still finds it. Otherwise the index is removed: lookups no longer find it, and
     * {@link #getOrCreateDataIndex(Table, Collection) getOrCreateDataIndex} creates a new one. Operations that already
     * use a removed index continue to use it. A removed static index is reclaimed once nothing else references it, and
     * a removed refreshing index remains live, with its table kept up to date, while it is referenced, until the
     * liveness managers that manage it release it.
     *
     * @param table The {@link Table} for which to stop holding the index
     * @param keyColumnNames The key column names of the index
     * @return Whether {@code table} had a usable {@link DataIndex} for the given key columns that is no longer held for
     *         it: either one held for {@code table}, or one held for no table, which this method removes
     * @throws IllegalArgumentException If the index is one that its source retains
     * @see #removeDataIndex(Collection)
     */
    public static boolean removeDataIndex(
            @NotNull final Table table,
            @NotNull final Collection<String> keyColumnNames) {
        if (keyColumnNames.isEmpty()) {
            return false;
        }
        final Table tableToUse;
        if (table instanceof UncoalescedTable) {
            // Only a coalesced table has a row set, and so a DataIndexer; this does not coalesce a table to find one.
            final Optional<Table> coalesced = ((UncoalescedTable<?>) table).coalescedIfAvailable();
            if (coalesced.isEmpty()) {
                return false;
            }
            tableToUse = coalesced.get();
        } else {
            tableToUse = table.coalesce();
        }
        final DataIndexer indexer = DataIndexer.existingOf(tableToUse.getRowSet());
        if (indexer == null) {
            return false;
        }
        final Collection<ColumnSource<?>> keyColumns = getColumnSources(tableToUse, keyColumnNames);
        return indexer.rootCache.remove(indexer.pathFor(keyColumns), (QueryTable) tableToUse);
    }

    /**
     * Remove the {@link DataIndex} for the given key columns from this DataIndexer, if it has one, for every table for
     * which it is held. Lookups no longer find the removed index, and {@link #getOrCreateDataIndex(Table, Collection)
     * getOrCreateDataIndex} creates a new one. Operations that already use the removed index continue to use it. A
     * removed static index is reclaimed once nothing else references it, and a removed refreshing index remains live,
     * with its table kept up to date, while it is referenced, until the liveness managers that manage it release it.
     *
     * @param keyColumns The key columns of the index to remove
     * @return Whether this DataIndexer had a usable {@link DataIndex} for the given key columns
     * @throws IllegalArgumentException If the index is one that its source retains, such as the index of an indexed
     *         parquet column
     * @see #removeDataIndex(Table, Collection)
     */
    public boolean removeDataIndex(@NotNull final Collection<ColumnSource<?>> keyColumns) {
        if (keyColumns.isEmpty()) {
            return false;
        }
        return rootCache.remove(pathFor(keyColumns), null);
    }

    /**
     * @param ensureValidAndLive Whether to ensure that returned {@link DataIndex DataIndexes} are valid and live
     * @return All the {@link DataIndex DataIndexes} in this DataIndexer
     */
    public List<DataIndex> dataIndexes(final boolean ensureValidAndLive) {
        final List<DataIndex> result = new ArrayList<>();
        rootCache.getAll(result, ensureValidAndLive);
        return result;
    }

    /**
     * Test whether {@code dataIndex} is {@code null} or invalid for use. This test does not evaluate liveness, and does
     * not create the index's table; a refreshing index whose table has not been created cannot yet have failed. The
     * caller must retain a refreshing index, so that it is not destroyed while its table is read.
     *
     * @param dataIndex The {@link DataIndex} to test
     * @return Whether {@code dataIndex} is {@code null} or invalid for use
     */
    private static boolean isInvalid(@Nullable final DataIndex dataIndex) {
        if (dataIndex == null) {
            return true;
        }
        if (dataIndex instanceof AbstractDataIndex && !((AbstractDataIndex) dataIndex).isValid()) {
            return true;
        }
        return dataIndex.isRefreshing() && dataIndex.tableIsCached() && dataIndex.table().isFailed();
    }

    /**
     * Test whether {@code dataIndex} is a non-{@code null} {@link DataIndex} that is currently valid and live for use.
     *
     * @param dataIndex The {@link DataIndex} to test
     * @return Whether {@code dataIndex} is valid and live for use
     */
    private static boolean isValidAndLive(@Nullable final DataIndex dataIndex) {
        if (dataIndex == null) {
            return false;
        }
        if (!dataIndex.isRefreshing()) {
            return !isInvalid(dataIndex);
        }
        // Retained so that it is not destroyed, releasing its table, while its table is checked
        if (!dataIndex.tryRetainReference()) {
            return false;
        }
        try {
            return !isInvalid(dataIndex);
        } finally {
            dataIndex.dropReference();
        }
    }

    /**
     * Similar to {@link io.deephaven.engine.liveness.Liveness#verifyCachedObjectForReuse(Object)}, but for
     * {@link DataIndex DataIndexes}.
     *
     * @param dataIndex The {@link DataIndex} to validate and manage if appropriate
     * @return {@code dataIndex}, if it can be used and is now safely managed by the enclosing
     *         {@link io.deephaven.engine.liveness.LivenessManager} if {@link DataIndex#isRefreshing() refreshing}, else
     *         {@code null}
     */
    private static DataIndex validateAndManageCachedDataIndex(@Nullable final DataIndex dataIndex) {
        if (dataIndex == null) {
            return null;
        }
        if (!dataIndex.isRefreshing()) {
            return isInvalid(dataIndex) ? null : dataIndex;
        }
        // Retained so that it is not destroyed, releasing its table, while its table is checked
        if (!dataIndex.tryRetainReference()) {
            return null;
        }
        try {
            return validateAndManageRetainedRefreshingDataIndex(dataIndex);
        } finally {
            dataIndex.dropReference();
        }
    }

    /**
     * The part of {@link #validateAndManageCachedDataIndex(DataIndex)} for a refreshing index that the caller has
     * retained.
     *
     * @param dataIndex The refreshing {@link DataIndex} to validate and manage
     * @return {@code dataIndex}, if it can be used and is now managed by the enclosing
     *         {@link io.deephaven.engine.liveness.LivenessManager}, else {@code null}
     */
    private static DataIndex validateAndManageRetainedRefreshingDataIndex(@NotNull final DataIndex dataIndex) {
        if (isInvalid(dataIndex)) {
            return null;
        }
        /*
         * If we're looking up a data index from an update graph thread, this means we're almost certainly in a listener
         * and instantiating a new table operation. This could be a listener created directly by a user, or a
         * PartitionedTable transform (either from a PartitionedTable.Proxy or an explicit transform function). In any
         * case, if the data index isn't already satisfied, we would not want the operation being instantiated to wait
         * for it to become satisfied from an update graph thread. Consequently, it's best to pretend we don't have a
         * valid, live data index in this case. If a user or engine developer really wants to use a data index from an
         * update graph thread, they should have already looked it up and made their listener's Notification.canExecute
         * dependent on the data index table's satisfaction. An index whose table has not been created is not checked
         * here, since creating it may wait for the update graph; its table is created by the caller that uses it.
         */
        if (dataIndex.tableIsCached()) {
            final Table indexTable = dataIndex.table();
            final UpdateGraph updateGraph = indexTable.getUpdateGraph();
            if (updateGraph.currentThreadProcessesUpdates()
                    && !indexTable.satisfied(updateGraph.clock().currentStep())) {
                return null;
            }
        }
        if (!LivenessScopeStack.peek().tryManage(dataIndex)) {
            return null;
        }
        return dataIndex;
    }

    /**
     * Interface for {@link DataIndex} implementations that may opt into strong reachability within the DataIndexer's
     * cache.
     */
    public interface RetainableDataIndex extends DataIndex {

        /**
         * @return Whether {@code this} should be strongly held (if {@link #addDataIndex(DataIndex) added}) to maintain
         *         reachability
         */
        boolean shouldRetain();

        /**
         * @return Whether {@code dataIndex} should be strongly held (if {@link #addDataIndex(DataIndex) added}) to
         *         maintain reachability
         */
        static boolean shouldRetain(@NotNull final DataIndex dataIndex) {
            return dataIndex instanceof RetainableDataIndex && ((RetainableDataIndex) dataIndex).shouldRetain();
        }
    }

    /**
     * Node structure for our multi-level cache of indexes.
     */
    private static class DataIndexCache {

        private static final Map<ColumnSource<?>, DataIndexCache> EMPTY_DESCENDANT_CACHES = Map.of();
        @SuppressWarnings("rawtypes")
        private static final AtomicReferenceFieldUpdater<DataIndexCache, Map> DESCENDANT_CACHES_UPDATER =
                AtomicReferenceFieldUpdater.newUpdater(DataIndexCache.class, Map.class, "descendantCaches");
        private static final SimpleReference<DataIndex> MISSING_INDEX_REFERENCE = new WeakSimpleReference<>(null);

        /** The sub-indexes below this level. */
        @SuppressWarnings("FieldMayBeFinal")
        private volatile Map<ColumnSource<?>, DataIndexCache> descendantCaches = EMPTY_DESCENDANT_CACHES;

        /** A reference to the index at this level. Note that there will never be an index at the "root" level. */
        private volatile SimpleReference<DataIndex> dataIndexReference = MISSING_INDEX_REFERENCE;

        private DataIndexCache() {}

        private Map<ColumnSource<?>, DataIndexCache> ensureDescendantCaches() {
            // noinspection unchecked
            return FieldUtils.ensureField(this, DESCENDANT_CACHES_UPDATER, EMPTY_DESCENDANT_CACHES,
                    () -> Collections.synchronizedMap(new WeakHashMap<>()));
        }

        private DataIndexCache ensureCache(@NotNull final ColumnSource<?> keyColumn) {
            return ensureDescendantCaches().computeIfAbsent(keyColumn, ignored -> new DataIndexCache());
        }

        /**
         * Recursively traverse the cache rooted at this node, calling {@code destinationCacheVisitor} if and when the
         * destination node is reached.
         *
         * @param path The column sources that define the path from the root to the destination
         * @param nextPathIndex The column source whose node we're trying to visit next when calling traverse
         * @param createMissingCaches Whether to create missing caches when traversing, or to return false if a cache is
         *        not found
         * @param destinationCacheVisitor The visitor to call when the destination node is reached
         * @return {@code false} if the destination node was not reached (only possible when
         *         {@code createMissingCaches==true}, else the result of {@code destinationCacheVisitor}
         */
        private boolean traverse(
                @NotNull List<ColumnSource<?>> path,
                final int nextPathIndex,
                final boolean createMissingCaches,
                @NotNull final Predicate<DataIndexCache> destinationCacheVisitor) {
            Require.inRange(nextPathIndex, "nextPathIndex", path.size(), "path.size()");
            final ColumnSource<?> nextColumnSource = path.get(nextPathIndex);
            final boolean nextIsDestination = nextPathIndex == path.size() - 1;
            DataIndexCache nextCache = descendantCaches.get(nextColumnSource);
            if (nextCache == null) {
                if (!createMissingCaches) {
                    return false;
                }
                nextCache = ensureCache(nextColumnSource);
            }
            if (nextIsDestination) {
                return destinationCacheVisitor.test(nextCache);
            }
            return nextCache.traverse(path, nextPathIndex + 1, createMissingCaches, destinationCacheVisitor);
        }

        /**
         * @param keyColumns The key columns to check
         * @return Whether this DataIndexCache contains a valid, live {@link DataIndex} for the given key columns
         */
        private boolean contains(@NotNull final List<ColumnSource<?>> keyColumns) {
            return traverse(keyColumns, 0, false, cache -> isValidAndLive(cache.dataIndexReference.get()));
        }

        /**
         * @param keyColumns The key columns to check
         * @return This DataIndexCache's valid, live {@link DataIndex} for the given key columns if it exists, else
         *         {@code null}
         * @apiNote This method causes the returned {@link DataIndex} to be managed by the enclosing liveness manager if
         *          it is {@link DataIndex#isRefreshing() refreshing}
         */
        @Nullable
        private DataIndex get(@NotNull final List<ColumnSource<?>> keyColumns) {
            final MutableObject<DataIndex> resultHolder = new MutableObject<>();
            traverse(keyColumns, 0, false, cache -> {
                resultHolder.setValue(validateAndManageCachedDataIndex(cache.dataIndexReference.get()));
                return true;
            });
            return resultHolder.get();
        }

        /**
         * Get all the {@link DataIndex DataIndexes} in this cache and its descendants.
         *
         * @param result The list to which to add the {@link DataIndex DataIndexes}
         * @param ensureValidAndLive Whether to first ensure that each {@link DataIndex} is valid and live for use
         */
        private void getAll(@NotNull final List<DataIndex> result, final boolean ensureValidAndLive) {
            final DataIndex localDataIndex = ensureValidAndLive
                    ? validateAndManageCachedDataIndex(dataIndexReference.get())
                    : dataIndexReference.get();
            if (localDataIndex != null) {
                result.add(localDataIndex);
            }
            descendantCaches.values().forEach(cache -> cache.getAll(result, ensureValidAndLive));
        }

        /**
         * @param keyColumns The key columns
         * @param dataIndex The {@link DataIndex} to add
         * @return Whether the {@code dataIndex} was added. {@code false} means a valid, live {@link DataIndex} for
         *         {@code keyColumns} was already present.
         * @apiNote No validation is done of the {@link DataIndex}. We intentionally defer until {@link #contains(List)
         *          contains}, {@link #get(List) get}, or {@link #computeIfAbsent(List, Supplier) computeIfAbsent}
         *          accesses it.
         */
        private boolean add(@NotNull final List<ColumnSource<?>> keyColumns, @NotNull final DataIndex dataIndex) {
            return traverse(keyColumns, 0, true, cache -> {
                if (!isValidAndLive(cache.dataIndexReference.get())) {
                    // noinspection SynchronizationOnLocalVariableOrMethodParameter
                    synchronized (cache) {
                        if (!isValidAndLive(cache.dataIndexReference.get())) {
                            cache.dataIndexReference = RetainableDataIndex.shouldRetain(dataIndex)
                                    ? strongReference(dataIndex)
                                    : new WeakSimpleReference<>(dataIndex);
                            return true;
                        }
                    }
                }
                return false;
            });
        }

        /**
         * Hold {@code dataIndex} for {@code table}, if it is this cache's index for {@code keyColumns}. An index that
         * its source retains is held with the hard reference that {@link #add(List, DataIndex) add} uses, and an index
         * already held with a hard reference is left as it is. Any other index is held with a
         * {@link RetainedIndexReference}, which records the tables for which it is held: a refreshing index is held
         * through its {@link #strongReference(DataIndex) strong reference} until it is destroyed, and a static index is
         * held by those tables, for as long as one of them is reachable.
         * <p>
         * If {@code dataIndex} was removed from this cache after it was selected, and no other index has replaced it,
         * it is installed again, unless it is a refreshing index that has since been destroyed.
         *
         * @param keyColumns The key columns
         * @param dataIndex The {@link DataIndex} to hold
         * @param table The table for which {@code dataIndex} is retained
         * @return Whether this cache holds {@code dataIndex} for {@code table}; {@code false} if another index has
         *         replaced it, or it is a refreshing index that has been destroyed
         */
        private boolean retain(
                @NotNull final List<ColumnSource<?>> keyColumns,
                @NotNull final DataIndex dataIndex,
                @NotNull final QueryTable table) {
            return traverse(keyColumns, 0, false, cache -> {
                // noinspection SynchronizationOnLocalVariableOrMethodParameter
                synchronized (cache) {
                    SimpleReference<DataIndex> current = cache.dataIndexReference;
                    final DataIndex currentDataIndex = current.get();
                    if (currentDataIndex != dataIndex) {
                        if (currentDataIndex != null) {
                            return false;
                        }
                        // Removed after it was selected, or collected or destroyed; installed again below.
                        current = MISSING_INDEX_REFERENCE;
                    }
                    if (current instanceof HardSimpleReference) {
                        return true;
                    }
                    if (RetainableDataIndex.shouldRetain(dataIndex)) {
                        cache.dataIndexReference = new HardSimpleReference<>(dataIndex);
                        return true;
                    }
                    final RetainedIndexReference retainedIndexReference;
                    if (current instanceof RetainedIndexReference) {
                        retainedIndexReference = (RetainedIndexReference) current;
                    } else {
                        // A static index references its key column sources, which are the weak keys of the caches
                        // that lead to it, and may reference its table, as a merged table's do. Any strong reference
                        // from the cache would keep a static index alive for as long as the row set, which tables
                        // derived by update or view share, so the tables for which it is retained hold it instead.
                        final SimpleReference<DataIndex> strongReference =
                                dataIndex.isRefreshing() ? strongReference(dataIndex) : null;
                        if (dataIndex.isRefreshing() && strongReference == null) {
                            if (dataIndex instanceof AbstractDataIndex) {
                                // A destroyed refreshing index, which the caller replaces with a new one.
                                return false;
                            }
                            // A refreshing index that is not an AbstractDataIndex stays weakly held.
                            if (current == MISSING_INDEX_REFERENCE) {
                                cache.dataIndexReference = new WeakSimpleReference<>(dataIndex);
                            }
                            return true;
                        }
                        retainedIndexReference = new RetainedIndexReference(dataIndex, strongReference);
                    }
                    retainedIndexReference.holdFor(table, dataIndex);
                    cache.dataIndexReference = retainedIndexReference;
                }
                return true;
            });
        }

        /**
         * The reference with which a cache holds {@code dataIndex} strongly, if it is an index that its source retains
         * or a refreshing index. An index that its source retains is held with a hard reference, for as long as the
         * cache is reachable. A refreshing {@link AbstractDataIndex} is held, within a {@link RetainedIndexReference},
         * through its {@link AbstractDataIndex#referenceWhileLive() live reference}, which references nothing but the
         * index, and which the index clears when it is destroyed, leaving the cache empty.
         *
         * @param dataIndex The {@link DataIndex} to hold
         * @return The strong reference, or {@code null} if {@code dataIndex} is a destroyed refreshing index, or a
         *         refreshing index that is not an {@link AbstractDataIndex}, which stays weakly held
         */
        @Nullable
        private static SimpleReference<DataIndex> strongReference(@NotNull final DataIndex dataIndex) {
            if (RetainableDataIndex.shouldRetain(dataIndex)) {
                return new HardSimpleReference<>(dataIndex);
            }
            if (dataIndex instanceof AbstractDataIndex) {
                return ((AbstractDataIndex) dataIndex).referenceWhileLive();
            }
            return null;
        }

        /**
         * Remove this cache's index for {@code keyColumns}, unless it is one that its source retains, either for one
         * table or for every table. Removing it for {@code table} stops holding it for {@code table}; the index is
         * removed from this cache only if it is no longer held for any other table.
         *
         * @param keyColumns The key columns
         * @param table The table for which to remove the index, or {@code null} to remove it for every table
         * @return Whether a valid, live {@link DataIndex} was removed for {@code table}, or from this cache if
         *         {@code table} is {@code null}
         * @throws IllegalArgumentException If the index is one that its source retains
         */
        private boolean remove(@NotNull final List<ColumnSource<?>> keyColumns, @Nullable final QueryTable table) {
            final MutableObject<DataIndex> removedHolder = new MutableObject<>();
            traverse(keyColumns, 0, false, cache -> {
                // noinspection SynchronizationOnLocalVariableOrMethodParameter
                synchronized (cache) {
                    final DataIndex dataIndex = cache.dataIndexReference.get();
                    if (dataIndex == null) {
                        return true;
                    }
                    if (RetainableDataIndex.shouldRetain(dataIndex)) {
                        throw new IllegalArgumentException(String.format(
                                "Cannot remove index %s for key columns %s, which its source retains",
                                dataIndex, dataIndex.keyColumnNamesByIndexedColumn().values()));
                    }
                    if (cache.dataIndexReference instanceof RetainedIndexReference) {
                        final RetainedIndexReference retainedIndexReference =
                                (RetainedIndexReference) cache.dataIndexReference;
                        if (table == null) {
                            retainedIndexReference.releaseForAllTables(dataIndex);
                        } else {
                            final boolean heldForTable = retainedIndexReference.releaseFor(table, dataIndex);
                            if (retainedIndexReference.isHeld()) {
                                // Still held for another table, which shares this cache's row set.
                                if (heldForTable) {
                                    removedHolder.setValue(dataIndex);
                                }
                                return true;
                            }
                        }
                    }
                    cache.dataIndexReference = MISSING_INDEX_REFERENCE;
                    removedHolder.setValue(dataIndex);
                }
                return true;
            });
            // Checked outside the cache's monitor, since checking a refreshing index reads its table.
            return isValidAndLive(removedHolder.get());
        }

        /**
         * @param keyColumns The key columns
         * @param dataIndexFactory A {@link Supplier} for a new {@link DataIndex}, invoked if no valid, live
         *        {@link DataIndex} currently exists in the cache
         * @return The currently cached {@link DataIndex}
         * @apiNote If an existing {@link DataIndex} is returned, this method will test that it remains valid and will
         *          cause it to be managed by the enclosing liveness manager if it is {@link DataIndex#isRefreshing()
         *          refreshing}. If a new {@link DataIndex} is created, it is the caller's responsibility to ensure that
         *          it is valid and managed; this method defers validation as in {@link #add(List, DataIndex) add}.
         */
        private DataIndex computeIfAbsent(
                @NotNull final List<ColumnSource<?>> keyColumns,
                @NotNull final Supplier<DataIndex> dataIndexFactory) {
            final MutableObject<DataIndex> resultHolder = new MutableObject<>();
            traverse(keyColumns, 0, true, cache -> {
                DataIndex dataIndex = validateAndManageCachedDataIndex(cache.dataIndexReference.get());
                if (dataIndex == null) {
                    // noinspection SynchronizationOnLocalVariableOrMethodParameter
                    synchronized (cache) {
                        dataIndex = validateAndManageCachedDataIndex(cache.dataIndexReference.get());
                        if (dataIndex == null) {
                            // Don't manage the factory result with the enclosing liveness manager.
                            // It's the caller's responsibility to make sure we produce a valid data index that is
                            // managed by the appropriate scope for the caller's own use. Further validation is deferred
                            // as in add.
                            dataIndex = dataIndexFactory.get();
                            cache.dataIndexReference = new WeakSimpleReference<>(dataIndex);
                        }
                    }
                }
                resultHolder.setValue(dataIndex);
                return true;
            });
            return resultHolder.get();
        }
    }

    /**
     * The reference with which a cache holds an index that {@link #getOrCreateDataIndex(Table, Collection)
     * getOrCreateDataIndex} retained, which records the tables for which it was retained, so that it can be
     * {@link #removeDataIndex(Table, Collection) removed} for one of them without being removed for the others.
     * <p>
     * A refreshing index is held through its {@link AbstractDataIndex#referenceWhileLive() live reference} until it is
     * destroyed. A static index is held by each of those tables, through {@link QueryTable#holdReferent(Object)}, and
     * only weakly by this reference. Nothing reachable from the row set, which derived tables share, then holds a
     * static index strongly: it is held for as long as one of those tables is reachable, and a merged table, whose key
     * column sources reference it, can be collected with its index.
     * <p>
     * This reference references the tables only weakly. Guarded by the monitor of the cache that holds it.
     */
    private static final class RetainedIndexReference implements SimpleReference<DataIndex> {

        private final WeakReference<DataIndex> dataIndex;

        /** The live reference that holds a refreshing index, or {@code null} for a static index. */
        @Nullable
        private final SimpleReference<DataIndex> liveReference;

        /** The tables for which the index was retained. */
        private final List<WeakReference<QueryTable>> tables = new ArrayList<>(1);

        private RetainedIndexReference(
                @NotNull final DataIndex dataIndex,
                @Nullable final SimpleReference<DataIndex> liveReference) {
            this.dataIndex = new WeakReference<>(dataIndex);
            this.liveReference = liveReference;
        }

        @Override
        public DataIndex get() {
            return liveReference == null ? dataIndex.get() : liveReference.get();
        }

        @Override
        public void clear() {
            throw new UnsupportedOperationException(
                    "A retained index is released for its tables with releaseFor or releaseForAllTables");
        }

        /**
         * Hold the index for {@code table}.
         *
         * @param table The table
         * @param dataIndex The index, which this reference references
         */
        private void holdFor(@NotNull final QueryTable table, @NotNull final DataIndex dataIndex) {
            tables.removeIf(tableReference -> tableReference.get() == null);
            for (final WeakReference<QueryTable> tableReference : tables) {
                if (tableReference.get() == table) {
                    return;
                }
            }
            tables.add(new WeakReference<>(table));
            if (liveReference == null) {
                table.holdReferent(dataIndex);
            }
        }

        /**
         * Stop holding the index for {@code table}.
         *
         * @param table The table
         * @param dataIndex The index, which this reference references
         * @return Whether the index was held for {@code table}
         */
        private boolean releaseFor(@NotNull final QueryTable table, @NotNull final DataIndex dataIndex) {
            for (final Iterator<WeakReference<QueryTable>> it = tables.iterator(); it.hasNext();) {
                if (it.next().get() == table) {
                    it.remove();
                    if (liveReference == null) {
                        table.releaseReferent(dataIndex);
                    }
                    return true;
                }
            }
            return false;
        }

        /**
         * Stop holding the index for every table for which it is held.
         *
         * @param dataIndex The index, which this reference references
         */
        private void releaseForAllTables(@NotNull final DataIndex dataIndex) {
            for (final WeakReference<QueryTable> tableReference : tables) {
                final QueryTable table = tableReference.get();
                if (table != null && liveReference == null) {
                    table.releaseReferent(dataIndex);
                }
            }
            tables.clear();
        }

        /**
         * @return Whether the index is held for any table that has not been collected
         */
        private boolean isHeld() {
            tables.removeIf(tableReference -> tableReference.get() == null);
            return !tables.isEmpty();
        }
    }
}
