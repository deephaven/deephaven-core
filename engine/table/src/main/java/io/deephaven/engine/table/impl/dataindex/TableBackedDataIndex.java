//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.dataindex;

import io.deephaven.api.ColumnName;
import io.deephaven.base.verify.Assert;
import io.deephaven.base.verify.Require;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndexOptions;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.by.*;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.updategraph.UpdateGraphWaitForbiddenException;
import io.deephaven.engine.updategraph.UpdateGraphWaitGuard;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.invoke.VarHandle;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.deephaven.engine.table.impl.by.AggregationProcessor.EXPOSED_GROUP_ROW_SETS;

/**
 * This class creates a possibly-{@link AbstractDataIndex#isRefreshing() refreshing} {@link AbstractDataIndex} for a
 * table. At its core, the index is a {@link Table} containing the key column(s) and the
 * {@link io.deephaven.engine.rowset.RowSet RowSets} that contain these values.
 */
public class TableBackedDataIndex extends AbstractDataIndex {

    @NotNull
    private final Map<ColumnSource<?>, String> keyColumnNamesByIndexedColumn;

    @NotNull
    final List<String> keyColumnNames;

    private final boolean isRefreshing;

    /**
     * The update graph of the source table, which the index table is computed on.
     */
    @NotNull
    private final UpdateGraph updateGraph;

    private QueryTable sourceTable;

    /**
     * The lookup function for the index table. Note that this is always set before {@link #indexTable}.
     */
    private AggregationRowLookup lookupFunction;

    /**
     * The index table. Note that we use this as a barrier to ensure {@link #lookupFunction} is visible.
     */
    private volatile Table indexTable;

    /**
     * Whether this refreshing index has been destroyed. A destroyed index holds neither its source table nor its index
     * table, and cannot create its index table. A static index is never marked destroyed.
     */
    private volatile boolean destroyed;

    public TableBackedDataIndex(
            @NotNull final QueryTable sourceTable,
            @NotNull final String... keyColumnNames) {
        this.keyColumnNames = List.of(Require.elementsNeqNull(keyColumnNames, "keyColumnNames"));

        // Create an in-order reverse lookup map for the key column names.
        keyColumnNamesByIndexedColumn = Collections.unmodifiableMap(
                Arrays.stream(keyColumnNames).collect(Collectors.toMap(
                        sourceTable::getColumnSource, Function.identity(), Assert::neverInvoked, LinkedHashMap::new)));

        isRefreshing = sourceTable.isRefreshing();
        updateGraph = sourceTable.getUpdateGraph();

        // Defer the actual index table and lookup function creation until they are needed.
        this.sourceTable = sourceTable;
        if (isRefreshing) {
            manage(sourceTable);
        }
    }

    @Override
    @NotNull
    public List<String> keyColumnNames() {
        return keyColumnNames;
    }

    @Override
    @NotNull
    public Map<ColumnSource<?>, String> keyColumnNamesByIndexedColumn() {
        return keyColumnNamesByIndexedColumn;
    }

    @Override
    public boolean tableIsCached() {
        return cachedTable() != null;
    }

    /**
     * @return The index table, or {@code null} if it has not been created or this index has been destroyed
     */
    @Nullable
    private Table cachedTable() {
        final Table localIndexTable = indexTable;
        // Read after the table, so that a table published by a build that raced destroy() is not returned
        return destroyed ? null : localIndexTable;
    }

    @Override
    @NotNull
    public Table table(final DataIndexOptions unused) {
        Table localIndexTable;
        if ((localIndexTable = cachedTable()) != null) {
            return localIndexTable;
        }
        if (!isRefreshing
                || UpdateGraphWaitGuard.currentThreadMustNotWaitForOtherThreads(updateGraph)
                || UpdateGraphWaitGuard.currentThreadMustNotWaitForOtherThreads(
                        ExecutionContext.getContext().getUpdateGraph())) {
            // the thread computing the index table never waits for the update graph, so this thread may wait for it
            synchronized (this) {
                if ((localIndexTable = cachedTable()) != null) {
                    return localIndexTable;
                }
                return computeTable();
            }
        }
        synchronized (this) {
            if ((localIndexTable = cachedTable()) != null) {
                return localIndexTable;
            }
            localIndexTable = computeTableWithoutWaitingForUpdateGraph();
            if (localIndexTable != null) {
                return localIndexTable;
            }
        }
        return updateGraph.sharedLock().computeLocked(() -> table(unused));
    }

    /**
     * Attempt to {@link #computeTable() compute} the index table while {@link UpdateGraphWaitGuard#forbidWaits()
     * forbidden} to wait for any update graph. An attempt that would wait is abandoned, and the liveness referents it
     * produced are released.
     *
     * @return The newly-computed index table, or {@code null} if the attempt would have waited for an update graph
     */
    @Nullable
    private Table computeTableWithoutWaitingForUpdateGraph() {
        try (final SafeCloseable ignored = UpdateGraphWaitGuard.forbidWaits()) {
            return computeTable();
        } catch (final RuntimeException failure) {
            if (ExceptionUtils.indexOfType(failure, UpdateGraphWaitForbiddenException.class) < 0) {
                throw failure;
            }
            return null;
        }
    }

    /**
     * Compute {@link #indexTable} and {@link #lookupFunction}.
     *
     * @return The newly-computed index table
     */
    private Table computeTable() {
        final QueryTable localSourceTable = sourceTable;
        if (localSourceTable == null) {
            // only a destroyed index has neither its source table nor its index table
            throw destroyedException();
        }
        final MutableObject<AggregationRowLookup> resultLookupFunction = new MutableObject<>();
        final Table resultIndexTable = QueryPerformanceRecorder.withNugget(String.format(
                "Build table-backed DataIndex for %s on [%s]",
                localSourceTable.getDescription(), String.join(", ", keyColumnNames)), () -> {
                    try (final SafeCloseable ignored1 =
                            ExecutionContext.getContext().withUpdateGraph(localSourceTable.getUpdateGraph()).open();
                            final SafeCloseable ignored2 = isRefreshing() ? LivenessScopeStack.open() : null) {
                        final QueryTable groupedTable = ChunkedOperatorAggregationHelper.aggregation(
                                AggregationControl.IGNORE_INDEXING, AggregationProcessor.forExposeGroupRowSets(),
                                localSourceTable, false, null, ColumnName.from(keyColumnNames));

                        resultLookupFunction.setValue(AggregationProcessor.getRowLookup(groupedTable));
                        Assert.neqNull(resultLookupFunction.get(), "AggregationRowLookup");

                        final Table withWrappedRowSetSource =
                                indexTableWrapper(groupedTable, EXPOSED_GROUP_ROW_SETS.name(), ROW_SET_COLUMN_NAME);
                        if (isRefreshing() && !tryManage(withWrappedRowSetSource)) {
                            throw destroyedException();
                        }
                        return withWrappedRowSetSource;
                    }
                });
        lookupFunction = resultLookupFunction.get();
        indexTable = resultIndexTable;
        if (isRefreshing) {
            // fails only once this index is destroyed, which drops its reference to the source table anyway
            tryUnmanage(localSourceTable);
        }
        sourceTable = null;
        if (destroyed) {
            // destroy() may have run before the index table was published
            lookupFunction = null;
            indexTable = null;
            throw destroyedException();
        }
        return resultIndexTable;
    }

    private IllegalStateException destroyedException() {
        return new IllegalStateException(String.format("Table-backed DataIndex on [%s] is no longer live",
                String.join(", ", keyColumnNames)));
    }

    @Override
    protected void destroy() {
        super.destroy();
        if (!isRefreshing) {
            // Operations that use a static index do not manage it, so it stays usable for as long as it is reachable
            return;
        }
        destroyed = true;
        // A destroyed index releases its tables, so that a reference to it retains as little as possible.
        sourceTable = null;
        lookupFunction = null;
        indexTable = null;
    }

    @Override
    @NotNull
    public RowKeyLookup rowKeyLookup(final DataIndexOptions options) {
        table(options);
        final AggregationRowLookup localLookupFunction = lookupFunction;
        if (localLookupFunction == null) {
            throw destroyedException();
        }
        final boolean localIsRefreshing = isRefreshing;
        // A key's row never moves, so the aggregation's hash-based lookup answers in prev or current space alike, as
        // long as no update cycle changes the hash table during the lookups.
        return new RowKeyLookup() {
            @Override
            public long apply(@Nullable final Object key, final boolean usePrev) {
                return localLookupFunction.get(key);
            }

            @Override
            public void apply(
                    @NotNull final Chunk<? extends Values>[] keyChunks,
                    @NotNull final WritableLongChunk<RowKeys> rowKeys,
                    final boolean usePrev) {
                localLookupFunction.get(keyChunks, rowKeys);
            }

            @Override
            public long lastStateChangeStep() {
                if (!localIsRefreshing) {
                    return QueryConstants.NULL_LONG;
                }
                // a volatile read does not keep the hash table reads before it from happening after it
                VarHandle.acquireFence();
                return localLookupFunction.lastStateChangeStep();
            }
        };
    }

    @Override
    public boolean isRefreshing() {
        return isRefreshing;
    }

    @Override
    public boolean isValid() {
        return !destroyed;
    }
}
