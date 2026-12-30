//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.table;

import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.updategraph.NotificationQueue;
import io.deephaven.engine.updategraph.UpdateSourceRegistrar;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

/**
 * A {@link Table} that holds the rows of Arrow record batches, such as the record batches of an upload, in the order
 * the record batches arrive. {@link BarrageTable#makeAppendOnly} creates the table.
 * <p>
 * Unlike a {@link BarrageRedirectedTable}, the table mirrors no upstream table: each update appends rows, and no update
 * removes, shifts or modifies a row. Row {@code k} is therefore stored at position {@code k} of each column's source,
 * and the table keeps no row redirection, so a row costs nothing beyond the row's column values. A table without
 * columns, or with only columns of the Arrow Null type, stores nothing for a row, however many rows the table holds.
 */
public class BarrageAppendOnlyTable extends BarrageTable {

    protected BarrageAppendOnlyTable(
            @Nullable final String channelName,
            final UpdateSourceRegistrar registrar,
            final NotificationQueue notificationQueue,
            @Nullable final ScheduledExecutorService executorService,
            final LinkedHashMap<String, ColumnSource<?>> columns,
            final WritableColumnSource<?>[] writableSources,
            final Map<String, Object> attributes,
            @Nullable final ViewportChangedCallback vpCallback) {
        super(channelName, registrar, notificationQueue, executorService, columns, writableSources, attributes,
                vpCallback);
        setFlat();
    }

    /**
     * Appends the rows of {@code update} to the table.
     *
     * @throws IllegalStateException if {@code update} does anything other than append rows, each with the row's values
     */
    private void processUpdate(final BarrageMessage update) {
        if (DEBUG_ENABLED) {
            saveForDebugging(update);
        }

        if (update.rowsRemoved.isNonempty()) {
            throw new IllegalStateException("Barrage append-only table cannot remove rows");
        }
        if (update.shifted.nonempty()) {
            throw new IllegalStateException("Barrage append-only table cannot shift rows");
        }
        for (final BarrageMessage.ModColumnData mcd : update.modColumnData) {
            if (mcd.rowsModified.isNonempty()) {
                throw new IllegalStateException("Barrage append-only table cannot modify rows");
            }
        }

        final long firstRow = getRowSet().size();
        final long numRows = update.rowsAdded.size();
        if (!isRange(update.rowsAdded, firstRow, numRows) || !isRange(update.rowsIncluded, firstRow, numRows)) {
            throw new IllegalStateException("Barrage append-only table of " + firstRow
                    + " rows can only add rows from row key " + firstRow + " on, each with the row's values");
        }
        checkColumnData(update);

        if (numRows == 0) {
            return;
        }

        // An array-backed source allocates block by block, so growing the sources to exactly the rows the table holds
        // costs no more than growing the sources by doubling, and allocates nothing for rows the table does not hold.
        capacity = firstRow + numRows;
        ensureSourceCapacity();

        // each row is stored at the row's own row key
        fillAddedRows(update, update.rowsIncluded);

        // The row set changes last, so that an update whose values cannot be stored adds no rows.
        getRowSet().writableCast().insertRange(firstRow, firstRow + numRows - 1);
    }

    /** Whether {@code rowSet} holds exactly the {@code size} row keys from {@code firstRowKey} on. */
    private static boolean isRange(final RowSet rowSet, final long firstRowKey, final long size) {
        return rowSet.size() == size
                && (size == 0
                        || (rowSet.firstRowKey() == firstRowKey && rowSet.lastRowKey() == firstRowKey + size - 1));
    }

    @Override
    protected TableUpdate applyUpdates(final ArrayDeque<BarrageMessage> localPendingUpdates) {
        final long numRowsBefore = getRowSet().size();

        final Iterator<BarrageMessage> updates = localPendingUpdates.iterator();
        while (updates.hasNext()) {
            final BarrageMessage update = updates.next();
            final long startTm = System.nanoTime();
            try {
                processUpdate(update);
            } catch (final Throwable err) {
                releaseFailedBatch(update, updates, localPendingUpdates);
                throw err;
            }
            update.close();
            recordMetric(stats -> stats.processUpdate, System.nanoTime() - startTm);
        }

        final long numRows = getRowSet().size();
        if (numRows == numRowsBefore) {
            return null;
        }
        return new TableUpdateImpl(RowSetFactory.fromRange(numRowsBefore, numRows - 1), RowSetFactory.empty(),
                RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY);
    }
}
