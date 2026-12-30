//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.barrage.data;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.web.client.api.barrage.WebBarrageMessage;
import io.deephaven.web.client.api.barrage.def.InitialTableDefinition;
import io.deephaven.web.client.api.subscription.SubscriptionType;
import io.deephaven.web.client.state.ClientTableState;
import io.deephaven.web.shared.data.Range;
import io.deephaven.web.shared.data.RangeSet;
import io.deephaven.web.shared.data.ShiftedRange;
import jsinterop.base.Any;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.BitSet;
import java.util.NavigableSet;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.TreeMap;

/**
 * In contrast to the server implementation, the JS API holds the "table" as distinct from the "subscription", so that
 * developers are acutely aware of extra async costs in requesting data, and can clearly indicate how much data is
 * requested. This class represents a barrage subscription for the JS API, and exposes access to the data presently
 * available on the client.
 * <p>
 * This is a rough analog to {@link io.deephaven.extensions.barrage.table.BarrageTable} and its subtypes, but isn't
 * directly exposed to API consumers. Instead, the subscription types wrap this, and delegate their data storage and
 * snapshot/delta handling here.
 */
public abstract class WebBarrageSubscription {

    public static final boolean COLUMNS_AS_LIST = false;
    public static final int MAX_MESSAGE_SIZE = 10_000_000;
    public static final int BATCH_SIZE = 100_000;

    public static WebBarrageSubscription subscribe(
            final SubscriptionType subscriptionType,
            final ClientTableState cts,
            final ViewportChangedHandler viewportChangedHandler,
            final DataChangedHandler dataChangedHandler) {

        WebColumnData[] dataSinks = new WebColumnData[cts.getTableDef().getColumns().length];
        for (int i = 0; i < dataSinks.length; i++) {
            dataSinks[i] = new WebColumnData();
        }

        if (cts.getTableDef().getAttributes().isBlinkTable()) {
            return new BlinkImpl(cts, viewportChangedHandler, dataChangedHandler, dataSinks);
        } else if (subscriptionType == SubscriptionType.VIEWPORT_SUBSCRIPTION) {
            return new ViewportImpl(cts, viewportChangedHandler, dataChangedHandler, dataSinks);
        } else {
            return new RedirectedImpl(cts, viewportChangedHandler, dataChangedHandler, dataSinks);
        }
    }

    public interface ViewportChangedHandler {
        void onServerViewportChanged(RangeSet serverViewport, BitSet serverColumns, boolean serverReverseViewport);
    }
    public interface DataChangedHandler {
        /**
         * Reports a change to the data held. A full subscription reports row keys; a viewport reports table positions,
         * with removed rows at their positions before the update, and added and modified rows at their positions after
         * it.
         *
         * @param rowsAdded the rows added
         * @param rowsRemoved the rows removed
         * @param totalMods the rows modified in any column, never including an added row
         * @param shifted the shifts of row keys, for a full subscription
         * @param modifiedColumnSet the indexes of the columns whose data changed in rows kept; every subscribed column
         *        when the update replaces every row
         * @param modifiedRowsByColumn the rows modified in each column, by column index, null or empty where none were;
         *        null if not tracked
         */
        void onDataChanged(RangeSet rowsAdded, RangeSet rowsRemoved, RangeSet totalMods, ShiftedRange[] shifted,
                BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn);
    }

    protected final ClientTableState state;
    protected final ViewportChangedHandler viewportChangedHandler;
    protected final DataChangedHandler dataChangedHandler;
    protected final RangeSet currentRowSet = RangeSet.empty();

    protected long capacity = 0;
    protected WebColumnData[] destSources;

    protected RangeSet serverViewport;
    protected BitSet serverColumns;
    protected boolean serverReverseViewport;

    protected WebBarrageSubscription(ClientTableState state, ViewportChangedHandler viewportChangedHandler,
            DataChangedHandler dataChangedHandler, WebColumnData[] dataSinks) {
        this.state = state;
        destSources = dataSinks;
        this.viewportChangedHandler = viewportChangedHandler;
        this.dataChangedHandler = dataChangedHandler;
    }

    public abstract void applyUpdates(WebBarrageMessage message);

    /**
     * @return the current size of the table
     */
    public long getCurrentSize() {
        return currentRowSet.size();
    }

    protected void updateServerViewport(RangeSet viewport, BitSet columns, boolean reverseViewport) {
        serverViewport = viewport;
        serverColumns = columns == null || columns.cardinality() == numColumns() ? null : columns;
        serverReverseViewport = reverseViewport;
    }

    /**
     * The table positions a viewport covers in a table of the given size, in ascending order. The server sends a
     * viewport's rows in this order, reversed or not.
     *
     * @param viewport the viewport's positions, counted from the end of the table when reversed; null for none
     * @param reversed whether the viewport is reversed
     * @param tableSize the size of the table
     * @return the table positions within the viewport
     */
    protected static RangeSet viewportPositions(@Nullable RangeSet viewport, boolean reversed, long tableSize) {
        if (viewport == null || tableSize <= 0) {
            return RangeSet.empty();
        }
        if (reversed) {
            return RangeSet.ofRange(0, tableSize - 1).subsetForPositions(viewport, true);
        }
        final RangeSet positions = viewport.copy();
        if (!positions.isEmpty() && positions.getLastRow() >= tableSize) {
            positions.removeRange(new Range(tableSize, positions.getLastRow()));
        }
        return positions;
    }

    protected int numColumns() {
        return getDefinition().getColumns().length;
    }

    private InitialTableDefinition getDefinition() {
        return state.getTableDef();
    }

    public RangeSet getCurrentRowSet() {
        return currentRowSet;
    }

    public RangeSet getServerViewport() {
        return serverViewport;
    }

    public boolean isReversed() {
        return serverReverseViewport;
    }

    /**
     * Reads a value from the table subscription.
     *
     * @param key the row to read in key-space
     * @param col the index of the column to read
     * @return the value read from the table
     */
    public abstract Any getData(long key, int col);

    protected boolean isSubscribedColumn(int ii) {
        return serverColumns == null || serverColumns.get(ii);
    }

    /**
     * @return the indexes of the columns the server sends
     */
    protected BitSet subscribedColumns() {
        if (serverColumns != null) {
            return (BitSet) serverColumns.clone();
        }
        BitSet all = new BitSet(numColumns());
        all.set(0, numColumns());
        return all;
    }

    public static class BlinkImpl extends WebBarrageSubscription {
        enum Mode {
            BLINK, APPEND
        }

        private final Mode mode;

        /**
         * With a server viewport, the table positions of the rows held, which the server sends as offsets within the
         * viewport; empty for a full subscription.
         */
        private RangeSet viewportPositions = RangeSet.empty();

        public BlinkImpl(ClientTableState state, ViewportChangedHandler viewportChangedHandler,
                DataChangedHandler dataChangedHandler, WebColumnData[] dataSinks) {
            super(state, viewportChangedHandler, dataChangedHandler, dataSinks);
            mode = Mode.BLINK;
        }

        @Override
        public void applyUpdates(WebBarrageMessage message) {
            if (message.isSnapshot) {
                updateServerViewport(message.snapshotRowSet, message.snapshotColumns, message.snapshotRowSetIsReversed);
                viewportChangedHandler.onServerViewportChanged(serverViewport, serverColumns, serverReverseViewport);
            }

            assert message.shifted.length == 0;
            for (int i = 0; i < message.modColumnData.length; i++) {
                assert message.modColumnData[i].rowsModified.isEmpty();
            }

            // The last rows received stay until more arrive, except that a new viewport drops rows held for the old one
            if (message.rowsIncluded.isEmpty() && !(message.isSnapshot && serverViewport != null)) {
                return;
            }

            long addedRows = message.rowsIncluded.size();
            RangeSet destinationRowSet;
            if (addedRows == 0) {
                destinationRowSet = RangeSet.empty();
                if (mode == Mode.BLINK) {
                    capacity = 0;
                }
            } else if (mode == Mode.APPEND) {
                destinationRowSet = RangeSet.ofRange(capacity, capacity + addedRows - 1);
                capacity += addedRows;
            } else {
                destinationRowSet = RangeSet.ofRange(0, addedRows - 1);
                capacity = addedRows;
            }
            Arrays.stream(destSources).forEach(s -> s.ensureCapacity(capacity));
            for (int ii = 0; ii < message.addColumnData.length; ii++) {
                if (isSubscribedColumn(ii)) {
                    WebBarrageMessage.AddColumnData column = message.addColumnData[ii];
                    PrimitiveIterator.OfLong destIterator = destinationRowSet.indexIterator();
                    for (int j = 0; j < column.data.size(); j++) {
                        Chunk<Values> chunk = column.data.get(j);
                        destSources[ii].fillFromChunk(chunk, destIterator);
                    }
                    assert !destIterator.hasNext();
                }
            }

            currentRowSet.clear();

            if (serverViewport == null) {
                currentRowSet.addRangeSet(message.rowsAdded);
                state.setSize(message.rowsAdded.size());
                dataChangedHandler.onDataChanged(message.rowsAdded, message.rowsRemoved, RangeSet.empty(),
                        message.shifted, new BitSet(0), null);
                return;
            }

            // A viewport's rows are read by table position, like a non-blink viewport's
            final RangeSet prevViewportPositions = viewportPositions;
            viewportPositions = viewportPositions(serverViewport, serverReverseViewport, message.tableSize);
            if (message.tableSize > 0) {
                currentRowSet.addRange(new Range(0, message.tableSize - 1));
            }
            state.setSize(message.tableSize);
            // Every update replaces all the rows held
            dataChangedHandler.onDataChanged(viewportPositions.copy(), prevViewportPositions, RangeSet.empty(),
                    message.shifted, subscribedColumns(), null);
        }

        @Override
        public Any getData(long key, int col) {
            if (!isSubscribedColumn(col)) {
                throw new NoSuchElementException("No column at index " + col);
            }
            if (serverViewport == null) {
                return destSources[col].get(key);
            }
            long pos = viewportPositions.find(key);
            if (pos < 0) {
                return null;
            }
            return destSources[col].get(pos);
        }
    }

    public static class RedirectedImpl extends WebBarrageSubscription {
        private RangeSet freeset = new RangeSet();
        private final TreeMap<Long, Long> redirectedIndexes = new TreeMap<>();

        public RedirectedImpl(ClientTableState state, ViewportChangedHandler viewportChangedHandler,
                DataChangedHandler dataChangedHandler, WebColumnData[] dataSinks) {
            super(state, viewportChangedHandler, dataChangedHandler, dataSinks);
        }

        @Override
        public void applyUpdates(WebBarrageMessage message) {
            RangeSet populatedRows = serverViewport != null
                    ? currentRowSet.subsetForPositions(serverViewport, serverReverseViewport)
                    : null;

            if (message.isSnapshot) {
                updateServerViewport(message.snapshotRowSet, message.snapshotColumns, message.snapshotRowSetIsReversed);
                viewportChangedHandler.onServerViewportChanged(serverViewport, serverColumns, serverReverseViewport);
            }

            final boolean mightBeInitialSnapshot = getCurrentRowSet().isEmpty() && message.isSnapshot;

            // Apply removes to our local rowset
            currentRowSet.removeRangeSet(message.rowsRemoved);

            RangeSet removed = message.rowsRemoved;
            if (populatedRows != null) {
                // limit the removed rows to what intersect the viewport
                removed = populatedRows.extract(message.rowsRemoved);
            }
            // free rows that are no longer needed
            freeRows(removed);

            // Apply shifts

            // Shift moved rows in the redir index
            boolean hasReverseShift = false;
            final ShiftedRange[] shiftedRanges = message.shifted;
            currentRowSet.applyShifts(shiftedRanges);
            RangeSetBulkHelper populatedRowsetShifter = populatedRows == null ? null
                    : new RangeSetBulkHelper(populatedRows, RangeSetBulkHelper.Operation.APPEND);
            for (int i = shiftedRanges.length - 1; i >= 0; --i) {
                final ShiftedRange shiftedRange = shiftedRanges[i];
                final long offset = shiftedRange.getDelta();
                if (offset < 0) {
                    hasReverseShift = true;
                    continue;
                }

                // test if shift is in populatedRows before continuing
                if (populatedRows != null) {
                    if (!populatedRows.includesAnyOf(shiftedRange.getRange())) {
                        // no rows were included, we can skip updating populatedRows and redirectedIndexes
                        continue;
                    }
                    populatedRows.removeRange(shiftedRange.getRange());
                }
                final NavigableSet<Long> toMove = redirectedIndexes.navigableKeySet()
                        .subSet(shiftedRange.getRange().getFirst(), true, shiftedRange.getRange().getLast(), true);
                // iterate backward and move them forward
                for (Long key : toMove.descendingSet()) {
                    long shiftedKey = key + offset;
                    Long oldValue = redirectedIndexes.put(shiftedKey, redirectedIndexes.remove(key));
                    assert oldValue == null : shiftedKey + " already has a value, " + oldValue;
                    if (populatedRowsetShifter != null) {
                        populatedRowsetShifter.append(shiftedKey);
                    }
                }
            }

            if (hasReverseShift) {
                for (int i = 0; i < shiftedRanges.length; ++i) {
                    final ShiftedRange shiftedRange = shiftedRanges[i];
                    final long offset = shiftedRange.getDelta();
                    if (offset > 0) {
                        continue;
                    }

                    if (populatedRows != null) {
                        if (!populatedRows.includesAnyOf(shiftedRange.getRange())) {
                            // no rows were included, we can skip updating populatedRows and redirectedIndexes
                            continue;
                        }
                        populatedRows.removeRange(shiftedRange.getRange());
                    }
                    final NavigableSet<Long> toMove = redirectedIndexes.navigableKeySet()
                            .subSet(shiftedRange.getRange().getFirst(), true, shiftedRange.getRange().getLast(), true);
                    // iterate forward and move them backward
                    for (Long key : toMove) {
                        long shiftedKey = key + offset;
                        Long oldValue = redirectedIndexes.put(shiftedKey, redirectedIndexes.remove(key));
                        assert oldValue == null : shiftedKey + " already has a value, " + oldValue;
                        if (populatedRowsetShifter != null) {
                            populatedRowsetShifter.append(shiftedKey);
                        }
                    }
                }
            }
            if (populatedRowsetShifter != null) {
                populatedRowsetShifter.flush();
            }

            currentRowSet.addRangeSet(message.rowsAdded);

            RangeSet totalMods = new RangeSet();
            for (int i = 0; i < message.modColumnData.length; i++) {
                WebBarrageMessage.ModColumnData column = message.modColumnData[i];
                totalMods.addRangeSet(column.rowsModified);
            }

            if (!message.rowsIncluded.isEmpty()) {
                if (mightBeInitialSnapshot) {
                    capacity = message.rowsIncluded.size();
                    Arrays.stream(destSources).forEach(s -> s.ensureCapacity(capacity));
                    freeset.addRange(new Range(0, capacity - 1));
                }

                RangeSet destinationRowSet = getFreeRows(message.rowsIncluded.size());

                for (int ii = 0; ii < message.addColumnData.length; ii++) {
                    if (isSubscribedColumn(ii)) {
                        WebBarrageMessage.AddColumnData column = message.addColumnData[ii];
                        PrimitiveIterator.OfLong destIterator = destinationRowSet.indexIterator();

                        for (int j = 0; j < column.data.size(); j++) {
                            Chunk<Values> chunk = column.data.get(j);
                            destSources[ii].fillFromChunk(chunk, destIterator);
                        }
                        assert !destIterator.hasNext();
                    }
                }
                // Add redirection mappings
                PrimitiveIterator.OfLong srcIter = message.rowsIncluded.indexIterator();
                PrimitiveIterator.OfLong destIter = destinationRowSet.indexIterator();
                while (srcIter.hasNext()) {
                    assert destIter.hasNext();
                    redirectedIndexes.put(srcIter.next(), destIter.next());
                }
                assert !destIter.hasNext();
            }

            BitSet modifiedColumnSet = new BitSet(numColumns());
            RangeSet[] modifiedRowsByColumn = new RangeSet[message.modColumnData.length];
            for (int ii = 0; ii < message.modColumnData.length; ii++) {
                WebBarrageMessage.ModColumnData column = message.modColumnData[ii];
                if (column.rowsModified.isEmpty()) {
                    continue;
                }

                modifiedColumnSet.set(ii);
                modifiedRowsByColumn[ii] = column.rowsModified;

                PrimitiveIterator.OfLong destIterator = new PrimitiveIterator.OfLong() {
                    private final PrimitiveIterator.OfLong wrapped = column.rowsModified.indexIterator();

                    @Override
                    public long nextLong() {
                        return redirectedIndexes.get(wrapped.next());
                    }

                    @Override
                    public boolean hasNext() {
                        return wrapped.hasNext();
                    }
                };
                for (int j = 0; j < column.data.size(); j++) {
                    Chunk<Values> chunk = column.data.get(j);
                    destSources[ii].fillFromChunk(chunk, destIterator);
                }
                assert !destIterator.hasNext();
            }
            if (serverViewport != null && populatedRows != null) {
                RangeSet newPopulated = currentRowSet.subsetForPositions(serverViewport, serverReverseViewport);
                populatedRows.removeRangeSet(newPopulated);
                freeRows(populatedRows);
            }

            state.setSize(currentRowSet.size());
            dataChangedHandler.onDataChanged(message.rowsAdded, removed, totalMods, message.shifted,
                    modifiedColumnSet, modifiedRowsByColumn);
        }

        @Override
        public Any getData(long key, int col) {
            if (!isSubscribedColumn(col)) {
                throw new NoSuchElementException("No column at index " + col);
            }
            return this.destSources[col].get(redirectedIndexes.get(key));
        }

        private RangeSet getFreeRows(long size) {
            if (size <= 0) {
                return RangeSet.empty();
            }
            boolean needsResizing = false;
            final RangeSet result;
            if (capacity == 0) {
                capacity = Long.highestOneBit(Math.max(size * 2, 8));
                freeset.addRange(new Range(0, capacity - 1));
                needsResizing = true;
            } else {
                if (freeset.size() < size) {
                    long usedSlots = capacity - freeset.size();
                    long prevCapacity = capacity;

                    do {
                        capacity *= 2;
                    } while ((capacity - usedSlots) < size);
                    freeset.addRange(new Range(prevCapacity, capacity - 1));
                    needsResizing = true;
                }
            }
            if (needsResizing) {
                Arrays.stream(destSources).forEach(s -> s.ensureCapacity(capacity));
            }
            result = freeset.subsetForPositions(RangeSet.ofRange(0, size - 1), false);
            freeset.removeRange(new Range(0, result.getLastRow()));
            assert result.size() == size : result.size() + " == " + size;
            return result;
        }

        private void freeRows(RangeSet removed) {
            RangeSetBulkHelper reusableHelper = new RangeSetBulkHelper(freeset, RangeSetBulkHelper.Operation.APPEND);
            removed.indexIterator().forEachRemaining((long index) -> {
                Long dest = redirectedIndexes.remove(index);
                if (dest != null) {
                    reusableHelper.append(dest);
                }
            });
            reusableHelper.flush();
        }
    }

    public static class ViewportImpl extends WebBarrageSubscription {
        private long tableSize = 0;
        /** The table positions of the rows held, which the server sends as offsets within the viewport. */
        private RangeSet viewportPositions = RangeSet.empty();

        public ViewportImpl(ClientTableState state, ViewportChangedHandler viewportChangedHandler,
                DataChangedHandler dataChangedHandler, WebColumnData[] dataSinks) {
            super(state, viewportChangedHandler, dataChangedHandler, dataSinks);
            serverViewport = RangeSet.empty();
        }

        @Override
        public long getCurrentSize() {
            return tableSize;
        }

        @Override
        public RangeSet getCurrentRowSet() {
            if (tableSize <= 0) {
                return RangeSet.empty();
            }
            return RangeSet.ofRange(0, tableSize - 1);
        }

        @Override
        public void applyUpdates(WebBarrageMessage message) {
            final BitSet prevServerColumns = serverColumns == null ? null : (BitSet) serverColumns.clone();
            final boolean prevReverseViewport = serverReverseViewport;
            assert message.tableSize >= 0;
            tableSize = message.tableSize;

            if (message.isSnapshot) {
                updateServerViewport(message.snapshotRowSet, message.snapshotColumns, message.snapshotRowSetIsReversed);
                viewportChangedHandler.onServerViewportChanged(serverViewport, serverColumns, serverReverseViewport);
            }
            final RangeSet prevViewportPositions = viewportPositions;
            viewportPositions = viewportPositions(serverViewport, serverReverseViewport, tableSize);

            // Update the currentRowSet; we're guaranteed to be flat
            assert currentRowSet.isFlat();
            final long prevSize = currentRowSet.size();
            assert prevSize == prevViewportPositions.size() : prevSize + " == " + prevViewportPositions.size();

            // The server sends a snapshot's rows as a change from the rows held, except after columns are added or the
            // direction changes: then it considers the rows held invalid, and sends every row of the viewport without
            // listing the rows held as removed. Remove them all then, so the rows held always match the viewport.
            final RangeSet rowsRemoved;
            if (message.isSnapshot && prevSize > 0
                    && (serverReverseViewport != prevReverseViewport || columnsAdded(prevServerColumns))) {
                rowsRemoved = RangeSet.ofRange(0, prevSize - 1);
            } else {
                rowsRemoved = message.rowsRemoved;
            }

            final long newSize = prevSize - rowsRemoved.size() + message.rowsAdded.size();
            if (prevSize < newSize) {
                currentRowSet.addRange(new Range(prevSize, newSize - 1));
            } else if (prevSize > newSize) {
                currentRowSet.removeRange(new Range(newSize, prevSize - 1));
            }
            assert currentRowSet.isFlat();
            assert newSize == viewportPositions.size() : newSize + " == " + viewportPositions.size();

            for (int ii = 0; ii < message.addColumnData.length; ii++) {
                final WebBarrageMessage.AddColumnData column = message.addColumnData[ii];
                final boolean prevSubscribed = prevServerColumns == null || prevServerColumns.get(ii);
                final boolean currSubscribed = serverColumns == null || serverColumns.get(ii);

                if (!currSubscribed && prevSubscribed && prevSize > 0) {
                    destSources[ii].applyUpdate(column.data, RangeSet.empty(), RangeSet.ofRange(0, prevSize - 1));
                    continue;
                }

                if (!message.rowsAdded.isEmpty() || !rowsRemoved.isEmpty()) {
                    if (prevSubscribed && currSubscribed) {
                        destSources[ii].applyUpdate(column.data, message.rowsAdded, rowsRemoved);
                    } else if (currSubscribed) {
                        // this column is a new subscription
                        destSources[ii].applyUpdate(column.data, message.rowsAdded, RangeSet.empty());
                    }
                }
            }

            // Report the change by table position: the removed rows where they were, and the rest where they are now
            final RangeSet removedPositions = prevViewportPositions.subsetForPositions(rowsRemoved, false);
            final RangeSet addedPositions = viewportPositions.subsetForPositions(message.rowsAdded, false);

            final RangeSet totalMods = new RangeSet();
            final RangeSet[] modifiedRowsByColumn = new RangeSet[message.modColumnData.length];
            final BitSet modifiedColumnSet = new BitSet(numColumns());
            for (int ii = 0; ii < message.modColumnData.length; ii++) {
                WebBarrageMessage.ModColumnData column = message.modColumnData[ii];
                if (!isSubscribedColumn(ii) || column.rowsModified.isEmpty()) {
                    continue;
                }

                for (int j = 0; j < column.data.size(); j++) {
                    Chunk<Values> chunk = column.data.get(j);
                    destSources[ii].fillFromChunk(chunk, column.rowsModified.indexIterator());
                }

                assert column.rowsModified.getLastRow() < newSize : column.rowsModified + " within " + newSize;
                final RangeSet modifiedPositions = viewportPositions.subsetForPositions(column.rowsModified, false);
                // The server sends an added row's data in full, never also as modified; keep the sets apart regardless
                modifiedPositions.removeRangeSet(addedPositions);
                if (!modifiedPositions.isEmpty()) {
                    modifiedColumnSet.set(ii);
                    modifiedRowsByColumn[ii] = modifiedPositions;
                    totalMods.addRangeSet(modifiedPositions);
                }
            }
            if ((message.isSnapshot || !addedPositions.isEmpty())
                    && removedPositions.size() == prevViewportPositions.size()
                    && addedPositions.size() == viewportPositions.size()) {
                // Every row was replaced, carrying every subscribed column, including any just subscribed
                modifiedColumnSet.or(subscribedColumns());
            }

            state.setSize(message.tableSize);
            dataChangedHandler.onDataChanged(addedPositions, removedPositions, totalMods, new ShiftedRange[0],
                    modifiedColumnSet, modifiedRowsByColumn);
        }

        /**
         * @param prevServerColumns the columns the server sent before, null for all
         * @return whether the server now sends a column it did not before
         */
        private boolean columnsAdded(@Nullable BitSet prevServerColumns) {
            if (prevServerColumns == null) {
                return false;
            }
            BitSet added = subscribedColumns();
            added.andNot(prevServerColumns);
            return !added.isEmpty();
        }

        @Override
        public Any getData(long key, int col) {
            if (!isSubscribedColumn(col)) {
                throw new NoSuchElementException("No column at index " + col);
            }
            long pos = viewportPositions.find(key);
            if (pos < 0) {
                return null;
            }
            return this.destSources[col].get(pos);
        }
    }

    /**
     * Helper to avoid appending many times when modifying indexes. The append() method should be called for each key
     * <i>in order</i> to ensure that addRange/removeRange isn't called excessively. When no more items will be added,
     * flush() must be called.
     */
    private static class RangeSetBulkHelper {
        enum Operation {
            APPEND, REMOVE
        }

        private final RangeSet rangeSet;
        private final Operation operation;

        private long currentFirst = -1;
        private long currentLast;

        public RangeSetBulkHelper(final RangeSet rangeSet, Operation operation) {
            this.rangeSet = rangeSet;
            this.operation = operation;
        }

        public void append(long key) {
            assert key >= 0;

            if (currentFirst == -1) {
                // first key to be added, move both first and last
                currentFirst = key;
                currentLast = key;
            } else if (key == currentLast + 1) {
                // key appends to our current range
                currentLast = key;
            } else if (key == currentFirst - 1) {
                // key appends to our current range
                currentFirst = key;
            } else {
                // existing range doesn't match the new item, finish the old range and start a new one
                if (operation == Operation.APPEND) {
                    rangeSet.addRange(new Range(currentFirst, currentLast));
                } else {
                    rangeSet.removeRange(new Range(currentFirst, currentLast));
                }
                currentFirst = key;
                currentLast = key;
            }
        }

        public void appendRange(Range range) {
            if (currentFirst == -1) {
                currentFirst = range.getFirst();
                currentLast = range.getLast();
            } else if (range.getFirst() == currentLast + 1) {
                currentLast = range.getLast();
            } else if (range.getLast() == currentFirst - 1) {
                currentFirst = range.getFirst();
            } else {
                if (operation == Operation.APPEND) {
                    rangeSet.addRange(new Range(currentFirst, currentLast));
                } else {
                    rangeSet.removeRange(new Range(currentFirst, currentLast));
                }
                currentFirst = range.getFirst();
                currentLast = range.getLast();
            }
        }

        public void flush() {
            if (currentFirst != -1) {
                if (operation == Operation.APPEND) {
                    rangeSet.addRange(new Range(currentFirst, currentLast));
                } else {
                    rangeSet.removeRange(new Range(currentFirst, currentLast));
                }
                currentFirst = -1;
            }
        }
    }

}
