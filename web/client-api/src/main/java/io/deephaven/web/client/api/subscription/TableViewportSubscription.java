//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.subscription;

import com.vertispan.tsdefs.annotations.TsName;
import com.vertispan.tsdefs.annotations.TsTypeRef;
import elemental2.core.JsArray;
import elemental2.promise.Promise;
import io.deephaven.proto.backplane.grpc.ConfigValue;
import io.deephaven.proto.backplane.grpc.FlattenRequest;
import io.deephaven.web.client.api.Column;
import io.deephaven.web.client.api.JsRangeSet;
import io.deephaven.web.client.api.JsTable;
import io.deephaven.web.client.api.TableData;
import io.deephaven.web.client.api.WorkerConnection;
import io.deephaven.web.client.api.event.Event;
import io.deephaven.web.client.fu.JsLog;
import io.deephaven.web.client.fu.LazyPromise;
import io.deephaven.web.client.state.ClientTableState;
import io.deephaven.web.shared.data.Range;
import io.deephaven.web.shared.data.RangeSet;
import io.deephaven.web.shared.data.ShiftedRange;
import io.deephaven.web.shared.fu.RemoverFn;
import jsinterop.annotations.JsMethod;
import jsinterop.annotations.JsNullable;
import org.jspecify.annotations.Nullable;
import jsinterop.annotations.JsOptional;
import jsinterop.annotations.JsProperty;
import jsinterop.base.Js;
import jsinterop.base.JsPropertyMap;

import java.util.BitSet;
import java.util.Comparator;
import java.util.Iterator;

import static io.deephaven.web.client.api.JsTable.EVENT_ROWADDED;
import static io.deephaven.web.client.api.JsTable.EVENT_ROWREMOVED;
import static io.deephaven.web.client.api.JsTable.EVENT_ROWUPDATED;

/**
 * This object serves as a "handle" to a subscription, allowing it to be acted on directly or canceled outright. If you
 * retain an instance of this, you have two choices - either only use it to call {@link #close()} on it to stop the
 * {@link JsTable table}'s viewport without creating a new one, or listen directly to this object instead of the table
 * for data events, and always call {@link #close()} when finished. Calling any method on this object other than
 * {@link #close()} will result in it continuing to live on after {@link JsTable#setViewport(double, double)
 * setViewport} is called on the original table, or after the table is modified.
 */
@TsName(namespace = "dh")
public class TableViewportSubscription extends AbstractTableSubscription {
    /**
     * The connection to the server was lost. No {@code updated} events fire until it is back. The viewport is re-sent
     * automatically; {@link #EVENT_RECONNECT} fires when the server reconnects, or {@link #EVENT_RECONNECTFAILED} fires
     * if it cannot.
     */
    @JsProperty(namespace = "dh.TableViewportSubscription")
    public static final String EVENT_DISCONNECT = JsTable.EVENT_DISCONNECT;
    /**
     * The connection is back and the viewport has been re-sent to the server; data follows in {@code updated} events.
     */
    @JsProperty(namespace = "dh.TableViewportSubscription")
    public static final String EVENT_RECONNECT = JsTable.EVENT_RECONNECT;
    /**
     * The server-side table this viewport reads could not be re-established after a reconnect. The subscription is
     * closed; create a new one from a live table. {@code event.detail} describes the failure. This says nothing about
     * the connection as a whole.
     */
    @JsProperty(namespace = "dh.TableViewportSubscription")
    public static final String EVENT_RECONNECTFAILED = JsTable.EVENT_RECONNECTFAILED;
    /**
     * The server ended this viewport with an error; {@code event.detail} is the server's message. The subscription is
     * closed and no more data will come; such failures are not recoverable, create a new one. A viewport owned by a
     * table also reports this on the table.
     */
    @JsProperty(namespace = "dh.TableViewportSubscription")
    public static final String EVENT_REQUEST_FAILED = JsTable.EVENT_REQUEST_FAILED;

    private DataOptions.ViewportSubscriptionOptions options;
    private double refresh;
    private int previewListLengthLimit;

    private final JsTable original;
    private final RemoverFn reconnectSubscription;

    /** The initial state of the provided table, before flattening. */
    private final ClientTableState initialState;

    /**
     * {@code true} if the sub is set up to not close the underlying table once the original table is done with it,
     * otherwise {@code false}.
     */
    private boolean originalActive = true;
    /**
     * {@code true} if the developer has called methods directly on the subscription, otherwise {@code false}.
     */
    private boolean retained;

    private UpdateEventData viewportData;

    /** Whether the rows held changed since the last {@code updated} event without an event reporting it. */
    private boolean updatesSkipped;

    public static TableViewportSubscription make(DataOptions.ViewportSubscriptionOptions options, JsTable jsTable) {
        return make(options, jsTable.getConnection(), jsTable.state(), jsTable);
    }

    /**
     * Creates a viewport subscription on a state. {@code original} is the {@link JsTable} the subscription forwards
     * events to and follows across a reconnect, or {@code null} for a table that has no such owner, such as a
     * {@link io.deephaven.web.client.api.JsResolvedTable}.
     */
    public static TableViewportSubscription make(DataOptions.ViewportSubscriptionOptions options,
            WorkerConnection connection, ClientTableState tableState, @Nullable JsTable original) {
        ClientTableState previewedState =
                TableSubscription.createPreview(connection, tableState, options.previewOptions);

        ClientTableState stateToSubscribe;
        ConfigValue flattenViewport = connection.getServerConfigValue("web.flattenViewports");
        if (flattenViewport != null && flattenViewport.hasStringValue()
                && "true".equalsIgnoreCase(flattenViewport.getStringValue())) {
            stateToSubscribe = connection.newState((callback, newState) -> {
                FlattenRequest flatten = FlattenRequest.newBuilder()
                        .setSourceId(previewedState.getHandle().makeTableReference())
                        .setResultId(newState.getHandle().makeTicket())
                        .build();
                connection.tableServiceClient().flatten(flatten, callback);
            }, "flatten");
            stateToSubscribe.refetch().then(result -> null, err -> null);
        } else {
            stateToSubscribe = previewedState;
        }

        TableViewportSubscription sub = new TableViewportSubscription(stateToSubscribe, connection, original);
        sub.setInternalViewport(options);
        return sub;
    }

    public TableViewportSubscription(ClientTableState state, WorkerConnection connection,
            @Nullable JsTable existingTable) {
        super(SubscriptionType.VIEWPORT_SUBSCRIPTION, state, connection);
        this.original = existingTable;

        if (existingTable == null) {
            // No owning table: nothing to forward events to. The reviver revives this subscription directly, as a
            // retainer of the state, once the state is usable again.
            originalActive = false;
            initialState = state;
            reconnectSubscription = null;
        } else {
            initialState = existingTable.state();
            this.reconnectSubscription = existingTable.addEventListener(JsTable.EVENT_RECONNECT, e -> {
                if (existingTable.state() == initialState) {
                    revive();
                }
            });
        }
    }

    // Expose this as public
    @Override
    public void revive() {
        super.revive();
    }

    @Override
    protected void sendFirstSubscriptionRequest() {
        setInternalViewport(options);
    }

    /**
     * Reports the unknown column but stays open: a later {@code update} or {@code setViewport} with columns that exist
     * sends the first request on the stream already open.
     */
    @Override
    protected void unknownColumn(String message) {
        failureHandled(message);
    }

    @Override
    protected void onUpdateSkipped() {
        updatesSkipped = true;
    }

    @Override
    protected void notifyUpdate(RangeSet rowsAdded, RangeSet rowsRemoved, RangeSet totalMods, ShiftedRange[] shifted,
            BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
        final UpdateEventData previous = this.viewportData;
        if (previous != null && (updatesSkipped || previous.subscription != barrageSubscription)) {
            // The rows changed without an event while a new viewport or columns were pending, or the subscription was
            // re-created after a reconnect, so this update does not follow on from the last event: replace every row
            // that event reported
            rowsRemoved = previous.fullRowSet.getRange();
            rowsAdded = transformRowsetForConsumer(barrageSubscription.getCurrentRowSet(),
                    barrageSubscription.getServerViewport(), barrageSubscription.isReversed());
            totalMods = RangeSet.empty();
            modifiedColumnSet = makeColumnBitset(getColumns());
            modifiedRowsByColumn = null;
        }
        updatesSkipped = false;

        // viewport subscriptions are sometimes required to notify of size change events
        if (rowsAdded.size() != rowsRemoved.size() && originalActive) {
            fireEvent(JsTable.EVENT_SIZECHANGED, size());
        }
        UpdateEventData detail = new ViewportEventData(barrageSubscription, rowStyleColumn, getColumns(), rowsAdded,
                rowsRemoved, totalMods, shifted, modifiedColumnSet, modifiedRowsByColumn);

        detail.setOffset(firstViewportPosition(detail));
        this.viewportData = detail;
        super.fireEvent(new Event<>(EVENT_UPDATED, detail));
        if (isForwardingToOriginal()) {
            original.fireEvent(new Event<>(EVENT_UPDATED, updateForOriginal(detail, previous)));
        }

        // In the order a consumer can apply them to a list as they arrive: removals from the last position, so each
        // leaves the positions still to remove in place, then additions from the first, so each lands where it belongs
        fireLegacyEventOnRowsetEntries(EVENT_ROWREMOVED, detail, rowsRemoved, true);
        fireLegacyEventOnRowsetEntries(EVENT_ROWADDED, detail, rowsAdded, false);
        fireLegacyEventOnRowsetEntries(EVENT_ROWUPDATED, detail, totalMods, false);
    }

    /**
     * The update to fire on the original table. The table's listeners may hold rows that a different subscription
     * reported, such as the one before the table was sorted or filtered, or miss updates this subscription did not
     * forward; then the update replaces every row they hold, rather than describing a change from rows they never saw.
     *
     * @param detail the update this subscription fires
     * @param previous the update this subscription fired before it, null if none
     */
    private UpdateEventData updateForOriginal(UpdateEventData detail, @Nullable UpdateEventData previous) {
        UpdateEventData tableHolds = original.replaceLastViewportUpdate(detail);
        if (tableHolds == previous) {
            return detail;
        }
        RangeSet removed = tableHolds == null ? RangeSet.empty() : tableHolds.fullRowSet.getRange();
        UpdateEventData replacement = new ViewportEventData(barrageSubscription, rowStyleColumn, getColumns(),
                detail.fullRowSet.getRange(), removed, RangeSet.empty(), new ShiftedRange[0],
                makeColumnBitset(getColumns()), null);
        replacement.setOffset(detail.getOffset());
        return replacement;
    }

    /**
     * The table position of the viewport's first row. A reversed viewport counts back from the end of the table, so its
     * first row is the first one shown, or 0 when none are.
     */
    private long firstViewportPosition(UpdateEventData detail) {
        if (!barrageSubscription.isReversed()) {
            return viewportRowSet.getFirstRow();
        }
        RangeSet shown = detail.fullRowSet.getRange();
        return shown.isEmpty() ? 0 : shown.getFirstRow();
    }

    /**
     * Fires a legacy row event for each position in the rowset. The {@code index} of each is the table position; the
     * {@code row} reads the data now at that position, so for a removed row it no longer holds that row's values.
     */
    private void fireLegacyEventOnRowsetEntries(String eventName, UpdateEventData updateEventData, RangeSet rowset,
            boolean descending) {
        if (!hasListeners(eventName) || rowset.isEmpty()) {
            return;
        }
        if (descending) {
            for (Iterator<Range> it = rowset.reverseRangeIterator(); it.hasNext();) {
                Range range = it.next();
                for (long row = range.getLast(); row >= range.getFirst(); row--) {
                    fireLegacyEvent(eventName, updateEventData, row);
                }
            }
        } else {
            rowset.indexIterator().forEachRemaining((long row) -> fireLegacyEvent(eventName, updateEventData, row));
        }
    }

    private void fireLegacyEvent(String eventName, UpdateEventData updateEventData, long row) {
        SubscriptionRow rowObj = (SubscriptionRow) updateEventData.get(row);
        fireEvent(eventName, JsPropertyMap.of("row", rowObj, "index", (double) row));
    }

    @Override
    public <T> void fireEvent(Event<T> e) {
        switch (e.getType()) {
            case EVENT_DISCONNECT:
            case EVENT_RECONNECT:
            case EVENT_RECONNECTFAILED:
                // The table reports its own lifecycle; these describe only this subscription
                super.fireEvent(e);
                return;
            default:
                refire(e);
        }
    }

    @Override
    public boolean hasListeners(String name) {
        if (originalActive && initialState == original.state()) {
            if (original.hasListeners(name)) {
                return true;
            }
        }
        return super.hasListeners(name);
    }

    /**
     * Utility to fire an event on this object and also optionally on the parent if still active. All {@code fireEvent}
     * overloads dispatch to this.
     *
     * @param e The event to fire.
     * @param <T> The type of the custom event data.
     */
    private <T> void refire(Event<T> e) {
        // explicitly calling super.fireEvent to avoid calling ourselves recursively
        super.fireEvent(e);
        if (isForwardingToOriginal()) {
            original.fireEvent(e);
        }
    }

    /**
     * Whether events are also fired on the table that created this subscription.
     */
    private boolean isForwardingToOriginal() {
        // When the states fail to match, it probably means that the original's state was paused, but we're still
        // holding on to it. Since we haven't been internalClose()d yet, that means we're still waiting for
        // the new state to resolve or fail, so we can be restored, or stopped. In theory, we should put this
        // assert back, and make the pause code also tell us to pause.
        // assert initialState == original.state() : "Table owning this viewport subscription forgot to release it";
        return originalActive && initialState == original.state();
    }

    public void retainForExternalUse() {
        retained = true;
    }

    /**
     * Changes the rows and {@link Column columns} set on this viewport. This cannot be used to change the update
     * interval.
     * 
     * @param firstRow the first row to make visible in the viewport
     * @param lastRow the last row to make visible in the viewport
     * @param columns the columns to show in the viewport
     * @param updateIntervalMs has no effect
     * @param isReverseViewport {@code true} to start the viewport offset from the end of the table, such as to pin the
     *        scroll to the bottom of a ticking table
     * @deprecated use {@link #update(Object)} instead
     */
    @Deprecated
    @JsMethod
    public void setViewport(double firstRow, double lastRow, @JsOptional @JsNullable Column[] columns,
            @JsOptional @JsNullable Double updateIntervalMs,
            @JsOptional @JsNullable Boolean isReverseViewport) {
        retainForExternalUse();
        setInternalViewport(RangeSet.ofRange((long) firstRow, (long) lastRow), columns, updateIntervalMs,
                isReverseViewport);
    }

    /**
     * Update the options for this viewport subscription. This cannot alter the update interval or preview options.
     * 
     * @param options The subscription options; see {@link DataOptions.ViewportSubscriptionOptions} for details.
     */
    @JsMethod
    public void update(@TsTypeRef(DataOptions.ViewportSubscriptionOptions.class) Object options) {
        retainForExternalUse();
        DataOptions.ViewportSubscriptionOptions copy = DataOptions.ViewportSubscriptionOptions.of(options);
        if (copy.updateIntervalMs != null && copy.updateIntervalMs != this.refresh) {
            throw new IllegalArgumentException(
                    "Can't change updateIntervalMs on a later call to setViewport, it must be consistent or omitted");
        }
        if (copy.previewOptions != null) {
            throw new IllegalArgumentException("Can't change preview options on an existing viewport subscription");
        }
        if (copy.columns == null) {
            throw new IllegalArgumentException("Missing 'columns' property in viewport subscription options");
        }
        setInternalViewport(copy);
    }

    public void setInternalViewport(RangeSet rows, Column[] columns, Double updateIntervalMs,
            Boolean isReverseViewport) {
        DataOptions.ViewportSubscriptionOptions options = new DataOptions.ViewportSubscriptionOptions();

        if (columns == null) {
            columns = state().getColumns();
        }

        options.rows = Js.uncheckedCast(new JsRangeSet(rows));
        options.columns = Js.uncheckedCast(columns);
        options.updateIntervalMs = updateIntervalMs;
        options.isReverseViewport = isReverseViewport;

        setInternalViewport(options);
    }

    public void setInternalViewport(DataOptions.ViewportSubscriptionOptions options) {
        // Until we've created the stream, we just cache the requested viewport
        if (status == Status.STARTING) {
            if (this.options == null) {
                // The first call fixes the two properties that cannot change later
                this.refresh = options.updateIntervalMs == null ? 1000.0 : options.updateIntervalMs;
                this.previewListLengthLimit = getPreviewListLengthLimit(options);
            } else {
                // A later call before the stream exists, or while it is being re-established, follows the same
                // rules as a running one
                keepUpdateInterval(options);
            }

            // Track the rest of the latest options for later use
            this.options = options;
            return;
        }
        // Even though columns "must not be null", we allow it to be null here to mean "all columns" for the legacy
        // setViewport calls.
        if (options.columns == null) {
            // Null columns means the user wants all columns, only supported on viewports. This can't be done until the
            // CTS has resolved. Only supported for legacy setViewport calls, not createViewportSubscription()/update().
            options.columns = Js.uncheckedCast(state().getColumns());
        } else {
            // If columns were provided, resolve any names to Column instances and sort by index to ensure a
            // consistent order with the original table.
            JsArray<Column> columns = state().mapToColumns(options.columns);
            columns.sort(Comparator.comparing(Column::getIndex)::compare);
            options.columns = Js.cast(columns);
        }
        keepUpdateInterval(options);
        if (options.isReverseViewport == null) {
            options.isReverseViewport = false;
        }
        // Keep the latest viewport, so a revive re-sends where the viewport was, not where it started
        this.options = options;
        try {
            this.sendBarrageSubscriptionRequest(options.rows.asRangeSet().getRange(),
                    Js.uncheckedCast(options.columns),
                    options.updateIntervalMs, options.isReverseViewport, previewListLengthLimit);
        } catch (Exception e) {
            fireEvent(JsTable.EVENT_REQUEST_FAILED, e.getMessage());
        }
    }

    /**
     * A later call may repeat the update interval or omit it; omitted means unchanged, since the interval cannot change
     * once set.
     */
    private void keepUpdateInterval(DataOptions.ViewportSubscriptionOptions options) {
        if (options.updateIntervalMs != null && refresh != options.updateIntervalMs) {
            throw new IllegalArgumentException(
                    "Can't change refreshIntervalMs on a later call to setViewport, it must be consistent or omitted");
        }
        if (options.updateIntervalMs == null) {
            options.updateIntervalMs = this.options.updateIntervalMs;
        }
    }

    /**
     * Stops this viewport from running, stopping all events on itself and on the {@link JsTable table} that created it.
     */
    @JsMethod
    public void close() {
        if (isClosed()) {
            JsLog.warn("TableViewportSubscription.close called on subscription that's already done.");
        }
        retained = false;

        // Instead of calling super.close(), we delegate to internalClose()
        internalClose();
    }

    /**
     * Internal API method to indicate that the {@code Table} itself has no further use for this. The subscription
     * should stop forwarding events and optionally close the underlying table/subscription.
     */
    public void internalClose() {
        // indicate that the base table shouldn't get events anymore, even if it is still retained elsewhere
        originalActive = false;

        if (reconnectSubscription != null) {
            reconnectSubscription.remove();
        }

        if (retained || isClosed()) {
            // the JsTable has indicated it is no longer interested in this viewport, but other calling
            // code has retained it, keep it open for now.
            return;
        }

        super.close();
    }

    /**
     * Gets the data currently visible in this viewport, as a {@link ViewportData}.
     * 
     * @return Promise of {@link TableData}.
     */
    @JsMethod
    public Promise<@TsTypeRef(ViewportData.class) UpdateEventData> getViewportData() {
        retainForExternalUse();
        return getInternalViewportData();
    }

    public Promise<@TsTypeRef(ViewportData.class) UpdateEventData> getInternalViewportData() {
        if (isSubscriptionReady()) {
            return Promise.resolve(viewportData);
        }
        final LazyPromise<UpdateEventData> promise = new LazyPromise<>();
        addEventListenerOneShot(EVENT_UPDATED, ignored -> promise.succeed(viewportData));
        return promise.asPromise();
    }

    /**
     * @deprecated Use {@link JsTable#createSnapshot(Object)} instead
     */
    @JsMethod
    @Deprecated
    public Promise<TableData> snapshot(JsRangeSet rows, Column[] columns) {
        retainForExternalUse();
        DataOptions.SnapshotOptions options = new DataOptions.SnapshotOptions();
        options.previewOptions = new DataOptions.PreviewOptions();
        options.previewOptions.convertArrayToString = true;
        options.previewOptions.array = 0.0;
        options.rows = Js.uncheckedCast(rows);
        if (columns == null) {
            columns = state().getColumns();
        }
        options.columns = Js.uncheckedCast(columns);
        options.isReverseViewport = false;
        if (original != null) {
            return original.createSnapshot(options);
        }
        return createSnapshot(connection(), state(), options);
    }
}
