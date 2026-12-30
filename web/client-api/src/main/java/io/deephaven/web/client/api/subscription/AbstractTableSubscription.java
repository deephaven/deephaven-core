//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.subscription;

import com.google.flatbuffers.FlatBufferBuilder;
import com.google.protobuf.ByteStringAccess;
import com.vertispan.tsdefs.annotations.TsIgnore;
import elemental2.core.JsArray;
import elemental2.core.ReadonlyArray;
import elemental2.promise.Promise;
import io.deephaven.barrage.flatbuf.BarrageMessageType;
import io.deephaven.barrage.flatbuf.BarrageSnapshotRequest;
import io.deephaven.barrage.flatbuf.BarrageSubscriptionRequest;
import io.deephaven.extensions.barrage.BarrageSnapshotOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.util.mutable.MutableLong;
import io.deephaven.flightjs.protocol.BrowserFlight;
import io.deephaven.proto.backplane.grpc.ApplyPreviewColumnsRequest;
import io.deephaven.web.client.api.Column;
import io.deephaven.web.client.api.Format;
import io.deephaven.web.client.api.JsRangeSet;
import io.deephaven.web.client.api.JsTable;
import io.deephaven.web.client.api.LongWrapper;
import io.deephaven.web.client.api.TableData;
import io.deephaven.web.client.api.WorkerConnection;
import io.deephaven.web.client.api.barrage.CompressedRangeSetReader;
import io.deephaven.web.client.api.barrage.WebBarrageMessage;
import io.deephaven.web.client.api.barrage.WebBarrageMessageReader;
import io.deephaven.web.client.api.barrage.WebBarrageUtils;
import io.deephaven.web.client.api.barrage.data.WebBarrageSubscription;
import io.deephaven.web.client.api.barrage.stream.BiDiStream;
import io.deephaven.web.client.api.event.HasEventHandling;
import io.deephaven.web.client.fu.JsSettings;
import io.deephaven.web.client.fu.LazyPromise;
import io.deephaven.web.client.state.ClientTableState;
import io.deephaven.web.client.state.Revivable;
import io.deephaven.web.shared.data.RangeSet;
import io.deephaven.web.shared.data.ShiftedRange;
import io.deephaven.web.shared.fu.JsRunnable;
import jsinterop.annotations.JsMethod;
import jsinterop.annotations.JsProperty;
import jsinterop.base.Any;
import jsinterop.base.Js;
import org.apache.arrow.flight.impl.Flight;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.NoSuchElementException;

/**
 * Superclass of various subscription types, allowing specific implementations to customize behavior for their needs.
 * <p>
 * Instances are not ready to use right away, owing to the fact that we need to wait both for the provided state to
 * resolve (so that we have the table schema, know what kind of subscription we will make, and know what column types
 * will be resolves), and because until the subscription has finished being set up, we will not have received the size
 * of the table. When closed, it cannot be reused again.
 * <p>
 * This is also a base class for types exposed to JS.
 * <p>
 * This is a rough analog of the JVM's {@code BarrageSubscriptionImpl} class. In contrast to the JVM code, this is
 * exposed to api consumers, rather than wrapping in a Table type, as it handles the barrage stream and provides events
 * that client code can listen to.
 */
@TsIgnore
public abstract class AbstractTableSubscription extends HasEventHandling implements Revivable {
    /**
     * Indicates that some new data is available on the client, either an initial snapshot or a delta update. The
     * <b>detail</b> field of the event will contain a TableSubscriptionEventData detailing what has changed, or
     * allowing access to the entire range of items currently in the subscribed columns.
     */
    public static final String EVENT_UPDATED = "updated";

    public static ClientTableState createPreview(WorkerConnection connection, ClientTableState tableState,
            DataOptions.PreviewOptions previewOptions) {
        ClientTableState previewedState = connection.newState((callback, newState) -> {
            ApplyPreviewColumnsRequest.Builder applyPreviewRequest = ApplyPreviewColumnsRequest.newBuilder()
                    .setSourceId(tableState.getHandle().makeTableReference())
                    .setResultId(newState.getHandle().makeTicket());

            if (previewOptions != null && previewOptions.convertArrayToString != null
                    && previewOptions.convertArrayToString) {
                applyPreviewRequest.setConvertArrays(true);
            }
            applyPreviewRequest.addAllUnpreviewedTypes(Arrays.asList(
                    "byte",
                    "java.lang.Byte",
                    "char",
                    "java.lang.Character",
                    "short",
                    "java.lang.Short",
                    "int",
                    "java.lang.Integer",
                    "long",
                    "java.lang.Long",
                    "float",
                    "java.lang.Float",
                    "double",
                    "java.lang.Double",
                    "boolean",
                    "java.lang.Boolean",
                    "java.lang.String",
                    "java.math.BigDecimal",
                    "java.math.BigInteger",
                    "java.time.Instant",
                    "java.time.LocalDate",
                    "java.time.LocalTime",
                    "java.time.ZonedDateTime"));

            connection.tableServiceClient().applyPreviewColumns(applyPreviewRequest.build(), callback);
        }, "preview");
        previewedState.refetch().then(result -> null, err -> null);
        return previewedState;
    }

    public static int getPreviewListLengthLimit(DataOptions options) {
        if (options.previewOptions != null && options.previewOptions.array != null) {
            return (int) (double) options.previewOptions.array + 1;
        }
        return 0;
    }

    protected enum Status {
        /** Waiting for some prerequisite before we can use it for the first time. */
        STARTING,
        /** All prerequisites are met, waiting for the first snapshot to be returned. */
        SUBSCRIPTION_REQUESTED,
        /** Successfully created, not waiting for any messages to be accurate. */
        ACTIVE,
        /** Waiting for an update to return from being active to being active again. */
        PENDING_UPDATE,
        /** Closed or otherwise stopped, cannot be used again. */
        DONE;
    }

    private final SubscriptionType subscriptionType;
    private final ClientTableState state;
    private final WorkerConnection connection;
    protected int rowStyleColumn;
    private JsArray<Column> columns;
    private BitSet columnBitSet;
    protected RangeSet viewportRowSet;
    private boolean isReverseViewport;
    private BarrageSubscriptionOptions options;

    private BiDiStream<Flight.FlightData, Flight.FlightData> doExchange;
    protected WebBarrageSubscription barrageSubscription;

    private WebBarrageMessageReader reader;

    protected Status status = Status.STARTING;
    /** Set when the stream was lost to a transport error, cleared once the subscription is re-sent. */
    private boolean disconnected;
    /**
     * The rows a full subscription held when it was re-sent; reported as removed by the first update after that, so a
     * consumer accumulating rows replaces them with the snapshot instead of adding it on top.
     */
    private RangeSet rowsBeforeRevive;

    private String failMsg;

    /**
     * Takes a one-time snapshot of the given state's data, within the requested rows and columns. Shared by every table
     * flavor that can read data; only the connection and the state are needed.
     *
     * @param connection the connection the state lives on
     * @param state the table to snapshot
     * @param options options for the snapshot; see {@link DataOptions.SnapshotOptions} for details
     * @return a promise of the snapshot's data
     */
    public static Promise<TableData> createSnapshot(WorkerConnection connection, ClientTableState state,
            Object options) {
        DataOptions.SnapshotOptions snapshotOptions = DataOptions.SnapshotOptions.of(options);
        RangeSet rows = snapshotOptions.rows.asRangeSet().getRange();
        boolean isReverseViewport = Boolean.TRUE.equals(snapshotOptions.isReverseViewport);

        // TODO #1039 slice rows and drop columns
        int previewListLengthLimit = getPreviewListLengthLimit(snapshotOptions);
        BarrageSnapshotOptions barrageSnapshotOptions = BarrageSnapshotOptions.builder()
                .batchSize(WebBarrageSubscription.BATCH_SIZE)
                .maxMessageSize(WebBarrageSubscription.MAX_MESSAGE_SIZE)
                .useDeephavenNulls(true)
                .previewListLengthLimit(previewListLengthLimit)
                .build();

        ClientTableState previewed = createPreview(connection, state, snapshotOptions.previewOptions);

        LazyPromise<TableData> promise = new LazyPromise<>();
        previewed.onRunning(cts -> {
            // Names can only be resolved once the previewed state has its columns
            JsArray<Column> columns;
            try {
                columns = cts.mapToColumns(snapshotOptions.columns);
            } catch (NoSuchElementException e) {
                promise.fail("No column named " + e.getMessage());
                return;
            }
            int rowStyleColumn = cts.getRowFormatColumn() == null ? TableData.NO_ROW_FORMAT_COLUMN
                    : cts.getRowFormatColumn().getIndex();

            WebBarrageSubscription snapshot = WebBarrageSubscription.subscribe(
                    SubscriptionType.SNAPSHOT, cts,
                    (serverViewport1, serverColumns, serverReverseViewport) -> {
                    },
                    (rowsAdded, rowsRemoved, totalMods, shifted, modifiedColumnSet, modifiedRowsByColumn) -> {
                    });

            WebBarrageMessageReader reader = new WebBarrageMessageReader();

            BiDiStream<Flight.FlightData, Flight.FlightData> doExchange =
                    connection.<Flight.FlightData, Flight.FlightData>streamFactory().<BrowserFlight.BrowserNextResponse>create(
                            headers -> connection.flightServiceClient().doExchange(headers),
                            (first, headers) -> connection.browserFlightServiceClient().openDoExchange(first, headers),
                            (next, headers) -> connection.browserFlightServiceClient().nextDoExchange(next, headers));
            MutableLong rowsReceived = new MutableLong(0);
            doExchange.onData(data -> {
                WebBarrageMessage message;
                try {
                    message = reader.parseFrom(barrageSnapshotOptions, data);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                if (message != null) {
                    // Replace rowsets with flat versions; the result holds no viewport, only the rows received
                    long resultSize = message.rowsIncluded.size();
                    message.snapshotRowSet = null;
                    if (resultSize != 0) {
                        message.rowsAdded = RangeSet.ofRange(rowsReceived.get(), rowsReceived.get() + resultSize - 1);
                        rowsReceived.add(resultSize);
                    } else {
                        // the server's added rows may still name the whole table, none of which was sent
                        message.rowsAdded = RangeSet.empty();
                    }
                    message.rowsIncluded = message.rowsAdded;

                    // Update our table data with the complete message
                    snapshot.applyUpdates(message);
                }
            });
            Flight.FlightData.Builder payload = Flight.FlightData.newBuilder();
            final FlatBufferBuilder metadata = new FlatBufferBuilder();

            int colOffset = BarrageSnapshotRequest.createColumnsVector(metadata,
                    cts.makeBitset(Js.uncheckedCast(columns)).toByteArray());
            int vpOffset = BarrageSnapshotRequest.createViewportVector(metadata,
                    WebBarrageUtils.serializeRanges(Collections.singleton(rows)));
            int optOffset = barrageSnapshotOptions.appendTo(metadata);

            final int ticOffset = BarrageSnapshotRequest.createTicketVector(metadata,
                    cts.getHandle().getTicket().getTicket().toByteArray());
            BarrageSnapshotRequest.startBarrageSnapshotRequest(metadata);
            BarrageSnapshotRequest.addColumns(metadata, colOffset);
            BarrageSnapshotRequest.addViewport(metadata, vpOffset);
            BarrageSnapshotRequest.addSnapshotOptions(metadata, optOffset);
            BarrageSnapshotRequest.addTicket(metadata, ticOffset);
            BarrageSnapshotRequest.addReverseViewport(metadata, isReverseViewport);
            metadata.finish(BarrageSnapshotRequest.endBarrageSnapshotRequest(metadata));

            payload.setAppMetadata(ByteStringAccess
                    .wrap(WebBarrageUtils.wrapMessage(metadata, BarrageMessageType.BarrageSnapshotRequest)));
            doExchange.onEnd(status -> {
                if (status.isOk()) {
                    // notify the caller that the snapshot is finished
                    RangeSet result;
                    if (rowsReceived.get() != 0) {
                        result = RangeSet.ofRange(0, rowsReceived.get() - 1);
                    } else {
                        result = RangeSet.empty();
                    }

                    promise.succeed(new SubscriptionEventData(snapshot, rowStyleColumn,
                            columns,
                            result,
                            RangeSet.empty(),
                            RangeSet.empty(),
                            null));
                } else {
                    promise.fail(status);
                }
            });

            doExchange.send(payload.build());
            doExchange.end();

        }, promise::fail, () -> promise.fail("Table was closed"));
        return promise.asPromise();
    }

    protected AbstractTableSubscription(
            SubscriptionType subscriptionType,
            ClientTableState state,
            WorkerConnection connection) {
        state.retain(this);
        this.subscriptionType = subscriptionType;
        this.state = state;
        this.connection = connection;

        revive();
    }

    /**
     * Called by the reviver once the subscribed state is usable again after a reconnect. A subscription whose stream
     * was cut by a transport error is back in {@link Status#STARTING} and reconnects here; one whose stream survived is
     * left alone.
     */
    @Override
    public void revive(ClientTableState revived) {
        assert revived == state;
        revive();
    }

    /**
     * Creates the connection to the server. Used on initial connection, and for viewport reconnects.
     */
    protected void revive() {
        // Once the state is running, set up the actual subscription
        // Don't let subscription be used again, table failed and user will have already gotten an error elsewhere
        state.onRunning(s -> {
            if (status != Status.STARTING) {
                // already closed
                return;
            }

            rowStyleColumn = s.getRowFormatColumn() == null ? TableData.NO_ROW_FORMAT_COLUMN
                    : state.getRowFormatColumn().getIndex();

            WebBarrageSubscription.ViewportChangedHandler viewportChangedHandler = this::onViewportChange;
            WebBarrageSubscription.DataChangedHandler dataChangedHandler = this::onDataChanged;

            status = Status.SUBSCRIPTION_REQUESTED;

            // Replace the reader, it holds state that varies per stream
            reader = new WebBarrageMessageReader();

            // If this is an attempt to reconnect, store a reference to the last known rowset so we can report it
            // to be removed to consumers for the first successful update after the revive. If one is already
            // stored, the consumer has seen nothing since it was taken, so it stays.
            if (rowsBeforeRevive == null && disconnected && barrageSubscription != null
                    && subscriptionType == SubscriptionType.FULL_SUBSCRIPTION) {
                rowsBeforeRevive = barrageSubscription.getCurrentRowSet().copy();
            }

            // In order to create the subscription, we need to already have the table resolved, so we know if it
            // is a blink table or not. In turn, we can't be prepared to handle any messages from the server until
            // we know this, so we can't race messages with this design.
            this.barrageSubscription = WebBarrageSubscription.subscribe(
                    subscriptionType, state, viewportChangedHandler, dataChangedHandler);

            doExchange =
                    connection.<Flight.FlightData, Flight.FlightData>streamFactory().<BrowserFlight.BrowserNextResponse>create(
                            headers -> connection.flightServiceClient().doExchange(headers),
                            (first, callback) -> connection.browserFlightServiceClient().openDoExchange(first,
                                    callback),
                            (next, callback) -> connection.browserFlightServiceClient().nextDoExchange(next, callback));

            doExchange.onData(this::onFlightData);
            doExchange.onEnd(this::onStreamEnd);

            try {
                sendFirstSubscriptionRequest();
            } catch (NoSuchElementException e) {
                // Names are only resolved now that the table has its columns; nothing else would report this
                unknownColumn("No column named " + e.getMessage());
                return;
            }
            if (disconnected) {
                disconnected = false;
                fireEvent(JsTable.EVENT_RECONNECT);
            }
        },
                // If the upstream table fails, kill the subscription
                this::fail,
                // If the upstream table is closed, its because this subscription released it, do nothing
                JsRunnable.doNothing());
    }

    protected static FlatBufferBuilder subscriptionRequest(byte[] tableTicket, BitSet columns,
            @Nullable RangeSet viewport,
            BarrageSubscriptionOptions options, boolean isReverseViewport) {
        FlatBufferBuilder sub = new FlatBufferBuilder(1024);
        int colOffset = BarrageSubscriptionRequest.createColumnsVector(sub, columns.toByteArray());
        int viewportOffset = 0;
        if (viewport != null) {
            viewportOffset =
                    BarrageSubscriptionRequest.createViewportVector(sub, CompressedRangeSetReader.writeRange(viewport));
        }
        int optionsOffset = options.appendTo(sub);
        int tableTicketOffset = BarrageSubscriptionRequest.createTicketVector(sub, tableTicket);
        BarrageSubscriptionRequest.startBarrageSubscriptionRequest(sub);
        BarrageSubscriptionRequest.addColumns(sub, colOffset);
        BarrageSubscriptionRequest.addViewport(sub, viewportOffset);
        BarrageSubscriptionRequest.addSubscriptionOptions(sub, optionsOffset);
        BarrageSubscriptionRequest.addTicket(sub, tableTicketOffset);
        BarrageSubscriptionRequest.addReverseViewport(sub, isReverseViewport);
        sub.finish(BarrageSubscriptionRequest.endBarrageSubscriptionRequest(sub));

        return sub;
    }

    protected abstract void sendFirstSubscriptionRequest();

    /**
     * The first request named a column the table does not have. A full subscription cannot change its columns, so it
     * fails and ends; the request is never sent.
     */
    protected void unknownColumn(String message) {
        BiDiStream<Flight.FlightData, Flight.FlightData> stream = doExchange;
        // Closed first, so the end of the canceled stream is not reported as a second failure
        fail(message);
        stream.cancel();
    }

    protected void sendBarrageSubscriptionRequest(@Nullable RangeSet viewport,
            ReadonlyArray<Column.ColumnOrName> columns, Double updateIntervalMs, boolean isReverseViewport,
            int previewListLengthLimit) {
        if (isClosed()) {
            if (failMsg == null) {
                throw new IllegalStateException("Can't change subscription, already closed");
            } else {
                throw new IllegalStateException("Can't change subscription, already failed: " + failMsg);
            }
        }
        if (status == Status.ACTIVE) {
            status = Status.PENDING_UPDATE;
        }
        this.columns = state.mapToColumns(columns);
        this.viewportRowSet = viewport;
        this.columnBitSet = makeColumnBitset(this.columns);
        this.isReverseViewport = isReverseViewport;
        this.options = BarrageSubscriptionOptions.builder()
                .batchSize(WebBarrageSubscription.BATCH_SIZE)
                .maxMessageSize(WebBarrageSubscription.MAX_MESSAGE_SIZE)
                .minUpdateIntervalMs(updateIntervalMs == null ? 0 : (int) (double) updateIntervalMs)
                .columnsAsList(false)// TODO(deephaven-core#5927) flip this to true
                .useDeephavenNulls(true)
                .previewListLengthLimit(previewListLengthLimit)
                .build();
        FlatBufferBuilder request = subscriptionRequest(
                state.getHandle().getTicket().getTicket().toByteArray(),
                columnBitSet,
                viewport,
                options,
                isReverseViewport);
        Flight.FlightData subscriptionRequest = Flight.FlightData.newBuilder()
                .setAppMetadata(ByteStringAccess
                        .wrap(WebBarrageUtils.wrapMessage(request, BarrageMessageType.BarrageSubscriptionRequest)))
                .build();
        doExchange.send(subscriptionRequest);
    }

    protected BitSet makeColumnBitset(JsArray<Column> columns) {
        return state.makeBitset(Js.uncheckedCast(columns));
    }

    public ClientTableState state() {
        return state;
    }

    protected WorkerConnection connection() {
        return connection;
    }

    /**
     * True if the subscription is in the ACTIVE state, meaning that the server and client are in sync with the state of
     * the subscription.
     */
    protected boolean isSubscriptionReady() {
        return status == Status.ACTIVE;
    }

    /**
     * Returns true if the subscription is closed and cannot be used again, false if it is actively listening for more
     * data.
     */
    public boolean isClosed() {
        return status == Status.DONE;
    }

    /**
     * Returns true if the subscription is in a state where it can be used to read data, false if still waiting for the
     * server to send the first snapshot or if the subscription has been closed.
     * 
     * @return true if the {@link #size()} method will return data based on the subscription, false if some other source
     *         of the table's size will be used.
     */
    public boolean hasValidSize() {
        return status == Status.ACTIVE || status == Status.PENDING_UPDATE;
    }


    public double size() {
        if (hasValidSize()) {
            return barrageSubscription.getCurrentSize();
        }
        if (isClosed()) {
            throw new IllegalStateException("Can't read size when already closed");
        }
        return state.getSize();
    }

    private void onDataChanged(RangeSet rowsAdded, RangeSet rowsRemoved, RangeSet totalMods, ShiftedRange[] shifted,
            BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
        if (!isSubscriptionReady()) {
            onUpdateSkipped();
            return;
        }
        if (rowsBeforeRevive != null) {
            // First update after a revive: everything known before is gone unless the snapshot adds it again
            RangeSet removed = rowsBeforeRevive;
            rowsBeforeRevive = null;
            removed.addRangeSet(rowsRemoved);
            rowsRemoved = removed;
        }

        notifyUpdate(rowsAdded, rowsRemoved, totalMods, shifted, modifiedColumnSet, modifiedRowsByColumn);
    }

    /**
     * Called when the data held changed while the subscription was not ready, so no event reported the change.
     */
    protected void onUpdateSkipped() {}

    /**
     * Reports a change to the data held, firing {@link #EVENT_UPDATED}.
     *
     * @param rowsAdded the rows added
     * @param rowsRemoved the rows removed
     * @param totalMods the rows modified in any column
     * @param shifted the shifts of row keys, for a full subscription
     * @param modifiedColumnSet the indexes of the columns whose data changed in rows kept
     * @param modifiedRowsByColumn the rows modified in each column, by column index; null if not tracked
     */
    protected void notifyUpdate(RangeSet rowsAdded, RangeSet rowsRemoved, RangeSet totalMods, ShiftedRange[] shifted,
            BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
        // TODO (deephaven-core#2435) Rewrite shifts as adds/removed/modifies
        UpdateEventData detail = new SubscriptionEventData(
                barrageSubscription,
                rowStyleColumn,
                columns,
                rowsAdded,
                rowsRemoved,
                totalMods,
                shifted,
                modifiedColumnSet,
                modifiedRowsByColumn);
        fireEvent(TableSubscription.EVENT_UPDATED, detail);
    }

    public static class SubscriptionRow implements TableData.Row {
        private final WebBarrageSubscription subscription;
        private final int rowStyleColumn;
        protected final long index;
        public LongWrapper indexCached;

        public SubscriptionRow(WebBarrageSubscription subscription, int rowStyleColumn, long index) {
            this.subscription = subscription;
            this.rowStyleColumn = rowStyleColumn;
            this.index = index;
        }

        @Override
        public LongWrapper getIndex() {
            if (indexCached == null) {
                indexCached = LongWrapper.of(index);
            }
            return indexCached;
        }

        @Override
        public Any get(Column column) {
            return subscription.getData(index, column.getIndex());
        }

        @Override
        public Format getFormat(Column column) {
            long cellColors = 0;
            long rowColors = 0;
            String numberFormat = null;
            String formatString = null;
            if (column.getStyleColumnIndex() != null) {
                LongWrapper wrapper = subscription.getData(index, column.getStyleColumnIndex()).uncheckedCast();
                cellColors = wrapper == null ? 0 : wrapper.getWrapped();
            }
            if (rowStyleColumn != TableData.NO_ROW_FORMAT_COLUMN) {
                LongWrapper wrapper = subscription.getData(index, rowStyleColumn).uncheckedCast();
                rowColors = wrapper == null ? 0 : wrapper.getWrapped();
            }
            if (column.getFormatStringColumnIndex() != null) {
                numberFormat = subscription.getData(index, column.getFormatStringColumnIndex()).uncheckedCast();
            }
            if (column.getFormatStringColumnIndex() != null) {
                formatString = subscription.getData(index, column.getFormatStringColumnIndex()).uncheckedCast();
            }
            return new Format(cellColors, rowColors, numberFormat, formatString);
        }
    }

    /**
     * TableData type for full table subscriptions.
     */
    @TsIgnore
    public static class SubscriptionEventData extends UpdateEventData implements ViewportData, SubscriptionTableData {
        public SubscriptionEventData(WebBarrageSubscription subscription, int rowStyleColumn, JsArray<Column> columns,
                RangeSet added, RangeSet removed, RangeSet modified, ShiftedRange[] shifted) {
            super(subscription, rowStyleColumn, columns, added, removed, modified, shifted);
        }

        public SubscriptionEventData(WebBarrageSubscription subscription, int rowStyleColumn, JsArray<Column> columns,
                RangeSet added, RangeSet removed, RangeSet modified, ShiftedRange[] shifted,
                @Nullable BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
            super(subscription, rowStyleColumn, columns, added, removed, modified, shifted, modifiedColumnSet,
                    modifiedRowsByColumn);
        }

        @Override
        public JsRangeSet getAdded() {
            return added;
        }

        @Override
        public JsRangeSet getRemoved() {
            return removed;
        }

        @Override
        public JsRangeSet getModified() {
            return modified;
        }

        @Override
        public JsRangeSet getFullIndex() {
            return fullRowSet;
        }

        @Override
        public JsArray<Column> getModifiedColumns() {
            return modifiedColumns();
        }

        @Override
        public JsRangeSet getModifiedRows(Column column) {
            return new JsRangeSet(modifiedRows(column));
        }
    }

    /**
     * TableData type for viewport subscriptions.
     */
    @TsIgnore
    public static class ViewportEventData extends SubscriptionEventData {
        public ViewportEventData(WebBarrageSubscription subscription, int rowStyleColumn, JsArray<Column> columns,
                RangeSet added, RangeSet removed, RangeSet modified, ShiftedRange[] shifted,
                @Nullable BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
            super(subscription, rowStyleColumn, columns, added, removed, modified, shifted, modifiedColumnSet,
                    modifiedRowsByColumn);
        }

        @Override
        public Any getData(long key, Column column) {
            return super.getData(fullRowSet.getRange().get(key), column);
        }

        @Override
        public Format getFormat(long index, Column column) {
            return super.getFormat(fullRowSet.getRange().get(index), column);
        }
    }


    /**
     * Base type to allow trees to extend from here separately from tables.
     */
    @TsIgnore
    public abstract static class UpdateEventData implements TableData {
        protected final WebBarrageSubscription subscription;
        private final int rowStyleColumn;
        private final JsArray<Column> columns;
        protected final JsRangeSet added;
        protected final JsRangeSet removed;
        protected final JsRangeSet modified;
        protected final JsRangeSet fullRowSet;
        @Nullable
        private final BitSet modifiedColumnSet;
        @Nullable
        private final RangeSet[] modifiedRowsByColumn;

        // cached copy in case it was requested, could be requested again
        private JsArray<SubscriptionRow> allRows;
        private JsArray<Column> modifiedColumns;

        private double offset;

        public UpdateEventData(WebBarrageSubscription subscription, int rowStyleColumn, JsArray<Column> columns,
                RangeSet added, RangeSet removed, RangeSet modified, ShiftedRange[] shifted) {
            this(subscription, rowStyleColumn, columns, added, removed, modified, shifted, null, null);
        }

        public UpdateEventData(WebBarrageSubscription subscription, int rowStyleColumn, JsArray<Column> columns,
                RangeSet added, RangeSet removed, RangeSet modified, ShiftedRange[] shifted,
                @Nullable BitSet modifiedColumnSet, @Nullable RangeSet[] modifiedRowsByColumn) {
            this.subscription = subscription;
            this.rowStyleColumn = rowStyleColumn;
            this.columns = columns;
            this.added = new JsRangeSet(added);
            this.removed = new JsRangeSet(removed);
            this.modified = new JsRangeSet(modified);
            this.fullRowSet = new JsRangeSet(transformRowsetForConsumer(subscription.getCurrentRowSet(),
                    subscription.getServerViewport(), subscription.isReversed()));
            this.modifiedColumnSet = modifiedColumnSet;
            this.modifiedRowsByColumn = modifiedRowsByColumn;
        }

        /**
         * The subscribed columns whose values or formatting changed: those with a modified row, or all of them when the
         * update replaced every row. A column's formatting is read from other columns, so a change to its format
         * columns or to the row format column counts as a change to the column.
         */
        protected JsArray<Column> modifiedColumns() {
            if (modifiedColumns == null) {
                modifiedColumns = new JsArray<>();
                if (modifiedColumnSet != null && columns != null) {
                    boolean rowFormatChanged =
                            rowStyleColumn != NO_ROW_FORMAT_COLUMN && modifiedColumnSet.get(rowStyleColumn);
                    for (int i = 0; i < columns.length; i++) {
                        Column column = columns.getAt(i);
                        if (rowFormatChanged || column.getRequiredColumns().anyMatch(modifiedColumnSet::get)) {
                            modifiedColumns.push(column);
                        }
                    }
                }
            }
            return modifiedColumns;
        }

        /**
         * The rows modified in the given column, in the same space as {@link #modified}: those where its value, its
         * format columns, or the row format column changed.
         */
        protected RangeSet modifiedRows(Column column) {
            RangeSet result = new RangeSet();
            if (modifiedRowsByColumn == null) {
                return result;
            }
            column.getRequiredColumns().forEach(index -> addModifiedRows(result, index));
            if (rowStyleColumn != NO_ROW_FORMAT_COLUMN) {
                addModifiedRows(result, rowStyleColumn);
            }
            return result;
        }

        private void addModifiedRows(RangeSet into, int columnIndex) {
            if (columnIndex < modifiedRowsByColumn.length && modifiedRowsByColumn[columnIndex] != null) {
                into.addRangeSet(modifiedRowsByColumn[columnIndex]);
            }
        }

        // for ViewportData, TreeViewportData
        @JsProperty
        public double getOffset() {
            return offset;
        }

        public void setOffset(double offset) {
            this.offset = offset;
        }

        @Override
        public JsArray<? extends TableData.Row> getRows() {
            return allRows();
        }

        /**
         * The rows of this update, built on first use. Not a JsProperty, so subclasses that narrow {@link #getRows()}
         * can reach it: JsInterop forbids calling a property accessor via super.
         */
        protected JsArray<SubscriptionRow> allRows() {
            if (allRows == null) {
                allRows = new JsArray<>();
                fullRowSet.getRange().indexIterator().forEachRemaining((long index) -> {
                    allRows.push(makeRow(index));
                });
                if (JsSettings.isDevMode()) {
                    assert allRows.length == fullRowSet.getSize();
                }
            }
            return allRows;
        }

        protected SubscriptionRow makeRow(long index) {
            return new SubscriptionRow(subscription, rowStyleColumn, index);
        }

        @Override
        public Row get(int index) {
            return this.get((long) index);
        }

        @Override
        public Row get(long index) {
            return makeRow(index);
        }

        @Override
        public Any getData(int index, Column column) {
            return getData((long) index, column);
        }

        @Override
        public Any getData(long key, Column column) {
            return subscription.getData(key, column.getIndex());
        }

        @Override
        public Format getFormat(int index, Column column) {
            return getFormat((long) index, column);
        }

        @Override
        public Format getFormat(long index, Column column) {
            long cellColors = 0;
            long rowColors = 0;
            String numberFormat = null;
            String formatString = null;
            if (column.getStyleColumnIndex() != null) {
                LongWrapper wrapper = subscription.getData(index, column.getStyleColumnIndex()).uncheckedCast();
                cellColors = wrapper == null ? 0 : wrapper.getWrapped();
            }
            if (rowStyleColumn != NO_ROW_FORMAT_COLUMN) {
                LongWrapper wrapper = subscription.getData(index, rowStyleColumn).uncheckedCast();
                rowColors = wrapper == null ? 0 : wrapper.getWrapped();
            }
            if (column.getFormatStringColumnIndex() != null) {
                numberFormat = subscription.getData(index, column.getFormatStringColumnIndex()).uncheckedCast();
            }
            if (column.getFormatStringColumnIndex() != null) {
                formatString = subscription.getData(index, column.getFormatStringColumnIndex()).uncheckedCast();
            }
            return new Format(cellColors, rowColors, numberFormat, formatString);
        }

        @Override
        public JsArray<Column> getColumns() {
            return columns;
        }
    }

    /**
     * If a viewport is in use, transforms the given rowset to position space based on that viewport.
     * 
     * @param rowSet the rowset to possibly transform
     * @return a transformed rowset
     */
    static RangeSet transformRowsetForConsumer(RangeSet rowSet, @Nullable RangeSet viewport, boolean reversed) {
        if (viewport != null) {
            return rowSet.subsetForPositions(viewport, reversed);
        }
        return rowSet;
    }

    private void onViewportChange(RangeSet serverViewport, BitSet serverColumns, boolean serverReverseViewport) {
        boolean subscriptionReady = ((serverColumns == null && columnBitSet == null)
                || (serverColumns == null && columnBitSet.cardinality() == state.getTableDef().getColumns().length)
                || (serverColumns != null && serverColumns.equals(this.columnBitSet)))
                && (serverViewport == null && this.viewportRowSet == null
                        || (serverViewport != null && serverViewport.equals(this.viewportRowSet)))
                && serverReverseViewport == isReverseViewport;
        if (subscriptionReady) {
            status = Status.ACTIVE;
        }
    }

    private void onFlightData(Flight.FlightData data) {
        WebBarrageMessage message;
        try {
            message = reader.parseFrom(options, data);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        if (message != null) {
            // This payload resulted in an update to the table's contents, inform the subscription
            barrageSubscription.applyUpdates(message);
        }
    }

    protected void onStreamEnd(io.grpc.Status status) {
        if (isClosed()) {
            return;
        }
        if (WorkerConnection.isTransportError(status)) {
            // If the subscription isn't closed and we hit a transport error, allow it to restart
            this.status = Status.STARTING;
            disconnected = true;
            fireEvent(JsTable.EVENT_DISCONNECT);
            // Let the connection decide whether this was the whole connection going away; if so it reconnects and the
            // reviver re-sends this subscription. Without this, a stream that fails alone would wait forever.
            connection.checkStatus(status);
        } else {
            // Subscription failed somehow, fire an event
            fail(status.getDescription());
        }
    }

    private void fail(String message) {
        failureHandled(message);
        this.status = Status.DONE;
        doExchange = null;
        failMsg = message;
        state.unretain(this);
    }

    /**
     * Called by the reviver when the subscribed state could not be re-established after a reconnect. The subscription
     * is closed; a holder must create a new one.
     */
    @Override
    public void die(Object failure) {
        if (isClosed()) {
            return;
        }
        this.status = Status.DONE;
        doExchange = null;
        failMsg = String.valueOf(failure);
        state.unretain(this);
        fireEvent(JsTable.EVENT_RECONNECTFAILED, failure);
    }

    /**
     * The columns that were subscribed to when this subscription was created
     *
     * @return {@link Column}
     */
    public JsArray<Column> getColumns() {
        return columns;
    }

    /** The options of the most recent subscription request sent to the server; for tests. */
    BarrageSubscriptionOptions sentOptions() {
        return options;
    }

    /**
     * Stops the subscription on the server.
     */
    @JsMethod
    public void close() {
        state.unretain(this);
        if (doExchange != null) {
            doExchange.cancel();
        }
        status = Status.DONE;
    }
}
