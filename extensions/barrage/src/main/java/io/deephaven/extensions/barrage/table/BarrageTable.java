//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.table;

import com.google.common.annotations.VisibleForTesting;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.pools.ChunkPoolConstants;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.impl.HasRefreshingSource;
import io.deephaven.engine.table.impl.InstrumentedTableUpdateSource;
import io.deephaven.engine.table.impl.perf.PerformanceEntry;
import io.deephaven.engine.table.impl.sources.ZonedDateTimeArraySource;
import io.deephaven.engine.table.impl.util.*;
import io.deephaven.engine.updategraph.LogicalClock;
import io.deephaven.engine.updategraph.NotificationQueue;
import io.deephaven.engine.updategraph.UpdateSourceRegistrar;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.sources.ArrayBackedColumnSource;
import io.deephaven.engine.table.impl.sources.LongSparseArraySource;
import io.deephaven.engine.table.impl.sources.NullValueColumnSource;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.sources.WritableRedirectedColumnSource;
import io.deephaven.engine.updategraph.*;
import io.deephaven.extensions.barrage.BarragePerformanceLog;
import io.deephaven.extensions.barrage.BarrageSubscriptionPerformanceLogger;
import io.deephaven.extensions.barrage.BarrageSubscriptionPerformanceLogger.StatType;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.log.LogEntry;
import io.deephaven.io.log.LogLevel;
import io.deephaven.io.logger.Logger;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.annotations.InternalUseOnly;
import it.unimi.dsi.fastutil.longs.LongArrayFIFOQueue;
import it.unimi.dsi.fastutil.longs.LongPriorityQueue;
import org.HdrHistogram.Histogram;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import javax.annotation.OverridingMethodsMustInvokeSuper;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * A client side {@link Table} that mirrors an upstream/server side {@code Table}.
 *
 * <p>
 * Note that <b>viewport</b>s are defined in row positions of the upstream table.
 */
public abstract class BarrageTable extends QueryTable implements BarrageMessage.Listener, HasRefreshingSource {

    public interface ViewportChangedCallback {
        /**
         * Called when the viewport has changed. Note that the server may send many viewport changes for a single
         * request; as the server may choose to expand the viewport slowly to avoid update-graph lock contention.
         *
         * @param rowSet the new position space viewport - is null if the server is now respecting a full subscription
         * @param columns the columns that are included in the viewport - is null if all columns are subscribed
         * @param reverse whether the viewport is reversed - a reversed viewport
         *
         * @return true to continue to receive viewport changes, false to stop receiving viewport changes
         */
        boolean viewportChanged(@Nullable RowSet rowSet, @Nullable BitSet columns, boolean reverse);

        /**
         * Called when there is an unexpected error. Both remote and local failures will be reported. Once a failure
         * occurs, this barrage table will stop receiving and processing updates from the remote server.
         *
         * @param t the error
         */
        void onError(@NotNull Throwable t);
    }

    public static final boolean DEBUG_ENABLED =
            Configuration.getInstance().getBooleanWithDefault("BarrageTable.debug", false);

    protected static final Logger log = LoggerFactory.getLogger(BarrageTable.class);

    protected static final int BATCH_SIZE = ChunkPoolConstants.LARGEST_POOLED_CHUNK_CAPACITY;

    private final UpdateSourceRegistrar registrar;
    private final NotificationQueue notificationQueue;
    private final ScheduledExecutorService executorService;

    protected final Stats stats;
    @Nullable
    private final String channelName;

    /** the capacity that the destSources been set to */
    protected long capacity = 0;
    /** the reinterpreted destination writable sources */
    protected final WritableColumnSource<?>[] destSources;

    /** The most rows {@link #ensureSourceCapacity()} has grown the subscribed columns' sources to hold. */
    private long allocatedCapacity = 0;

    /**
     * The client and the server update asynchronously with respect to one another. The client requests a viewport, the
     * server will send the client the snapshot for the request and continue to send data that is inside of that view.
     * Due to the asynchronous aspect of this protocol, the client may have multiple requests in-flight and the server
     * may choose to honor the most recent request and assumes that the client no longer wants earlier but unacked
     * viewport changes.
     * <p>
     * The server notifies the client which viewport it is respecting by including it inside of each snapshot. Note that
     * the server assumes that the client has maintained its state prior to these server-side viewport acks and will not
     * re-send data that the client should already have within the existing viewport.
     */
    private RowSet serverViewport;
    private BitSet serverColumns;
    private boolean serverReverseViewport;

    /**
     * A batch of updates may change the viewport more than once, but we cannot deliver until the updates have been
     * propagated to this BarrageTable and its last notification step has been updated.
     */
    private final ArrayDeque<Runnable> pendingVpChangeNotifications = new ArrayDeque<>();

    /** synchronize access to pendingUpdates */
    private final Object pendingUpdatesLock = new Object();

    /** accumulate pending updates until we're refreshed in {@link SourceRefresher#run()} */
    private ArrayDeque<BarrageMessage> pendingUpdates = new ArrayDeque<>();

    /** alternative pendingUpdates container to avoid allocating, and resizing, a new instance */
    private ArrayDeque<BarrageMessage> shadowPendingUpdates = new ArrayDeque<>();

    /** if we receive an error from upstream, then we publish the error downstream and stop updating */
    private Throwable pendingError = null;

    /** enable prev tracking only after receiving first snapshot */
    private volatile int prevTrackingEnabled = 0;
    private static final AtomicIntegerFieldUpdater<BarrageTable> PREV_TRACKING_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(BarrageTable.class, "prevTrackingEnabled");

    private final List<Object> processedData;
    private final LongPriorityQueue processedStep;

    private final SourceRefresher refresher;

    /**
     * Used to notify a listener that the viewport has changed. This is typically used by the caller to know when the
     * server has acknowledged a viewport change request.
     */
    @Nullable
    private ViewportChangedCallback viewportChangedCallback;

    protected BarrageTable(
            @Nullable final String channelName,
            final UpdateSourceRegistrar registrar,
            final NotificationQueue notificationQueue,
            @Nullable final ScheduledExecutorService executorService,
            final LinkedHashMap<String, ColumnSource<?>> columns,
            final WritableColumnSource<?>[] writableSources,
            final Map<String, Object> attributes,
            @Nullable final ViewportChangedCallback viewportChangedCallback) {
        super(RowSetFactory.empty().toTracking(), columns);
        this.channelName = channelName;
        attributes.entrySet().stream()
                .filter(e -> !e.getKey().equals(Table.SYSTEMIC_TABLE_ATTRIBUTE))
                .forEach(e -> setAttribute(e.getKey(), e.getValue()));

        this.registrar = registrar;
        this.notificationQueue = notificationQueue;
        this.executorService = executorService;

        final String tableKey = BarragePerformanceLog.getKeyFor(this);
        if (executorService == null || tableKey == null) {
            stats = null;
        } else {
            stats = new Stats(tableKey);
        }

        this.destSources = new WritableColumnSource<?>[writableSources.length];
        for (int ii = 0; ii < writableSources.length; ++ii) {
            // makeColumns gives a column of the Arrow Null type, and only such a column, a NullValueColumnSource
            if (writableSources[ii] instanceof NullValueColumnSource) {
                // a reinterpreted null source, such as a Boolean column's byte view, is not writable; the null source
                // of the primitive type stands in for it
                destSources[ii] = NullValueColumnSource.getInstance(
                        ReinterpretUtils.maybeConvertToPrimitiveDataType(writableSources[ii].getType()),
                        writableSources[ii].getComponentType());
            } else {
                destSources[ii] = ReinterpretUtils.maybeConvertToWritablePrimitive(writableSources[ii]);
            }
        }

        // we always start empty, and can be notified this cycle if we are refreshed
        final long currentClockValue = getUpdateGraph().clock().currentValue();
        setLastNotificationStep(LogicalClock.getState(currentClockValue) == LogicalClock.State.Updating
                ? LogicalClock.getStep(currentClockValue) - 1
                : LogicalClock.getStep(currentClockValue));

        if (DEBUG_ENABLED) {
            processedData = new LinkedList<>();
            processedStep = new LongArrayFIFOQueue();
        } else {
            processedData = null;
            processedStep = null;
        }

        this.refresher = new SourceRefresher();
        this.viewportChangedCallback = viewportChangedCallback;
    }

    @Override
    public String getDescription() {
        return channelName == null ? super.getDescription() : getClass().getSimpleName() + "(" + channelName + ")";
    }

    /**
     * Add this table to the registrar so that it can be refreshed.
     *
     * @implNote this cannot be performed in the constructor as the class is subclassed.
     */
    public void addSourceToRegistrar() {
        setRefreshing(true);
        registrar.addSource(refresher);
    }

    @Override
    public @NotNull Stream<PerformanceEntry> sourceEntries() {
        return Stream.of(refresher.getEntry());
    }

    abstract protected TableUpdate applyUpdates(ArrayDeque<BarrageMessage> localPendingUpdates);

    public ChunkType[] getWireChunkTypes() {
        return Arrays.stream(destSources).map(s -> ChunkType.fromElementType(s.getType())).toArray(ChunkType[]::new);
    }

    public Class<?>[] getWireTypes() {
        // The wire types are the expected result types of each column.
        return getColumnSources().stream().map(ColumnSource::getType).toArray(Class<?>[]::new);
    }

    public Class<?>[] getWireComponentTypes() {
        return getColumnSources().stream().map(ColumnSource::getComponentType).toArray(Class<?>[]::new);
    }

    @VisibleForTesting
    public RowSet getServerViewport() {
        return serverViewport;
    }

    @VisibleForTesting
    public boolean getServerReverseViewport() {
        return serverReverseViewport;
    }

    @VisibleForTesting
    public BitSet getServerColumns() {
        return serverColumns;
    }

    @Override
    public void handleBarrageMessage(final BarrageMessage update) {
        if (pendingError != null || isFailed()) {
            beginLog(LogLevel.INFO).append(": Discarding update for errored table!").endl();
            return;
        }

        synchronized (pendingUpdatesLock) {
            pendingUpdates.add(update.clone());
        }

        if (!isRefreshing()) {
            try {
                realRefresh();
            } catch (Throwable err) {
                tryToDeliverErrorToCallback(err);
                throw err;
            }
        } else {
            doWakeup();
        }
    }

    @Override
    public void handleBarrageError(Throwable t) {
        enqueueError(t);
    }

    private synchronized void tryToDeliverErrorToCallback(final Throwable err) {
        if (viewportChangedCallback != null) {
            viewportChangedCallback.onError(err);
            viewportChangedCallback = null;
        }
    }

    private class SourceRefresher extends InstrumentedTableUpdateSource {

        SourceRefresher() {
            super(BarrageTable.this, "BarrageTable(" + System.identityHashCode(BarrageTable.this)
                    + (stats != null ? ") " + stats.tableKey : ")"));
        }

        @Override
        protected void instrumentedRefresh() {
            try {
                final long startTm = System.nanoTime();
                realRefresh();
                recordMetric(stats -> stats.refresh, System.nanoTime() - startTm);
            } catch (Throwable err) {
                beginLog(LogLevel.ERROR).append(": Failure during BarrageTable instrumentedRefresh: ")
                        .append(err).endl();
                tryToDeliverErrorToCallback(err);
                // rethrow for the caller to handle
                throw err;
            }
        }
    }

    protected synchronized void updateServerViewport(
            final RowSet viewport,
            final BitSet columns,
            final boolean reverseViewport) {
        Assert.assertion(Thread.holdsLock(this), "Thread.holdsLock(this)");

        final RowSet finalViewport = viewport == null ? null : viewport.copy();
        final BitSet finalColumns = (columns == null || columns.cardinality() == numColumns())
                ? null
                : (BitSet) columns.clone();

        serverViewport = finalViewport;
        serverColumns = finalColumns;
        serverReverseViewport = reverseViewport;

        // a column subscribed for the first time needs storage for the rows this table already holds
        ensureSourceCapacity();

        if (viewportChangedCallback == null) {
            return;
        }

        // We cannot deliver the vp change until the updates have been propagated to this BarrageTable and its last
        // notification step has been updated.
        pendingVpChangeNotifications.add(() -> {
            if (viewportChangedCallback == null) {
                return;
            }
            if (!viewportChangedCallback.viewportChanged(finalViewport, finalColumns, reverseViewport)) {
                viewportChangedCallback = null;
            }
        });
    }

    protected boolean isSubscribedColumn(int i) {
        return serverColumns == null || serverColumns.get(i);
    }

    /**
     * Whether column {@code columnIndex} has the Arrow Null type: every value is null, so the column stores nothing. An
     * update need not carry values for the column, and the values that an update does carry are not copied.
     */
    protected boolean isNullColumn(final int columnIndex) {
        return destSources[columnIndex] instanceof NullValueColumnSource;
    }

    /**
     * Checks that each subscribed column of {@code update} carries exactly one value for each row the update adds, and
     * for each row the update modifies in that column. An update applies its rows before its values, so the check must
     * run before the update changes the row set, the redirection or any column source; otherwise a message that breaks
     * the check leaves the table half updated, or copies values into the wrong rows.
     * <p>
     * A snapshot can change which columns are subscribed, so the check runs after the snapshot's viewport has been
     * applied.
     *
     * @param update the update to check
     * @throws InvalidWireDataException if a subscribed column carries a different number of values
     */
    protected void checkColumnData(final BarrageMessage update) {
        if (update.rowsIncluded.isNonempty()) {
            for (int ii = 0; ii < update.addColumnData.length; ++ii) {
                if (isSubscribedColumn(ii) && !isNullColumn(ii)) {
                    checkColumnSize("added", ii, update.addColumnData[ii].data, update.rowsIncluded.size());
                }
            }
        }
        for (int ii = 0; ii < update.modColumnData.length; ++ii) {
            final BarrageMessage.ModColumnData column = update.modColumnData[ii];
            if (column.rowsModified.isNonempty() && isSubscribedColumn(ii) && !isNullColumn(ii)) {
                checkColumnSize("modified", ii, column.data, column.rowsModified.size());
            }
        }
    }

    /**
     * Releases the updates of a batch that failed: {@code failed}, which raised the failure, and every update after it,
     * which {@code rest} has yet to return; the updates before it were released as they were applied. Then empties
     * {@code updates}, which the next refresh expects to find drained.
     *
     * @param failed the update whose application failed
     * @param rest the batch's iterator, positioned after {@code failed}
     * @param updates the batch
     */
    protected static void releaseFailedBatch(
            final BarrageMessage failed,
            final Iterator<BarrageMessage> rest,
            final ArrayDeque<BarrageMessage> updates) {
        failed.close();
        rest.forEachRemaining(BarrageMessage::close);
        updates.clear();
    }

    private static void checkColumnSize(
            final String rowKind,
            final int columnIndex,
            final List<Chunk<Values>> data,
            final long numRows) {
        long numValues = 0;
        for (final Chunk<Values> chunk : data) {
            numValues += chunk.size();
        }
        if (numValues != numRows) {
            throw new InvalidWireDataException("column " + columnIndex + " carries " + numValues + " values for "
                    + numRows + " " + rowKind + " rows");
        }
    }

    /**
     * Copies the values that {@code update} carries for the added rows into the source of each subscribed column. A
     * column of the Arrow Null type stores nothing, so the values of such a column are not copied.
     *
     * @param update the update whose added values are copied; {@link #checkColumnData} must have accepted the update
     * @param destinationRows the row keys to write in each source: one row key for each row of
     *        {@code update.rowsIncluded}, in the same order
     */
    protected void fillAddedRows(final BarrageMessage update, final RowSet destinationRows) {
        // perform the addition operations in batches for efficiency
        final int addBatchSize = (int) Math.min(update.rowsIncluded.size(), BATCH_SIZE);

        // update the column sources (in manageable batch sizes)
        for (int ii = 0; ii < update.addColumnData.length; ++ii) {
            if (isSubscribedColumn(ii) && !isNullColumn(ii)) {
                final BarrageMessage.AddColumnData column = update.addColumnData[ii];
                try (final ChunkSink.FillFromContext fillContext =
                        destSources[ii].makeFillFromContext(addBatchSize);
                        final RowSequence.Iterator destIterator = destinationRows.getRowSequenceIterator()) {
                    // grab the matching rows from each chunk
                    for (final Chunk<Values> chunk : column.data) {
                        // track where we are in the current chunk
                        int chunkOffset = 0;
                        while (chunkOffset < chunk.size()) {
                            // don't overrun the chunk boundary
                            int effectiveBatchSize = Math.min(addBatchSize, chunk.size() - chunkOffset);
                            final RowSequence chunkKeys =
                                    destIterator.getNextRowSequenceWithLength(effectiveBatchSize);
                            Chunk<Values> slicedChunk = chunk.slice(chunkOffset, effectiveBatchSize);
                            destSources[ii].fillFromChunk(fillContext, slicedChunk, chunkKeys);
                            chunkOffset += effectiveBatchSize;
                        }
                    }
                    Assert.assertion(!destIterator.hasMore(), "not all rowsIncluded were processed");
                }
            }
        }
    }

    /**
     * Grows the source of each subscribed column to hold {@link #capacity} rows, or more if a source was grown larger
     * before. The source of a column that is not subscribed does not grow, as nothing is written to it: an array-backed
     * source reads as null at every row past its capacity, so a column that has never been subscribed holds no values
     * at all, and costs no storage.
     */
    protected void ensureSourceCapacity() {
        allocatedCapacity = Math.max(allocatedCapacity, capacity);
        if (allocatedCapacity == 0) {
            return;
        }
        for (int ii = 0; ii < destSources.length; ++ii) {
            if (isSubscribedColumn(ii)) {
                destSources[ii].ensureCapacity(allocatedCapacity);
            }
        }
    }

    private synchronized void realRefresh() {
        if (isFailed()) {
            discardAnyPendingUpdates();
            return;
        }

        if (pendingError != null) {
            tryToDeliverErrorToCallback(pendingError);
            if (isRefreshing()) {
                notifyListenersOnError(pendingError, null);
            }
            // once we notify on error we are done, we can not notify any further, we are failed
            cleanup();
            // we are quite certain the shadow copies should have been drained on the last run
            Assert.eqZero(shadowPendingUpdates.size(), "shadowPendingUpdates.size()");
            return;
        }

        final ArrayDeque<BarrageMessage> localPendingUpdates;

        synchronized (pendingUpdatesLock) {
            localPendingUpdates = pendingUpdates;
            pendingUpdates = shadowPendingUpdates;
            shadowPendingUpdates = localPendingUpdates;

            // we should allow the next pass to start fresh, so we make sure that the queues were actually drained
            // on the last run
            Assert.eqZero(pendingUpdates.size(), "pendingUpdates.size()");
        }

        final TableUpdate update = applyUpdates(localPendingUpdates);
        localPendingUpdates.clear();

        if (update != null) {
            if (isRefreshing()) {
                maybeEnablePrevTracking();
                notifyListeners(update);
            } else {
                update.release();
            }
        }

        if (!pendingVpChangeNotifications.isEmpty()) {
            pendingVpChangeNotifications.forEach(Runnable::run);
            pendingVpChangeNotifications.clear();
        }
    }

    private void discardAnyPendingUpdates() {
        synchronized (pendingUpdatesLock) {
            pendingUpdates.forEach(BarrageMessage::close);
            pendingUpdates.clear();
        }
    }

    private void cleanup() {
        if (stats != null) {
            stats.stop();
        }
        if (isRefreshing()) {
            registrar.removeSource(refresher);
        }
        // release any pending snapshots, as we will never process them
        discardAnyPendingUpdates();
    }

    @Override
    protected NotificationQueue getNotificationQueue() {
        return notificationQueue;
    }

    /**
     * Enqueue an error to be reported on the next run cycle.
     *
     * @param e The error
     */
    private void enqueueError(final Throwable e) {
        synchronized (pendingUpdatesLock) {
            pendingError = e;
        }
        if (!isRefreshing()) {
            try {
                realRefresh();
            } catch (Throwable err) {
                tryToDeliverErrorToCallback(err);
                throw err;
            }
        } else {
            doWakeup();
        }
    }

    /**
     * Set up a replicated table from the given proxy, id and columns. This is intended for internal use only.
     *
     * @param channelName a string representation of the channel for use in Performance Logs
     * @param executorService an executor service used to flush stats
     * @param schema the table schema
     * @param isFullSubscription whether this table is a full subscription
     * @param vpCallback a callback for viewport changes
     * @return a properly initialized {@link BarrageTable}
     */
    @InternalUseOnly
    public static BarrageTable make(
            @Nullable final String channelName,
            @Nullable final ScheduledExecutorService executorService,
            @NotNull final BarrageUtil.ConvertedArrowSchema schema,
            final boolean isFullSubscription,
            @Nullable final ViewportChangedCallback vpCallback) {
        final UpdateGraph ug = ExecutionContext.getContext().getUpdateGraph();
        return make(channelName, ug, ug, executorService, schema, isFullSubscription, vpCallback);
    }

    @VisibleForTesting
    public static BarrageTable make(
            @Nullable String channelName,
            final UpdateSourceRegistrar registrar,
            final NotificationQueue queue,
            @Nullable final ScheduledExecutorService executor,
            @NotNull final BarrageUtil.ConvertedArrowSchema schema,
            final boolean isFullSubscription,
            @Nullable final ViewportChangedCallback vpCallback) {
        final WritableColumnSource<?>[] writableSources = new WritableColumnSource[schema.tableDef.numColumns()];

        final BarrageTable table;

        final Predicate<String> getAttribute = attr -> isTrueAttribute(schema, attr);

        schema.attributes.put(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema.arrowSchema);
        if (getAttribute.test(Table.BLINK_TABLE_ATTRIBUTE)) {
            final LinkedHashMap<String, ColumnSource<?>> finalColumns = makeColumns(schema, writableSources);
            table = new BarrageBlinkTable(
                    channelName, registrar, queue, executor, finalColumns, writableSources, schema.attributes,
                    vpCallback);
        } else {
            final WritableRowRedirection rowRedirection;
            final boolean isFlat = getAttribute.test(BarrageUtil.TABLE_ATTRIBUTE_IS_FLAT);
            if (getAttribute.test(Table.APPEND_ONLY_TABLE_ATTRIBUTE) || isFlat) {
                rowRedirection = new LongColumnSourceWritableRowRedirection(new LongSparseArraySource());
            } else {
                rowRedirection = WritableRowRedirection.FACTORY.createRowRedirection(1024);
            }

            final LinkedHashMap<String, ColumnSource<?>> finalColumns =
                    makeColumns(schema, writableSources, rowRedirection);
            table = new BarrageRedirectedTable(
                    channelName, registrar, queue, executor, finalColumns, writableSources, rowRedirection,
                    schema.attributes,
                    isFlat, isFullSubscription, vpCallback);
        }

        return table;
    }

    /**
     * Set up a static table that holds the rows of Arrow record batches, such as the record batches of an upload. The
     * caller appends the rows in the order the record batches arrive. This is intended for internal use only.
     * <p>
     * Unlike a table from {@link #make}, the result mirrors no upstream table, so rows are never removed, shifted or
     * modified. Unless {@code schema} declares a blink table, the result is a {@link BarrageAppendOnlyTable}, which
     * stores each row at the row's own row key and keeps no row redirection. A row then costs nothing beyond the row's
     * column values, whatever else the attributes of {@code schema} declare: the sender of the record batches controls
     * those attributes. "Append only" describes how the caller fills the table; whether {@code schema} declares
     * {@link Table#APPEND_ONLY_TABLE_ATTRIBUTE} makes no difference.
     *
     * @param channelName a string representation of the channel for use in Performance Logs
     * @param schema the table schema
     * @return a properly initialized, flat {@link BarrageTable}
     */
    @InternalUseOnly
    public static BarrageTable makeAppendOnly(
            @Nullable final String channelName,
            @NotNull final BarrageUtil.ConvertedArrowSchema schema) {
        final UpdateGraph ug = ExecutionContext.getContext().getUpdateGraph();
        if (isTrueAttribute(schema, Table.BLINK_TABLE_ATTRIBUTE)) {
            return make(channelName, ug, ug, null, schema, true, null);
        }

        final WritableColumnSource<?>[] writableSources = new WritableColumnSource[schema.tableDef.numColumns()];
        schema.attributes.put(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema.arrowSchema);
        final LinkedHashMap<String, ColumnSource<?>> finalColumns = makeColumns(schema, writableSources);
        return new BarrageAppendOnlyTable(
                channelName, ug, ug, null, finalColumns, writableSources, schema.attributes, null);
    }

    private static boolean isTrueAttribute(final BarrageUtil.ConvertedArrowSchema schema, final String attribute) {
        final Object value = schema.attributes.get(attribute);
        return value instanceof Boolean && (Boolean) value;
    }

    /**
     * Set up the columns for the replicated redirected table.
     *
     * @apiNote emptyRowRedirection must be initialized and empty.
     */
    @NotNull
    protected static LinkedHashMap<String, ColumnSource<?>> makeColumns(
            final BarrageUtil.ConvertedArrowSchema schema,
            final WritableColumnSource<?>[] writableSources,
            final WritableRowRedirection emptyRowRedirection) {
        final int numColumns = schema.tableDef.numColumns();
        final LinkedHashMap<String, ColumnSource<?>> finalColumns = new LinkedHashMap<>(numColumns);
        for (int ii = 0; ii < numColumns; ii++) {
            final ColumnDefinition<?> column = schema.tableDef.getColumns().get(ii);
            if (schema.isNullColumn(ii)) {
                writableSources[ii] = nullColumnSource(column);
            } else if (column.getDataType() == ZonedDateTime.class) {
                writableSources[ii] = new ZonedDateTimeArraySource(inferZoneId(schema, column));

            } else {
                writableSources[ii] = ArrayBackedColumnSource.getMemoryColumnSource(
                        0, column.getDataType(), column.getComponentType());
            }
            finalColumns.put(column.getName(),
                    WritableRedirectedColumnSource.maybeRedirect(emptyRowRedirection, writableSources[ii], 0));
        }
        return finalColumns;
    }

    /**
     * Set up the columns for a table without row redirection: the replicated blink table and the append-only table.
     */
    @NotNull
    protected static LinkedHashMap<String, ColumnSource<?>> makeColumns(
            final BarrageUtil.ConvertedArrowSchema schema,
            final WritableColumnSource<?>[] writableSources) {
        final int numColumns = schema.tableDef.numColumns();
        final LinkedHashMap<String, ColumnSource<?>> finalColumns = new LinkedHashMap<>(numColumns);
        for (int ii = 0; ii < numColumns; ii++) {
            final ColumnDefinition<?> column = schema.tableDef.getColumns().get(ii);
            if (schema.isNullColumn(ii)) {
                writableSources[ii] = nullColumnSource(column);
            } else if (column.getDataType() == ZonedDateTime.class) {
                writableSources[ii] = new ZonedDateTimeArraySource(inferZoneId(schema, column));
            } else {
                writableSources[ii] = ArrayBackedColumnSource.getMemoryColumnSource(
                        0, column.getDataType(), column.getComponentType());
            }
            finalColumns.put(column.getName(), writableSources[ii]);
        }

        return finalColumns;
    }

    /**
     * Returns the source of a column whose Arrow type is Null. Every value of the column is null, so the source stores
     * nothing and ignores what is written to the column, however many rows a peer declares.
     */
    private static WritableColumnSource<?> nullColumnSource(final ColumnDefinition<?> column) {
        return NullValueColumnSource.getInstance(column.getDataType(), column.getComponentType());
    }

    private static ZoneId inferZoneId(
            @NotNull final BarrageUtil.ConvertedArrowSchema schema,
            @NotNull final ColumnDefinition<?> column) {
        ZoneId bestZone = ZoneId.systemDefault();
        try {
            Field field = schema.arrowSchema.findField(column.getName());
            if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
                // the values child (child[1]) carries the column's type; run_ends (child[0]) is just an index
                field = field.getChildren().get(1);
            }
            if (field.getType().getTypeID() == ArrowType.ArrowTypeID.Timestamp) {
                bestZone = ZoneId.of(((ArrowType.Timestamp) field.getType()).getTimezone());
            }
        } catch (Exception ignore) {
        }
        return bestZone;
    }

    protected void saveForDebugging(final BarrageMessage snapshotOrDelta) {
        if (!DEBUG_ENABLED) {
            return;
        }
        if (processedData.size() > 10) {
            final BarrageMessage msg = (BarrageMessage) processedData.remove(0);
            msg.close();
            processedStep.dequeueLong();
        }
        processedData.add(snapshotOrDelta.clone());
        processedStep.enqueue(getUpdateGraph().clock().currentStep());
    }

    protected boolean maybeEnablePrevTracking() {
        if (!PREV_TRACKING_UPDATER.compareAndSet(this, 0, 1)) {
            return false;
        }

        for (final WritableColumnSource<?> ws : destSources) {
            ws.startTrackingPrevValues();
        }

        return true;
    }

    protected void doWakeup() {
        registrar.requestRefresh();
    }

    @Override
    @Nullable
    public Object getAttribute(@NotNull String key) {
        final Object localAttribute = super.getAttribute(key);
        if (localAttribute != null) {
            if (key.equals(INPUT_TABLE_ATTRIBUTE)) {
                // TODO: return proxy for input table
                throw new UnsupportedOperationException();
            }
        }
        return localAttribute;
    }

    /**
     * Convenience method for writing consistent log messages from this object.
     *
     * @param level the log level
     * @return a LogEntry
     */
    protected LogEntry beginLog(LogLevel level) {
        return log.getEntry(level).append(System.identityHashCode(this));
    }

    @OverridingMethodsMustInvokeSuper
    @Override
    protected void destroy() {
        super.destroy();
        cleanup();
    }

    public LongConsumer getDeserializationTmConsumer() {
        if (stats == null) {
            return ignored -> {
            };
        }
        return value -> recordMetric(stats -> stats.deserialize, value);
    }

    protected void recordMetric(final Function<Stats, Histogram> hist, final long value) {
        if (stats == null) {
            return;
        }
        synchronized (stats) {
            hist.apply(stats).recordValue(value);
        }
    }

    protected class Stats implements Runnable {
        private final int NUM_SIG_FIGS = 3;

        public final String tableId = Integer.toHexString(System.identityHashCode(BarrageTable.this));
        public final String tableKey;
        public final Histogram deserialize = new Histogram(NUM_SIG_FIGS);
        public final Histogram processUpdate = new Histogram(NUM_SIG_FIGS);
        public final Histogram refresh = new Histogram(NUM_SIG_FIGS);
        public final ScheduledFuture<?> runFuture;

        public Stats(final String tableKey) {
            this.tableKey = tableKey;
            runFuture = executorService.scheduleWithFixedDelay(this, BarragePerformanceLog.CYCLE_DURATION_MILLIS,
                    BarragePerformanceLog.CYCLE_DURATION_MILLIS, TimeUnit.MILLISECONDS);
        }

        public void stop() {
            runFuture.cancel(false);
        }

        @Override
        public void run() {
            final Instant now = DateTimeUtils.now();
            final BarrageSubscriptionPerformanceLogger logger =
                    BarragePerformanceLog.getInstance().getSubscriptionLogger();
            // noinspection SynchronizationOnLocalVariableOrMethodParameter
            synchronized (logger) {
                flush(now, logger, deserialize, StatType.DESERIALIZATION_NANOS);
                flush(now, logger, processUpdate, StatType.PROCESS_UPDATE_NANOS);
                flush(now, logger, refresh, StatType.REFRESH_NANOS);
            }
        }

        private void flush(final Instant now, final BarrageSubscriptionPerformanceLogger logger, final Histogram hist,
                final String statType) {
            if (hist.getTotalCount() == 0) {
                return;
            }
            logger.log(tableId, tableKey, statType, now, hist);
            hist.reset();
        }
    }
}
