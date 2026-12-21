//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.barrage;

import com.google.common.annotations.VisibleForTesting;
import com.google.rpc.Code;
import io.deephaven.base.formatters.FormatBitSet;
import io.deephaven.base.verify.Assert;
import io.deephaven.base.MathUtil;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.pools.ChunkPoolConstants;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessArtifact;
import io.deephaven.engine.liveness.LivenessReferent;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.table.impl.select.VectorChunkAdapter;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.engine.table.impl.util.ShiftInversionHelper;
import io.deephaven.engine.table.impl.util.UpdateCoalescer;
import io.deephaven.engine.updategraph.*;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageMessageWriterImpl;
import io.deephaven.extensions.barrage.BarragePerformanceLog;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionPerformanceLogger;
import io.deephaven.extensions.barrage.BarrageSubscriptionPerformanceLogger.StatType;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.chunk.BarrageCopyKernel;
import io.deephaven.extensions.barrage.chunk.ChunkWriter;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.DictionaryChunkWriter;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistry;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistryImpl;
import io.deephaven.extensions.barrage.chunk.SharedDictionaryWriterState;
import io.deephaven.extensions.barrage.chunk.SharedWriterDictionary;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.extensions.barrage.util.SchemaColumnMap;
import io.deephaven.extensions.barrage.util.GrpcUtil;
import io.deephaven.extensions.barrage.util.BarrageMessageReader;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.proto.flight.util.SchemaHelper;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.util.Scheduler;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableArray;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import io.deephaven.vector.Vector;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.apache.arrow.flatbuf.Schema;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.HdrHistogram.Histogram;

import javax.annotation.OverridingMethodsMustInvokeSuper;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.deephaven.extensions.barrage.util.BarrageUtil.MAX_SNAPSHOT_CELL_COUNT;
import static io.deephaven.extensions.barrage.util.BarrageUtil.MIN_SNAPSHOT_CELL_COUNT;

/**
 * The server-side implementation of a Barrage replication source.
 * <p>
 * When a client subscribes initially, a snapshot of the table is sent. The snapshot is obtained using either get() or
 * getPrev() based on the state of the LogicalClock. On each subsequent update, the client is given the deltas between
 * the last update propagation and the next.
 * <p>
 * When a client changes its subscription it will be sent a snapshot of only the data that the server believes it needs
 * assuming that the client has been respecting the existing subscription. Practically, this means that the server may
 * omit some data if the client's viewport change overlaps the currently recognized viewport.
 * <p>
 * It is possible to use this replication source to create subscriptions that propagate changes from one UGP to another
 * inside the same JVM.
 * <p>
 * The client-side counterpart of this is the {@link BarrageMessageReader}.
 */
public class BarrageMessageProducer extends LivenessArtifact
        implements DynamicNode, NotificationStepReceiver {
    private static final Logger log = LoggerFactory.getLogger(BarrageMessageProducer.class);

    public static final boolean SUBSCRIPTION_GROWTH_ENABLED =
            Configuration.getInstance().getBooleanForClassWithDefault(BarrageMessageProducer.class,
                    "subscriptionGrowthEnabled", true);

    /**
     * The number of rows in every chunk a delta records, except the last of a column. A configured
     * {@code deltaChunkSize} that is not a power of two is rounded up to the next one, because that is what lets the
     * copy kernel turn an encoded position into a chunk index and an offset within that chunk with a shift and a mask
     * rather than a division per row; {@link io.deephaven.extensions.barrage.chunk.BarrageCopyKernel#copy} asserts it.
     */
    public static final int DELTA_CHUNK_SIZE = MathUtil.roundUpPowerOf2(
            Configuration.getInstance().getIntegerForClassWithDefault(
                    BarrageMessageProducer.class, "deltaChunkSize", ChunkPoolConstants.LARGEST_POOLED_CHUNK_CAPACITY));

    /**
     * Whether a producer compacts its queue of pending deltas before the subscribers' update interval elapses. See
     * {@link #shouldCompact()} for the policy, and {@link #COMPACTION_MIN_FREED_FRACTION} and
     * {@link #COMPACTION_FLOOR_BYTES} for its parameters.
     */
    public static final boolean COMPACTION_ENABLED = Configuration.getInstance()
            .getBooleanForClassWithDefault(BarrageMessageProducer.class, "compactionEnabled", true);
    /**
     * A producer does not compact unless doing so would free at least this many bytes of chunk storage, however
     * wasteful its queue looks as a fraction.
     *
     * <p>
     * This is what stops a stream of tiny deltas from compacting on every cycle. A delta that records a single row
     * still occupies the pool's smallest chunk in each subscribed column, so from the second such delta on the freed
     * fraction sits above 90% forever. That waste is real -- {@link #coalescedChunkBytes()} measures allocated
     * capacity, so the fraction is reporting chunks a compaction would genuinely release -- but what a fraction cannot
     * say is how little it amounts to: such a queue grows by one smallest chunk per column per cycle, and the interval
     * flushes it before it can grow far. Compacting there copies the whole queue to release one chunk per column, and
     * the job's fixed costs -- scheduling, the run lock, the row set passes, the splice -- are the same as for a
     * compaction that frees gigabytes. The floor makes such a producer wait until the saving is worth a job: at 4 MiB,
     * a 20-byte row compacts about every 7,000 single-row appends and a 300-byte row about every 450.
     */
    public static final long COMPACTION_FLOOR_BYTES = Configuration.getInstance()
            .getLongForClassWithDefault(BarrageMessageProducer.class, "compactionFloorBytes", 4L << 20);
    /**
     * A producer compacts once doing so would free this fraction of the chunk storage its pending deltas hold, *and* at
     * least {@link #COMPACTION_FLOOR_BYTES}. A fraction from 0.0 to 1.0; at the default a compaction has to release
     * half the queue to be worth running.
     *
     * <p>
     * The setting trades processor time against heap. Total copying is at most {@code (1 - f) / f} times the data
     * recorded, and the queue reaches about {@code 1 / (1 - f)} times the footprint it would have if it were coalesced:
     * 0.5 copies once per byte recorded and holds twice that footprint, while 0.9 copies about a ninth as much and
     * holds ten times it. Since reclaiming that heap is the point of compacting at all, raise it only where processor
     * time is the scarcer resource. At 0.0 a producer compacts whenever the floor alone is met; at 1.0 it never
     * compacts, since a queue that would coalesce to nothing still has a delta to coalesce.
     *
     * <p>
     * The value is trusted as configured, not validated. Outside 0.0 to 1.0 it does what the formula in
     * {@link #shouldCompact()} says: above one, or NaN, the threshold is unreachable and the producer never compacts;
     * below zero the floor alone decides.
     */
    public static final double COMPACTION_MIN_FREED_FRACTION = Configuration.getInstance()
            .getDoubleForClassWithDefault(BarrageMessageProducer.class, "compactionMinFreedFraction", 0.5);

    /**
     * The most threads that write one propagation phase's messages to its subscribers at once, counting the thread that
     * runs the propagation job. Writing to a subscriber serializes the message into the gRPC transport's buffers, which
     * accept it without waiting for the client, so each write is independent work bounded by the processor; with one
     * thread a phase takes as long as all of its subscribers' writes put together. The threads beyond the job's own
     * come from a pool that every producer in the process shares, and that pool never holds more than this number less
     * one, whatever the number of producers. One or less writes to every subscriber in turn on the job's thread.
     *
     * @see #PROPAGATION_JOB_SCHEDULER
     */
    public static final int PROPAGATION_THREADS = Configuration.getInstance().getIntegerForClassWithDefault(
            BarrageMessageProducer.class, "propagationThreads", Runtime.getRuntime().availableProcessors());

    /**
     * Whether each thread of the pool behind {@link #PROPAGATION_THREADS} takes chunks from a dedicated
     * {@link io.deephaven.chunk.util.pools.MultiChunkPool MultiChunkPool}. When {@code false}, those threads take
     * chunks from the pool shared by all threads without a dedicated pool.
     */
    public static final boolean PROPAGATION_DEDICATED_CHUNK_POOLS = Configuration.getInstance()
            .getBooleanForClassWithDefault(BarrageMessageProducer.class, "propagationDedicatedChunkPools", true);

    /**
     * The name under which the server binds the {@code Supplier<JobScheduler>} that producers write to their
     * subscribers through. Each propagation phase takes a {@link JobScheduler} from it and runs its writes on it as up
     * to two {@link JobScheduler#invokeParallel invokeParallel} calls, the viewport subscribers' writes and then the
     * full subscribers', so the schedulers it supplies must be usable from any thread. The server's are backed by a
     * pool sized by {@link #PROPAGATION_THREADS}.
     */
    public static final String PROPAGATION_JOB_SCHEDULER = "BarrageMessageProducer.propagationJobScheduler";

    /**
     * Whether a propagation phase writes the propagated message once for each group of full subscriptions that would be
     * sent identical bytes, handing each stream of the message to every member of the group as the stream is written,
     * instead of writing the message once per subscription. A full subscription joins a group once the subscription has
     * the whole table, and a group's members share their subscription options and columns. Viewport subscriptions, and
     * full subscriptions still growing toward the whole table, are always written alone.
     */
    public static final boolean DEDUP_IDENTICAL_SUBSCRIBERS = Configuration.getInstance()
            .getBooleanForClassWithDefault(BarrageMessageProducer.class, "dedupIdenticalSubscribers", true);

    /**
     * A group of subscriptions sharing one write copies each batch it captures to its members in parallel, on the
     * propagation job scheduler, when the batch's size multiplied by one less than its members reaches this many bytes:
     * the bytes the copies would move off the group's thread. Smaller rounds are copied one after another on the
     * group's thread, where handing the copies out would cost more than it saves. With {@link #PROPAGATION_THREADS} of
     * one or less, every round is copied on the group's thread.
     */
    public static final long PARALLEL_COPY_MIN_BYTES = Configuration.getInstance().getLongForClassWithDefault(
            BarrageMessageProducer.class, "parallelCopyMinBytes", 4L * 1024 * 1024);

    private long snapshotTargetCellCount = MIN_SNAPSHOT_CELL_COUNT;
    private double snapshotNanosPerCell = 0;

    public static class Operation
            implements QueryTable.MemoizableOperation<BarrageMessageProducer> {

        public interface Factory {
            Operation create(BaseTable<?> parent, long updateIntervalMs);
        }

        private final Scheduler scheduler;
        private final SessionService.ErrorTransformer errorTransformer;
        private final BarrageMessageWriter.Factory streamGeneratorFactory;
        private final BaseTable<?> parent;
        private final long updateIntervalMs;
        private final Runnable onGetSnapshot;
        private final Supplier<JobScheduler> propagationJobSchedulerFactory;

        /**
         * Makes an operation whose producer writes to its subscribers on the schedulers that
         * {@code propagationJobSchedulerFactory} supplies, which run the writes of each propagation phase in parallel
         * when they have the threads to.
         *
         * @param onGetSnapshot runs around each snapshot the producer takes, for tests; {@code null} for none
         * @param propagationJobSchedulerFactory supplies the scheduler each propagation phase writes to subscribers on
         */
        public Operation(
                final Scheduler scheduler,
                final SessionService.ErrorTransformer errorTransformer,
                final BarrageMessageWriter.Factory streamGeneratorFactory,
                final BaseTable<?> parent,
                final long updateIntervalMs,
                @Nullable final Runnable onGetSnapshot,
                @NotNull final Supplier<JobScheduler> propagationJobSchedulerFactory) {
            this.scheduler = scheduler;
            this.errorTransformer = errorTransformer;
            this.streamGeneratorFactory = streamGeneratorFactory;
            this.parent = parent;
            this.updateIntervalMs = updateIntervalMs;
            this.onGetSnapshot = onGetSnapshot;
            this.propagationJobSchedulerFactory = Objects.requireNonNull(propagationJobSchedulerFactory);
        }

        @Override
        public String getDescription() {
            return "BarrageMessageProducer(" + updateIntervalMs + "," + System.identityHashCode(parent) + ")";
        }

        @Override
        public String getLogPrefix() {
            return "BarrageMessageProducer.Operation(" + System.identityHashCode(this) + "): ";
        }

        @Override
        public MemoizedOperationKey getMemoizedOperationKey() {
            return new MyMemoKey(updateIntervalMs, propagationJobSchedulerFactory);
        }

        @Override
        public Result<BarrageMessageProducer> initialize(final boolean usePrev, final long beforeClock) {
            final BarrageMessageProducer result = new BarrageMessageProducer(scheduler, errorTransformer,
                    streamGeneratorFactory, parent, updateIntervalMs, onGetSnapshot, propagationJobSchedulerFactory);
            return new Result<>(result, result.constructListener());
        }
    }

    /**
     * Producers of one table are shared by update interval and by how they write to their subscribers: operations that
     * differ in their propagation job scheduler factory get producers of their own. The server passes one factory to
     * every operation, so this splits nothing there.
     */
    private static class MyMemoKey extends MemoizedOperationKey {
        private final long interval;
        private final Supplier<JobScheduler> propagationJobSchedulerFactory;

        private MyMemoKey(final long interval, @NotNull final Supplier<JobScheduler> propagationJobSchedulerFactory) {
            this.interval = interval;
            this.propagationJobSchedulerFactory = propagationJobSchedulerFactory;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o)
                return true;
            if (o == null || getClass() != o.getClass())
                return false;
            final MyMemoKey that = (MyMemoKey) o;
            return interval == that.interval
                    && propagationJobSchedulerFactory == that.propagationJobSchedulerFactory;
        }

        @Override
        public int hashCode() {
            return 31 * Long.hashCode(interval) + System.identityHashCode(propagationJobSchedulerFactory);
        }
    }

    private final String logPrefix;
    private final Scheduler scheduler;
    private final SessionService.ErrorTransformer errorTransformer;
    private final BarrageMessageWriter.Factory streamGeneratorFactory;
    /**
     * Supplies the scheduler each propagation phase writes its messages to subscribers on, in parallel when it has the
     * threads to.
     */
    private final Supplier<JobScheduler> propagationJobSchedulerFactory;

    private final BaseTable<?> parent;
    private final long updateIntervalMs;
    private volatile long lastUpdateTime = 0;
    private volatile long lastScheduledUpdateTime = 0;

    private final boolean isBlinkTable;
    /** if the parent is a blink table, then this records number of items seen since last propagation or snapshot */
    private long blinkTableUpdateSize = 0;
    /** if the parent is a blink table, then this records number of items sent last propagation */
    private long lastBlinkTableUpdateSize = 0;

    private final Stats stats;

    /** the possibly reinterpretted, or vector-adapted source column */
    private final ChunkSource.WithPrev<Values>[] chunkSources;
    /** the chunk writer per source column */
    private final ChunkWriter<Chunk<Values>>[] chunkWriters;
    /** pairs the columns subscribers see, in schema order, with the parent's columns */
    private final SchemaColumnMap columnMap;
    /** the Arrow SDK schema used to initialize chunkWriters; sent to each new subscriber as-is */
    private final org.apache.arrow.vector.types.pojo.Schema chunkWriterSchema;
    /** effective maximum batch size; Short.MAX_VALUE when any column uses Int16 REE, otherwise DEFAULT_BATCH_SIZE */
    private final int maxBatchSize;
    /** the columns of chunkWriterSchema that are dictionary encoded, keyed by dictionary id */
    private final Long2ObjectOpenHashMap<DictionaryColumns> dictionaryColumns;
    /** internally, booleans are reinterpretted to bytes; however we need to be packed bitsets over Arrow */
    private final Class<?>[] realColumnType;
    private final Class<?>[] realColumnComponentType;

    // We keep this RowSet in-sync with deltas being propagated to subscribers.
    private final WritableRowSet propagationRowSet;

    // this holds the size of the current table, refreshed with each update
    private long parentTableSize;

    /**
     * This is the last step on which the UG-synced RowSet was updated. This is used only for consistency checking
     * between our initial creation and subsequent updates.
     */
    private long lastUpdateClockStep = 0;

    private Throwable pendingError = null;
    private final List<BarrageMessageDelta> pendingDeltas = new ArrayList<>();
    /** Running total of {@link BarrageMessageDelta#chunkBytes} over {@link #pendingDeltas}. */
    private long pendingDeltaBytes = 0;
    /**
     * The rows the pending deltas would add if they were coalesced now, in the current key space. With
     * {@link #netModifiedRows} and {@link #netModifiedColumns} this is what {@link #coalescedChunkBytes} needs to
     * compute how much of {@link #pendingDeltaBytes} a compaction would release.
     *
     * <p>
     * Maintained per cycle as the coalescing itself would: rows removed upstream drop out, the cycle's shifts are
     * applied, and the rows this cycle recorded are inserted. Because it describes the unique rows the queue holds
     * rather than how the queue stores them, compaction leaves it alone -- the compacted queue describes the same rows
     * -- and only a flush clears it.
     */
    private final WritableRowSet netAddedRows = RowSetFactory.empty();
    /**
     * The rows the pending deltas would modify if they were coalesced now, in the current key space, kept disjoint from
     * {@link #netAddedRows} because a row added within the queue is sent as an add. See that field for how both are
     * maintained.
     */
    private final WritableRowSet netModifiedRows = RowSetFactory.empty();
    /**
     * The columns some pending delta recorded modified data for. Never narrows before a flush, so a column whose
     * modifications have all been superseded still counts toward the coalesced size; that over-estimate delays a
     * compaction and never provokes one.
     */
    private final BitSet netModifiedColumns = new BitSet();
    /**
     * {@link io.deephaven.chunk.ChunkType#elementBytes()} per column, for estimating the coalesced size of the pending
     * deltas.
     */
    private final int[] columnBytes;
    private final CompactionJob compactionJob = new CompactionJob();
    /**
     * Bumped by {@link #promoteSnapshotToActive}, which is the only place {@link #activeViewport},
     * {@link #activeReverseViewport} and {@link #activeColumns} change. Every delta is stamped with the generation it
     * was recorded under, so that {@link #compactLeadingRun} can take a run of one generation without reasoning about
     * when generations can mix.
     */
    private long subscriptionGeneration = 0;

    private final UpdatePropagationJob updatePropagationJob = new UpdatePropagationJob();

    /**
     * Subscription updates accumulate in pendingSubscriptions until the next time our update propagation job runs. See
     * notes on {@link Subscription} for details of the subscription life cycle.
     */
    private RowSet activeViewport = null;
    private RowSet activeReverseViewport = null;

    private WritableRowSet postSnapshotViewport = null;
    private WritableRowSet postSnapshotReverseViewport = null;

    private final BitSet activeColumns = new BitSet();
    private final BitSet postSnapshotColumns = new BitSet();

    private long numFullSubscriptions = 0;
    private long numGrowingSubscriptions = 0;
    private List<Subscription> pendingSubscriptions = new ArrayList<>();
    private final ArrayList<Subscription> activeSubscriptions = new ArrayList<>();
    /**
     * Subscriptions that have ended with an error their client has not yet been sent, guarded by this producer's
     * monitor. A subscription is added when its client sends an invalid request, such as asking to change a full
     * subscription to a viewport, or when a failure ends every subscription; it is removed once its error is sent,
     * outside the monitor. Until then, a request from its client is ignored rather than reported as not found, so the
     * client sees why its subscription ended.
     * <p>
     * Only those two events add to it, and each subscription is here only until its error is sent, so it is normally
     * empty and is searched linearly.
     */
    private final List<Subscription> failingSubscriptions = new ArrayList<>();

    /**
     * Shared dictionary states for full subscriptions, keyed by Arrow dictionary id. Lives for the lifetime of this
     * producer; all full subscribers and growing-toward-full subscribers share these states so their index assignments
     * are consistent and new subscribers can bootstrap the full current dictionary as an isDelta=false batch.
     */
    private final Long2ObjectOpenHashMap<SharedWriterDictionary> sharedDictionaryStates =
            new Long2ObjectOpenHashMap<>();

    private Runnable onGetSnapshot;
    private boolean onGetSnapshotIsPreSnap;

    private final boolean parentIsRefreshing;

    public BarrageMessageProducer(
            final Scheduler scheduler,
            final SessionService.ErrorTransformer errorTransformer,
            final BarrageMessageWriter.Factory streamGeneratorFactory,
            final BaseTable<?> parent,
            final long updateIntervalMs,
            final Runnable onGetSnapshot,
            @NotNull final Supplier<JobScheduler> propagationJobSchedulerFactory) {
        this.logPrefix = "BarrageMessageProducer(" + Integer.toHexString(System.identityHashCode(this)) + "): ";

        this.scheduler = scheduler;
        this.errorTransformer = errorTransformer;
        this.streamGeneratorFactory = streamGeneratorFactory;
        this.propagationJobSchedulerFactory = Objects.requireNonNull(propagationJobSchedulerFactory);
        this.parent = parent;
        this.isBlinkTable = parent.isBlink();

        final String tableKey = BarragePerformanceLog.getKeyFor(parent);
        if (scheduler.inTestMode() || tableKey == null) {
            // When testing do not schedule statistics, as the scheduler will never empty its work queue.
            stats = null;
        } else {
            stats = new Stats(tableKey);
        }

        this.propagationRowSet = RowSetFactory.empty();
        this.updateIntervalMs = updateIntervalMs;
        this.onGetSnapshot = onGetSnapshot;

        this.parentTableSize = parent.size();
        this.parentIsRefreshing = parent.isRefreshing();

        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix).append("Creating new BarrageMessageProducer for ")
                    .append(System.identityHashCode(parent)).append(" with an interval of ")
                    .append(updateIntervalMs).endl();
        }

        // Compute the schema once; store the SDK form for schema-message generation and REE detection,
        // then derive the flatbuf form for chunk-writer initialization. Honour BARRAGE_SCHEMA_ATTRIBUTE
        // when present so that subscription chunk writers agree with snapshot chunk writers.
        chunkWriterSchema = BarrageUtil.schemaFromTable(parent);
        // subscribers count columns in schema order, which an attribute may change from table order
        columnMap = SchemaColumnMap.of(parent.getDefinition(), chunkWriterSchema);
        final ColumnSource<?>[] sources = columnMap.columnSources(parent);
        // noinspection unchecked
        chunkSources = new ChunkSource.WithPrev[sources.length];
        columnBytes = new int[sources.length];
        realColumnType = new Class<?>[sources.length];
        realColumnComponentType = new Class<?>[sources.length];

        // lookup ChunkWriter mappings once, as they are constant for the lifetime of this producer
        // noinspection unchecked
        chunkWriters = (ChunkWriter<Chunk<Values>>[]) new ChunkWriter[sources.length];

        maxBatchSize = chunkWriterSchema.getFields().stream().anyMatch(BarrageUtil::isReeInt16Field)
                ? Short.MAX_VALUE
                : BarrageMessageWriterImpl.DEFAULT_BATCH_SIZE;
        dictionaryColumns = findDictionaryColumns(chunkWriterSchema);
        final Schema schema = SchemaHelper.flatbufSchema(
                BarrageUtil.schemaBytes(chunkWriterSchema::getSchema).asReadOnlyByteBuffer());

        for (int ii = 0; ii < sources.length; ++ii) {
            chunkWriters[ii] = DefaultChunkWriterFactory.INSTANCE.newWriter(BarrageTypeInfo.make(
                    ReinterpretUtils.maybeConvertToPrimitiveDataType(sources[ii].getType()),
                    sources[ii].getComponentType(),
                    schema.fields(ii)));
        }

        for (int ci = 0; ci < sources.length; ++ci) {
            // avoid silly reinterpretations during ser/deser by using primitive types when possible
            realColumnType[ci] = sources[ci].getType();
            realColumnComponentType[ci] = sources[ci].getComponentType();

            sources[ci] = ReinterpretUtils.maybeConvertToPrimitive(sources[ci]);
            if (Vector.class.isAssignableFrom(sources[ci].getType())) {
                chunkSources[ci] = new VectorChunkAdapter<>(sources[ci]);
            } else {
                chunkSources[ci] = sources[ci];
            }
            columnBytes[ci] = chunkSources[ci].getChunkType().elementBytes();
        }
    }

    /**
     * Returns subscription options whose effective batch size does not exceed {@link #maxBatchSize}. When
     * {@code maxBatchSize} equals {@link BarrageMessageWriterImpl#DEFAULT_BATCH_SIZE} the original options are returned
     * unchanged. Otherwise (e.g. Int16 REE columns are present) the batch size is capped to prevent run-end overflow in
     * the chunk writer.
     */
    private BarrageSubscriptionOptions effectiveOptions(final BarrageSubscriptionOptions options) {
        if (maxBatchSize == BarrageMessageWriterImpl.DEFAULT_BATCH_SIZE) {
            return options;
        }
        final int requested = options.batchSize();
        final int effective = requested <= 0 ? maxBatchSize : Math.min(requested, maxBatchSize);
        if (effective == requested) {
            return options;
        }
        return options.withBatchSize(effective);
    }

    @VisibleForTesting
    public RowSet getRowSet() {
        return parent.getRowSet();
    }

    @VisibleForTesting
    public TableDefinition getTableDefinition() {
        return parent.getDefinition();
    }

    @VisibleForTesting
    public void setOnGetSnapshot(Runnable onGetSnapshot, boolean isPreSnap) {
        this.onGetSnapshot = onGetSnapshot;
        onGetSnapshotIsPreSnap = isPreSnap;
    }

    /////////////////////////////////////
    // Subscription Management Methods //
    /////////////////////////////////////

    /**
     * Here is the typical lifecycle of a subscription:
     * <ol>
     * <li>The new subscription is added to pendingSubscriptions. It is not active and its viewport / subscribed columns
     * are empty.</li>
     * <li>If a subscription is updated before the initial snapshot is prepared, we overwrite the viewport / columns
     * stored in the variables prefixed with `pending`. These variables will always contain the most recently requested
     * viewport / columns that have not yet been acknowledged by the BMP.</li>
     * <li>The BMP's update propagation job runs. All pendingSubscriptions (new or updated) will have their pending
     * viewport / columns requests accepted. All pendingSubscriptions move to the activeSubscription list if they were
     * brand new. The pendingSubscription list is cleared. At this stage, the `pending` variables are nulled and their
     * contents move to the variables prefixed with `target`. The propagation job is responsible for building the
     * snapshot(s) and sending to the client. When each snapshot is complete, the `snapshot` variables are flipped to
     * `viewport` and `subscribedColumns`.</li>
     * <li>Until the subscription's snapshots are complete, it may receive deltas on the rows that have already been
     * snapshotted and sent to the client. This ensures consistency is maintained through the propagation process. When
     * the client has received the entire contents of the `target` viewport, the subscription is complete. The `target`
     * variables are promoted to `viewport` and `subscribedColumns` and the subscription is removed from
     * {@code growingSubscriptions}. Only deltas will be sent to this subscriber until a change of viewport or columns
     * is requested by the client.</li>
     * <li>If a subscription is updated during or after stage 3, it will be added back to the pendingSubscription list,
     * and the updated requests will sit in the `pending` variables until the next time the update propagation job
     * executes. It will NOT be removed from the activeSubscription list. A given subscription will exist no more than
     * once in either subscription list.</li>
     * <li>Finally, when a subscription is removed we mark it as having a `pendingDelete` and add it to the
     * pendingSubscription list. Any subscription requests/updates that re-use this handleId will ignore this instance
     * of Subscription and be allowed to construct a new Subscription starting from step 1. When the update propagation
     * job is run we clean up deleted subscriptions and rebuild any state that is used to filter recorded updates.</li>
     * </ol>
     */
    private static class Subscription {
        private final BarrageSubscriptionOptions options;
        private final StreamObserver<BarrageMessageWriter.MessageView> listener;
        private final String logPrefix;

        /** active viewport **/
        private RowSet viewport;
        /** active subscription columns */
        private BitSet subscribedColumns;
        /** is the active viewport reversed (indexed from end of table) */
        private boolean reverseViewport;

        /** is this subscription in our active list? */
        private boolean isActive = false;
        /** is this subscription deleted as far as the client is concerned? */
        private boolean pendingDelete = false;
        /**
         * why the client's request was invalid, such as asking to change a full subscription to a viewport; when set,
         * the subscription is ending and its client is to be sent this error instead of a completion
         */
        private String rejection;
        /**
         * has the client been sent an error? Read and written only while holding the propagation job's run lock, by
         * whichever of its threads sends the error.
         */
        private volatile boolean errorSent = false;
        /** is this subscription in our pending list? */
        private boolean hasPendingUpdate = false;
        /** do we need to send the initial snapshot? */
        private boolean pendingInitialSnapshot = true;

        /** if an update is pending this is our new viewport */
        private RowSet pendingViewport;
        /** is the pending viewport reversed (indexed from end of table) */
        private boolean pendingReverseViewport;
        /** if an update is pending this is our new column subscription set */
        private BitSet pendingColumns;

        /** promoted to `active` viewport by the snapshot process */
        private WritableRowSet snapshotViewport = null;
        /** promoted to `active` columns by the snapshot process */
        private BitSet snapshotColumns = null;
        /** promoted to `active` viewport direction by the snapshot process */
        private boolean snapshotReverseViewport = false;

        /** the final viewport for a changed (new or updated) subscription */
        private RowSet targetViewport = null;
        /** the final set of columns for a changed subscription */
        private BitSet targetColumns;
        /** the final viewport direction for a changed subscription */
        private boolean targetReverseViewport;

        /**
         * Whether this subscription still needs rows from a snapshot. A viewport subscription with a pending viewport
         * request holds the flag until the request has every row of the viewport, one snapshot round unless the
         * viewport is larger than the round's budget. Despite the name, a full subscription also holds the flag, from a
         * change until the subscription holds every row. The flag:
         * <ul>
         * <li>is set when the propagation job accepts a new or changed subscription, and counted in
         * {@code numGrowingSubscriptions};</li>
         * <li>puts the subscription into the next snapshot round: the job plans a snapshot while
         * {@code numGrowingSubscriptions} is above zero, plans positions only for flagged subscriptions, and schedules
         * the next round immediately while any flagged subscription remains;</li>
         * <li>keeps the subscription out of the groups of identical stable full subscribers in
         * {@code groupPropagationTargets}, since the subscription's view differs from a stable full view;</li>
         * <li>makes a flagged subscription with no target viewport count as full in {@link #isFullSubscription}, so the
         * subscription's writes follow every viewport subscriber's;</li>
         * <li>is cleared in {@code finalizeSnapshotForSubscriptions} once {@code growingRemainingViewport} is
         * empty.</li>
         * </ul>
         */
        private boolean isGrowingViewport;
        /** rows still needed to satisfy this subscription target viewport */
        private WritableRowSet growingRemainingViewport = null;
        /** rows to be sent to the client from the current snapshot */
        private WritableRowSet growingIncrementalViewport = null;
        /** is this the first snapshot after a change to a subscriptions */
        private boolean isFirstSnapshot;

        /**
         * Persistent dictionary registry for this subscription, carried across all ticking updates. Full subscriptions
         * and growing-toward-full subscriptions use a shared-backed registry; viewport subscriptions use a local
         * registry. Null until the first time this subscription starts growing.
         */
        @Nullable
        private DictionaryWriterRegistry dictionaryRegistry = null;

        private Subscription(final StreamObserver<BarrageMessageWriter.MessageView> listener,
                final BarrageSubscriptionOptions options,
                final BitSet subscribedColumns,
                @Nullable final RowSet initialViewport,
                final boolean reverseViewport) {
            this.options = options;
            this.listener = listener;
            this.logPrefix = "Sub{" + Integer.toHexString(System.identityHashCode(listener)) + "}: ";
            this.viewport = RowSetFactory.empty();
            this.subscribedColumns = new BitSet();
            this.pendingColumns = subscribedColumns;
            this.pendingViewport = initialViewport;
            this.pendingReverseViewport = this.reverseViewport = reverseViewport;
        }

        public boolean isViewport() {
            return viewport != null;
        }

        public boolean isFullSubscription() {
            return !isViewport()
                    || (hasPendingUpdate && pendingViewport == null)
                    || (isGrowingViewport && targetViewport == null);
        }
    }

    /**
     * Add a subscription to this BarrageMessageProducer.
     *
     * @param listener The listener for this subscription
     * @param options The {@link BarrageSubscriptionOptions subscription options}
     * @param columnsToSubscribe The initial columns to subscribe to
     * @param initialViewport Initial viewport, to be owned by the subscription
     */
    public void addSubscription(final StreamObserver<BarrageMessageWriter.MessageView> listener,
            final BarrageSubscriptionOptions options,
            @Nullable final BitSet columnsToSubscribe,
            @Nullable final RowSet initialViewport,
            final boolean reverseViewport) {
        if (isBlinkTable && reverseViewport) {
            GrpcUtil.safelyError(listener, Code.INVALID_ARGUMENT,
                    "Reverse viewport is not supported for blink tables");
            return;
        }
        synchronized (this) {
            final boolean hasSubscription = activeSubscriptions.stream().anyMatch(item -> item.listener == listener)
                    || pendingSubscriptions.stream().anyMatch(item -> item.listener == listener);
            if (hasSubscription) {
                throw new IllegalStateException(
                        "Asking to add a subscription for an already existing session and listener");
            }

            final BitSet cols;
            if (columnsToSubscribe == null) {
                cols = new BitSet(chunkSources.length);
                cols.set(0, chunkSources.length);
            } else {
                cols = (BitSet) columnsToSubscribe.clone();
            }
            final Subscription subscription =
                    new Subscription(listener, options, cols, initialViewport, reverseViewport);

            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append(subscription.logPrefix)
                        .append("subbing to columns ")
                        .append(FormatBitSet.formatBitSet(cols))
                        .append(" and scheduling update immediately, for initial snapshot.")
                        .endl();
            }

            subscription.hasPendingUpdate = true;
            pendingSubscriptions.add(subscription);

            // we'd like to send the initial snapshot as soon as possible
            updatePropagationJob.scheduleImmediately();
        }
    }

    private boolean findAndUpdateSubscription(final StreamObserver<BarrageMessageWriter.MessageView> listener,
            final Consumer<Subscription> updateSubscription) {
        final Function<List<Subscription>, Boolean> findAndUpdate = (List<Subscription> subscriptions) -> {
            for (final Subscription sub : subscriptions) {
                if (sub.listener == listener) {
                    updateSubscription.accept(sub);
                    if (!sub.hasPendingUpdate) {
                        sub.hasPendingUpdate = true;
                        pendingSubscriptions.add(sub);
                    }

                    if (log.isDebugEnabled()) {
                        log.debug().append(logPrefix).append("Find and update subscription scheduling immediately.")
                                .endl();
                    }
                    updatePropagationJob.scheduleImmediately();
                    return true;
                }
            }

            return false;
        };

        synchronized (this) {
            return findAndUpdate.apply(activeSubscriptions) || findAndUpdate.apply(pendingSubscriptions)
                    || isFailing(listener);
        }
    }

    private boolean isFailing(final StreamObserver<BarrageMessageWriter.MessageView> listener) {
        for (final Subscription failing : failingSubscriptions) {
            if (failing.listener == listener) {
                return true;
            }
        }
        return false;
    }

    public boolean updateSubscription(final StreamObserver<BarrageMessageWriter.MessageView> listener,
            @Nullable final RowSet newViewport, @Nullable final BitSet columnsToSubscribe) {
        // assume forward viewport when not specified
        return updateSubscription(listener, newViewport, columnsToSubscribe, false);
    }

    public boolean updateSubscription(
            final StreamObserver<BarrageMessageWriter.MessageView> listener,
            @Nullable final RowSet newViewport,
            @Nullable final BitSet columnsToSubscribe,
            final boolean newReverseViewport) {
        return findAndUpdateSubscription(listener, sub -> {
            if (sub.rejection != null) {
                // the subscription is over; the client is about to be told why
                return;
            }
            if (sub.isFullSubscription()) {
                // never allow changes to a full subscription
                reject(sub, "cannot change from full subscription to viewport or vice versa");
                return;
            }
            if (isBlinkTable && newReverseViewport) {
                reject(sub, "Reverse viewport is not supported for blink tables");
                return;
            }

            if (sub.pendingViewport != null) {
                sub.pendingViewport.close();
            }
            sub.pendingViewport = newViewport != null ? newViewport.copy() : null;
            sub.pendingReverseViewport = newReverseViewport;
            final BitSet cols;
            if (columnsToSubscribe == null) {
                cols = new BitSet(chunkSources.length);
                cols.set(0, chunkSources.length);
            } else {
                cols = (BitSet) columnsToSubscribe.clone();
            }

            sub.pendingColumns = cols;
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix).append(sub.logPrefix)
                        .append("scheduling update immediately, for viewport and column updates.").endl();
            }
        });
    }

    /**
     * Deletes {@code sub} because the client asked for a change it may not make. The propagation job tells the client,
     * as it completes the streams of other deleted subscriptions. The listener is not called here: the caller holds
     * this producer's monitor, and a write to the listener can fail and cancel the call on the writing thread, which
     * then closes the request handler and so needs locks that the requesting thread may hold.
     *
     * @param sub the subscription to delete
     * @param reason the error message for the client
     */
    private void reject(final Subscription sub, final String reason) {
        Assert.assertion(Thread.holdsLock(this), "Thread.holdsLock(this)");
        sub.rejection = reason;
        sub.pendingDelete = true;
        failingSubscriptions.add(sub);
    }

    public void removeSubscription(final StreamObserver<BarrageMessageWriter.MessageView> listener) {
        findAndUpdateSubscription(listener, sub -> {
            sub.pendingDelete = true;
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix).append(sub.logPrefix)
                        .append("scheduling update immediately, for removed subscription.").endl();
            }
        });
    }

    //////////////////////////////////////////////////
    // Update Processing and Data Recording Methods //
    //////////////////////////////////////////////////

    public InstrumentedTableUpdateListener constructListener() {
        return parentIsRefreshing ? new DeltaListener() : null;
    }

    private class DeltaListener extends InstrumentedTableUpdateListener {

        DeltaListener() {
            super("BarrageMessageProducer(" + parent.getReferentDescription() + ")");
            Assert.assertion(parentIsRefreshing, "parent.isRefreshing()");
            manage(parent);
            addParentReference(this);
        }

        @Override
        public void onUpdate(final TableUpdate upstream) {
            synchronized (BarrageMessageProducer.this) {
                try {
                    if (lastUpdateClockStep >= parent.getUpdateGraph().clock().currentStep()) {
                        throw new IllegalStateException(logPrefix + "lastUpdateClockStep=" + lastUpdateClockStep
                                + " >= notification on "
                                + parent.getUpdateGraph().clock().currentStep());
                    }

                    final boolean shouldEnqueueDelta =
                            !activeSubscriptions.isEmpty() && !modifiesOnlyUnsentColumns(upstream);
                    if (shouldEnqueueDelta) {
                        final long startTm = System.nanoTime();
                        enqueueUpdate(upstream);
                        recordMetric(stats -> stats.enqueue, System.nanoTime() - startTm);
                        schedulePropagation();
                    }
                    parentTableSize = parent.size();

                    lastUpdateClockStep = parent.getUpdateGraph().clock().currentStep();
                    if (log.isDebugEnabled()) {
                        try (final RowSet prevRowSet = parent.getRowSet().copyPrev()) {
                            log.debug().append(logPrefix)
                                    .append("lastUpdateClockStep=").append(lastUpdateClockStep)
                                    .append(", upstream=").append(upstream).append(", shouldEnqueueDelta=")
                                    .append(shouldEnqueueDelta)
                                    .append(", rowSet=").append(parent.getRowSet()).append(", prevRowSet=")
                                    .append(prevRowSet)
                                    .endl();
                        }
                    }
                } catch (Exception err) {
                    // the BMP is failing not the parent table; so we need to remove the BMP from the update graph
                    forceReferenceCountToZero();
                    pendingError = err;
                    schedulePropagation();
                }
            }
        }

        @Override
        protected void onFailureInternal(final Throwable originalException, Entry sourceEntry) {
            synchronized (BarrageMessageProducer.this) {
                pendingError = originalException;
                schedulePropagation();
            }
        }

        @OverridingMethodsMustInvokeSuper
        @Override
        public void destroy() {
            super.destroy();
            parent.removeUpdateListener(this);
        }
    }

    /**
     * Reads rows from {@code keysToRecord} (in parent table key-space) for the columns indicated by
     * {@code columnsToRecord} and stores them as {@link WritableChunk WritableChunks} in
     * {@code outputChunks[columnIndex]}. Each chunk holds exactly {@link #DELTA_CHUNK_SIZE} rows except the last, which
     * asks the pool for exactly the rows that remain and receives the next power of two.
     */
    @SuppressWarnings("unchecked")
    private void fillDeltaChunks(
            final RowSet keysToRecord,
            final BitSet columnsToRecord,
            final WritableChunk<Values>[][] outputChunks) {
        final long totalRows = keysToRecord.size();
        final int numChunks =
                LongSizedDataStructure.intSize("fillDeltaChunks",
                        (totalRows + DELTA_CHUNK_SIZE - 1) / DELTA_CHUNK_SIZE);
        final int numActiveCols = columnsToRecord.cardinality();
        final int contextSize = (int) Math.min(DELTA_CHUNK_SIZE, totalRows);

        final int[] columnIndices = new int[numActiveCols];
        final ChunkSource.FillContext[] fillContexts = new ChunkSource.FillContext[numActiveCols];

        try (final SharedContext sharedContext = SharedContext.makeSharedContext();
                final SafeCloseableArray<?> ignored = new SafeCloseableArray<>(fillContexts)) {
            int aci = 0;
            for (int ci = columnsToRecord.nextSetBit(0); ci >= 0; ci = columnsToRecord.nextSetBit(ci + 1)) {
                columnIndices[aci] = ci;
                fillContexts[aci] = chunkSources[ci].makeFillContext(contextSize, sharedContext);
                outputChunks[ci] = new WritableChunk[numChunks];
                ++aci;
            }

            int chunkIdx = 0;
            try (final RowSequence.Iterator rsIt = keysToRecord.getRowSequenceIterator()) {
                while (rsIt.hasMore()) {
                    final RowSequence srcKeys = rsIt.getNextRowSequenceWithLength(DELTA_CHUNK_SIZE);
                    final int batchSize = srcKeys.intSize("fillDeltaChunks");
                    for (int i = 0; i < numActiveCols; ++i) {
                        final int ci = columnIndices[i];
                        final WritableChunk<Values> chunk =
                                chunkSources[ci].getChunkType().makeWritableChunk(batchSize);
                        chunkSources[ci].fillChunk(fillContexts[i], chunk, srcKeys);
                        outputChunks[ci][chunkIdx] = chunk;
                    }
                    sharedContext.reset();
                    ++chunkIdx;
                }
            }
        }
    }

    /**
     * Whether {@code upstream} only modifies rows, and only in columns the schema leaves out. No subscriber can receive
     * such a column, so the update changes nothing a subscriber sees, and the producer records no delta for the update
     * rather than send each subscriber a message with no data.
     *
     * @param upstream the parent table's update
     * @return whether the update changes no column the export sends
     */
    private boolean modifiesOnlyUnsentColumns(final TableUpdate upstream) {
        if (columnMap.isIdentity()) {
            // the schema sends every column, so no update modifies only unsent columns
            return false;
        }
        if (upstream.added().isNonempty() || upstream.removed().isNonempty() || upstream.shifted().nonempty()
                || upstream.modified().isEmpty() || upstream.modifiedColumnSet() == ModifiedColumnSet.ALL) {
            return false;
        }
        return columnMap.toSchemaColumns(upstream.modifiedColumnSet().extractAsBitSet()).isEmpty();
    }

    private void enqueueUpdate(final TableUpdate upstream) {
        Assert.assertion(Thread.holdsLock(this), "enqueueUpdate must hold lock!");

        final WritableRowSet addsToRecord;
        RowSet modsToRecord;
        final TrackingRowSet rowSet = parent.getRowSet();

        if (isBlinkTable) {
            // assert that there are no modifications on blink tables
            Assert.assertion(upstream.modified().isEmpty(), "upstream.modified().isEmpty()");
        }

        if (numFullSubscriptions > 0) {
            addsToRecord = upstream.added().copy();
            modsToRecord = upstream.modified().copy();
            if (isBlinkTable) {
                blinkTableUpdateSize += upstream.added().size();
            }
        } else if (activeViewport != null || activeReverseViewport != null) {
            if (isBlinkTable) {
                // note that reverse viewports are unsupported for blink tables
                Assert.eqNull(activeReverseViewport, "activeReverseViewport");
                modsToRecord = RowSetFactory.empty();

                final long newRows = upstream.added().size();
                if (newRows == 0) {
                    addsToRecord = RowSetFactory.empty();
                } else {
                    try (final WritableRowSet updateRows = RowSetFactory.fromRange(
                            blinkTableUpdateSize, blinkTableUpdateSize + newRows - 1)) {
                        updateRows.retain(activeViewport);
                        updateRows.shiftInPlace(-blinkTableUpdateSize);
                        blinkTableUpdateSize += newRows;
                        // blink tables are not guaranteed to be flat or provide contiguous row keys
                        addsToRecord = upstream.added().subSetForPositions(updateRows);
                    }
                }
            } else {
                // build the combined position-space viewport (from forward and reverse)
                try (final WritableRowSet forwardDeltaViewport =
                        activeViewport == null ? null : rowSet.subSetForPositions(activeViewport);
                        final WritableRowSet reverseDeltaViewport = activeReverseViewport == null ? null
                                : rowSet.subSetForReversePositions(activeReverseViewport)) {
                    final RowSet deltaViewport;
                    if (forwardDeltaViewport != null) {
                        if (reverseDeltaViewport != null) {
                            forwardDeltaViewport.insert(reverseDeltaViewport);
                        }
                        deltaViewport = forwardDeltaViewport;
                    } else {
                        deltaViewport = reverseDeltaViewport;
                    }

                    addsToRecord = deltaViewport.intersect(upstream.added());
                    modsToRecord = deltaViewport.intersect(upstream.modified());
                }
            }
        } else {
            // we have new viewport subscriptions and we are actively fetching snapshots so there is no data to record
            // however we must record the RowSet updates or else the propagationRowSet will be out of sync
            addsToRecord = RowSetFactory.empty();
            modsToRecord = RowSetFactory.empty();
        }

        // Note: viewports are in position space, inserted and removed rows may cause the keyspace for a given viewport
        // to shift. Let's compute which rows are being scoped into view. If current RowSet is empty, we have nothing to
        // store. If prev RowSet is empty, all rows are new and are already in addsToRecord.
        if ((activeViewport != null || activeReverseViewport != null)
                && (upstream.added().isNonempty() || upstream.removed().isNonempty())
                && rowSet.isNonempty()
                && rowSet.sizePrev() > 0
                && !isBlinkTable) {
            final RowSetBuilderRandom scopedViewBuilder = RowSetFactory.builderRandom();

            try (final RowSet prevRowSet = rowSet.copyPrev()) {
                for (final Subscription sub : activeSubscriptions) {
                    if (!sub.isViewport() || sub.pendingDelete) {
                        continue;
                    }

                    final ShiftInversionHelper inverter =
                            new ShiftInversionHelper(upstream.shifted(), sub.reverseViewport);

                    sub.viewport.forAllRowKeyRanges((posStart, posEnd) -> {
                        final long localStart, localEnd;

                        // handle reverse viewports
                        if (sub.reverseViewport) {
                            // compute positions to be relative to the final position of rowSet
                            final long lastRowPosition = rowSet.size() - 1;

                            localStart = Math.max(lastRowPosition - posEnd, 0);
                            localEnd = lastRowPosition - posStart;

                            if (localEnd < 0) {
                                // This range does not overlap with the available positions at all
                                return;
                            }
                        } else {
                            localStart = posStart;
                            localEnd = posEnd;
                        }

                        // Note: we already know that both rowSet and prevRowSet are non-empty.
                        final long currKeyStart, currKeyEnd;
                        if (sub.reverseViewport) {
                            // using the reverse ShiftHelper, must pass `key` in descending order
                            currKeyEnd =
                                    inverter.mapToPrevKeyspace(rowSet.get(Math.min(localEnd, rowSet.size() - 1)), true);
                            currKeyStart =
                                    inverter.mapToPrevKeyspace(rowSet.get(Math.min(localStart, rowSet.size() - 1)),
                                            false);
                        } else {
                            // using the forward ShiftHelper, must pass `key` in ascending order
                            currKeyStart =
                                    inverter.mapToPrevKeyspace(rowSet.get(Math.min(localStart, rowSet.size() - 1)),
                                            false);
                            currKeyEnd =
                                    inverter.mapToPrevKeyspace(rowSet.get(Math.min(localEnd, rowSet.size() - 1)), true);
                        }

                        // if our current viewport includes no previous values this range may be empty
                        if (currKeyEnd < currKeyStart) {
                            return;
                        }

                        final long prevStart;
                        final long prevEnd;
                        if (sub.reverseViewport) {
                            final long lastPrevRowPosition = prevRowSet.size() - 1;

                            prevStart = Math.max(lastPrevRowPosition - posEnd, 0);
                            prevEnd = lastPrevRowPosition - posStart; // this can be left of the prev rowset (i.e. <0)
                        } else {
                            prevStart = localStart;
                            prevEnd = localEnd; // this can be right of the prev rowset (i.e. >= size())
                        }

                        // get the key that represents the start of the viewport in the prev rowset key space or
                        // prevRowSet.lastRowKey() + 1 if the start is past the end of prev rowset
                        final long prevKeyStart =
                                prevStart >= prevRowSet.size() ? prevRowSet.lastRowKey() + 1
                                        : prevRowSet.get(prevStart);

                        // get the key that represents the end of the viewport in the prev rowset key space or
                        // -1 if the end is before the beginning of prev rowset
                        final long prevKeyEnd =
                                prevEnd < 0 ? -1 : prevRowSet.get(Math.min(prevEnd, prevRowSet.size() - 1));

                        // Note: we already know that scoped rows must touch viewport boundaries
                        if (currKeyStart < prevKeyStart) {
                            scopedViewBuilder.addRange(currKeyStart, Math.min(prevKeyStart - 1, currKeyEnd));
                        }
                        if (currKeyEnd > prevKeyEnd) {
                            scopedViewBuilder.addRange(Math.max(prevKeyEnd + 1, currKeyStart), currKeyEnd);
                        }
                    });
                }
            }

            try (final WritableRowSet scoped = scopedViewBuilder.build()) {
                upstream.shifted().apply(scoped); // we built scoped rows in prev-keyspace
                scoped.retain(rowSet); // we only record valid rows
                addsToRecord.subsume(scoped);
            }
        }

        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix)
                    .append("updateGraph=").append(parent.getUpdateGraph())
                    .append(", step=").append(parent.getUpdateGraph().clock().currentStep())
                    .append(", upstream=").append(upstream)
                    .append(", activeSubscriptions=").append(activeSubscriptions.size())
                    .append(", numFullSubscriptions=").append(numFullSubscriptions)
                    .append(", addsToRecord=").append(addsToRecord)
                    .append(", modsToRecord=").append(modsToRecord)
                    .append(", activeViewport=").append(activeViewport)
                    .append(", activeReverseViewport=").append(activeReverseViewport)
                    .append(", columns=").append(FormatBitSet.formatBitSet(activeColumns)).endl();
        }

        // Now append any data that we need to save for later.
        final BitSet modifiedColumns;
        if (upstream.modified().isEmpty()) {
            modifiedColumns = new BitSet();
        } else if (upstream.modifiedColumnSet() == ModifiedColumnSet.ALL) {
            modifiedColumns = (BitSet) activeColumns.clone();
        } else {
            modifiedColumns = columnMap.toSchemaColumns(upstream.modifiedColumnSet().extractAsBitSet());
            modifiedColumns.and(activeColumns);
        }
        if (modifiedColumns.isEmpty() && modsToRecord.isNonempty()) {
            // the modified columns are all unsubscribed or left out of the schema, so no subscriber is sent the rows
            modsToRecord.close();
            modsToRecord = RowSetFactory.empty();
        }

        // noinspection unchecked
        final WritableChunk<Values>[][] addChunks = new WritableChunk[chunkSources.length][];
        // noinspection unchecked
        final WritableChunk<Values>[][] modChunks = new WritableChunk[chunkSources.length][];
        boolean chunksCreatedSuccessfully = false;
        try {
            if (addsToRecord.isNonempty()) {
                fillDeltaChunks(addsToRecord, activeColumns, addChunks);
            }
            if (modsToRecord.isNonempty()) {
                fillDeltaChunks(modsToRecord, modifiedColumns, modChunks);
            }
            chunksCreatedSuccessfully = true;
        } finally {
            if (!chunksCreatedSuccessfully) {
                BarrageMessageDelta.closeChunkArrays(addChunks);
                BarrageMessageDelta.closeChunkArrays(modChunks);
            }
        }

        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix).append("update accumulation complete for step=")
                    .append(parent.getUpdateGraph().clock().currentStep()).endl();
        }

        final long step = parent.getUpdateGraph().clock().currentStep();
        final BarrageMessageDelta delta = new BarrageMessageDelta(subscriptionGeneration, step, step,
                TableUpdateImpl.copy(upstream), addsToRecord, modsToRecord, null,
                (BitSet) activeColumns.clone(), modifiedColumns, addChunks, modChunks);
        pendingDeltas.add(delta);
        pendingDeltaBytes += delta.chunkBytes;
        updateNetRowSets(upstream, addsToRecord, modsToRecord, modifiedColumns);

        // Gauges, not durations: the useful value over a reporting window is the maximum.
        recordMetric(stats -> stats.pendingDeltaCount, pendingDeltas.size());
        recordMetric(stats -> stats.pendingDeltaBytes, pendingDeltaBytes);

        if (shouldCompact()) {
            compactionJob.maybeSchedule();
        }
    }

    /**
     * Fold the rows this cycle recorded into {@link #netAddedRows} and {@link #netModifiedRows}, which together
     * describe what the pending deltas would hold if they were coalesced now.
     */
    private void updateNetRowSets(final TableUpdate upstream, final RowSet addsToRecord, final RowSet modsToRecord,
            final BitSet modifiedColumns) {
        Assert.assertion(Thread.holdsLock(this), "updateNetRowSets must hold lock!");
        if (isBlinkTable) {
            // Never read: a blink table's queue is not compacted, for the reasons in shouldCompact.
            return;
        }
        // Removed rows are named in the pre-shift key space and recorded rows in the post-shift one, so drop what
        // this cycle removed before moving what survives, exactly as coalescing a run of deltas does.
        netAddedRows.remove(upstream.removed());
        netModifiedRows.remove(upstream.removed());
        upstream.shifted().apply(netAddedRows);
        upstream.shifted().apply(netModifiedRows);
        netAddedRows.insert(addsToRecord);
        if (modsToRecord.isNonempty()) {
            netModifiedRows.insert(modsToRecord);
            netModifiedColumns.or(modifiedColumns);
        }
        // A row can reach both sets: scrolling into a viewport is recorded as an add even when upstream only
        // modified it, because that subscriber has not seen it. Charge it once, on the add side, which is the wider
        // of the two -- an add carries every subscribed column and a modification only the ones that changed.
        netModifiedRows.remove(netAddedRows);
    }

    /**
     * The compaction policy: compact when doing so would release {@link #COMPACTION_MIN_FREED_FRACTION} of the chunk
     * storage the pending deltas hold, and at least {@link #COMPACTION_FLOOR_BYTES} of it. Compaction costs processor
     * time and buys memory, so a producer pays for it only where there is memory to reclaim.
     *
     * <p>
     * Measuring against the whole queue, rather than against the last compaction's output, is what makes the two bounds
     * hold throughout the interval rather than only at the instant after a compaction: each compaction leaves behind
     * the storage it estimated, within the approximation {@link #coalescedChunkBytes()} describes, so the next one
     * cannot fire until a further {@code f} of the queue is superseded. Total copying is therefore at most
     * {@code (1 - f) / f} times the data recorded, and the queue holds at most about {@code 1 / (1 - f)} times its
     * coalesced footprint, plus the delta that triggered the compaction and the transient of the copy itself.
     */
    private boolean shouldCompact() {
        Assert.assertion(Thread.holdsLock(this), "shouldCompact must hold lock!");
        if (!COMPACTION_ENABLED || isBlinkTable || pendingDeltas.size() < 2) {
            // A blink table's pending deltas are coalesced by concatenation rather than by the algorithm compaction
            // runs, because every row that blinked during the interval has to reach the subscriber. Nothing is ever
            // superseded, so there is nothing to reclaim, and the estimate below does not describe such a queue: each
            // cycle removes the rows the last one added, which would read as waste.
            return false;
        }
        final long freed = pendingDeltaBytes - coalescedChunkBytes();
        return freed >= Math.max(COMPACTION_FLOOR_BYTES, COMPACTION_MIN_FREED_FRACTION * pendingDeltaBytes);
    }

    /**
     * An estimate of the chunk storage the pending deltas would occupy if they were coalesced now, to compare against
     * the {@link #pendingDeltaBytes} they currently occupy.
     *
     * <p>
     * Both sides of that comparison measure allocated capacity rather than rows. A coalesced side of {@code N} rows is
     * composed of {@code ceil(N / DELTA_CHUNK_SIZE)} chunks, of which all but the last are exactly
     * {@link #DELTA_CHUNK_SIZE} in size. The last holds the rows that remain and is requested from the chunk pool at
     * exactly that count, so we estimate it as the pool sizes it: rounded up to the next power of two, never below
     * {@link ChunkPoolConstants#SMALLEST_POOLED_CHUNK_CAPACITY}, and left exact above
     * {@link ChunkPoolConstants#LARGEST_POOLED_CHUNK_CAPACITY}, which the pool does not serve. That rounding is real
     * heap rather than an artifact of the accounting -- a delta recording a single row holds a whole smallest-pooled
     * chunk in every subscribed column -- which is why collapsing a queue of tiny deltas frees anything at all.
     *
     * <p>
     * It remains an estimate. It charges one row set per side (add/mod) rather than one per column, so a column whose
     * modifications were superseded while another column's survived is counted as if both had survived, which
     * overstates the result and delays a compaction. And, like {@link #pendingDeltaBytes}, it counts the chunks'
     * backing arrays alone: an object column is charged one reference per row and never its referents, so neither side
     * of the comparison sees the strings a subscription is really holding.
     */
    private long coalescedChunkBytes() {
        return columnChunkBytes(netAddedRows.size(), activeColumns)
                + columnChunkBytes(netModifiedRows.size(), netModifiedColumns);
    }

    /**
     * The chunk storage one side (adds or mods) of a coalesced delta would occupy: {@code rows} rows of every column in
     * {@code columns}, chunked and rounded as the recording and coalescing paths chunk and round it.
     */
    private long columnChunkBytes(final long rows, final BitSet columns) {
        if (rows == 0) {
            return 0;
        }
        final long fullChunks = rows / DELTA_CHUNK_SIZE;
        final int remainder = (int) (rows % DELTA_CHUNK_SIZE);
        // The last chunk is requested at the rows that remain and comes back the size the pool serves it at.
        final long lastChunk;
        if (remainder == 0) {
            lastChunk = 0;
        } else if (remainder > ChunkPoolConstants.LARGEST_POOLED_CHUNK_CAPACITY) {
            // Too large for the pool, so allocated exactly. Only reachable with deltaChunkSize configured above it.
            lastChunk = remainder;
        } else {
            lastChunk = Math.max(ChunkPoolConstants.SMALLEST_POOLED_CHUNK_CAPACITY,
                    MathUtil.roundUpPowerOf2(remainder));
        }
        // DELTA_CHUNK_SIZE is itself a power of two, so a full chunk costs exactly that.
        return (fullChunks * DELTA_CHUNK_SIZE + lastChunk) * columnBytesOver(columns);
    }

    /** The width in bytes of one row of {@code columns}. */
    private long columnBytesOver(final BitSet columns) {
        long width = 0;
        for (int ci = columns.nextSetBit(0); ci >= 0; ci = columns.nextSetBit(ci + 1)) {
            width += columnBytes[ci];
        }
        return width;
    }

    /** Total {@link BarrageMessageDelta#chunkBytes} over {@code deltas}. */
    private static long totalChunkBytes(final List<BarrageMessageDelta> deltas) {
        long bytes = 0;
        for (final BarrageMessageDelta delta : deltas) {
            bytes += delta.chunkBytes;
        }
        return bytes;
    }

    /**
     * Close and drop every pending delta, returning their chunks to the pool, and reset the queue accounting. Each
     * delta leaves the list before it is closed, so a drain that fails part way through cannot be repeated onto deltas
     * that were already released.
     */
    private void discardPendingDeltasAndFlush() {
        Assert.assertion(Thread.holdsLock(this), "discardPendingDeltasAndFlush must hold lock!");
        final List<BarrageMessageDelta> discarded = new ArrayList<>(pendingDeltas);
        pendingDeltas.clear();
        pendingDeltaBytes = 0;
        netAddedRows.clear();
        netModifiedRows.clear();
        netModifiedColumns.clear();
        SafeCloseable.closeAll(discarded);
    }

    /**
     * Terminal failure of the producer: every subscriber is told, and no further work is done for any of them. Both
     * scheduler jobs use this, because both run {@link BarrageMessageDelta#coalesce} under the propagation run lock and
     * a failure there leaves the pending queue -- the subscribers' only record of what changed -- with nothing safe to
     * send.
     */
    private void failAllSubscriptions(final Exception exception) {
        final StatusRuntimeException apiError = errorTransformer.transform(exception);
        final List<Subscription> failed;
        synchronized (this) {
            // a rejected subscription may already be out of both lists, waiting for the propagation job to send its
            // error
            failed = Stream.of(activeSubscriptions, pendingSubscriptions, failingSubscriptions)
                    .flatMap(List::stream)
                    .distinct()
                    .collect(Collectors.toList());

            activeSubscriptions.clear();
            pendingSubscriptions.clear();
            failingSubscriptions.clear();
            failingSubscriptions.addAll(failed);
            // The counters describe the lists that were just emptied. Left stale, a growing count would have the
            // next propagation reschedule itself forever over no subscriptions.
            numFullSubscriptions = 0;
            numGrowingSubscriptions = 0;
            // With no subscriptions left, nothing will schedule a propagation, and its flush is the only other
            // thing that drains the queue. destroy() does not close these either, so without this they would be
            // held until the producer is collected and their chunks would never return to the pool.
            discardPendingDeltasAndFlush();
        }

        // Errors are sent outside the monitor: a failed write can close the stream on this thread, and closing it takes
        // the request handler's monitor, which a thread waiting for this one in updateSubscription holds.
        for (final Subscription subscription : failed) {
            if (markErrorSent(subscription)) {
                if (subscription.rejection != null) {
                    GrpcUtil.safelyError(subscription.listener, Code.INVALID_ARGUMENT, subscription.rejection);
                } else {
                    GrpcUtil.safelyError(subscription.listener, apiError);
                }
            }
        }
        synchronized (this) {
            failingSubscriptions.removeAll(failed);
        }
    }

    /**
     * Compacts the pending queue off the update graph thread. Holds the propagation job's run lock while it works so
     * that the two never run together: the propagation job closes and moves the deltas this job reads. If the
     * propagation job already holds the lock it is about to flush the queue, which makes this compaction moot, so the
     * job gives up rather than hold a scheduler thread until the flush is done; the next enqueue re-evaluates the
     * policy. The update graph thread is never blocked; it keeps appending to the queue under the monitor, which this
     * job takes only to copy out the run and later to swap the result in. A propagation run that found the lock held
     * returned without running and relies on the holder to check for it on the way out.
     */
    private class CompactionJob implements Runnable {
        private final AtomicBoolean scheduled = new AtomicBoolean();

        void maybeSchedule() {
            if (scheduled.compareAndSet(false, true)) {
                scheduler.runImmediately(this);
            }
        }

        @Override
        public void run() {
            scheduled.set(false);
            final ReentrantLock runLock = updatePropagationJob.runLock;
            if (!runLock.tryLock()) {
                return;
            }
            try {
                compactLeadingRun();
            } catch (final Exception exception) {
                // Coalescing failed. Propagation would have hit the same failure on the same thread when the update
                // interval elapsed; compaction only reached it sooner, so it gets the same treatment.
                failAllSubscriptions(exception);
            } finally {
                runLock.unlock();
            }
            if (updatePropagationJob.needsRun.get()) {
                scheduler.runImmediately(updatePropagationJob);
            }
        }
    }

    /**
     * Replace the leading run of same-generation pending deltas with a single equivalent delta.
     *
     * <p>
     * This is how a producer stops holding one delta per update graph cycle for the whole of a slow subscriber's update
     * interval. The replacement carries the same information as the run it replaces -- a later re-aggregation of the
     * pending list produces the same message either way -- but only the data that survived coalescing: rows modified
     * repeatedly are stored once, and rows added and then removed are stored not at all. The surviving data is copied
     * into fresh chunks; the replaced deltas are then closed and their chunks returned to the pool. Whether the saving
     * is worth the copy is {@link #shouldCompact()}'s decision, taken before the job is scheduled and taken again here,
     * since the queue may have been flushed or already compacted in between.
     *
     * <p>
     * Only a prefix may be compacted, because the coalescing has to start from {@link #propagationRowSet}, which is the
     * row set as of the last propagation. {@link #propagationRowSet} is deliberately left where it is: compaction
     * changes how the pending updates are stored, not what subscribers have been told.
     *
     * <p>
     * The run is taken from one {@link #subscriptionGeneration} for good measure rather than out of necessity. A
     * generation is bumped inside a propagation run, which holds the run lock this job could not take and which ends by
     * flushing the whole queue, so outside such a run every pending delta shares one generation and the loop below
     * always takes all of them. What a compacted delta really must not straddle is a snapshot step, which the
     * propagation job splits the queue at; the same exclusion is what guarantees it never can.
     *
     * <p>
     * The work is done in two phases: copy the run and a row set snapshot out under the monitor, coalesce without it,
     * swap the result in under it. Must hold the propagation job's run lock, which is what guarantees the run's deltas
     * are neither closed nor split at a snapshot while they are being read.
     */
    private void compactLeadingRun() {
        Assert.assertion(updatePropagationJob.runLock.isHeldByCurrentThread(),
                "updatePropagationJob.runLock.isHeldByCurrentThread()");

        final List<BarrageMessageDelta> run;
        final RowSet baseRowSet;
        synchronized (this) {
            if (!shouldCompact()) {
                // flushed, or already compacted, since this job was scheduled
                return;
            }
            // Only one generation is ever pending outside a propagation run, which the run lock excludes; take the
            // leading run of it regardless, so this holds by construction rather than by argument.
            final long generation = pendingDeltas.get(0).generation;
            int numDeltas = 1;
            while (numDeltas < pendingDeltas.size() && pendingDeltas.get(numDeltas).generation == generation) {
                ++numDeltas;
            }
            if (numDeltas < 2) {
                return;
            }
            run = new ArrayList<>(pendingDeltas.subList(0, numDeltas));
            baseRowSet = propagationRowSet.copy();
        }

        // The run's total is needed under the monitor, where a scan of the run would block the update graph thread
        // for as long as the run is long; take it here instead.
        final long runBytes = totalChunkBytes(run);

        final BarrageMessageDelta compacted;
        try (final SafeCloseable ignored = baseRowSet) {
            final long startTm = System.nanoTime();
            compacted = BarrageMessageDelta.coalesce(run, baseRowSet, chunkSources);
            recordMetric(stats -> stats.aggregate, System.nanoTime() - startTm);
        }

        final List<BarrageMessageDelta> replaced;
        // While we are holding this lock, we could block the UGP (through enqueueUpdate which also synchronizes on
        // this). Releasing chunks isn't always free (for Object, must null out references), so do it outside the
        // synchronized block.
        synchronized (this) {
            replaced = spliceCompacted(run, runBytes, compacted);
        }
        SafeCloseable.closeAll(replaced);
    }

    private void schedulePropagation() {
        Assert.assertion(Thread.holdsLock(this), "schedulePropagation must hold lock!");

        // copy lastUpdateTime so we are not duped by the re-read
        final long localLastUpdateTime = lastUpdateTime;
        final long now = scheduler.currentTimeMillis();
        final long msSinceLastUpdate = now - localLastUpdateTime;
        if (lastScheduledUpdateTime != 0 && lastScheduledUpdateTime > lastUpdateTime) {
            // an already scheduled update is coming up
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append("Not scheduling update, because last update was ").append(localLastUpdateTime)
                        .append(" and now is ").append(now).append(" msSinceLastUpdate=").append(msSinceLastUpdate)
                        .append(" interval=").append(updateIntervalMs).append(" already scheduled to run at ")
                        .append(lastScheduledUpdateTime).endl();
            }
        } else if (msSinceLastUpdate < updateIntervalMs) {
            // we have updated within the period, so wait until a sufficient gap
            final long nextRunTime = localLastUpdateTime + updateIntervalMs;
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix).append("Last Update Time: ").append(localLastUpdateTime)
                        .append(" next run: ")
                        .append(nextRunTime).endl();
            }
            lastScheduledUpdateTime = nextRunTime;
            updatePropagationJob.scheduleAt(nextRunTime);
        } else {
            // we have not updated recently, so go for it right away
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append("Scheduling update immediately, because last update was ").append(localLastUpdateTime)
                        .append(" and now is ").append(now).append(" msSinceLastUpdate=").append(msSinceLastUpdate)
                        .append(" interval=").append(updateIntervalMs).endl();
            }
            updatePropagationJob.scheduleImmediately();
        }
    }

    ///////////////////////////////////////////
    // Propagation and Serialization Methods //
    ///////////////////////////////////////////

    private class UpdatePropagationJob implements Runnable {
        private final ReentrantLock runLock = new ReentrantLock();
        private final AtomicBoolean needsRun = new AtomicBoolean();

        @Override
        public void run() {
            needsRun.set(true);
            while (true) {
                if (!runLock.tryLock()) {
                    // if we can't get a lock, the thread that lets it go will check before exiting the method
                    return;
                }

                try {
                    if (needsRun.compareAndSet(true, false)) {
                        final long startTm = System.nanoTime();
                        updateSubscriptionsSnapshotAndPropagate();
                        recordMetric(stats -> stats.updateJob, System.nanoTime() - startTm);
                    }
                } catch (final Exception exception) {
                    failAllSubscriptions(exception);
                } finally {
                    runLock.unlock();
                }

                if (!needsRun.get()) {
                    return;
                }
            }
        }

        public void scheduleImmediately() {
            if (needsRun.compareAndSet(false, true) && !runLock.isLocked()) {
                scheduler.runImmediately(this);
            }
        }

        public void scheduleAt(final long nextRunTimeMillis) {
            scheduler.runAtTime(nextRunTimeMillis, this);
        }
    }

    /**
     * Handles updates to subscriptions and propagates snapshots and deltas to subscribed clients. A viewport request (a
     * new viewport subscription, or a change to the positions, columns or direction of an existing viewport
     * subscription) takes up to a whole snapshot budget of rows per snapshot, ahead of every full subscription. A full
     * subscription `grows` toward the whole table over one or more snapshots, which are assembled client-side into the
     * complete dataset.
     *
     * <p>
     * Here is how a subscription is brought up to date:
     * <ol>
     * <li>When a subscription is updated (on creation or after a change to columns or viewport), a new snapshot must be
     * created and transmitted to the client. The snapshot algorithm attempts to keep the UGP responsive by creating
     * snapshots that consume no more than a certain percentage of the UGP cycle time, and keeps the GUI responsive by
     * serving viewport requests ahead of full subscriptions, each viewport request up to that limit.
     *
     * <p>
     * <b>NOTE:</b> Every updated subscription, a viewport request included, is marked {@code isGrowingViewport} until
     * the subscription is complete; see that field. A viewport request no larger than the snapshot budget completes in
     * its first snapshot.</li>
     * <li>When the `BarrageMessageProducer` is ready to provide a new snapshot to an updated subscription, it will
     * transfer the `pending` values (viewport rowset and direction, columns) to `target` values which are the final
     * goals of the subscription. In addition, the `growingRemainingViewport` is created which will hold all the
     * outstanding rows the client needs to receive in the upcoming snapshot(s). If the updated (or new) subscription is
     * a `full` subscription, this viewport is set to range (0, Long.MAX_VALUE).
     * <li>If a client has changed viewports, it is possible that the new viewport overlaps with the previous and some
     * rows may not need to be requested. This can only happen on the first snapshot after the change, so the
     * `isFirstSnapshot` flag is used to add these rows to the viewport on the first snapshot.</li>
     * <li>To generate the full rowset for the snapshot, a maximum number of rows to snapshot is computed and the
     * subscriptions are processed in a prioritized order, placing viewport above full subscriptions and full
     * subscriptions nearest completion first. Rows are extracted from each subscription's `growingRemainingViewport`
     * into `growingIncrementalViewport`. Each viewport subscription takes up to the maximum of positions that hold
     * rows, even if the viewport subscriptions together exceed the maximum. Full subscriptions share what remains of
     * the maximum, taking only positions that hold rows. Each subscription can also leverage rows already selected for
     * this cycle by other subscriptions (where the direction of the viewport matches). Additionally, the
     * `snapshotViewport` is expanded by the additional rows this client will receive this cycle. When a snapshot is
     * successfully created, this `snapshotViewport` will be promoted to the `activeViewport` for this
     * subscription.</li>
     * <li>When the parent table is smaller than the viewport, it is possible to snapshot all rows in the table before
     * exhausting `growingRemainingViewport`. During the snapshot call and while the lock is held,
     * `finalizeSnapshotForSubscriptions()` is called which will detect when the subscription is complete and will
     * perform some clean up as well as updating the subscription `activeViewport` to match the initially set
     * `targetViewport`. A full subscription's remaining positions past the end of the table join the subscription's
     * viewport there, so rows added at those positions later arrive as updates, and the subscription completes once the
     * subscription holds every row of the table as of a snapshot. When the final snapshot message is sent, the client
     * will see that the `activeViewport` matches the requested `targetViewport` and the subscription snapshotting
     * process is complete.</li>
     * </ol>
     */

    private void updateSubscriptionsSnapshotAndPropagate() {
        lastUpdateTime = scheduler.currentTimeMillis();
        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix).append("Starting update job at " + lastUpdateTime).endl();
        }

        boolean firstSubscription = false;
        boolean pendingChanges = false;
        boolean removedActiveSubscriptions = false;

        List<Subscription> deletedSubscriptions = null;

        final long tableSize;

        // check for pending changes (under the lock)
        synchronized (this) {
            tableSize = parentTableSize;

            List<Subscription> updatedSubscriptions = null;

            if (!pendingSubscriptions.isEmpty()) {
                updatedSubscriptions = this.pendingSubscriptions;
                pendingSubscriptions = new ArrayList<>();
            }

            if (updatedSubscriptions != null) {
                // remove deleted subscriptions while we still hold the lock
                for (int i = 0; i < activeSubscriptions.size(); ++i) {
                    final Subscription sub = activeSubscriptions.get(i);
                    if (!sub.pendingDelete) {
                        continue;
                    }

                    // save this for later deletion
                    if (deletedSubscriptions == null) {
                        deletedSubscriptions = new ArrayList<>();
                    }
                    deletedSubscriptions.add(sub);

                    if (!sub.isViewport()) {
                        --numFullSubscriptions;
                    }
                    if (sub.isGrowingViewport) {
                        --numGrowingSubscriptions;
                    }

                    // remove this deleted subscription from future consideration
                    activeSubscriptions.set(i, activeSubscriptions.get(activeSubscriptions.size() - 1));
                    activeSubscriptions.remove(activeSubscriptions.size() - 1);
                    --i;

                }
                removedActiveSubscriptions = deletedSubscriptions != null;

                // rebuild the viewports since there are pending changes. This function excludes active subscriptions
                // with pending changes because the snapshot process will add those to the active viewports
                buildPostSnapshotViewports(true);

                for (final Subscription subscription : updatedSubscriptions) {
                    if (subscription.pendingDelete) {
                        // its pending changes are dropped with it, so release the viewport it was given
                        if (subscription.pendingViewport != null) {
                            subscription.pendingViewport.close();
                            subscription.pendingViewport = null;
                        }
                        if (!subscription.isActive) {
                            // removed before it was ever activated; it still needs its stream completed
                            if (deletedSubscriptions == null) {
                                deletedSubscriptions = new ArrayList<>();
                            }
                            deletedSubscriptions.add(subscription);
                        }
                        continue;
                    }
                    pendingChanges = true;

                    // add this subscription to the "growing" list to handle snapshot creation
                    if (!subscription.isGrowingViewport) {
                        subscription.isGrowingViewport = true;
                        ++numGrowingSubscriptions;
                    }

                    subscription.hasPendingUpdate = false;
                    if (!subscription.isActive) {
                        firstSubscription |= activeSubscriptions.isEmpty();

                        // Note that initial subscriptions have empty viewports and no subscribed columns.
                        subscription.isActive = true;
                        activeSubscriptions.add(subscription);
                    }

                    try (RowSet ignored = subscription.targetViewport) {
                        subscription.targetViewport = subscription.pendingViewport;
                        subscription.pendingViewport = null;
                    }

                    subscription.targetColumns = subscription.pendingColumns;
                    subscription.pendingColumns = null;

                    subscription.targetReverseViewport = subscription.pendingReverseViewport;

                    // (Re-)assign dictionary registry based on the final subscription type.
                    // Growing-toward-full and pure full subscriptions share the producer-level states; viewports get a
                    // private local registry. A new registry is always created on each subscription change so that the
                    // per-subscriber flushed offset resets and the client receives a fresh isDelta=false batch.
                    if (subscription.targetViewport == null) {
                        subscription.dictionaryRegistry = new DictionaryWriterRegistryImpl(sharedDictionaryStates);
                    } else {
                        subscription.dictionaryRegistry = new DictionaryWriterRegistryImpl();
                    }

                    subscription.isFirstSnapshot = true;

                    // get the set of remaining rows for this subscription
                    if (subscription.growingRemainingViewport != null) {
                        subscription.growingRemainingViewport.close();
                    }
                    subscription.growingRemainingViewport = subscription.targetViewport == null
                            ? RowSetFactory.flat(Long.MAX_VALUE)
                            : subscription.targetViewport.copy();
                }
            }

            if (removedActiveSubscriptions && !pendingChanges) {
                // we have only removed subscriptions; we can update this state immediately.
                promoteSnapshotToActive();
            }
        }

        // complete the subscriptions removed above now; the early return below would otherwise skip them
        if (deletedSubscriptions != null) {
            for (final Subscription subscription : deletedSubscriptions) {
                if (subscription.rejection != null && markErrorSent(subscription)) {
                    GrpcUtil.safelyError(subscription.listener, Code.INVALID_ARGUMENT, subscription.rejection);
                } else {
                    try {
                        subscription.listener.onCompleted();
                    } catch (final Exception ignored) {
                        // ignore races on cancellation
                    }
                }
                if (subscription.rejection != null) {
                    synchronized (this) {
                        failingSubscriptions.remove(subscription);
                    }
                }
            }
        }

        BarrageMessage preSnapshot = null;
        BarrageMessage blinkTableFlushPreSnapshot = null;
        RowSet preSnapRowSetPrev = null;
        RowSet preSnapRowSet = null;
        RowSet postSnapRowSetPrev = null;
        BarrageMessage snapshot = null;
        BarrageMessage postSnapshot = null;

        BitSet snapshotColumns;

        // create a prioritized list for the subscriptions
        LinkedList<Subscription> growingSubscriptions = new LinkedList<>();

        if (numGrowingSubscriptions > 0) {
            if (!pendingChanges) {
                // use the current active columns and viewport for the starting point of this post-snapshot view
                postSnapshotViewport = activeViewport != null ? activeViewport.copy() : RowSetFactory.empty();
                postSnapshotReverseViewport =
                        activeReverseViewport != null ? activeReverseViewport.copy() : RowSetFactory.empty();
                postSnapshotColumns.clear();
                postSnapshotColumns.or(activeColumns);
            }

            snapshotColumns = new BitSet();

            final List<Subscription> growingFullSubscriptions = new ArrayList<>();
            for (final Subscription subscription : activeSubscriptions) {
                if (subscription.isGrowingViewport) {
                    // build the column set from all columns needed by the growing subscriptions
                    snapshotColumns.or(subscription.targetColumns);

                    if (subscription.targetViewport == null) {
                        growingFullSubscriptions.add(subscription); // full sub gets low priority
                    } else {
                        growingSubscriptions.addFirst(subscription); // viewport sub gets higher priority
                    }
                }
            }

            // Full subscriptions nearest completion come first. A full subscription that started later still needs
            // every position an earlier full subscription needs, so the rows reserved for the subscription nearest
            // completion serve every full subscription.
            growingFullSubscriptions.sort(Comparator.comparingLong(sub -> sub.growingRemainingViewport.size()));
            growingSubscriptions.addAll(growingFullSubscriptions);

            // we want to limit the size of the snapshot to keep the UGP responsive
            final long columnCount = Math.max(1, snapshotColumns.cardinality());

            long rowsRemaining;
            if (SUBSCRIPTION_GROWTH_ENABLED) {
                final long cellCount =
                        Math.max(MIN_SNAPSHOT_CELL_COUNT, Math.min(snapshotTargetCellCount, MAX_SNAPSHOT_CELL_COUNT));
                // At least one row: with more columns than cells, a budget of zero rows would snapshot nothing, and
                // the cell count is only tuned after a snapshot that includes rows, so no subscription would grow.
                rowsRemaining = Math.max(1, cellCount / columnCount);
            } else {
                // growth is disabled, allow unlimited snapshot size
                rowsRemaining = Long.MAX_VALUE;
            }
            final long rowBudget = rowsRemaining;

            // some builders to help generate the rowsets we need
            RowSetBuilderRandom viewportBuilder = RowSetFactory.builderRandom();
            RowSetBuilderRandom reverseViewportBuilder = RowSetFactory.builderRandom();

            try (final WritableRowSet snapshotRowSet = RowSetFactory.empty();
                    final WritableRowSet reverseSnapshotRowSet = RowSetFactory.empty()) {

                // satisfy the subscriptions in order
                for (final Subscription subscription : growingSubscriptions) {

                    // we need to determine if the `activeViewport` is valid. if the viewport direction changes or
                    // columns were added, the client viewport is invalid
                    BitSet addedCols = (BitSet) subscription.targetColumns.clone();
                    addedCols.andNot(subscription.subscribedColumns);
                    final boolean viewportValid = subscription.reverseViewport == subscription.targetReverseViewport
                            && addedCols.isEmpty();

                    if (viewportValid && subscription.viewport != null) {
                        // handle the first snapshot of a growing subscription differently
                        if (subscription.isFirstSnapshot) {
                            // identify rows in the both the current viewport and the remaining viewport
                            subscription.snapshotViewport =
                                    subscription.growingRemainingViewport.extract(subscription.viewport);

                            // add these to the global viewports (for scoping)
                            if (subscription.targetReverseViewport) {
                                reverseViewportBuilder.addRowSet(subscription.snapshotViewport);
                            } else {
                                viewportBuilder.addRowSet(subscription.snapshotViewport);
                            }
                        } else {
                            // after the first snapshot, we can use the valid viewport
                            subscription.snapshotViewport = subscription.viewport.copy();
                        }
                    } else {
                        subscription.snapshotViewport = RowSetFactory.empty();
                    }

                    subscription.isFirstSnapshot = false;

                    // get the current set for this viewport direction
                    final WritableRowSet currentSet =
                            subscription.targetReverseViewport ? reverseSnapshotRowSet : snapshotRowSet;

                    // get the rows that we need that are already in the snapshot
                    subscription.growingIncrementalViewport = subscription.growingRemainingViewport.extract(currentSet);

                    final RowSetBuilderRandom directionViewportBuilder =
                            subscription.targetReverseViewport ? reverseViewportBuilder : viewportBuilder;
                    if (subscription.targetViewport != null) {
                        // A viewport usually feeds a UI that someone is watching, so a viewport request reserves up to
                        // a whole budget of positions every round, whatever the other viewport requests reserved, which
                        // caps a round's rows reserved for viewport requests at the budget times the number of
                        // viewport requests. The positions that hold rows are charged, so the growing full
                        // subscriptions get only what remains of the budget.
                        final long inTable = reserveSnapshotPositions(subscription, currentSet,
                                directionViewportBuilder, tableSize - 1, rowBudget);
                        rowsRemaining -= inTable;
                        // Positions past the table's end hold no rows when planned, so cost the full subscriptions
                        // nothing, but count against the request's own cap: rows the table gains before the snapshot
                        // land there, and the cap keeps the rows the request reserves within the budget however many
                        // land. The request can still receive more, through positions other requests reserved.
                        reserveSnapshotPositions(subscription, currentSet, directionViewportBuilder,
                                Long.MAX_VALUE - 1, rowBudget - inTable);
                    } else if (rowsRemaining > 0) {
                        // positions past the table's end join the viewport when the snapshot is taken, at no cost
                        rowsRemaining -= reserveSnapshotPositions(subscription, currentSet, directionViewportBuilder,
                                tableSize - 1, rowsRemaining);
                    }

                    // save the column set
                    subscription.snapshotColumns = (BitSet) subscription.targetColumns.clone();

                    // save the forward/reverse viewport setting
                    subscription.snapshotReverseViewport = subscription.targetReverseViewport;
                }

                if (rowsRemaining < 0 && log.isDebugEnabled()) {
                    log.debug().append(logPrefix).append("viewport requests exceeded the snapshot budget of ")
                            .append(rowBudget).append(" rows by ").append(-rowsRemaining).append(" rows").endl();
                }

                for (final Subscription subscription : growingSubscriptions) {
                    final WritableRowSet currentSet =
                            subscription.targetReverseViewport ? reverseSnapshotRowSet : snapshotRowSet;

                    // pick up the positions that subscriptions later in the round reserved
                    try (final WritableRowSet reservedByOthers =
                            subscription.growingRemainingViewport.extract(currentSet)) {
                        subscription.growingIncrementalViewport.subsume(reservedByOthers);
                    }

                    subscription.snapshotViewport.insert(subscription.growingIncrementalViewport);
                }

                // update the postSnapshot viewports/columns to include the new viewports (excluding `full`)
                try (final RowSet vp = viewportBuilder.build(); final RowSet rvp = reverseViewportBuilder.build()) {
                    postSnapshotViewport.insert(vp);
                    postSnapshotReverseViewport.insert(rvp);
                }
                postSnapshotColumns.or(snapshotColumns);

                // finally, grab the snapshot and measure elapsed time for next projections
                long start = System.nanoTime();
                if (!isBlinkTable) {
                    snapshot = getSnapshot(growingSubscriptions, snapshotColumns, snapshotRowSet,
                            reverseSnapshotRowSet);
                } else {
                    // acquire an empty snapshot to properly align column subscription changes to a UGP step
                    snapshot = getSnapshot(growingSubscriptions, snapshotColumns, RowSetFactory.empty(),
                            RowSetFactory.empty());

                    // in the event that the blink table was not empty; pretend it was
                    if (!snapshot.rowsAdded.isEmpty()) {
                        snapshot.rowsAdded.close();
                        snapshot.rowsAdded = RowSetFactory.empty();
                        snapshot.tableSize = 0;
                    }
                }
                long elapsed = System.nanoTime() - start;
                recordMetric(stats -> stats.snapshot, elapsed);

                if (SUBSCRIPTION_GROWTH_ENABLED && !snapshot.rowsIncluded.isEmpty()) {
                    final long targetNanos = BarrageUtil.targetSnapshotTime(parent.getUpdateGraph());
                    final long nanosPerCell = elapsed / (snapshot.rowsIncluded.size() * columnCount);

                    // apply an exponential moving average to filter the data
                    if (snapshotNanosPerCell == 0) {
                        snapshotNanosPerCell = nanosPerCell; // initialize to first value
                    } else {
                        // EMA smoothing factor is 0.1 (N = 10)
                        snapshotNanosPerCell = (snapshotNanosPerCell * 0.9) + (nanosPerCell * 0.1);
                    }

                    snapshotTargetCellCount = (long) (targetNanos / Math.max(1, snapshotNanosPerCell));
                }
            }
        }

        synchronized (this) {
            if (growingSubscriptions.isEmpty() && pendingDeltas.isEmpty() && pendingError == null) {
                return;
            }

            // prepare updates to propagate
            final long maxStep = snapshot != null ? snapshot.firstSeq : Long.MAX_VALUE;

            // A delta may only precede the snapshot if every update it describes does. Compacted deltas span a range
            // of steps, and the aggregation that produced one cannot have crossed a snapshot, so no delta should ever
            // straddle this boundary; assert that rather than silently splitting one in half.
            int deltaSplitIdx = pendingDeltas.size();
            for (; deltaSplitIdx > 0; --deltaSplitIdx) {
                final BarrageMessageDelta delta = pendingDeltas.get(deltaSplitIdx - 1);
                if (delta.lastStep <= maxStep) {
                    break;
                }
                Assert.assertion(delta.firstStep > maxStep,
                        "delta.firstStep > maxStep", delta.firstStep, "delta.firstStep", maxStep, "maxStep");
            }

            // flip snapshot state so that we build the preSnapshot using previous viewports/columns
            if (snapshot != null && deltaSplitIdx > 0) {
                flipSnapshotStateForSubscriptions(growingSubscriptions);
            }

            if (!firstSubscription && deltaSplitIdx > 0) {
                final long startTm = System.nanoTime();
                preSnapRowSetPrev = propagationRowSet.copy();
                preSnapshot = aggregateUpdatesInRange(0, deltaSplitIdx);
                recordMetric(stats -> stats.aggregate, System.nanoTime() - startTm);
                preSnapRowSet = propagationRowSet.copy();
            }

            if (isBlinkTable && lastBlinkTableUpdateSize != 0 && snapshot != null) {
                // we must create a dummy update that removes all rows so that the empty snapshot is valid
                blinkTableFlushPreSnapshot = aggregateUpdatesInRange(-1, -1);
            }

            if (firstSubscription) {
                Assert.neqNull(snapshot, "snapshot");

                // propagationRowSet is only updated when we have listeners; let's "run" it if needed
                propagationRowSet.clear();
                propagationRowSet.insert(snapshot.rowsAdded);
            }

            // flip back for the UGP thread's processing before releasing the lock
            if (snapshot != null && deltaSplitIdx > 0) {
                flipSnapshotStateForSubscriptions(growingSubscriptions);
            }

            if (deltaSplitIdx < pendingDeltas.size()) {
                final long startTm = System.nanoTime();
                postSnapRowSetPrev = propagationRowSet.copy();
                postSnapshot = aggregateUpdatesInRange(deltaSplitIdx, pendingDeltas.size());
                recordMetric(stats -> stats.aggregate, System.nanoTime() - startTm);
            }

            // cleanup for next iteration, BarrageMessageDelta.close() releases any un-transferred chunks
            blinkTableUpdateSize = 0;
            discardPendingDeltasAndFlush();
        }

        // now, propagate updates
        if (preSnapshot != null) {
            final long startTm = System.nanoTime();
            propagateToSubscribers(preSnapshot, preSnapRowSetPrev, preSnapRowSet);
            recordMetric(stats -> stats.propagate, System.nanoTime() - startTm);
            preSnapRowSetPrev.close();
            preSnapRowSet.close();
        }

        if (blinkTableFlushPreSnapshot != null) {
            final long startTm = System.nanoTime();
            try (final RowSet fakeTableRowSet = RowSetFactory.empty()) {
                // the method expects the post-update RowSet; which is empty after the flush
                propagateToSubscribers(blinkTableFlushPreSnapshot, fakeTableRowSet, fakeTableRowSet);
            }
            recordMetric(stats -> stats.propagate, System.nanoTime() - startTm);
        }

        if (snapshot != null) {
            // timed like a delta phase, from building the writer to closing it
            final long startTm = System.nanoTime();
            try (final BarrageMessageWriter snapshotGenerator =
                    streamGeneratorFactory.newMessageWriter(snapshot, chunkWriters, this::recordWriteMetrics)) {
                if (log.isDebugEnabled()) {
                    log.debug().append(logPrefix).append("Sending snapshot to ").append(activeSubscriptions.size())
                            .append(" subscriber(s).").endl();
                }
                final List<Subscription> snapshotTargets = new ArrayList<>(growingSubscriptions.size());
                for (final Subscription subscription : growingSubscriptions) {
                    if (!subscription.pendingDelete) {
                        snapshotTargets.add(subscription);
                    }
                }

                // Growing full subscriptions add the snapshot's values to the shared dictionaries, so make room for
                // them first. The snapshot does not cover the whole table, so do not compact by the live row count.
                maybeResetSharedDictionaries(snapshot, Long.MAX_VALUE);

                // Each subscription's snapshot is written independently of the others', so they are written in
                // parallel; the writer is closed only once every one of them has finished.
                forEachInParallel(snapshotTargets, Subscription::isFullSubscription,
                        subscription -> propagateSnapshotForSubscription(subscription, snapshotGenerator));
            }
            recordMetric(stats -> stats.propagate, System.nanoTime() - startTm);
        }

        if (postSnapshot != null) {
            final long startTm = System.nanoTime();
            propagateToSubscribers(postSnapshot, postSnapRowSetPrev, propagationRowSet);
            recordMetric(stats -> stats.propagate, System.nanoTime() - startTm);
            postSnapRowSetPrev.close();
        }

        // propagate any error notifying listeners there are no more updates incoming
        if (pendingError != null) {
            StatusRuntimeException ex = errorTransformer.transform(pendingError);
            for (final Subscription subscription : activeSubscriptions) {
                if (markErrorSent(subscription)) {
                    GrpcUtil.safelyError(subscription.listener, ex);
                }
            }
        }

        if (numGrowingSubscriptions > 0) {
            if (log.isDebugEnabled()) {
                log.info().append(logPrefix).append("Have ").append(numGrowingSubscriptions)
                        .append(" growing subscriptions; scheduling next snapshot immediately.").endl();
            }
            updatePropagationJob.scheduleImmediately();
        }

        lastUpdateTime = scheduler.currentTimeMillis();
        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix).append("Completed Propagation: " + lastUpdateTime).endl();
        }
    }

    /**
     * Moves a growing subscription's next remaining positions into the upcoming snapshot.
     *
     * @param subscription the growing subscription to reserve positions for
     * @param currentSet the snapshot positions of the subscription's viewport direction
     * @param viewportBuilder the builder of the global viewport of the subscription's viewport direction (for scoping)
     * @param lastPosition the last position, inclusive, that may be reserved
     * @param maxPositions the most positions that may be reserved
     * @return the number of positions reserved
     */
    private static long reserveSnapshotPositions(
            final Subscription subscription,
            final WritableRowSet currentSet,
            final RowSetBuilderRandom viewportBuilder,
            final long lastPosition,
            final long maxPositions) {
        // an empty table leaves no position to reserve below its end, and a spent cap leaves none to reserve at all
        if (lastPosition < 0 || maxPositions <= 0) {
            return 0;
        }
        try (final WritableRowSet additional =
                subscription.growingRemainingViewport.subSetByKeyRange(0, lastPosition)) {
            // shrink the set of new rows to <= `maxPositions` size
            if (additional.size() > maxPositions) {
                additional.removeRange(additional.get(maxPositions), Long.MAX_VALUE - 1);
            }

            // update the rows remaining
            subscription.growingRemainingViewport.remove(additional);

            // store the rowset that applies for this exact snapshot
            subscription.growingIncrementalViewport.insert(additional);

            // add the new rows to the upcoming snapshot
            currentSet.insert(additional);
            viewportBuilder.addRowSet(additional);

            return additional.size();
        }
    }

    private void propagateToSubscribers(
            final BarrageMessage message,
            final RowSet propRowSetForMessagePrev,
            final RowSet propRowSetForMessage) {
        maybeResetSharedDictionaries(message, propRowSetForMessage.size());

        final List<List<Subscription>> units = groupPropagationTargets(collectPropagationTargets());

        // message is released via transfer to stream generator (as it must live until all views are closed)
        try (final BarrageMessageWriter bmw = streamGeneratorFactory.newMessageWriter(
                message, chunkWriters, this::recordWriteMetrics)) {
            // Each unit's view is written independently of the others', so they are written in parallel; the writer is
            // closed only once every one of them has finished.
            forEachInParallel(units, unit -> unit.get(0).isFullSubscription(), unit -> {
                if (unit.size() == 1) {
                    propagateSingle(bmw, unit.get(0), propRowSetForMessagePrev, propRowSetForMessage);
                } else {
                    propagateGroup(bmw, unit);
                }
            });
        }
    }

    /**
     * The arguments of {@link BarrageMessageWriter#getSubView} that can differ between stable full subscriptions, and
     * so what decides the bytes one is sent for a propagated message: its effective options, the viewport direction its
     * updates report, and its columns, since each view of a message writes only its subscription's columns.
     * Subscriptions with equal keys are sent the same view, which is why they can share one write.
     */
    private static final class SubViewKey {
        private final BarrageSubscriptionOptions options;
        private final boolean reverseViewport;
        private final BitSet columns;

        /**
         * @param options the subscription's effective options
         * @param reverseViewport the subscription's viewport direction
         * @param columns the subscribed columns; not copied, since a key lives only for one propagation phase, during
         *        which no subscription's columns change
         */
        private SubViewKey(
                final BarrageSubscriptionOptions options,
                final boolean reverseViewport,
                final BitSet columns) {
            this.options = options;
            this.reverseViewport = reverseViewport;
            this.columns = columns;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SubViewKey)) {
                return false;
            }
            final SubViewKey that = (SubViewKey) o;
            return reverseViewport == that.reverseViewport
                    && options.equals(that.options)
                    && columns.equals(that.columns);
        }

        @Override
        public int hashCode() {
            return 31 * (31 * options.hashCode() + Boolean.hashCode(reverseViewport)) + columns.hashCode();
        }
    }

    /**
     * Splits {@code targets} into the units a propagation phase writes: the stable full subscriptions with one
     * {@link SubViewKey} form one unit, written once for all of them, and every other subscription is a unit by itself.
     * A stable full subscription has the whole table and shares the producer's dictionaries, so its view of a
     * propagated message is decided by its key alone. Any other subscription's view also depends on its own state: a
     * viewport subscription is sent only its viewport's rows, a growing full subscription only the rows it has so far,
     * and one with a snapshot viewport the deltas before this cycle's snapshot as its previous viewport, columns and
     * direction see them. When grouping is off, every subscription is a unit by itself. Larger units come first, so
     * that among the full units the longest writes start first; {@link #forEachInParallel} still writes every viewport
     * unit before any full unit.
     */
    private List<List<Subscription>> groupPropagationTargets(final List<Subscription> targets) {
        final List<List<Subscription>> units = new ArrayList<>(targets.size());
        final Map<SubViewKey, List<Subscription>> groups = new LinkedHashMap<>();
        for (final Subscription subscription : targets) {
            final boolean isStableFullSubscription = subscription.viewport == null
                    && subscription.snapshotViewport == null
                    && !subscription.isGrowingViewport
                    && subscription.dictionaryRegistry != null;
            if (DEDUP_IDENTICAL_SUBSCRIBERS && isStableFullSubscription) {
                final SubViewKey key = new SubViewKey(effectiveOptions(subscription.options),
                        subscription.reverseViewport, subscription.subscribedColumns);
                groups.computeIfAbsent(key, k -> new ArrayList<>()).add(subscription);
            } else {
                units.add(List.of(subscription));
            }
        }
        units.addAll(groups.values());
        units.sort((a, b) -> Integer.compare(b.size(), a.size()));
        return units;
    }

    /**
     * Resets each shared dictionary that may not stay usable while {@code message} is written to the full
     * subscriptions; see {@link #maxDictionarySizeBeforeWriting}. Call this before a propagation phase's writes begin,
     * when no registry is adding to the shared dictionaries. {@link SharedDictionaryWriterState} instances detect the
     * reset lazily via the {@link SharedWriterDictionary} generation counter, and emit an {@code isDelta=false}
     * DictionaryBatch with a compacted set of values.
     *
     * @param message the message about to be written
     * @param liveRowCount the number of rows in the table once {@code message} is applied
     */
    private void maybeResetSharedDictionaries(final BarrageMessage message, final long liveRowCount) {
        for (final SharedWriterDictionary sharedState : sharedDictionaryStates.values()) {
            if (sharedState.getTotalSize() > maxDictionarySizeBeforeWriting(
                    sharedState.getDictId(), message, liveRowCount)) {
                sharedState.reset();
            }
        }
    }

    /**
     * Returns the most values the dictionary {@code dictId} may hold before {@code message} is written with it. A
     * dictionary holding more values than {@code liveRowCount} has grown larger than the data it encodes, and one that
     * the values {@code message} may add would take past the number its index can address would overflow. Resetting
     * such a dictionary leaves it holding only the values of {@code message}, which overflow its index only when the
     * live data itself has more distinct values than the index can address.
     *
     * @param dictId the dictionary id
     * @param message the message about to be written
     * @param liveRowCount the number of rows visible to the subscription once {@code message} is applied
     * @return the most values the dictionary may hold before {@code message} is written
     */
    private long maxDictionarySizeBeforeWriting(final long dictId, final BarrageMessage message,
            final long liveRowCount) {
        final DictionaryColumns columns = dictionaryColumns.get(dictId);
        if (columns == null || columns.maxSize == Long.MAX_VALUE) {
            return liveRowCount;
        }
        // Each row written to a dictionary encoded column adds at most one value to its dictionary, unless the
        // dictionary encodes the elements of a list or map; a row may then add any number, so assume it fills the
        // index.
        final long maxValuesPerRow = columns.multiValued ? columns.maxSize : 1;
        long maxAddedValues = 0;
        for (int ii = 0; ii < columns.columnIndices.size(); ++ii) {
            final int ci = columns.columnIndices.getInt(ii);
            maxAddedValues += message.rowsIncluded.size() * maxValuesPerRow;
            if (ci < message.modColumnData.length) {
                maxAddedValues += message.modColumnData[ci].rowsModified.size() * maxValuesPerRow;
            }
        }
        return Math.min(liveRowCount, Math.max(0, columns.maxSize - maxAddedValues));
    }

    /** The columns that share a dictionary id, and the most distinct values the narrowest of their indexes allows. */
    private static final class DictionaryColumns {
        private final IntArrayList columnIndices = new IntArrayList();
        private long maxSize = Long.MAX_VALUE;
        /** Whether one row of a column may add more than one value, as when the dictionary encodes list elements. */
        private boolean multiValued;
    }

    /**
     * Finds the dictionary encoded fields of {@code schema}, at any depth: a column's own field, or a field nested in
     * it, such as the values of a run-end encoded column or the elements of a list.
     */
    private static Long2ObjectOpenHashMap<DictionaryColumns> findDictionaryColumns(
            final org.apache.arrow.vector.types.pojo.Schema schema) {
        final Long2ObjectOpenHashMap<DictionaryColumns> result = new Long2ObjectOpenHashMap<>();
        final List<Field> fields = schema.getFields();
        for (int ci = 0; ci < fields.size(); ++ci) {
            findDictionaryColumns(result, ci, fields.get(ci), false);
        }
        return result;
    }

    /**
     * Records the dictionary encoded fields of column {@code ci} found at or below {@code field}.
     *
     * @param multiValued whether a row of the column may hold more than one value of {@code field}
     */
    private static void findDictionaryColumns(
            final Long2ObjectOpenHashMap<DictionaryColumns> result,
            final int ci,
            final Field field,
            final boolean multiValued) {
        final DictionaryEncoding encoding = field.getDictionary();
        if (encoding != null) {
            final DictionaryColumns columns = result.computeIfAbsent(encoding.getId(), id -> new DictionaryColumns());
            final int numColumns = columns.columnIndices.size();
            if (numColumns == 0 || columns.columnIndices.getInt(numColumns - 1) != ci) {
                columns.columnIndices.add(ci);
            }
            columns.maxSize = Math.min(columns.maxSize,
                    DictionaryChunkWriter.maxDictionarySize(encoding.getIndexType().getBitWidth()));
            columns.multiValued |= multiValued;
        }
        // A run-end encoded column holds one value per run, a union one value of one of its children, and a struct one
        // value of each child; any other parent, such as a list or map, may hold any number of child values in a row.
        final ArrowType.ArrowTypeID typeId = field.getType().getTypeID();
        final boolean childrenMultiValued = multiValued
                || (typeId != ArrowType.ArrowTypeID.RunEndEncoded
                        && typeId != ArrowType.ArrowTypeID.Union
                        && typeId != ArrowType.ArrowTypeID.Struct);
        for (final Field child : field.getChildren()) {
            findDictionaryColumns(result, ci, child, childrenMultiValued);
        }
    }

    /**
     * Runs {@code action} once for each of {@code targets}, in parallel on as many threads as the propagation job
     * scheduler supplies, and returns only once every run has finished, so that the caller may then release what they
     * were reading. Every viewport target's run finishes before any full target's run begins: a viewport subscription's
     * write is small and usually has a person waiting on the result, while a full subscription's write grows with the
     * table. Runs for different targets happen at the same time, so {@code action} may change only the state of its own
     * target's subscriptions and shared state that is thread-safe, such as the {@link SharedWriterDictionary}s that
     * full subscriptions add to. Each run handles its own subscribers' failures; what this throws is a failure none of
     * them handled, once the runs already started have finished, and no full target's run begins after a viewport
     * target's run throws.
     */
    private <T> void forEachInParallel(
            final List<T> targets,
            final Predicate<T> isFull,
            final Consumer<T> action) {
        final Map<Boolean, List<T>> targetsByFull = targets.stream().collect(Collectors.partitioningBy(isFull));
        final List<T> viewportTargets = targetsByFull.get(false);
        final List<T> fullTargets = targetsByFull.get(true);

        // Run the viewport subscriptions first.
        final JobScheduler jobScheduler = propagationJobSchedulerFactory.get();
        jobScheduler.invokeParallel(
                ExecutionContext.getContext(),
                logOutput -> logOutput.append(logPrefix).append("viewport propagation"),
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                0, viewportTargets.size(),
                (context, targetIndex, nestedErrorConsumer) -> action.accept(viewportTargets.get(targetIndex)));

        // Now all the full subs.
        jobScheduler.invokeParallel(
                ExecutionContext.getContext(),
                logOutput -> logOutput.append(logPrefix).append("full propagation"),
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                0, fullTargets.size(),
                (context, targetIndex, nestedErrorConsumer) -> action.accept(fullTargets.get(targetIndex)));
    }

    /**
     * The subscriptions that a propagated update is written to: every active one except those still waiting for their
     * initial snapshot and those being removed. Decided once per propagation phase, before any of its writes begins.
     */
    private List<Subscription> collectPropagationTargets() {
        final List<Subscription> targets = new ArrayList<>(activeSubscriptions.size());
        for (final Subscription subscription : activeSubscriptions) {
            if (!subscription.pendingInitialSnapshot && !subscription.pendingDelete) {
                targets.add(subscription);
            }
        }
        return targets;
    }

    /**
     * Writes one subscriber's view of {@code bmw}'s message. Writes to different subscribers run at the same time, so
     * besides reading the writer and the row sets, this changes only {@code subscription}'s own state and, for a full
     * subscription, the thread-safe {@link SharedWriterDictionary}s its registry adds to; a failure is reported to this
     * subscriber alone, which is then removed.
     */
    private void propagateSingle(
            final BarrageMessageWriter bmw,
            final Subscription subscription,
            final RowSet propRowSetForMessagePrev,
            final RowSet propRowSetForMessage) {
        // There are four messages that might be sent this update:
        // - pre-snapshot: snapshotViewport/snapshotColumn values apply during this phase
        // - pre-snapshot flush: rm all existing rows from a blink table to make empty snapshot valid
        // - snapshot: here we close and clear the snapshotViewport/snapshotColumn values; officially we
        // recognize the subscription change
        // - post-snapshot: now we use the viewport/subscribedColumn values (these are the values the UGP
        // listener uses)

        final boolean isPreSnapshot = subscription.snapshotViewport != null;

        final RowSet vp = isPreSnapshot ? subscription.snapshotViewport : subscription.viewport;
        final BitSet cols = isPreSnapshot ? subscription.snapshotColumns : subscription.subscribedColumns;
        final boolean isReversed =
                isPreSnapshot ? subscription.snapshotReverseViewport : subscription.reverseViewport;

        try (final RowSet clientViewPrev =
                vp != null ? propRowSetForMessagePrev.subSetForPositions(vp, isReversed) : null;
                final RowSet clientView =
                        vp != null ? propRowSetForMessage.subSetForPositions(vp, isReversed) : null) {
            // For viewport subscriptions, check their private local dictionary registries for overflow.
            // Full subscriptions are handled in propagateToSubscribers via the shared dictionary reset, and their
            // shared-backed registries ignore this call.
            if (subscription.dictionaryRegistry != null) {
                final long viewportRowCount = clientView != null ? clientView.size() : 0;
                subscription.dictionaryRegistry.maybeResetEntries(
                        dictId -> maxDictionarySizeBeforeWriting(dictId, bmw.getMessage(), viewportRowCount));
            }
            subscription.listener.onNext(bmw.getSubView(
                    effectiveOptions(subscription.options), false, subscription.isFullSubscription(), vp,
                    subscription.reverseViewport, clientViewPrev, clientView, cols,
                    subscription.dictionaryRegistry));
        } catch (final Exception e) {
            failSubscription(subscription, e);
        }
    }

    /**
     * Writes {@code bmw}'s message once for {@code members}, which must be stable full subscriptions with one
     * {@link SubViewKey}, so that each would be sent identical bytes, and delivers it to every one of them; see
     * {@link SharedMessageFanOut}, which also brings the members' dictionaries level first. Writes for the phase's
     * other units happen at the same time, so this changes only its members' state and the thread-safe
     * {@link SharedWriterDictionary}s. A member whose delivery fails is failed alone; a failure writing the message
     * fails all of them.
     */
    private void propagateGroup(final BarrageMessageWriter bmw, final List<Subscription> members) {
        final List<StreamObserver<BarrageMessageWriter.MessageView>> listeners = new ArrayList<>(members.size());
        final List<DictionaryWriterRegistry> registries = new ArrayList<>(members.size());
        for (final Subscription member : members) {
            listeners.add(member.listener);
            registries.add(member.dictionaryRegistry);
        }
        // the members are identical in configuration, so the first's options, direction and columns are every member's
        final Subscription first = members.get(0);
        new SharedMessageFanOut(listeners, registries, sharedDictionaryStates,
                (member, failure) -> failSubscription(members.get(member), failure), this::recordCopyBytes,
                propagationJobSchedulerFactory.get(), PARALLEL_COPY_MIN_BYTES)
                .propagateToSubscribers(bmw, effectiveOptions(first.options), first.reverseViewport,
                        first.subscribedColumns);
    }

    /** Tells {@code subscription}'s listener that {@code failure} has ended it, and removes it. */
    private void failSubscription(final Subscription subscription, final Exception failure) {
        if (markErrorSent(subscription)) {
            try {
                subscription.listener.onError(errorTransformer.transform(failure));
            } catch (final Exception ignored) {
            }
        }
        removeSubscription(subscription.listener);
    }

    /**
     * Records that {@code subscription} is about to be sent an error, so that it is sent only once: a write failure, a
     * source failure and a rejected request can each try to send one. Callers run under the propagation job's run lock,
     * which the compaction job also takes: either on the thread holding it or on a helper that thread waits for, so no
     * two of them run at once for a subscription.
     *
     * @param subscription the subscription whose client is to be sent an error
     * @return whether the caller should send its error, which is false if the client was already sent one
     */
    private static boolean markErrorSent(final Subscription subscription) {
        if (subscription.errorSent) {
            return false;
        }
        subscription.errorSent = true;
        return true;
    }

    private void propagateSnapshotForSubscription(final Subscription subscription,
            final BarrageMessageWriter snapshotGenerator) {
        boolean needsSnapshot = subscription.pendingInitialSnapshot;

        // This is a little confusing, but by the time we propagate, the `snapshotViewport`/`snapshotColumns` objects
        // are the previous subscription items. The ones we want are already active; since we no longer hold the lock
        // the parent table listener needs to be recording data as if we've already sent the successful snapshot.

        if (subscription.snapshotViewport != null) {
            needsSnapshot = true;
        }

        if (subscription.snapshotColumns != null) {
            subscription.snapshotColumns = null;
            needsSnapshot = true;
        }

        if (needsSnapshot) {
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix).append("Sending snapshot to ")
                        .append(System.identityHashCode(subscription)).endl();
            }

            // limit the rows included by this message to the subset of rows in this snapshot that this subscription
            // requested (exclude rows needed by other subscribers but not this one)
            boolean fullSubscription = subscription.isFullSubscription();
            try (final RowSet keySpaceViewport = snapshotGenerator.getMessage().rowsAdded
                    .subSetForPositions(fullSubscription
                            ? subscription.growingIncrementalViewport
                            : subscription.viewport,
                            subscription.reverseViewport);
                    final RowSet keySpaceViewportPrev = fullSubscription
                            ? null
                            : snapshotGenerator.getMessage().rowsAdded
                                    .subSetForPositions(subscription.snapshotViewport,
                                            subscription.snapshotReverseViewport)) {

                if (subscription.pendingInitialSnapshot) {
                    // Send the schema matches what the data writer will actually produce.
                    // chunkWriterSchema holds the raw (non-columnsAsList) schema used by chunkWriters;
                    // when the subscription requests columnsAsList, wrap each field in an outer List to
                    // match the wire transformation applied by BarrageMessageWriterImpl.
                    final org.apache.arrow.vector.types.pojo.Schema schemaToUse =
                            subscription.options.columnsAsList()
                                    ? BarrageUtil.schemaWithColumnsAsList(chunkWriterSchema)
                                    : chunkWriterSchema;
                    subscription.listener.onNext(streamGeneratorFactory.getSchemaView(
                            schemaToUse::getSchema));
                }

                // Viewport subscriptions add the snapshot's values to their private dictionaries; make room for them.
                // Full subscriptions share dictionaries that were made room for before the snapshot phase began, and
                // their shared-backed registries ignore this call.
                if (subscription.dictionaryRegistry != null) {
                    subscription.dictionaryRegistry.maybeResetEntries(dictId -> maxDictionarySizeBeforeWriting(
                            dictId, snapshotGenerator.getMessage(), Long.MAX_VALUE));
                }

                // some messages may be empty of rows, but we need to update the client viewport and column set
                subscription.listener
                        .onNext(snapshotGenerator.getSubView(effectiveOptions(subscription.options),
                                subscription.pendingInitialSnapshot,
                                fullSubscription, subscription.viewport, subscription.reverseViewport,
                                keySpaceViewportPrev, keySpaceViewport, subscription.subscribedColumns,
                                subscription.dictionaryRegistry));

            } catch (final Exception e) {
                if (markErrorSent(subscription)) {
                    GrpcUtil.safelyError(subscription.listener, errorTransformer.transform(e));
                }
                removeSubscription(subscription.listener);
            }
        }

        if (subscription.snapshotViewport != null) {
            subscription.snapshotViewport.close();
            subscription.snapshotViewport = null;
        }

        if (subscription.growingIncrementalViewport != null) {
            subscription.growingIncrementalViewport.close();
            subscription.growingIncrementalViewport = null;
        }

        subscription.pendingInitialSnapshot = false;
    }

    /**
     * Replace the pending deltas that {@code run} captured with {@code compacted}, which describes the same change.
     * Takes ownership of {@code compacted}: either the queue holds it on return, or it is closed here.
     *
     * <p>
     * Only bounded work happens here, which is why the run's total arrives as an argument rather than being taken from
     * it. Closing a delta returns its chunks to the pool, which clears their backing arrays and so costs time
     * proportional to the data being discarded; that is left to the caller, once it has released the monitor, so the
     * update graph thread is not blocked behind it.
     *
     * <p>
     * {@link #netAddedRows} and {@link #netModifiedRows} need no adjustment: the compacted delta holds exactly the rows
     * they name, so they describe the new queue as faithfully as they described the old one, including whatever the
     * update graph thread appended while the coalescing ran.
     *
     * @param run the deltas being replaced, still at the head of the queue
     * @param runBytes total {@link BarrageMessageDelta#chunkBytes} over {@code run}
     * @param compacted the delta that replaces them
     * @return the replaced deltas, which the caller must close
     */
    private List<BarrageMessageDelta> spliceCompacted(final List<BarrageMessageDelta> run, final long runBytes,
            final BarrageMessageDelta compacted) {
        Assert.assertion(Thread.holdsLock(this), "spliceCompacted must hold lock!");
        final int numDeltas = run.size();
        final long firstStep;
        final long lastStep;
        final List<BarrageMessageDelta> replaced;
        try {
            // The update graph thread only appends, and the propagation job is excluded, so the run is still the
            // head; a flush that slipped in would have replaced the head with something else.
            Assert.geq(pendingDeltas.size(), "pendingDeltas.size()", numDeltas, "run.size()");
            Assert.eq(pendingDeltas.get(0), "pendingDeltas.get(0)", run.get(0), "run.get(0)");
            firstStep = pendingDeltas.get(0).firstStep;
            lastStep = pendingDeltas.get(numDeltas - 1).lastStep;
            Assert.eq(compacted.firstStep, "compacted.firstStep", firstStep, "firstStep");
            Assert.eq(compacted.lastStep, "compacted.lastStep", lastStep, "lastStep");

            final List<BarrageMessageDelta> head = pendingDeltas.subList(0, numDeltas);
            replaced = new ArrayList<>(head);
            head.clear();
            pendingDeltas.add(0, compacted);
        } catch (final Throwable err) {
            // The queue never took it, so nothing else will ever release it.
            compacted.close();
            throw err;
        }

        pendingDeltaBytes += compacted.chunkBytes - runBytes;

        if (log.isDebugEnabled()) {
            log.debug().append(logPrefix).append("compacted ").append(numDeltas)
                    .append(" deltas spanning steps [").append(firstStep).append(", ").append(lastStep)
                    .append("]; pendingDeltas=").append(pendingDeltas.size())
                    .append(", pendingDeltaBytes=").append(pendingDeltaBytes).endl();
        }
        return replaced;
    }

    /**
     * Coalesce {@code pendingDeltas[startDelta, endDelta)} into the message to send to subscribers, and advance
     * {@link #propagationRowSet} past it.
     *
     * <p>
     * Whatever the run looks like, the message is packaged from a single delta: the one pending delta itself when there
     * is only one, a synthetic concatenation for a blink table, or the run {@link BarrageMessageDelta#coalesce
     * coalesced} into one. Packaging moves the delta's chunks into the message rather than copying them, so the copy
     * made while coalescing is the only copy on this path.
     */
    private BarrageMessage aggregateUpdatesInRange(final int startDelta, final int endDelta) {
        Assert.assertion(Thread.holdsLock(this), "aggregateUpdatesInRange must hold lock!");

        final BarrageMessage downstream = new BarrageMessage();
        downstream.firstSeq = startDelta < 0 ? -1 : pendingDeltas.get(startDelta).firstStep;
        downstream.lastSeq = endDelta < 1 ? -1 : pendingDeltas.get(endDelta - 1).lastStep;

        // The delta to package, and whether it is ours to close (a synthetic or compacted delta) or one still owned
        // by pendingDeltas (closed in the propagation job's cleanup).
        final BarrageMessageDelta source;
        final boolean closeSource;

        if (isBlinkTable) {
            long size = 0;
            final RowSetBuilderSequential recordedBuilder = RowSetFactory.builderSequential();
            for (int ii = startDelta; ii < endDelta; ++ii) {
                final BarrageMessageDelta delta = pendingDeltas.get(ii);

                try (final WritableRowSet positions = delta.update.added().invert(delta.recordedAdds)) {
                    positions.shiftInPlace(size);
                    recordedBuilder.appendRowSequence(positions);
                }

                size += delta.update.added().size();
            }

            final TableUpdate update = new TableUpdateImpl(
                    RowSetFactory.flat(size),
                    RowSetFactory.flat(lastBlinkTableUpdateSize),
                    RowSetFactory.empty(),
                    RowSetShiftData.EMPTY,
                    ModifiedColumnSet.EMPTY);

            final boolean hasDelta = startDelta < endDelta;
            final BarrageMessageDelta origDelta = hasDelta ? pendingDeltas.get(startDelta) : null;

            // Gather addChunks from all underlying deltas into a single array per column.
            // Each delta's addChunks contain exactly its recordedAdds rows in order, so concatenation
            // produces the correct combined add data matching the synthesized recordedAdds RowSet.

            // The columns every delta recorded; a removal-only promotion mid-run narrows what the later ones hold, and
            // the remaining subscribers need no more than that.
            final BitSet subscribedCols = new BitSet();
            if (hasDelta) {
                subscribedCols.or(origDelta.subscribedColumns);
                for (int ii = startDelta + 1; ii < endDelta; ++ii) {
                    subscribedCols.and(pendingDeltas.get(ii).subscribedColumns);
                }
            }

            // noinspection unchecked
            final WritableChunk<Values>[][] blinkAddChunks = new WritableChunk[chunkSources.length][];
            if (hasDelta) {
                for (int ci = subscribedCols.nextSetBit(0); ci >= 0; ci = subscribedCols.nextSetBit(ci + 1)) {
                    int totalChunks = 0;
                    for (int ii = startDelta; ii < endDelta; ++ii) {
                        final WritableChunk<Values>[] dc = pendingDeltas.get(ii).addChunks[ci];
                        if (dc != null) {
                            totalChunks += dc.length;
                        }
                    }
                    if (totalChunks > 0) {
                        // noinspection unchecked
                        blinkAddChunks[ci] = new WritableChunk[totalChunks];
                        int idx = 0;
                        for (int ii = startDelta; ii < endDelta; ++ii) {
                            final WritableChunk<Values>[] chunks = pendingDeltas.get(ii).extractAddChunks(ci);
                            if (chunks != null) {
                                System.arraycopy(chunks, 0, blinkAddChunks[ci], idx, chunks.length);
                                idx += chunks.length;
                            }
                        }
                    }
                }
            }

            // noinspection unchecked
            source = new BarrageMessageDelta(
                    subscriptionGeneration, -1, -1,
                    update,
                    recordedBuilder.build(),
                    RowSetFactory.empty(),
                    null,
                    subscribedCols,
                    new BitSet(),
                    blinkAddChunks,
                    new WritableChunk[chunkSources.length][]);
            closeSource = true;

            // store our update size to remove on the next update
            lastBlinkTableUpdateSize = size;
        } else if (endDelta - startDelta == 1) {
            // a single delta needs no coalescing; packaged directly and still owned by pendingDeltas
            source = pendingDeltas.get(startDelta);
            closeSource = false;
        } else {
            source = BarrageMessageDelta.coalesce(pendingDeltas.subList(startDelta, endDelta), propagationRowSet,
                    chunkSources);
            closeSource = true;
        }

        // Zero-copy: transfer chunk ownership directly from the delta to the BarrageMessage.
        try {
            final BitSet addColumnSet = source.recordedAdds.isEmpty() ? new BitSet() : source.subscribedColumns;
            final BitSet modColumnSet = source.modifiedColumns;

            downstream.rowsAdded = source.update.added().copy();
            downstream.rowsRemoved = source.update.removed().copy();
            downstream.shifted = source.update.shifted();
            downstream.rowsIncluded = source.recordedAdds.copy();

            downstream.addColumnData = new BarrageMessage.AddColumnData[chunkSources.length];
            downstream.modColumnData = new BarrageMessage.ModColumnData[chunkSources.length];

            for (int ci = 0; ci < downstream.addColumnData.length; ++ci) {
                final BarrageMessage.AddColumnData adds = new BarrageMessage.AddColumnData();
                adds.data = new ArrayList<>();
                adds.chunkType = chunkSources[ci].getChunkType();
                downstream.addColumnData[ci] = adds;

                if (addColumnSet.get(ci)) {
                    // Detach chunks from the delta; BarrageMessage.close() returns them to the pool.
                    final WritableChunk<Values>[] chunks = source.extractAddChunks(ci);
                    if (chunks != null) {
                        Collections.addAll(adds.data, chunks);
                    }
                }

                adds.type = realColumnType[ci];
                adds.componentType = realColumnComponentType[ci];
            }

            for (int ci = 0; ci < downstream.modColumnData.length; ++ci) {
                final BarrageMessage.ModColumnData mods = new BarrageMessage.ModColumnData();
                mods.data = new ArrayList<>();
                mods.chunkType = chunkSources[ci].getChunkType();
                downstream.modColumnData[ci] = mods;

                if (modColumnSet.get(ci)) {
                    mods.rowsModified = source.getRecordedMods(ci).copy();
                    // Detach chunks from the delta; BarrageMessage.close() returns them to the pool.
                    final WritableChunk<Values>[] chunks = source.extractModChunks(ci);
                    if (chunks != null) {
                        Collections.addAll(mods.data, chunks);
                    }
                } else {
                    mods.rowsModified = RowSetFactory.empty();
                }

                mods.type = realColumnType[ci];
                mods.componentType = realColumnComponentType[ci];
            }

        } catch (final Throwable err) {
            // Nothing else can reach either of these: the message is local, and a synthetic source is not in
            // pendingDeltas. Chunks already detached into the message go back with it; the source then releases
            // only what it still holds.
            downstream.close();
            if (closeSource) {
                source.close();
            }
            throw err;
        }
        if (closeSource) {
            // A synthetic delta is not in pendingDeltas; its chunks were detached above, so this releases only its
            // row sets and update.
            source.close();
        }

        // Subscribers are about to be told about this, so it becomes part of what they have seen.
        propagationRowSet.remove(downstream.rowsRemoved);
        downstream.shifted.apply(propagationRowSet);
        propagationRowSet.insert(downstream.rowsAdded);
        downstream.tableSize = propagationRowSet.size();

        return downstream;
    }

    private void flipSnapshotStateForSubscriptions(
            final List<Subscription> subscriptions) {
        for (final Subscription subscription : subscriptions) {
            final RowSet tmpViewport = subscription.viewport;
            subscription.viewport = subscription.snapshotViewport;
            subscription.snapshotViewport = (WritableRowSet) tmpViewport;

            boolean tmpDirection = subscription.reverseViewport;
            subscription.reverseViewport = subscription.snapshotReverseViewport;
            subscription.snapshotReverseViewport = tmpDirection;

            final BitSet tmpColumns = subscription.subscribedColumns;
            subscription.subscribedColumns = subscription.snapshotColumns;
            subscription.snapshotColumns = tmpColumns;
        }
    }

    private void finalizeSnapshotForSubscriptions(final List<Subscription> subscriptions) {
        boolean rebuildViewport = false;

        for (final Subscription subscription : subscriptions) {
            if (subscription.targetViewport == null && !isBlinkTable) {
                // No row of the snapshot lies past the table's end, so a full subscription's positions there join the
                // viewport: rows added at those positions later arrive as updates instead of in later snapshots.
                try (final WritableRowSet pastEnd =
                        subscription.growingRemainingViewport.subSetByKeyRange(parentTableSize, Long.MAX_VALUE - 1)) {
                    if (!pastEnd.isEmpty()) {
                        subscription.growingRemainingViewport.remove(pastEnd);
                        subscription.viewport.writableCast().subsume(pastEnd);
                        rebuildViewport = true;
                    }
                }
            }

            // note: blink tables send empty snapshots - so we are always complete
            boolean isComplete = subscription.growingRemainingViewport.isEmpty()
                    || subscription.growingRemainingViewport.firstRowKey() >= parentTableSize
                    || isBlinkTable;

            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append(subscription.logPrefix)
                        .append("finalizing snapshot isComplete=").append(isComplete)
                        .endl();
            }

            if (isComplete) {
                // this subscription is complete, remove it from the growing list
                subscription.isGrowingViewport = false;
                --numGrowingSubscriptions;

                // set the active viewport to the target viewport
                if (subscription.viewport != null) {
                    subscription.viewport.close();
                }
                subscription.viewport = subscription.targetViewport;
                subscription.targetViewport = null;

                if (subscription.viewport == null) {
                    // track active `full` subscriptions
                    ++numFullSubscriptions;
                }

                subscription.growingRemainingViewport.close();
                subscription.growingRemainingViewport = null;

                // after each satisfied subscription, we need to rebuild the active viewports:
                // - full subscriptions should no longer be considered viewports
                // - viewports that were satisfied via the table size check are not yet fully included
                rebuildViewport = true;
            }
        }
        if (rebuildViewport) {
            // don't exclude subscriptions with pending changes here
            buildPostSnapshotViewports(false);
        }
    }

    private void buildPostSnapshotViewports(boolean ignorePending) {
        // rebuild the viewports for the active snapshots, but exclude any that have pending changes.
        final RowSetBuilderRandom postSnapshotViewportBuilder = RowSetFactory.builderRandom();
        final RowSetBuilderRandom postSnapshotReverseViewportBuilder = RowSetFactory.builderRandom();

        postSnapshotColumns.clear();
        for (final Subscription sub : activeSubscriptions) {
            if (ignorePending && sub.hasPendingUpdate) {
                continue;
            }
            postSnapshotColumns.or(sub.subscribedColumns);
            if (sub.isViewport()) {
                // handle forward and reverse snapshots separately
                if (sub.reverseViewport) {
                    postSnapshotReverseViewportBuilder.addRowSet(sub.viewport);
                } else {
                    postSnapshotViewportBuilder.addRowSet(sub.viewport);
                }
            }
        }

        if (postSnapshotViewport != null) {
            postSnapshotViewport.close();
        }
        if (postSnapshotReverseViewport != null) {
            postSnapshotReverseViewport.close();
        }
        postSnapshotViewport = postSnapshotViewportBuilder.build();
        postSnapshotReverseViewport = postSnapshotReverseViewportBuilder.build();
    }

    private void promoteSnapshotToActive() {
        Assert.assertion(Thread.holdsLock(this), "promoteSnapshotToActive must hold lock!");

        if (activeViewport != null) {
            activeViewport.close();
        }
        if (activeReverseViewport != null) {
            activeReverseViewport.close();
        }

        activeViewport = postSnapshotViewport == null || postSnapshotViewport.isEmpty() ? null
                : postSnapshotViewport;

        activeReverseViewport =
                postSnapshotReverseViewport == null || postSnapshotReverseViewport.isEmpty() ? null
                        : postSnapshotReverseViewport;

        if (postSnapshotViewport != null && postSnapshotViewport.isEmpty()) {
            postSnapshotViewport.close();
        }
        postSnapshotViewport = null;

        if (postSnapshotReverseViewport != null && postSnapshotReverseViewport.isEmpty()) {
            postSnapshotReverseViewport.close();
        }
        postSnapshotReverseViewport = null;

        activeColumns.clear();
        activeColumns.or(postSnapshotColumns);
        postSnapshotColumns.clear();
        ++subscriptionGeneration;
    }

    private synchronized long getLastUpdateClockStep() {
        return lastUpdateClockStep;
    }

    private class SnapshotControl implements ConstructSnapshot.SnapshotControl {
        long capturedLastUpdateClockStep;
        long resultValidStep = -1;
        final List<Subscription> snapshotSubscriptions;

        SnapshotControl(final List<Subscription> snapshotSubscriptions) {
            this.snapshotSubscriptions = snapshotSubscriptions;
        }

        @SuppressWarnings("AutoBoxing")
        @Override
        public Boolean usePreviousValues(final long beforeClockValue) {
            if (!parentIsRefreshing) {
                return false;
            }

            capturedLastUpdateClockStep = getLastUpdateClockStep();

            final LogicalClock.State beforeState = LogicalClock.getState(beforeClockValue);
            final long beforeStep = LogicalClock.getStep(beforeClockValue);
            if (beforeState == LogicalClock.State.Idle) {
                resultValidStep = beforeStep;
                return false;
            }

            final boolean notifiedOnThisStep = beforeStep == capturedLastUpdateClockStep;
            final boolean usePrevious = !notifiedOnThisStep;

            resultValidStep = notifiedOnThisStep ? beforeStep : beforeStep - 1;

            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append("usePreviousValues: usePrevious=").append(usePrevious)
                        .append(", beforeStep=").append(beforeStep)
                        .append(", lastUpdateStep=").append(capturedLastUpdateClockStep).endl();
            }

            return usePrevious;
        }

        @Override
        public boolean snapshotConsistent(final long currentClockValue, final boolean usingPreviousValues) {
            if (!parentIsRefreshing) {
                return true;
            }
            return capturedLastUpdateClockStep == getLastUpdateClockStep();
        }

        @Override
        public boolean snapshotCompletedConsistently(final long afterClockValue, final boolean usedPreviousValues) {
            final boolean success;
            synchronized (BarrageMessageProducer.this) {
                success = snapshotConsistent(afterClockValue, usedPreviousValues);

                if (!success) {
                    resultValidStep = -1;
                } else {
                    flipSnapshotStateForSubscriptions(snapshotSubscriptions);
                    finalizeSnapshotForSubscriptions(snapshotSubscriptions);
                    promoteSnapshotToActive();
                    // the snapshot must separate blink updates (due to subscription changes); this requires that
                    // pre/post the snapshot are independent updates w.r.t. filtering data to within the viewport
                    blinkTableUpdateSize = 0;
                }
            }
            if (log.isDebugEnabled()) {
                log.debug().append(logPrefix)
                        .append("success=").append(success).append(", validStep=").append(resultValidStep)
                        .append(", numSnapshotSubscriptions=").append(snapshotSubscriptions.size()).endl();
            }
            return success;
        }

        @Override
        public UpdateGraph getUpdateGraph() {
            return parent.isRefreshing() ? parent.getUpdateGraph() : null;
        }
    }

    @VisibleForTesting
    BarrageMessage getSnapshot(
            final List<Subscription> snapshotSubscriptions,
            final BitSet columnsToSnapshot,
            final RowSet positionsToSnapshot,
            final RowSet reversePositionsToSnapshot) {
        if (onGetSnapshot != null && onGetSnapshotIsPreSnap) {
            onGetSnapshot.run();
        }

        final SnapshotControl snapshotControl = new SnapshotControl(snapshotSubscriptions);
        final BarrageMessage msg = ConstructSnapshot.constructBackplaneSnapshotInPositionSpace(
                this, parent, columnMap.toTableColumns(columnsToSnapshot), positionsToSnapshot,
                reversePositionsToSnapshot, snapshotControl);
        columnMap.toSchemaOrder(msg);

        if (onGetSnapshot != null && !onGetSnapshotIsPreSnap) {
            onGetSnapshot.run();
        }

        return msg;
    }

    @OverridingMethodsMustInvokeSuper
    @Override
    protected synchronized void destroy() {
        super.destroy();
        if (stats != null) {
            stats.stop();
        }
    }

    private void recordWriteMetrics(final long bytes, final long writeNanos) {
        recordMetric(stats -> stats.writeBytes, bytes);
        recordMetric(stats -> stats.writeTime, writeNanos);
    }

    /**
     * Records the copies of a shared write that the write itself did not record, as one {@code WriteBytes} sample each,
     * so that every subscriber sent the write has a sample of the bytes it received.
     */
    private void recordCopyBytes(final long bytes, final int copies) {
        if (stats == null) {
            return;
        }
        synchronized (stats) {
            stats.writeBytes.recordValueWithCount(bytes, copies);
        }
    }

    private void recordMetric(final Function<Stats, Histogram> hist, final long value) {
        if (stats == null) {
            return;
        }
        synchronized (stats) {
            hist.apply(stats).recordValue(value);
        }
    }

    private class Stats implements Runnable {
        private final int NUM_SIG_FIGS = 3;

        public final String tableId = Integer.toHexString(System.identityHashCode(parent));
        public final String tableKey;
        public final Histogram enqueue = new Histogram(NUM_SIG_FIGS);
        public final Histogram aggregate = new Histogram(NUM_SIG_FIGS);
        public final Histogram propagate = new Histogram(NUM_SIG_FIGS);
        public final Histogram snapshot = new Histogram(NUM_SIG_FIGS);
        public final Histogram updateJob = new Histogram(NUM_SIG_FIGS);
        public final Histogram writeTime = new Histogram(NUM_SIG_FIGS);
        public final Histogram writeBytes = new Histogram(NUM_SIG_FIGS);
        public final Histogram pendingDeltaCount = new Histogram(NUM_SIG_FIGS);
        public final Histogram pendingDeltaBytes = new Histogram(NUM_SIG_FIGS);

        private volatile boolean running = true;

        public Stats(final String tableKey) {
            this.tableKey = tableKey;
            scheduler.runAfterDelay(BarragePerformanceLog.CYCLE_DURATION_MILLIS, this);
        }

        public void stop() {
            running = false;
        }

        @Override
        public synchronized void run() {
            if (!running) {
                return;
            }
            final Instant now = scheduler.instantMillis();
            scheduler.runAfterDelay(BarragePerformanceLog.CYCLE_DURATION_MILLIS, this);
            final BarrageSubscriptionPerformanceLogger logger =
                    BarragePerformanceLog.getInstance().getSubscriptionLogger();
            synchronized (logger) {
                flush(now, logger, enqueue, StatType.ENQUEUE_NANOS);
                flush(now, logger, aggregate, StatType.AGGREGATE_NANOS);
                flush(now, logger, propagate, StatType.PROPAGATE_NANOS);
                flush(now, logger, snapshot, StatType.SNAPSHOT_NANOS);
                flush(now, logger, updateJob, StatType.UPDATE_JOB_NANOS);
                flush(now, logger, writeTime, StatType.WRITE_NANOS);
                flush(now, logger, writeBytes, StatType.WRITE_BYTES);
                flush(now, logger, pendingDeltaCount, StatType.PENDING_DELTA_COUNT);
                flush(now, logger, pendingDeltaBytes, StatType.PENDING_DELTA_BYTES);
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

    ////////////////////////////////////////////////////
    // DynamicNode / NotificationStepReceiver Methods //
    ////////////////////////////////////////////////////

    private final List<Object> parents = Collections.synchronizedList(new ArrayList<>());

    @Override
    public boolean isRefreshing() {
        return parent.isRefreshing();
    }

    @Override
    public boolean setRefreshing(final boolean refreshing) {
        if (parent.isRefreshing() || !refreshing) {
            return parent.isRefreshing();
        }
        throw new UnsupportedOperationException("cannot modify the source table's refreshing state");
    }

    @Override
    public void addParentReference(final Object parent) {
        if (DynamicNode.notDynamicOrIsRefreshing(parent)) {
            setRefreshing(true);
            parents.add(parent);
            if (parent instanceof LivenessReferent) {
                manage((LivenessReferent) parent);
            }
            if (parent instanceof NotificationQueue.Dependency) {
                // ensure that we are in the same update graph
                this.parent.getUpdateGraph((NotificationQueue.Dependency) parent);
            }
        }
    }

    @Override
    public synchronized void setLastNotificationStep(final long lastNotificationStep) {
        lastUpdateClockStep = Math.max(lastNotificationStep, lastUpdateClockStep);
    }
}
