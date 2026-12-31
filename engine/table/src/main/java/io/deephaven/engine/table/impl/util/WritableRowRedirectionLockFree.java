//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.util;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.ChunkSink;
import io.deephaven.engine.table.ChunkSource;
import io.deephaven.engine.table.SharedContext;
import io.deephaven.engine.updategraph.UpdateCommitter;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMap;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMaps;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMaps.Shape;
import io.deephaven.util.mutable.MutableInt;
import org.jetbrains.annotations.NotNull;

/**
 * This is a lock-free implementation of a WritableRowRedirection. The rules for using this class are as follows.
 *
 * Users of this class fall into two roles: 1. Readers (snapshotters), of which there can be many. 2. Writers, of which
 * there can be only one.
 *
 * Responsibilities of Readers: 1. Before you start, read the LogicalClock, note its value, and also note whether it is
 * in the Idle or Update phase. 2. If you are in the "Idle" phase, then all your calls should be to get(). 3. If you are
 * in the "Update" phase, then all your calls should be to getPrev(). 4. You must never call a mutating operation like
 * put() or remove(). 5. When you are done reading all the data you wanted, read the LogicalClock again. If it has the
 * same value (both generation and phase) as when you started, then you can rely on the data you have read. Otherwise,
 * the data you have is garbage, and you need to throw it all away and try again at step 1.
 *
 * Responsibilities of the Writer: 1. There must be only one Writer. 2. The Writer controls the LogicalClock. Put
 * another way, unlike the Reader, the Writer does not have to worry about a LogicalClock transition that would
 * invalidate its work. 3. The Writer may call read operations (get() or getPrev()) at any time, i.e. regardless of
 * phase (Idle or Update), and they will always provide valid data. 4. The Writer must only call mutating operations
 * (like put() or remove()) during an Update phase. The Writer MUST NOT call these mutating operations during an Idle
 * phase. 5. The Writer has no special responsibility when transitioning the LogicalClock from Idle to Update. 6.
 * However, upon the transition from Update to Idle, the Writer does have an additional responsibility. Namely, the
 * writer must first transition the LogicalClock (from Update generation N to Idle generation N+1), then call our method
 * commitUpdates(). A logical place to do this might be the Terminal Listener.
 *
 * Rationale that this code implements correct lock-free behavior:
 *
 * Section I: The perspective of the Reader.
 *
 * There are three cases: 1. When the LogicalClock has been in the Idle phase for the entirety of "Reader
 * Responsibilities" steps 1-5 above. 2. When it has been in the Update phase for the entirety. 3. When it started in
 * one phase and ended in the other.
 *
 * We discuss these in reverse order.
 *
 * For #3, our only responsibility is to not crash, corrupt memory, or go into an infinite loop. The get() / getPrev()
 * methods don't do any memory writes (so they can't corrupt memory). The argument that they can't crash or get into an
 * infinite loop can only be made by looking at the code. I won't try to justify it here, but hopefully we can convince
 * ourselves that this is so.
 *
 * For #2, the Reader is only calling getPrev(), which only accesses 'baseline'. The Writer's last write to 'baseline'
 * happened before it set the logical clock to Update. LogicalClock being volatile means that these writes have been
 * 'released'. Meanwhile, the Reader's first read to 'baseline' happens after it read the Update state from the
 * LogicalClock (and therefore has 'acquire' semantics).
 *
 * #1 is the most complicated. For #1, the Reader is only calling get(), which accesses both 'baseline' and 'updates'.
 * Importantly, it consults 'updates' first, and only accesses 'baseline' for keys that are not in 'updates'. The
 * Writer's last write to 'updates' happened before it set the logical clock to Idle (thus these writes have been
 * released). Meanwhile, the Reader's first read from 'updates' happens after it read the Idle state from the
 * LogicalClock (and therefore has 'acquire' semantics). Calls to get(key) where key exists in the 'updates' map are
 * thus correct. We now concern ourselves with calls to get(key) where key does not exist in 'updates'.
 *
 * The Writer spends the first part of the Idle cycle busily copying data from 'updates' back into 'baseline'. These
 * updates have these properties: 1. It does not disturb entries whose keys are are not in 'updates'. 2. When it writes
 * to the buckets in 'baseline' it changes key slots from either 'deletedSlot' or 'emptySlot' to some new key NEWKEY. We
 * can argue that these writes do not affect the operation of the Reader, so it doesn't matter whether the Reader sees
 * them or not: a) Importantly, the Reader is never looking for NEWKEY, because the Reader would have satisfied any
 * search for NEWKEY from the 'updates' map, which it consulted first. b) If NEWKEY replaces a 'deletedSlot', then the
 * Reader will skip over it as it does its probe. Because NEWKEY != key, the Reader's logic is the same whether it seems
 * NEWKEY or deletedSlot. c) If NEWKEY replaces an 'emptySlot', then the Reader will probe further than it otherwise
 * would have, but this search will be ultimately futile, because it will eventually reach an emptySlot. 3. When it is
 * finally done copying values over, the Writer will write null to the keysAndValues array inside 'updates' (this is a
 * volatile write). Writer's last write to 'baseline' happened before it wrote that null. When Reader consults 'updates'
 * and finds a null there, it will also see all the writes made to 'baseline' (acquire semantics). Note that the Writer
 * never writes into an 'updates' array that a Reader might still be probing; it only ever releases it. 4. Writer may
 * need to do a rehash. If it does, it will prepare the hashed array off to the side and then write it to
 * 'baseline.keysAndValues' with a volatile write. When reader reads 'baseline.keysAndValues' (volatile read) it will
 * either see the old array or the fully-populated new one.
 *
 * Section II: The perspective of the Writer:
 *
 * From the Writer's own perspective, the data structure is always coherent, because the Writer is the only one writing
 * to it. The only considerations are the Writer's responsibilities to the Reader. They are outlined in the above
 * section "Responsibilities of the Writer". The one thing that needs to be explained further is what happens in
 * commitUpdates().
 *
 * In commitUpdates() we iterate over the 'updates' hashtable and insert entries into the 'baseline' hashtable. If we
 * need to rehash, we do so in a way that the Reader sees either the old buckets array or the new buckets array--we need
 * to avoid the case where it sees some intermediate array which is only partially populated. To make this simple, we
 * populate the new array off to the side and do a volatile write to store its reference. The Reader's next read of it
 * is a volatile read, and it will pick it up then.
 *
 * commitUpdates() then lets 'baseline' give back capacity it has stopped using, which replaces its array in the same
 * way: the new array is populated off to the side and published by a volatile write, before 'updates' is released.
 *
 * When commitUpdates() is done, it writes a null to the 'updates.keysAndValues'. At this point all writes to the
 * 'baseline' hashtable are finished as of the time of the write of the null. Next time the Reader reads this reference
 * and finds it null, this will be an acquire and all the values in 'baseline' will be visible.
 *
 * The 'updates' map remembers the capacity it reached, so the array allocated for the next generation is sized for the
 * previous one rather than regrowing from the initial capacity through successive rehashes. Only the size is
 * remembered, not the array, so the storage of a large update cycle is reclaimable while the map sits empty. The
 * remembered capacity decays over cycles that use little of it, so one large cycle does not size the arrays of all the
 * small cycles that follow.
 *
 * That takes care of the transition from Update to Idle. Regarding the transition from Idle to Update, the caller does
 * not have any special responsibility, but the first call to put() inside an Update generation causes a new
 * 'keysAndValues' array to be generated, which the Reader will start to see next time it looks.
 */
public class WritableRowRedirectionLockFree implements WritableRowRedirection {
    private static final double LOAD_FACTOR =
            Configuration.getInstance().getDoubleWithDefault("RowRedirectionK4V4Impl.loadFactor", 0.5);
    /**
     * The special "key not found" value used in the 'baseline' map is -1. However, for the 'updates' map, the "key not
     * found" value is -2. This allows us to use the updates map to remember removals and account for them properly.
     */
    private static final long BASELINE_KEY_NOT_FOUND = -1L;
    static {
        Assert.eq(BASELINE_KEY_NOT_FOUND, "BASELINE_KEY_NOT_FOUND", RowSequence.NULL_ROW_KEY, "RowSet.NULL_ROW_KEY");
    }
    private static final long UPDATES_KEY_NOT_FOUND = -2L;

    /**
     * How things looked at the beginning of the most recent idle cycle.
     */
    private final NullableLongLongMap baseline;
    /**
     * Updates that have happened since the start of the most recent idle cycle.
     */
    private NullableLongLongMap updates;

    private UpdateCommitter<WritableRowRedirectionLockFree> updateCommitter;

    WritableRowRedirectionLockFree(NullableLongLongMap map) {
        this.baseline = map;
        // Initially, baseline == updates (i.e. they point to the same object). They will continue to point to the same
        // object until the first terminal listener notification after prev tracking is turned on (via
        // startTrackingPrevValues()).
        this.updates = map;
        this.updateCommitter = null;
    }

    /**
     * Commits the 'updates' map into the 'baseline' map, then resets the 'updates' map to empty. The only caller should
     * be Writer@Idle, via the TerminalNotification.
     */
    private static void commitUpdates(@NotNull final WritableRowRedirectionLockFree instance) {
        // This only gets called by the UpdateCommitter, and only as a result of a terminal listener notification (which
        // in turn can only happen once prev tracking has been turned on). We copy updates to baseline and reset the
        // updates map.
        final NullableLongLongMap updates = instance.updates;
        final NullableLongLongMap baseline = instance.baseline;
        Assert.neq(baseline, "baseline", updates, "updates");

        try (final AutoCloseableScalarAccessPair sap = SCALAR_ACCESS_PAIR.get()) {
            final NullableLongLongMap.ScalarAccess forBaseline = sap.forBaseline;
            forBaseline.reset(baseline);
            updates.forEach((key, value) -> {
                if (value == BASELINE_KEY_NOT_FOUND) {
                    forBaseline.remove(key);
                } else {
                    forBaseline.put(key, value);
                }
            });
        }
        // A large cycle, or a table that has since shrunk, leaves the baseline with an array far larger than its
        // contents.
        baseline.releaseExcessCapacity();
        // Publish null (a volatile write, see the class comment), retaining the capacity for the next allocation. We
        // do not clear the old array in place, because a Reader@Idle may still be probing it.
        updates.resetToNullRetainingCapacity();
    }

    /**
     * Gets the current value. Works correctly for Readers@Idle and Writer@Update. Readers@Update should be calling
     * getPrev(); meanwhile Writer@Idle shouldn't be calling anything. The only Reader@Update who calls this should be
     * one where the clock transitioned from Idle to Update while they were already running. Such a Reader should, upon
     * eventually noticing that this transition happened, throw away their work and start again.
     */
    @Override
    public final long get(long outerRowKey) {
        if (outerRowKey == -1) {
            return BASELINE_KEY_NOT_FOUND;
        }
        try (final AutoCloseableScalarAccessPair sap = SCALAR_ACCESS_PAIR.get()) {
            sap.forUpdates.reset(updates);
            final long result = sap.forUpdates.get(outerRowKey);
            if (result != UPDATES_KEY_NOT_FOUND) {
                // The prior value from updates is either some ordinary previous value, or BASELINE_KEY_NOT_FOUND.
                // In either case, return it to the caller.
                return result;
            }
            // There's no entry in 'updates' so we return the entry in 'baseline'.
            sap.forBaseline.reset(baseline);
            return sap.forBaseline.get(outerRowKey);
        }
    }

    /**
     * Gets the previous value. Works correctly for Readers@Update and Writer@Update. Readers@Idle should be calling
     * get(); meanwhile Writer@Idle shouldn't be calling anything. The only Reader@Idle who calls this should be one who
     * encountered a transition from Update to Idle while they were already running. Such a Reader should, upon
     * eventually noticing that this transition happened, throw away their work and start again.
     */
    @Override
    public final long getPrev(long outerRowKey) {
        if (outerRowKey == -1) {
            return BASELINE_KEY_NOT_FOUND;
        }
        try (final AutoCloseableScalarAccessPair sap = SCALAR_ACCESS_PAIR.get()) {
            sap.forBaseline.reset(baseline);
            return sap.forBaseline.get(outerRowKey);
        }
    }

    private static final ThreadLocal<AutoCloseableScalarAccessPair> SCALAR_ACCESS_PAIR =
            ThreadLocal.withInitial(AutoCloseableScalarAccessPair::new);

    /**
     * Per-thread pair of scalar-access cursors for the read paths (get, getPrev, and putImpl's baseline consultation).
     * One cursor per map role, deliberately separate so each can memoize per-map state (in future map implementations)
     * without churning between the two maps we know alternate; one holder behind a single ThreadLocal lookup. Static
     * rather than per-map: the scratch belongs to the calling thread's computation, not to any particular redirection,
     * and these lookups never reenter. Each cursor is bound for the one read and released, so a thread keeps no map
     * reachable between calls: a redirection and the arrays behind it are collectable as soon as their table is.
     */
    private static final class AutoCloseableScalarAccessPair implements AutoCloseable {
        private final NullableLongLongMap.ScalarAccess forUpdates = new NullableLongLongMap.ScalarAccess(null);
        private final NullableLongLongMap.ScalarAccess forBaseline = new NullableLongLongMap.ScalarAccess(null);

        /**
         * Drops the bindings of {@link #forUpdates} and {@link #forBaseline}.
         */
        @Override
        public void close() {
            forUpdates.reset(null);
            forBaseline.reset(null);
        }
    }

    /**
     * The fill context every chunked fill of this redirection requires, made by {@link #makeFillContext}. It owns the
     * scratch the mixed path of {@link #fillChunk} needs: the keys a chunk did not find in 'updates', where they sat in
     * the chunk, and what 'baseline' says about them. A caller that fills many chunks through one context, as
     * RedirectedColumnSource does, allocates them once instead of once per chunk; the fill only reaches for them when a
     * chunk is split between the two maps. Any other context is a caller's error, and the fill refuses it.
     */
    private static final class FillContext implements ChunkSource.FillContext {
        private final WritableLongChunk<RowKeys> missingKeys;
        private final WritableLongChunk<RowKeys> missingValues;
        private final WritableIntChunk<ChunkPositions> missingPositions;

        private FillContext(final int chunkCapacity) {
            missingKeys = WritableLongChunk.makeWritableChunk(chunkCapacity);
            missingValues = WritableLongChunk.makeWritableChunk(chunkCapacity);
            missingPositions = WritableIntChunk.makeWritableChunk(chunkCapacity);
        }

        @Override
        public void close() {
            missingKeys.close();
            missingValues.close();
            missingPositions.close();
        }
    }

    @Override
    public ChunkSource.FillContext makeFillContext(final int chunkCapacity, final SharedContext sharedContext) {
        return new FillContext(chunkCapacity);
    }

    @Override
    public void fillChunk(
            @NotNull final ChunkSource.FillContext fillContext,
            @NotNull final WritableChunk<? super RowKeys> innerRowKeys,
            @NotNull final RowSequence outerRowKeys) {
        fillFromMaps(fillContext, updates, baseline, outerRowKeys.asRowKeyChunk(), innerRowKeys.asWritableLongChunk());
    }

    @Override
    public void fillChunkUnordered(
            @NotNull final ChunkSource.FillContext fillContext,
            @NotNull final WritableChunk<? super RowKeys> innerRowKeys,
            @NotNull final LongChunk<? extends RowKeys> outerRowKeys) {
        fillFromMaps(fillContext, updates, baseline, outerRowKeys, innerRowKeys.asWritableLongChunk());
    }

    @Override
    public void fillPrevChunk(
            @NotNull final ChunkSource.FillContext fillContext,
            @NotNull final WritableChunk<? super RowKeys> innerRowKeys,
            @NotNull final RowSequence outerRowKeys) {
        baseline.get(outerRowKeys.asRowKeyChunk(), innerRowKeys.asWritableLongChunk());
    }

    @Override
    public void fillPrevChunkUnordered(
            @NotNull final ChunkSource.FillContext fillContext,
            @NotNull final WritableChunk<? super RowKeys> innerRowKeys,
            @NotNull final LongChunk<? extends RowKeys> outerRowKeys) {
        baseline.get(outerRowKeys, innerRowKeys.asWritableLongChunk());
    }

    /**
     * The chunked read path, behind {@link #fillChunk} and {@link #fillChunkUnordered}. Per key, semantically identical
     * to {@link #get(long)}: consult 'updates' first, and 'baseline' only for keys absent from 'updates' — the same
     * per-key ordering the lock-free protocol described in the class comment depends on. (Before prev tracking starts,
     * 'updates' and 'baseline' are the same map, whose no-entry value is BASELINE_KEY_NOT_FOUND, so the first pass
     * answers every key and the baseline pass is empty.)
     */
    private static void fillFromMaps(
            @NotNull final ChunkSource.FillContext fillContext,
            @NotNull final NullableLongLongMap updates,
            @NotNull final NullableLongLongMap baseline,
            @NotNull final LongChunk<? extends RowKeys> outerRowKeys,
            @NotNull final WritableLongChunk<? super RowKeys> innerRowKeys) {
        // The context must be ours (see FillContext): the cast fails on the first fill through a foreign one, mixed
        // chunk or not, rather than on whichever later chunk first needs the scratch.
        final FillContext ctx = (FillContext) fillContext;
        if (updates == baseline) {
            // Prev tracking has not started (a static table's redirection, for one): one map under both names, and it
            // answers every key.
            baseline.get(outerRowKeys, innerRowKeys);
            return;
        }
        final int size = outerRowKeys.size();
        final int found = updates.get(outerRowKeys, innerRowKeys);
        if (found == size) {
            return;
        }
        final int missingCount = size - found;
        if (found == 0) {
            // Nothing in 'updates' for any of these keys, which is every read of a ticking table between its update
            // cycles, once the terminal commit has folded 'updates' into 'baseline': answer them all from 'baseline'
            // in one pass, with no gathering.
            //
            // Why this is decided from the probe just made and not from updates.isEmpty(): the lock-free argument in
            // the class comment has a Reader@Idle see the writer's commit through the volatile read of the 'updates'
            // array; when that read returns null (or an array without the key), every write to 'baseline' that
            // preceded the writer's release of the array is visible too. The map's size is a plain field with no such
            // guarantee. A reader that skipped the probe because it saw size == 0 could go on to read a 'baseline'
            // the commit had not finished publishing, and return a stale value for a key updated that cycle. Probing
            // first and acting on the probe's result keeps the acquire where the protocol puts it; the fast path only
            // spares the gather.
            baseline.get(outerRowKeys, innerRowKeys);
            return;
        }
        // Keys not present in 'updates' get their result from 'baseline': gather them into a dense chunk, do one
        // chunked lookup, and scatter the results back, all in the context's scratch.
        gatherFromBaseline(baseline, outerRowKeys, innerRowKeys, missingCount,
                ctx.missingKeys, ctx.missingValues, ctx.missingPositions);
    }

    /**
     * The mixed path's second half: the keys 'updates' did not have, gathered into {@code missingKeys} with their
     * positions, looked up in 'baseline' in one call, and scattered back into {@code innerRowKeys}. The scratch chunks
     * need capacity for {@code missingCount}; their sizes are set here.
     */
    private static void gatherFromBaseline(
            @NotNull final NullableLongLongMap baseline,
            @NotNull final LongChunk<? extends RowKeys> outerRowKeys,
            @NotNull final WritableLongChunk<? super RowKeys> innerRowKeys,
            final int missingCount,
            @NotNull final WritableLongChunk<RowKeys> missingKeys,
            @NotNull final WritableLongChunk<RowKeys> missingValues,
            @NotNull final WritableIntChunk<ChunkPositions> missingPositions) {
        final int size = outerRowKeys.size();
        missingKeys.setSize(missingCount);
        missingValues.setSize(missingCount);
        missingPositions.setSize(missingCount);
        int mi = 0;
        for (int ii = 0; ii < size; ++ii) {
            if (innerRowKeys.get(ii) == UPDATES_KEY_NOT_FOUND) {
                missingPositions.set(mi, ii);
                missingKeys.set(mi, outerRowKeys.get(ii));
                ++mi;
            }
        }
        baseline.get(missingKeys, missingValues);
        for (int ii = 0; ii < missingCount; ++ii) {
            innerRowKeys.set(missingPositions.get(ii), missingValues.get(ii));
        }
    }

    /**
     * Puts a value. Works correctly for Writer@Update. Readers should never call this; Writers@Idle shouldn't be
     * calling anything.
     */
    @Override
    public final long put(long outerRowKey, long innerRowKey) {
        if (innerRowKey == BASELINE_KEY_NOT_FOUND) {
            throw new IllegalArgumentException(innerRowKey + " is an illegal value");
        }
        return putImpl(outerRowKey, innerRowKey);
    }

    /**
     * Removes a key. Works correctly for Writer@Update. Readers should never call this; Writers@Idle shouldn't be
     * calling anything.
     */
    @Override
    public long remove(long outerRowKey) {
        // A removal is modeled simply as a put, into the updates table, of the baseline "key_not_found" value.
        return putImpl(outerRowKey, BASELINE_KEY_NOT_FOUND);
    }

    @Override
    public void removeAll(final RowSequence rowSequence) {
        if (updateCommitter != null) {
            updateCommitter.maybeActivate();
        }

        // One value under every key, a chunk at a time: the keys are staged from the row sequence, and the map writes
        // the marker under all of them in one call.
        final int chunkSize = (int) Math.min(REMOVAL_CHUNK_SIZE, Math.max(1, rowSequence.size()));
        try (final RowSequence.Iterator outerRowKeys = rowSequence.getRowSequenceIterator();
                final WritableLongChunk<OrderedRowKeys> keys = WritableLongChunk.makeWritableChunk(chunkSize)) {
            while (outerRowKeys.hasMore()) {
                outerRowKeys.getNextRowSequenceWithLength(chunkSize).fillRowKeyChunk(keys);
                updates.put(keys, BASELINE_KEY_NOT_FOUND);
            }
        }
    }

    @Override
    public void removeAllUnordered(final LongChunk<RowKeys> outerRowKeys) {
        if (updateCommitter != null) {
            updateCommitter.maybeActivate();
        }
        updates.put(outerRowKeys, BASELINE_KEY_NOT_FOUND);
    }

    @Override
    public void startTrackingPrevValues() {
        Assert.eqNull(updateCommitter, "updateCommitter");
        Assert.eq(baseline, "baseline", updates, "updates");
        updates = createUpdateMap();
        updateCommitter = new UpdateCommitter<>(this, ExecutionContext.getContext().getUpdateGraph(),
                WritableRowRedirectionLockFree::commitUpdates);
    }

    /**
     * Puts a value. Permits BASELINE_KEY_NOT_FOUND as a value.
     */
    private long putImpl(long key, long value) {
        if (updateCommitter != null) {
            updateCommitter.maybeActivate();
        }
        try (final AutoCloseableScalarAccessPair sap = SCALAR_ACCESS_PAIR.get()) {
            sap.forUpdates.reset(updates);
            final long result = sap.forUpdates.put(key, value);
            // The prior value from updates is either some legit previous value, or BASELINE_KEY_NOT_FOUND.
            // In either case, return it to the caller.
            if (result != UPDATES_KEY_NOT_FOUND) {
                return result;
            }
            sap.forBaseline.reset(baseline);
            return sap.forBaseline.get(key);
        }
    }

    @Override
    public void fillFromChunk(
            @NotNull ChunkSink.FillFromContext context,
            @NotNull Chunk<? extends RowKeys> innerRowKeys,
            @NotNull RowSequence outerRowKeys) {
        if (updateCommitter != null) {
            updateCommitter.maybeActivate();
        }

        final LongChunk<? extends RowKeys> innerRowKeysTyped = innerRowKeys.asLongChunk();
        final LongChunk<? extends RowKeys> outerRowKeysTyped = outerRowKeys.asRowKeyChunk();
        // The previous values are of no interest here, so the put that reports none: nothing to stage, per call or
        // per context.
        updates.put(outerRowKeysTyped, innerRowKeysTyped);
    }

    @Override
    public void fillFromChunkUnordered(
            @NotNull final FillFromContext context,
            @NotNull final Chunk<? extends RowKeys> innerRowKeys,
            @NotNull final LongChunk<RowKeys> outerRowKeys) {
        if (updateCommitter != null) {
            updateCommitter.maybeActivate();
        }

        final LongChunk<? extends RowKeys> innerRowKeysTyped = innerRowKeys.asLongChunk();
        updates.put(outerRowKeys, innerRowKeysTyped);
    }

    /**
     * The staging chunk size for a removal given as a {@link RowSequence}: its keys are filled into a chunk of at most
     * this many and marked removed in the updates map one chunk at a time.
     */
    private static final int REMOVAL_CHUNK_SIZE = 4096;

    /**
     * The shape the maps this redirection builds are BORN with, configured as a bucket width (1 or 4; see
     * {@link Shape#forBucketWidth}). A map widens itself to the K4V4 shape as it grows dense (load factor at or above
     * the policy's floor — never at the default 0.5) or near the capacity ceiling; see
     * {@link NullableLongLongMaps#shapeForRebuild}.
     */
    private static final Shape HASH_SHAPE = Shape.forBucketWidth(Configuration.getInstance()
            .getIntegerForClassWithDefault(WritableRowRedirectionLockFree.class, "hashBucketWidth", 1));

    @NotNull
    private static NullableLongLongMap createUpdateMap() {
        return createMapWithCapacity(10, LOAD_FACTOR, UPDATES_KEY_NOT_FOUND);
    }

    @NotNull
    static NullableLongLongMap createMapWithCapacity(int initialCapacity) {
        return createMapWithCapacity(initialCapacity, LOAD_FACTOR, BASELINE_KEY_NOT_FOUND);
    }

    @NotNull
    private static NullableLongLongMap createMapWithCapacity(int initialCapacity, double loadFactor,
            long noEntryValue) {
        return NullableLongLongMaps.of(HASH_SHAPE, initialCapacity, loadFactor, noEntryValue);
    }
}
