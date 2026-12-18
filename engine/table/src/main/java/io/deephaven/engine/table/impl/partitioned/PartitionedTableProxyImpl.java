//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.partitioned;

import io.deephaven.api.*;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.snapshot.SnapshotWhenOptions;
import io.deephaven.api.snapshot.SnapshotWhenOptions.Flag;
import io.deephaven.api.updateby.UpdateByOperation;
import io.deephaven.api.updateby.UpdateByControl;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessArtifact;
import io.deephaven.engine.liveness.LivenessReferent;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.chunkboxer.ChunkBoxer;
import io.deephaven.engine.table.impl.filter.ExtractBarriers;
import io.deephaven.engine.table.impl.filter.ExtractInnerConjunctiveFilters;
import io.deephaven.engine.table.impl.filter.ExtractRespectedBarriers;
import io.deephaven.engine.table.impl.select.MatchFilter;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.engine.table.impl.select.SourceColumn;
import io.deephaven.engine.table.impl.select.WhereAllFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.analyzers.SelectAndViewAnalyzer;
import io.deephaven.engine.table.impl.updateby.UpdateBy;
import io.deephaven.engine.updategraph.NotificationQueue.Dependency;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.util.TableTools;
import org.jetbrains.annotations.NotNull;
import org.apache.commons.lang3.mutable.MutableInt;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * {@link PartitionedTable.Proxy} implementation.
 */
class PartitionedTableProxyImpl extends LivenessArtifact implements PartitionedTable.Proxy {

    /**
     * Make a {@link PartitionedTable.Proxy proxy} to the supplied {@code target}.
     *
     * @param target The target {@link PartitionedTable} whose constituents should be used when proxying
     *        {@link TableOperations table operations}
     * @param requireMatchingKeys As in {@link PartitionedTable#proxy(boolean, boolean)}
     * @param sanityCheckJoins As in {@link PartitionedTable#proxy(boolean, boolean)}
     * @return A {@link PartitionedTable.Proxy proxy} to {@code target}
     */
    static PartitionedTable.Proxy of(
            @NotNull final PartitionedTable target,
            final boolean requireMatchingKeys,
            final boolean sanityCheckJoins) {
        return new PartitionedTableProxyImpl(target, requireMatchingKeys, sanityCheckJoins);
    }

    private static final ColumnName FOUND_IN = ColumnName.of("__FOUND_IN__");

    /** Chunk size for reading constituent join keys during the join-key sanity check. */
    private static final int KEY_CHUNK_SIZE = 2048;

    /**
     * The underlying target {@link PartitionedTable}.
     */
    private final PartitionedTable target;

    /**
     * Whether to require that partitioned table arguments used in multi-table operations have matching key sets.
     */
    private final boolean requireMatchingKeys;

    /**
     * Whether to check that join operations don't have overlapping keys in any constituents of their partitioned table
     * inputs.
     */
    private final boolean sanityCheckJoins;

    private PartitionedTableProxyImpl(
            @NotNull final PartitionedTable target,
            final boolean requireMatchingKeys,
            final boolean sanityCheckJoins) {
        if (target.table().isRefreshing()) {
            manage(target);
        }
        this.target = target;
        this.requireMatchingKeys = requireMatchingKeys;
        this.sanityCheckJoins = sanityCheckJoins;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        if (other == null || getClass() != other.getClass()) {
            return false;
        }
        final PartitionedTableProxyImpl that = (PartitionedTableProxyImpl) other;
        return requireMatchingKeys == that.requireMatchingKeys
                && sanityCheckJoins == that.sanityCheckJoins
                && target.equals(that.target);
    }

    @Override
    public int hashCode() {
        int result = 31;
        result = 31 * result + target.hashCode();
        result = 31 * result + Boolean.hashCode(requireMatchingKeys);
        result = 31 * result + Boolean.hashCode(sanityCheckJoins);
        return result;
    }

    @Override
    public String toString() {
        return "PartitionedTable.Proxy for " + target.table().getDescription();
    }

    @Override
    public PartitionedTable target() {
        return target;
    }

    @Override
    public boolean requiresMatchingKeys() {
        return requireMatchingKeys;
    }

    @Override
    public boolean sanityChecksJoins() {
        return sanityCheckJoins;
    }

    private static ExecutionContext getOrCreateExecutionContext(final boolean requiresFullContext) {
        ExecutionContext context = ExecutionContext.getContextToRecord();
        if (context == null) {
            final ExecutionContext.Builder builder = ExecutionContext.newBuilder()
                    .captureQueryCompiler()
                    .markSystemic();
            if (requiresFullContext) {
                builder.newQueryLibrary();
                builder.emptyQueryScope();
            }
            context = builder.build();
        }
        return context;
    }

    private PartitionedTable.Proxy basicColumnPreservingTransform(@NotNull final UnaryOperator<Table> transformer) {
        final Set<String> retainedKeyColumns = getResultConsistentKeyColumns();
        return basicTransform(false, transformer, retainedKeyColumns);
    }

    /**
     * @param requiresFullContext if the ExecutionContext should get a new query library and scope
     * @param transformer the transform function to apply
     * @param retainedColumns a set of columns retained without change; used to create a new subset of consistent key
     *        columns. This set is permitted to contain non-key columns, which are ignored.
     */
    private PartitionedTable.Proxy basicTransform(
            final boolean requiresFullContext,
            @NotNull final UnaryOperator<Table> transformer,
            @NotNull final Collection<String> retainedColumns) {
        final PartitionedTable transformed;
        if (!retainedColumns.isEmpty() && target instanceof PartitionedTableImpl) {
            final PartitionedTableImpl asImpl = (PartitionedTableImpl) target;
            Set<String> resultConsistentKeyColumns = getResultConsistentColumns(retainedColumns, asImpl);
            transformed = asImpl.transform(
                    getOrCreateExecutionContext(requiresFullContext),
                    transformer,
                    resultConsistentKeyColumns,
                    asImpl.table().isRefreshing());
        } else {
            transformed = target.transform(
                    getOrCreateExecutionContext(requiresFullContext),
                    transformer,
                    target.table().isRefreshing());
        }

        return new PartitionedTableProxyImpl(
                transformed,
                requireMatchingKeys,
                sanityCheckJoins);
    }

    private PartitionedTable.Proxy complexLhsColumnPreservingTransform(
            @NotNull final TableOperations<?, ?> other,
            @NotNull final BinaryOperator<Table> transformer,
            @Nullable final Collection<? extends JoinMatch> joinMatches) {
        final Set<String> retainedKeyColumns = getResultConsistentKeyColumns();
        return complexTransform(other, transformer, joinMatches, retainedKeyColumns);
    }


    private PartitionedTable.Proxy complexTransform(
            @NotNull final TableOperations<?, ?> other,
            @NotNull final BinaryOperator<Table> transformer,
            @Nullable final Collection<? extends JoinMatch> joinMatches,
            @NotNull final Collection<String> retainedColumns) {
        return complexTransform(false, other, transformer, joinMatches, retainedColumns);
    }

    /**
     * @param retainedColumns a set of columns retained without change; used to create a new subset of consistent key
     *        columns. This set is permitted to contain non-key columns, which are ignored.
     */
    private PartitionedTable.Proxy complexTransform(
            final boolean requiresFullContext,
            @NotNull final TableOperations<?, ?> other,
            @NotNull final BinaryOperator<Table> transformer,
            @Nullable final Collection<? extends JoinMatch> joinMatches,
            @NotNull final Collection<String> retainedColumns) {
        final ExecutionContext context = getOrCreateExecutionContext(requiresFullContext);
        if (other instanceof Table) {
            final Table otherTable = (Table) other;
            final boolean refreshingResults = target.table().isRefreshing() || otherTable.isRefreshing();
            final UpdateGraph updateGraph = target.table().getUpdateGraph(otherTable);
            if (refreshingResults && joinMatches != null) {
                updateGraph.checkInitiateSerialTableOperation();
            }

            final Dependency[] dependencies = otherTable.isRefreshing()
                    ? new Dependency[] {otherTable}
                    : new Dependency[0];

            return ExecutionContext.getContext().withUpdateGraph(updateGraph).apply(
                    () -> {
                        final PartitionedTable transformed;
                        if (target instanceof PartitionedTableImpl) {
                            final PartitionedTableImpl asImpl = (PartitionedTableImpl) target;

                            transformed = asImpl.transform(
                                    context,
                                    ct -> transformer.apply(ct, otherTable),
                                    getResultConsistentColumns(retainedColumns, asImpl),
                                    refreshingResults,
                                    dependencies);
                        } else {
                            transformed = target.transform(
                                    context,
                                    ct -> transformer.apply(ct, otherTable),
                                    refreshingResults,
                                    dependencies);
                        }
                        return new PartitionedTableProxyImpl(
                                transformed,
                                requireMatchingKeys,
                                sanityCheckJoins);
                    });
        }
        if (other instanceof PartitionedTable.Proxy) {
            final PartitionedTable.Proxy otherProxy = (PartitionedTable.Proxy) other;
            final PartitionedTable otherTarget = otherProxy.target();
            final boolean refreshingResults = target.table().isRefreshing() || otherTarget.table().isRefreshing();
            final UpdateGraph updateGraph = target.table().getUpdateGraph(otherTarget.table());
            if (refreshingResults) {
                updateGraph.checkInitiateSerialTableOperation();
            }
            return ExecutionContext.getContext().withUpdateGraph(updateGraph)
                    .apply(() -> LivenessScopeStack.computeEnclosed(
                            () -> {
                                final MatchPair[] keyColumnNamePairs =
                                        PartitionedTableImpl.matchKeyColumns(target, otherTarget);
                                final DependentValidation uniqueKeys = requireMatchingKeys
                                        ? matchingKeysValidation(target, otherTarget, keyColumnNamePairs)
                                        : null;
                                final DependentValidation overlappingLhsJoinKeys =
                                        sanityCheckJoins && joinMatches != null
                                                ? overlappingLhsJoinKeysValidation(target, joinMatches)
                                                : null;
                                final DependentValidation overlappingRhsJoinKeys =
                                        sanityCheckJoins && joinMatches != null
                                                ? overlappingRhsJoinKeysValidation(otherTarget, joinMatches)
                                                : null;

                                final Table validatedLhsTable =
                                        validated(target.table(), uniqueKeys, overlappingLhsJoinKeys);
                                final Table validatedRhsTable =
                                        validated(otherTarget.table(), uniqueKeys, overlappingRhsJoinKeys);
                                final PartitionedTable lhsToUse = maybeRewrap(validatedLhsTable, target);
                                final PartitionedTable rhsToUse = maybeRewrap(validatedRhsTable, otherTarget);

                                PartitionedTable transformed;
                                if (lhsToUse instanceof PartitionedTableImpl) {
                                    final PartitionedTableImpl asImpl = (PartitionedTableImpl) lhsToUse;
                                    transformed = asImpl.partitionedTransform(rhsToUse, context, transformer,
                                            getResultConsistentColumns(retainedColumns, asImpl), refreshingResults);
                                } else {
                                    transformed = lhsToUse.partitionedTransform(rhsToUse, context, transformer,
                                            refreshingResults);
                                }
                                return new PartitionedTableProxyImpl(
                                        transformed,
                                        requireMatchingKeys,
                                        sanityCheckJoins);
                            },
                            refreshingResults,
                            ptp -> refreshingResults));
        }
        throw onUnexpectedTableOperations(other);
    }

    private static @NotNull Set<String> getResultConsistentColumns(@NotNull Collection<String> retainedColumns,
            PartitionedTableImpl asImpl) {
        Set<String> resultConsistentKeyColumns = asImpl.getConsistentKeyColumnNames();
        if (resultConsistentKeyColumns.isEmpty()) {
            return Collections.emptySet();
        }
        resultConsistentKeyColumns = new HashSet<>(resultConsistentKeyColumns);
        resultConsistentKeyColumns.retainAll(retainedColumns);
        return resultConsistentKeyColumns;
    }

    private Set<String> getResultConsistentKeyColumns() {
        return target instanceof PartitionedTableImpl
                ? ((PartitionedTableImpl) target).getConsistentKeyColumnNames()
                : Collections.emptySet();
    }

    private static IllegalArgumentException onUnexpectedTableOperations(@NotNull TableOperations<?, ?> other) {
        return new IllegalArgumentException(String.format(
                "Unexpected TableOperations input %s, expected Table or PartitionedTable.Proxy", other));
    }

    /**
     * Struct to pair a {@code validation} with a {@code table} whose updates dictate when the validation needs to run.
     */
    private static class DependentValidation {

        private final String name;
        private final Table table;
        private final Runnable validation;

        private DependentValidation(
                @NotNull final String name,
                @NotNull final Table table,
                @NotNull final Runnable validation) {
            this.name = name;
            this.table = table;
            this.validation = validation;
        }
    }

    private static Table validated(
            @NotNull final Table parent,
            final DependentValidation... dependentValidationsIn) {
        if (dependentValidationsIn.length == 0 || !parent.isRefreshing()) {
            return parent;
        }
        final DependentValidation[] dependentValidations =
                Arrays.stream(dependentValidationsIn).filter(Objects::nonNull).toArray(DependentValidation[]::new);
        if (dependentValidations.length == 0) {
            return parent;
        }

        // NB: All code paths that pass non-null validations for refreshing parents call
        // checkInitiateSerialTableOperation first, so we can dispense with snapshots and swap listeners.
        final QueryTable coalescedParent = (QueryTable) parent.coalesce();
        final QueryTable child = coalescedParent.getSubTable(
                coalescedParent.getRowSet(),
                coalescedParent.getModifiedColumnSetForUpdates(),
                coalescedParent.getAttributes());
        coalescedParent.propagateFlatness(child, false);

        final List<ListenerRecorder> recorders = new ArrayList<>(1 + dependentValidations.length);

        final ListenerRecorder parentRecorder = new ListenerRecorder("Validating Copy Parent", coalescedParent, null);
        coalescedParent.addUpdateListener(parentRecorder);
        recorders.add(parentRecorder);

        final ListenerRecorder[] validationRecorders = Arrays.stream(dependentValidations).map(dv -> {
            final ListenerRecorder validationRecorder = new ListenerRecorder(dv.name, dv.table, null);
            dv.table.addUpdateListener(validationRecorder);
            recorders.add(validationRecorder);
            return validationRecorder;
        }).toArray(ListenerRecorder[]::new);

        final MergedListener validationMergeListener = new MergedListener(recorders, List.of(), "Validation", child) {
            @Override
            protected void process() {
                final int numValidations = dependentValidations.length;
                for (int vi = 0; vi < numValidations; ++vi) {
                    if (validationRecorders[vi].recordedVariablesAreValid()) {
                        dependentValidations[vi].validation.run();
                    }
                }
                final TableUpdate parentUpdate = parentRecorder.getUpdate();
                if (parentUpdate != null && !parentUpdate.empty()) {
                    parentUpdate.acquire();
                    child.notifyListeners(parentUpdate);
                }
            }
        };

        recorders.forEach(rec -> rec.setMergedListener(validationMergeListener));
        child.addParentReference(validationMergeListener);
        return child;
    }

    /**
     * Make and run a dependent validation checking for keys that are uniquely in only {@code lhs} or {@code rhs}.
     *
     * @param lhs The left-hand-side (first) partitioned table
     * @param rhs The right-hand-side (second) partitioned table
     * @param keyColumnNamePairs Pairs linking key column names in {@code lhs} and {@code rhs}
     * @return A dependent validation checking for keys that are uniquely in only one of the input partitioned tables
     */
    private static DependentValidation matchingKeysValidation(
            @NotNull final PartitionedTable lhs,
            @NotNull final PartitionedTable rhs,
            @NotNull final MatchPair[] keyColumnNamePairs) {
        final String[] lhsKeyColumnNames = Arrays.stream(keyColumnNamePairs)
                .map(MatchPair::leftColumn).toArray(String[]::new);
        final List<SourceColumn> rhsKeyColumnRenames = Arrays.stream(keyColumnNamePairs)
                .map(mp -> new SourceColumn(mp.rightColumn(), mp.leftColumn())).collect(Collectors.toList());
        final Table lhsKeys = lhs.table().selectDistinct(lhsKeyColumnNames);
        final Table rhsKeys = rhs.table().updateView(rhsKeyColumnRenames).selectDistinct(lhsKeyColumnNames);
        final Table unionedKeys = TableTools.merge(lhsKeys, rhsKeys);
        final Table countedKeys = unionedKeys.countBy(FOUND_IN.name(), lhs.keyColumnNames());
        final Table nonMatchingKeys =
                countedKeys.where(new MatchFilter(MatchOptions.REGULAR, FOUND_IN.name(), 1));
        final Table nonMatchingKeysOnly = nonMatchingKeys.view(lhsKeyColumnNames);
        checkNonMatchingKeys(nonMatchingKeysOnly);
        return new DependentValidation("Matching Partition Keys", nonMatchingKeysOnly,
                () -> checkNonMatchingKeys(nonMatchingKeysOnly));
    }

    private static void checkNonMatchingKeys(@NotNull final Table nonMatchingKeys) {
        if (!nonMatchingKeys.isEmpty()) {
            throw new IllegalArgumentException(
                    "Partitioned table arguments have non-matching keys; re-assess your input data or create a proxy with requireMatchingKeys=false:\n"
                            + TableTools.string(nonMatchingKeys, 10));
        }
    }

    private static DependentValidation overlappingLhsJoinKeysValidation(
            @NotNull final PartitionedTable lhs,
            @NotNull final Collection<? extends JoinMatch> joinMatches) {
        return nonOverlappingJoinKeysValidation(lhs,
                joinMatches.stream().map(jm -> jm.left().name()).toArray(String[]::new));
    }

    private static DependentValidation overlappingRhsJoinKeysValidation(
            @NotNull final PartitionedTable rhs,
            @NotNull final Collection<? extends JoinMatch> joinMatches) {
        return nonOverlappingJoinKeysValidation(rhs,
                joinMatches.stream().map(jm -> jm.right().name()).toArray(String[]::new));
    }

    /**
     * Make and run a dependent validation checking join keys that are found in more than one constituent table in
     * {@code input}.
     *
     * @param input The input partitioned table
     * @param joinKeyColumnNames The exact match key column names for the join operation
     * @return A dependent validation checking for join keys that are found in more than one constituent table in
     *         {@code input}
     */
    private static DependentValidation nonOverlappingJoinKeysValidation(
            @NotNull final PartitionedTable input,
            @NotNull final String[] joinKeyColumnNames) {
        // NB: At the moment, we are assuming that constituents appear only once per partitioned table in scenarios
        // where overlapping join keys are concerning.
        final AtomicLong sequenceCounter = new AtomicLong(0);
        final String inputDescription = input.table().getDescription();
        final boolean refreshing = input.table().isRefreshing();

        // Phase 1: reduce each constituent to its distinct join keys. This lets us count the keys before we create the
        // map to avoid resizing (which causes threads to contend too much). It also simplifies the listeners that add
        // and remove from the map in the incremental case; since we do not need to keep track of the counts anymore.
        final PartitionedTable distinctKeys = input.transform(
                null,
                constituent -> constituent.selectDistinct(joinKeyColumnNames),
                refreshing);

        long initialKeyCount = 0;
        for (final Table constituent : distinctKeys.constituents()) {
            initialKeyCount += constituent.size();
        }

        // Shared by every constituent's validator: maps each distinct join key to the id of the one constituent allowed
        // to contain it. A second constituent claiming a key that is already owned by another is the overlap we
        // are guarding against.
        final ConcurrentHashMap<Object, Long> keyOwners =
                new ConcurrentHashMap<>((int) Math.min(initialKeyCount, Integer.MAX_VALUE));

        // When a join key moves from one constituent to another within a single update cycle, the constituents'
        // listeners run in an unspecified order: the destination may claim the key before the source releases it,
        // making a clean hand-off momentarily look like an overlap. Rather than fail on that transient state, the
        // contended claim is recorded here and re-checked once, after every constituent has applied its changes for the
        // cycle (see reconcilePendingClaims, run as this validation's dependent action). Releases need not be recorded:
        // claims only putIfAbsent, so they never overwrite a constituent's entry, and a constituent's release of a key
        // it owns therefore always succeeds in the same cycle -- before reconciliation re-checks the deferred claims.
        final ConcurrentLinkedQueue<DeferredClaim> pendingClaims = new ConcurrentLinkedQueue<>();

        // Phase 2: hand each constituent's distinct keys to a validating operation that maintains keyOwners.
        final PartitionedTable validators = distinctKeys.transform(
                null,
                constituent -> validateConstituentJoinKeys(
                        constituent, joinKeyColumnNames, keyOwners, pendingClaims, sequenceCounter, inputDescription),
                refreshing);
        // Merging realizes every constituent (running the initialization-time claim that catches overlaps already
        // present in the inputs) and fans the validators' failures and liveness into the single table that
        // {@link #validated} watches. The dependent action runs after every constituent's listener for the cycle, so it
        // is where deferred claims that did not resolve into a clean hand-off are finally rejected.
        final Table merged = validators.merge();
        return new DependentValidation("Non-overlapping Join Keys", merged,
                () -> reconcilePendingClaims(keyOwners, pendingClaims, inputDescription));
    }

    /**
     * The custom validating operation applied to a single constituent's distinct join keys (the result of phase one's
     * {@code selectDistinct}). It claims a unique id from {@code sequenceCounter} and registers each of its join keys
     * in the shared {@code keyOwners} map. A static constituent is fully validated when this method runs; a refreshing
     * constituent additionally installs a listener that claims newly added keys and releases removed ones, failing the
     * downstream join if two constituents ever claim the same key.
     */
    private static Table validateConstituentJoinKeys(
            @NotNull final Table distinctConstituent,
            @NotNull final String[] joinKeyColumnNames,
            @NotNull final ConcurrentHashMap<Object, Long> keyOwners,
            @NotNull final ConcurrentLinkedQueue<DeferredClaim> pendingClaims,
            @NotNull final AtomicLong sequenceCounter,
            @NotNull final String inputDescription) {
        final QueryTable distinctKeys = (QueryTable) distinctConstituent.coalesce();
        final long constituentId = sequenceCounter.getAndIncrement();
        final ColumnSource<?>[] keyColumnSources = Arrays.stream(joinKeyColumnNames)
                .map(distinctKeys::getColumnSource).toArray(ColumnSource[]::new);
        final TupleSource<?> keySource = TupleSourceFactory.makeTupleSource(keyColumnSources);

        // Claim the join keys present at initialization. A conflict here is a true overlap in the initial data (there
        // is no in-cycle hand-off to wait for), so it fails immediately.
        forEachKey(keySource, distinctKeys.getRowSet(), false,
                (final Object key) -> claimKey(keyOwners, key, constituentId, inputDescription));

        if (!distinctKeys.isRefreshing()) {
            return distinctKeys;
        }

        final QueryTable validated = distinctKeys.getSubTable(
                distinctKeys.getRowSet(),
                distinctKeys.getModifiedColumnSetForUpdates(),
                distinctKeys.getAttributes());
        distinctKeys.propagateFlatness(validated, false);
        distinctKeys
                .addUpdateListener(new BaseTable.ListenerImpl("Non-overlapping Join Keys", distinctKeys, validated) {
                    @Override
                    public void onUpdate(@NotNull final TableUpdate upstream) {
                        // A selectDistinct over only the key columns produces rows that are their own identity, so an
                        // update can add or remove key tuples but never modify one in place.
                        Assert.assertion(upstream.modified().isEmpty(), "upstream.modified().isEmpty()");
                        // A claim that finds the key already owned by another constituent is recorded rather than
                        // thrown: the key may simply be moving from one constituent to another this cycle (a clean
                        // hand-off), and whether the source's release has run yet depends on the order the
                        // constituents' listeners ran. reconcilePendingClaims re-checks the recorded claims once every
                        // constituent has reported, by which point all releases have been applied. Removed rows are
                        // gone from the current table, so their keys are read from the previous values.
                        forEachKey(keySource, upstream.removed(), true,
                                (final Object key) -> releaseKey(keyOwners, key, constituentId));
                        forEachKey(keySource, upstream.added(), false,
                                (final Object key) -> claimKey(keyOwners, pendingClaims, key, constituentId));
                        super.onUpdate(upstream);
                    }
                });
        return validated;
    }

    /**
     * Read the join keys for {@code rowSet} from {@code keySource} (previous values when {@code usePrevious}) in
     * chunks, boxing each chunk to objects, and pass each key to {@code action}. Boxing makes this work for any key
     * column type -- a single primitive key column produces primitive chunks, multi-column keys produce object tuple
     * chunks.
     */
    private static void forEachKey(
            @NotNull final TupleSource<?> keySource,
            @NotNull final RowSet rowSet,
            final boolean usePrevious,
            @NotNull final Consumer<Object> action) {
        try (final ChunkSource.GetContext context = keySource.makeGetContext(KEY_CHUNK_SIZE);
                final ChunkBoxer.BoxerKernel boxer = ChunkBoxer.getBoxer(keySource.getChunkType(), KEY_CHUNK_SIZE);
                final RowSequence.Iterator rowSequenceIterator = rowSet.getRowSequenceIterator()) {
            while (rowSequenceIterator.hasMore()) {
                final RowSequence chunkKeys = rowSequenceIterator.getNextRowSequenceWithLength(KEY_CHUNK_SIZE);
                final Chunk<? extends Values> keyChunk = usePrevious
                        ? keySource.getPrevChunk(context, chunkKeys)
                        : keySource.getChunk(context, chunkKeys);
                final ObjectChunk<?, ? extends Values> boxedKeys = boxer.box(keyChunk);
                for (int ci = 0; ci < boxedKeys.size(); ++ci) {
                    action.accept(boxedKeys.get(ci));
                }
            }
        }
    }

    /**
     * Record {@code constituentId} as the owner of {@code key}, failing immediately if another constituent already owns
     * it. Used for the initialization-time claim, where any conflict is a genuine overlap.
     */
    private static void claimKey(
            @NotNull final ConcurrentHashMap<Object, Long> keyOwners,
            final Object key,
            final long constituentId,
            @NotNull final String inputDescription) {
        final Long previousOwner = keyOwners.putIfAbsent(key, constituentId);
        if (previousOwner != null && previousOwner != constituentId) {
            throw new IllegalArgumentException(overlapMessage(inputDescription, key));
        }
    }

    /**
     * Incrementally claim {@code key} for {@code constituentId}. If another constituent currently owns it, the claim is
     * recorded for end-of-cycle reconciliation rather than thrown, since the current owner may release the key later in
     * the same cycle (a hand-off between constituents).
     */
    private static void claimKey(
            @NotNull final ConcurrentHashMap<Object, Long> keyOwners,
            @NotNull final ConcurrentLinkedQueue<DeferredClaim> pendingClaims,
            final Object key,
            final long constituentId) {
        final Long previousOwner = keyOwners.putIfAbsent(key, constituentId);
        if (previousOwner != null && previousOwner != constituentId) {
            pendingClaims.add(new DeferredClaim(key, constituentId));
        }
    }

    /**
     * Relinquish {@code constituentId}'s ownership of {@code key}. Because claims only {@code putIfAbsent} and never
     * overwrite an existing owner, a constituent that owns a key still owns it when it releases it, so the removal
     * cannot find a different owner; we assert that contract rather than handle a failure.
     */
    private static void releaseKey(
            @NotNull final ConcurrentHashMap<Object, Long> keyOwners,
            final Object key,
            final long constituentId) {
        final Long previousOwner = keyOwners.remove(key);
        Assert.eq(previousOwner == null ? -1L : previousOwner, "previousOwner", constituentId, "constituentId");
    }

    /**
     * Re-check the claims deferred during the cycle now that every constituent has reported -- and therefore every
     * release has already been applied. A claim that still finds the key owned by a different constituent is a genuine
     * overlap and fails the downstream join; one that now succeeds (its prior owner released the key this cycle) was a
     * clean hand-off.
     */
    private static void reconcilePendingClaims(
            @NotNull final ConcurrentHashMap<Object, Long> keyOwners,
            @NotNull final ConcurrentLinkedQueue<DeferredClaim> pendingClaims,
            @NotNull final String inputDescription) {
        DeferredClaim claim;
        while ((claim = pendingClaims.poll()) != null) {
            final Long currentOwner = keyOwners.putIfAbsent(claim.key, claim.constituentId);
            if (currentOwner != null && currentOwner != claim.constituentId) {
                throw new IllegalArgumentException(overlapMessage(inputDescription, claim.key));
            }
        }
    }

    private static String overlapMessage(@NotNull final String inputDescription, final Object key) {
        return "Partitioned table \"" + inputDescription
                + "\" has join keys found in multiple constituents; re-assess your input data or create a proxy with sanityCheckJoinOperations=false: "
                + key;
    }

    /**
     * A claim deferred to end-of-cycle reconciliation because, when it was applied, another constituent owned the key.
     */
    private static final class DeferredClaim {

        private final Object key;
        private final long constituentId;

        private DeferredClaim(final Object key, final long constituentId) {
            this.key = key;
            this.constituentId = constituentId;
        }
    }

    private static PartitionedTable maybeRewrap(@NotNull final Table table,
            @NotNull final PartitionedTable existing) {
        return table == existing.table()
                ? existing
                : new PartitionedTableImpl(table, existing.keyColumnNames(), existing.uniqueKeys(),
                        existing.constituentColumnName(), existing.constituentDefinition(),
                        existing.constituentChangesPermitted(), false);
    }

    // region TableOperations Implementation

    @Override
    public PartitionedTable.Proxy head(long size) {
        return basicColumnPreservingTransform(ct -> ct.head(size));
    }

    @Override
    public PartitionedTable.Proxy tail(long size) {
        return basicColumnPreservingTransform(ct -> ct.tail(size));
    }

    @Override
    public PartitionedTable.Proxy slice(long firstPositionInclusive, long lastPositionExclusive) {
        return basicColumnPreservingTransform(ct -> ct.slice(firstPositionInclusive, lastPositionExclusive));
    }

    @Override
    public PartitionedTable.Proxy reverse() {
        return basicColumnPreservingTransform(Table::reverse);
    }

    @Override
    public PartitionedTable.Proxy snapshot() {
        return basicColumnPreservingTransform(TableOperations::snapshot);
    }

    @Override
    public PartitionedTable.Proxy snapshotWhen(TableOperations<?, ?> trigger, Flag... features) {
        // No column conflicts are permitted.
        return complexLhsColumnPreservingTransform(trigger, (base, tr) -> base.snapshotWhen(tr, features), null);
    }

    @Override
    public PartitionedTable.Proxy snapshotWhen(TableOperations<?, ?> trigger, Collection<Flag> features,
            String... stampColumns) {
        // No column conflicts are permitted.
        return complexLhsColumnPreservingTransform(trigger, (base, tr) -> base.snapshotWhen(tr, features, stampColumns),
                null);
    }

    @Override
    public PartitionedTable.Proxy snapshotWhen(TableOperations<?, ?> trigger, SnapshotWhenOptions options) {
        // No column conflicts are permitted.
        return complexLhsColumnPreservingTransform(trigger, (base, tr) -> base.snapshotWhen(tr, options), null);
    }

    @Override
    public PartitionedTable.Proxy sort(Collection<SortColumn> columnsToSortBy) {
        return basicColumnPreservingTransform(ct -> ct.sort(columnsToSortBy));
    }

    @Override
    public PartitionedTable.Proxy where(Filter filter) {
        final List<WhereFilter> whereFilters = Arrays.stream(WhereFilter.fromInternal(filter))
                .flatMap(f -> ExtractInnerConjunctiveFilters.of(f).stream()).collect(Collectors.toList());
        final TableDefinition definition = target.constituentDefinition();
        final QueryCompilerRequestProcessor.BatchProcessor compilationProcessor = QueryCompilerRequestProcessor.batch();
        for (WhereFilter whereFilter : whereFilters) {
            whereFilter.init(definition, compilationProcessor);
        }
        compilationProcessor.compile();

        final List<WhereFilter> keyColumnFilters = new ArrayList<>();
        final List<Object> keyColumnBarriers = new ArrayList<>();
        final List<Object> nonKeyColumnBarriers = new ArrayList<>();

        for (final Iterator<WhereFilter> fi = whereFilters.iterator(); fi.hasNext();) {
            WhereFilter wf = fi.next();
            if (wf.isSerial()) {
                // we must apply all earlier filters before applying this filter, and then apply it before applying
                // prior filters; at which point we might as well let the individual tables handle it
                break;
            }

            Collection<Object> respectedBarriers = ExtractRespectedBarriers.of(wf);
            final boolean respectsNonKeyBarriers = respectedBarriers.stream().anyMatch(nonKeyColumnBarriers::contains);

            // we can only prioritize this filter if it is a key column filter, and does not respect non-prioritized
            // barriers
            final boolean isKeyColumnFilter = !respectsNonKeyBarriers && isValidAgainstKeyColumns(wf);

            Collection<Object> objects = ExtractBarriers.of(wf);
            if (!objects.isEmpty()) {
                // we have a barrier here
                if (isKeyColumnFilter) {
                    keyColumnBarriers.addAll(objects);
                } else {
                    nonKeyColumnBarriers.addAll(objects);
                }
            }

            if (isKeyColumnFilter) {
                fi.remove();
                keyColumnFilters.add(wf);
            }
        }

        final WhereFilter[] remainingFilters = whereFilters.toArray(WhereFilter[]::new);
        if (keyColumnFilters.isEmpty()) {
            final PartitionedTable.Proxy result = basicColumnPreservingTransform(
                    ct -> ct.where(Filter.and(WhereFilter.copyFrom(remainingFilters))));
            retainFilters(result.target(), remainingFilters);
            return result;
        }

        return LivenessScopeStack.computeEnclosed(() -> {
            final PartitionedTable keyFiltered = target.filter(keyColumnFilters);

            // nothing more to do, because we have no additional filters
            if (whereFilters.isEmpty()) {
                return new PartitionedTableProxyImpl(keyFiltered, requireMatchingKeys, sanityCheckJoins);
            }

            final WhereFilter[] nonKeyFilters;
            if (!keyColumnBarriers.isEmpty()) {
                nonKeyFilters = new WhereFilter[remainingFilters.length + 1];
                nonKeyFilters[0] = WhereAllFilter.INSTANCE.withDeclaredBarriers(keyColumnBarriers.toArray());
                System.arraycopy(remainingFilters, 0, nonKeyFilters, 1, remainingFilters.length);
            } else {
                nonKeyFilters = remainingFilters;
            }

            final PartitionedTable transformed;
            if (keyFiltered instanceof PartitionedTableImpl) {
                final PartitionedTableImpl asImpl = (PartitionedTableImpl) keyFiltered;
                transformed = asImpl.transform(
                        getOrCreateExecutionContext(false),
                        ct -> ct.where(Filter.and(WhereFilter.copyFrom(nonKeyFilters))),
                        asImpl.getConsistentKeyColumnNames(),
                        target.table().isRefreshing());
            } else {
                transformed = keyFiltered.transform(
                        getOrCreateExecutionContext(false),
                        ct -> ct.where(Filter.and(WhereFilter.copyFrom(nonKeyFilters))),
                        target.table().isRefreshing());
            }
            retainFilters(transformed, nonKeyFilters);
            return new PartitionedTableProxyImpl(
                    transformed,
                    requireMatchingKeys,
                    sanityCheckJoins);
        }, target.table().isRefreshing(), ptp -> ptp.target.table().isRefreshing());
    }

    /**
     * A refreshing {@code result} copies {@code filters} for each constituent that appears, so it keeps them live.
     */
    private static void retainFilters(final PartitionedTable result, final WhereFilter[] filters) {
        if (!result.table().isRefreshing()) {
            return;
        }
        for (final WhereFilter filter : filters) {
            if (filter instanceof LivenessReferent) {
                result.table().manage((LivenessReferent) filter);
            }
        }
    }

    private boolean isValidAgainstKeyColumns(WhereFilter filter) {
        if (!filter.getColumnArrays().isEmpty()) {
            return false;
        }
        if (filter.hasVirtualRowVariables()) {
            return false;
        }
        if (!(target instanceof PartitionedTableImpl)) {
            return false;
        }
        final PartitionedTableImpl asImpl = (PartitionedTableImpl) target;
        Set<String> consistentKeyColumnNames = asImpl.getConsistentKeyColumnNames();
        return consistentKeyColumnNames.containsAll(filter.getColumns());
    }

    @Override
    public PartitionedTable.Proxy whereIn(TableOperations<?, ?> rightTable,
            Collection<? extends JoinMatch> columnsToMatch) {
        if (isValidAgainstKeyColumns(columnsToMatch)) {
            final Set<String> resultConsistentKeyColumns = getResultConsistentKeyColumns();
            if (rightTable instanceof Table) {
                final Table rightAsTable = (Table) rightTable;
                final boolean shouldEnclose = target.table().isRefreshing() || rightAsTable.isRefreshing();
                return LivenessScopeStack.computeEnclosed(() -> {
                    Table table = target.table().whereIn(rightAsTable, columnsToMatch);
                    // the partitions that match change as keys enter or leave a refreshing right table
                    final PartitionedTable filteredPartitionedTable = new PartitionedTableImpl(table,
                            target.keyColumnNames(), resultConsistentKeyColumns, target.uniqueKeys(),
                            target.constituentColumnName(),
                            target.constituentDefinition(),
                            target.constituentChangesPermitted() || rightAsTable.isRefreshing(), false);
                    return new PartitionedTableProxyImpl(filteredPartitionedTable, requireMatchingKeys,
                            sanityCheckJoins);
                }, shouldEnclose, ptp -> ptp.target.table().isRefreshing());
            } else if (rightTable instanceof PartitionedTable.Proxy
                    && isValidAgainstRightKeyColumns((PartitionedTable.Proxy) rightTable, columnsToMatch)) {
                final PartitionedTable.Proxy rightAsProxy = (PartitionedTable.Proxy) rightTable;

                final boolean rightIsStatic = isStatic(rightAsProxy.target());
                final boolean shouldEnclose = target.table().isRefreshing() || !rightIsStatic;
                return LivenessScopeStack.computeEnclosed(() -> {
                    Table table = target.table().whereIn(partitionsHoldingRows(rightAsProxy.target()), columnsToMatch);
                    // the partitions that match change as the right constituents gain or lose rows
                    final PartitionedTable filteredPartitionedTable = new PartitionedTableImpl(table,
                            target.keyColumnNames(), resultConsistentKeyColumns, target.uniqueKeys(),
                            target.constituentColumnName(),
                            target.constituentDefinition(), target.constituentChangesPermitted() || !rightIsStatic,
                            false);
                    return new PartitionedTableProxyImpl(filteredPartitionedTable, requireMatchingKeys,
                            sanityCheckJoins);
                }, shouldEnclose, ptp -> ptp.target.table().isRefreshing());
            }
        }

        // TODO (https://github.com/deephaven/deephaven-core/issues/5261): Share set tables when possible
        return complexLhsColumnPreservingTransform(rightTable, (ct, ot) -> ct.whereIn(ot, columnsToMatch),
                columnsToMatch);
    }

    private boolean isValidAgainstKeyColumns(Collection<? extends JoinMatch> columnsToMatch) {
        if (!(target instanceof PartitionedTableImpl)) {
            return false;
        }
        final PartitionedTableImpl asImpl = (PartitionedTableImpl) target;
        Set<String> consistentKeyColumnNames = asImpl.getConsistentKeyColumnNames();
        return columnsToMatch.stream().allMatch(jm -> consistentKeyColumnNames.contains(jm.left().name()));
    }

    /**
     * Whether {@code partitionedTable} and all of its constituents are static, so that which constituents hold rows
     * never changes.
     */
    private static boolean isStatic(final PartitionedTable partitionedTable) {
        return !partitionedTable.table().isRefreshing()
                && Arrays.stream(partitionedTable.constituents()).noneMatch(Table::isRefreshing);
    }

    /**
     * A table whose key columns hold exactly the keys of {@code partitionedTable} whose constituents hold rows. A
     * whereIn against another proxy filters each constituent against the other's constituent for the same key, so only
     * these keys match. For a {@link #isStatic static} {@code partitionedTable}, this is the subtable of its underlying
     * table whose constituents hold rows; otherwise, which constituents hold rows may change, so it is the merge of the
     * first row of each constituent. Every row of a constituent holds the constituent's key, so the merge holds each
     * key whose constituent holds rows exactly once.
     */
    private static Table partitionsHoldingRows(final PartitionedTable partitionedTable) {
        if (!isStatic(partitionedTable)) {
            return partitionedTable.transform(constituent -> constituent.head(1)).merge();
        }
        final Table partitions = partitionedTable.table();
        final Table[] constituents = partitionedTable.constituents();
        final RowSetBuilderSequential nonEmpty = RowSetFactory.builderSequential();
        final MutableInt position = new MutableInt(0);
        partitions.getRowSet().forAllRowKeys(rowKey -> {
            if (!constituents[position.getAndIncrement()].isEmpty()) {
                nonEmpty.appendKey(rowKey);
            }
        });
        return partitions.getSubTable(nonEmpty.build().toTracking());
    }

    private boolean isValidAgainstRightKeyColumns(final PartitionedTable.Proxy right,
            Collection<? extends JoinMatch> columnsToMatch) {
        final PartitionedTable rightTarget = right.target();
        if (!(rightTarget instanceof PartitionedTableImpl)) {
            return false;
        }
        final PartitionedTableImpl rightAsImpl = (PartitionedTableImpl) rightTarget;
        final Set<String> consistentKeyColumnNames = rightAsImpl.getConsistentKeyColumnNames();
        return columnsToMatch.stream().allMatch(jm -> consistentKeyColumnNames.contains(jm.right().name()));
    }

    @Override
    public PartitionedTable.Proxy whereNotIn(TableOperations<?, ?> rightTable,
            Collection<? extends JoinMatch> columnsToMatch) {
        if (isValidAgainstKeyColumns(columnsToMatch)) {
            final Set<String> resultConsistentKeyColumns = getResultConsistentKeyColumns();
            if (rightTable instanceof Table) {
                final Table rightAsTable = (Table) rightTable;
                final boolean shouldEnclose = target.table().isRefreshing() || rightAsTable.isRefreshing();
                return LivenessScopeStack.computeEnclosed(() -> {
                    Table table = target.table().whereNotIn(rightAsTable, columnsToMatch);
                    // the partitions that match change as keys enter or leave a refreshing right table
                    final PartitionedTable filteredPartitionedTable = new PartitionedTableImpl(table,
                            target.keyColumnNames(), resultConsistentKeyColumns, target.uniqueKeys(),
                            target.constituentColumnName(),
                            target.constituentDefinition(),
                            target.constituentChangesPermitted() || rightAsTable.isRefreshing(), false);
                    return new PartitionedTableProxyImpl(filteredPartitionedTable, requireMatchingKeys,
                            sanityCheckJoins);
                }, shouldEnclose, ptp -> ptp.target.table().isRefreshing());
            } else if (rightTable instanceof PartitionedTable.Proxy
                    && isValidAgainstRightKeyColumns((PartitionedTable.Proxy) rightTable, columnsToMatch)) {
                final PartitionedTable.Proxy rightAsProxy = (PartitionedTable.Proxy) rightTable;

                final boolean rightIsStatic = isStatic(rightAsProxy.target());
                final boolean shouldEnclose = target.table().isRefreshing() || !rightIsStatic;
                return LivenessScopeStack.computeEnclosed(() -> {
                    Table table =
                            target.table().whereNotIn(partitionsHoldingRows(rightAsProxy.target()), columnsToMatch);
                    // the partitions that match change as the right constituents gain or lose rows
                    final PartitionedTable filteredPartitionedTable = new PartitionedTableImpl(table,
                            target.keyColumnNames(), resultConsistentKeyColumns, target.uniqueKeys(),
                            target.constituentColumnName(),
                            target.constituentDefinition(), target.constituentChangesPermitted() || !rightIsStatic,
                            false);
                    return new PartitionedTableProxyImpl(filteredPartitionedTable, requireMatchingKeys,
                            sanityCheckJoins);
                }, shouldEnclose, ptp -> ptp.target.table().isRefreshing());
            }
        }

        // TODO (https://github.com/deephaven/deephaven-core/issues/5261): Share set tables when possible
        return complexLhsColumnPreservingTransform(rightTable, (ct, ot) -> ct.whereNotIn(ot, columnsToMatch),
                columnsToMatch);
    }

    @NotNull
    private Collection<SelectColumn> toSelectColumns(Collection<? extends Selectable> columns) {
        final SelectColumn[] selectColumns =
                SelectColumn.from(columns.isEmpty() ? target.constituentDefinition().getTypedColumnNames() : columns);
        SelectAndViewAnalyzer.initializeSelectColumns(
                target.constituentDefinition().getColumnNameMap(), selectColumns);
        return Arrays.asList(selectColumns);
    }

    @Override
    public PartitionedTable.Proxy view(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.view(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromRetentions(selectColumns));
    }

    private static @NotNull Set<String> computePreservedKeyColumnsFromRetentions(
            final Collection<SelectColumn> selectColumns) {
        return selectColumns.stream().filter(SelectColumn::isRetain).map(SelectColumn::getName)
                .collect(Collectors.toSet());
    }

    private Collection<String> computePreservedKeyColumnsFromSelectColumnChanges(
            final Collection<SelectColumn> changedColumns) {
        final Set<String> changedColumnNames =
                changedColumns.stream().filter(Predicate.not(SelectColumn::isRetain)).map(SelectColumn::getName)
                        .collect(Collectors.toSet());
        return computePreservedKeyColumnsFromChanges(changedColumnNames);
    }

    private Collection<String> computePreservedKeyColumnsFromColumnNameChanges(
            final Collection<? extends ColumnName> changedColumns) {
        final Set<String> changedColumnNames =
                changedColumns.stream().map(ColumnName::name).collect(Collectors.toSet());
        return computePreservedKeyColumnsFromChanges(changedColumnNames);
    }

    private Collection<String> computePreservedKeyColumnsFromChanges(final Set<String> changedColumnNames) {
        if (!(target instanceof PartitionedTableImpl)) {
            return Collections.emptySet();
        }
        final PartitionedTableImpl asImpl = (PartitionedTableImpl) target;
        Set<String> consistentKeyColumnNames = asImpl.getConsistentKeyColumnNames();
        if (consistentKeyColumnNames.isEmpty()) {
            return Collections.emptySet();
        }
        final LinkedHashSet<String> newConsistentColumns = new LinkedHashSet<>(consistentKeyColumnNames);
        newConsistentColumns.removeAll(changedColumnNames);
        return newConsistentColumns;
    }

    @Override
    public PartitionedTable.Proxy updateView(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.updateView(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromSelectColumnChanges(selectColumns));
    }

    @Override
    public PartitionedTable.Proxy update(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.update(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromSelectColumnChanges(selectColumns));
    }

    @Override
    public PartitionedTable.Proxy lazyUpdate(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.lazyUpdate(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromSelectColumnChanges(selectColumns));
    }

    @Override
    public PartitionedTable.Proxy select(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.select(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromRetentions(selectColumns));
    }

    @Override
    public PartitionedTable.Proxy naturalJoin(
            final TableOperations<?, ?> rightTable,
            final Collection<? extends JoinMatch> columnsToMatch,
            final Collection<? extends JoinAddition> columnsToAdd,
            final NaturalJoinType joinType) {
        // naturalJoin does not permit right columns to conflict with left columns
        return complexLhsColumnPreservingTransform(rightTable,
                (ct, ot) -> ct.naturalJoin(ot, columnsToMatch, columnsToAdd, joinType),
                columnsToMatch);
    }

    @Override
    public PartitionedTable.Proxy exactJoin(TableOperations<?, ?> rightTable,
            Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd) {
        // exactJoin does not permit right columns to conflict with left columns
        return complexLhsColumnPreservingTransform(rightTable,
                (ct, ot) -> ct.exactJoin(ot, columnsToMatch, columnsToAdd), columnsToMatch);
    }

    @Override
    public PartitionedTable.Proxy join(TableOperations<?, ?> rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd) {
        return join(rightTable, columnsToMatch, columnsToAdd, CrossJoinHelper.DEFAULT_NUM_RIGHT_BITS_TO_RESERVE);
    }

    @Override
    public PartitionedTable.Proxy join(TableOperations<?, ?> rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd, int reserveBits) {
        // join does not permit right columns to conflict with left columns
        return complexLhsColumnPreservingTransform(rightTable,
                (ct, ot) -> ct.join(ot, columnsToMatch, columnsToAdd, reserveBits),
                columnsToMatch);
    }

    @Override
    public PartitionedTable.Proxy asOfJoin(TableOperations<?, ?> rightTable,
            Collection<? extends JoinMatch> exactMatches,
            AsOfJoinMatch asOfMatch, Collection<? extends JoinAddition> columnsToAdd) {
        // aj does not permit right columns to conflict with left columns
        return complexLhsColumnPreservingTransform(rightTable,
                (ct, ot) -> ct.asOfJoin(ot, exactMatches, asOfMatch, columnsToAdd),
                exactMatches);
    }

    @Override
    public PartitionedTable.Proxy rangeJoin(TableOperations<?, ?> rightTable,
            Collection<? extends JoinMatch> exactMatches,
            RangeJoinMatch rangeMatch, Collection<? extends Aggregation> aggregations) {
        // rangeJoin does permit overwriting columns; with enough complexity that we are not going to preserve our keys
        return complexTransform(rightTable, (ct, ot) -> ct.rangeJoin(ot, exactMatches, rangeMatch, aggregations),
                exactMatches, Collections.emptySet());
    }

    @Override
    public PartitionedTable.Proxy aggAllBy(AggSpec spec, ColumnName... groupByColumns) {
        // Note: we assume the key columns are transformed
        return basicTransform(true, ct -> ct.aggAllBy(spec, groupByColumns), Collections.emptySet());
    }

    @Override
    public PartitionedTable.Proxy aggBy(Collection<? extends Aggregation> aggregations, boolean preserveEmpty,
            TableOperations<?, ?> initialGroups, Collection<? extends ColumnName> groupByColumns) {
        // Note: we assume the key columns are transformed
        if (initialGroups == null) {
            return basicTransform(
                    true,
                    ct -> ct.aggBy(aggregations, preserveEmpty, null, groupByColumns), Collections.emptySet());
        }
        if (initialGroups instanceof Table) {
            // Force a consistent view of initial groups table to be used for all current and future constituents
            final Table initialGroupsTable = LivenessScopeStack.computeEnclosed(
                    () -> ((Table) initialGroups).selectDistinct(groupByColumns).snapshot(),
                    ((Table) initialGroups).isRefreshing(),
                    Table::isRefreshing);
            return basicTransform(
                    true,
                    ct -> ct.aggBy(aggregations, preserveEmpty, initialGroupsTable, groupByColumns),
                    Collections.emptySet());
        }
        if (initialGroups instanceof PartitionedTable.Proxy) {
            return complexTransform(
                    true,
                    initialGroups,
                    (ct, ot) -> ct.aggBy(aggregations, preserveEmpty, ot, groupByColumns),
                    null,
                    groupByColumns.stream().map(ColumnName::name).collect(Collectors.toList()));
        }
        throw onUnexpectedTableOperations(initialGroups);
    }

    @Override
    public PartitionedTable.Proxy updateBy(UpdateByControl control, Collection<? extends UpdateByOperation> operations,
            Collection<? extends ColumnName> byColumns) {
        final UpdateBy.UpdateByOperatorCollection collection = UpdateBy.UpdateByOperatorCollection
                .from(target.constituentDefinition(), control, operations, byColumns);
        return basicTransform(false, ct -> UpdateBy.updateBy((QueryTable) ct, collection.copy(), control),
                collection.getPreservedColumnNames());
    }

    @Override
    public PartitionedTable.Proxy selectDistinct() {
        return basicColumnPreservingTransform(Table::selectDistinct);
    }

    @Override
    public PartitionedTable.Proxy selectDistinct(Collection<? extends Selectable> columns) {
        final Collection<SelectColumn> selectColumns = toSelectColumns(columns);
        return basicTransform(false, ct -> ct.selectDistinct(SelectColumn.copyFrom(selectColumns)),
                computePreservedKeyColumnsFromRetentions(selectColumns));
    }

    @Override
    public PartitionedTable.Proxy ungroup(boolean nullFill, Collection<? extends ColumnName> columnsToUngroup) {
        final Collection<String> retainedColumns;
        if (columnsToUngroup.isEmpty()) {
            // all vectors and arrays change
            final Set<String> changedColumns =
                    target.constituentDefinition().getColumns().stream().filter(cd -> cd.getComponentType() != null)
                            .map(ColumnDefinition::getName).collect(Collectors.toUnmodifiableSet());
            retainedColumns = computePreservedKeyColumnsFromChanges(changedColumns);
        } else {
            retainedColumns = computePreservedKeyColumnsFromColumnNameChanges(columnsToUngroup);
        }
        return basicTransform(false, ct -> ct.ungroup(nullFill, columnsToUngroup), retainedColumns);
    }

    @Override
    public PartitionedTable.Proxy dropColumns(String... columnNames) {
        return basicTransform(false, ct -> ct.dropColumns(columnNames),
                computePreservedKeyColumnsFromChanges(Set.of(columnNames)));
    }

    // endregion TableOperations Implementation
}
