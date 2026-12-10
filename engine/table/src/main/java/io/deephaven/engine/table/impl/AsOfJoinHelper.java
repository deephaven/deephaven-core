//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.base.MathUtil;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.*;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.sized.SizedBooleanChunk;
import io.deephaven.chunk.sized.SizedChunk;
import io.deephaven.chunk.sized.SizedLongChunk;
import io.deephaven.chunk.util.hashing.ChunkEquals;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.asofjoin.ChunkedAjUtils;
import io.deephaven.engine.table.impl.asofjoin.RightIncrementalAsOfJoinStateManagerTypedBase;
import io.deephaven.engine.table.impl.asofjoin.RightIncrementalHashedAsOfJoinStateManager;
import io.deephaven.engine.table.impl.asofjoin.StaticAsOfJoinStateManagerTypedBase;
import io.deephaven.engine.table.impl.asofjoin.StaticHashedAsOfJoinStateManager;
import io.deephaven.engine.table.impl.by.typed.TypedHasherFactory;
import io.deephaven.engine.table.impl.asofjoin.BucketedChunkedAjMergedListener;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.exceptions.MismatchedJoinKeyException;
import io.deephaven.engine.liveness.LivenessManager;
import io.deephaven.engine.liveness.LivenessScope;
import io.deephaven.engine.table.impl.join.JoinListenerRecorder;
import io.deephaven.engine.table.impl.asofjoin.ZeroKeyChunkedAjMergedListener;
import io.deephaven.engine.table.impl.sort.LongSortKernel;
import io.deephaven.engine.table.impl.sources.*;
import io.deephaven.engine.table.impl.sources.regioned.kernel.BinarySearchKernelHelper;
import io.deephaven.engine.table.impl.ssa.ChunkSsaStamp;
import io.deephaven.engine.table.impl.ssa.SegmentedSortedArray;
import io.deephaven.engine.table.impl.ssa.SsaSsaStamp;
import io.deephaven.engine.table.impl.util.RowRedirection;
import io.deephaven.engine.table.impl.util.SingleValueRowRedirection;
import io.deephaven.engine.table.impl.util.SizedSafeCloseable;
import io.deephaven.engine.table.impl.util.WritableRowRedirection;
import io.deephaven.engine.table.impl.util.compact.CompactKernel;
import io.deephaven.engine.table.impl.util.compact.LongCompactKernel;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import javax.annotation.OverridingMethodsMustInvokeSuper;
import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;

public class AsOfJoinHelper {

    private AsOfJoinHelper() {} // static use only

    static Table asOfJoin(QueryTable leftTable, QueryTable rightTable, MatchPair[] columnsToMatch,
            MatchPair[] columnsToAdd, SortingOrder order, boolean disallowExactMatch) {
        final JoinControl joinControl = new JoinControl();
        return asOfJoin(joinControl, leftTable, rightTable, columnsToMatch, columnsToAdd, order, disallowExactMatch);
    }

    static Table asOfJoin(JoinControl control, QueryTable leftTable, QueryTable rightTable, MatchPair[] columnsToMatch,
            MatchPair[] columnsToAdd, SortingOrder order, boolean disallowExactMatch) {
        final QueryTable result;
        // Keeps the data indexes the join uses live, and strongly reachable, until its initialization is complete,
        // since the join references only their tables, and an index that is collected releases its table
        final LivenessScope dataIndexOwner = new LivenessScope(true);
        try {
            result = asOfJoinInternal(control, dataIndexOwner, leftTable, rightTable, columnsToMatch, columnsToAdd,
                    order, disallowExactMatch);
        } finally {
            dataIndexOwner.release();
        }
        leftTable.maybeCopyColumnDescriptions(result, rightTable, columnsToMatch, columnsToAdd);
        leftTable.copyAttributes(result, BaseTable.CopyAttributeOperation.Join);
        // with a static right table, a result row changes only when its left row does
        if (!rightTable.isRefreshing()) {
            if (leftTable.isAddOnly()) {
                result.setAttribute(Table.ADD_ONLY_TABLE_ATTRIBUTE, true);
            }
            if (leftTable.isAppendOnly()) {
                result.setAttribute(Table.APPEND_ONLY_TABLE_ATTRIBUTE, true);
            }
        }
        return result;
    }

    private static QueryTable asOfJoinInternal(JoinControl control, LivenessManager dataIndexOwner,
            QueryTable leftTable, QueryTable rightTable, MatchPair[] columnsToMatch, MatchPair[] columnsToAdd,
            SortingOrder order, boolean disallowExactMatch) {
        QueryTable.checkJoinInputsNotFailed(leftTable, rightTable);
        QueryTable.checkInitiateBinaryOperation(leftTable, rightTable);

        if (columnsToMatch.length == 0) {
            throw new IllegalArgumentException("aj() requires at least one column to match!");
        }

        checkColumnConflicts(leftTable, columnsToAdd);

        final MatchPair stampPair = columnsToMatch[columnsToMatch.length - 1];

        final int keyColumnCount = columnsToMatch.length - 1;

        final ColumnSource<?>[] originalLeftSources = Arrays.stream(columnsToMatch).limit(keyColumnCount)
                .map(mp -> leftTable.getColumnSource(mp.leftColumn)).toArray(ColumnSource[]::new);
        final ColumnSource<?>[] originalRightSources = Arrays.stream(columnsToMatch).limit(keyColumnCount)
                .map(mp -> rightTable.getColumnSource(mp.rightColumn)).toArray(ColumnSource[]::new);
        for (int ii = 0; ii < keyColumnCount; ++ii) {
            final Class<?> leftType = originalLeftSources[ii].getType();
            final Class<?> rightType = originalRightSources[ii].getType();
            if (leftType != rightType) {
                if (leftType.getName().equals(rightType.getName())) {
                    // identical names would print the same type twice, so report where each side's class came from
                    throw new MismatchedJoinKeyException("Mismatched join types in " + columnsToMatch[ii]
                            + ", but both sides have the same name '" + leftType.getName()
                            + "'. Was the class redefined or one side loaded from a different classloader? Left type classloader: "
                            + leftType.getClassLoader() + ", right type classloader: " + rightType.getClassLoader());
                }
                throw new MismatchedJoinKeyException(
                        "Mismatched join types, " + columnsToMatch[ii] + ": " + leftType + " != " + rightType);
            }
        }

        final ColumnSource<?> originalLeftStampSource = leftTable.getColumnSource(stampPair.leftColumn());
        final ColumnSource<?> originalRightStampSource = rightTable.getColumnSource(stampPair.rightColumn());
        final Class<?> leftStampType = originalLeftStampSource.getType();
        final Class<?> rightStampType = originalRightStampSource.getType();
        if (leftStampType != rightStampType) {
            throw new MismatchedJoinKeyException("Can not " + (order == SortingOrder.Descending ? "raj" : "aj")
                    + "() with different stamp types: left=" + leftStampType + ", right=" + rightStampType);
        }
        // the stamp kernels and SSAs order by the natural order of the stamp type, as sort does
        if (!leftStampType.isPrimitive() && !Comparable.class.isAssignableFrom(leftStampType)) {
            throw new NotSortableColumnException("Can not " + (order == SortingOrder.Descending ? "raj" : "aj")
                    + "() with stamp " + stampPair + ", " + leftStampType + " is not a sortable type");
        }

        if (!leftTable.isRefreshing() && leftTable.isEmpty()) {
            return makeResult(leftTable, rightTable, new SingleValueRowRedirection(RowSequence.NULL_ROW_KEY),
                    columnsToAdd, false);
        }

        // each pair of matched columns is reinterpreted to a primitive only when both sides can be, so that the two
        // sides always share a representation
        final ColumnSource<?>[] leftSources = new ColumnSource[keyColumnCount];
        final ColumnSource<?>[] rightSources = new ColumnSource[keyColumnCount];
        for (int ii = 0; ii < keyColumnCount; ++ii) {
            final ColumnSource<?> leftConverted = ReinterpretUtils.maybeConvertToPrimitive(originalLeftSources[ii]);
            final ColumnSource<?> rightConverted = ReinterpretUtils.maybeConvertToPrimitive(originalRightSources[ii]);
            final boolean convertBoth =
                    leftConverted != originalLeftSources[ii] && rightConverted != originalRightSources[ii];
            leftSources[ii] = convertBoth ? leftConverted : originalLeftSources[ii];
            rightSources[ii] = convertBoth ? rightConverted : originalRightSources[ii];
        }

        final ColumnSource<?> leftStampConverted = ReinterpretUtils.maybeConvertToPrimitive(originalLeftStampSource);
        final ColumnSource<?> rightStampConverted = ReinterpretUtils.maybeConvertToPrimitive(originalRightStampSource);
        final boolean convertStamps =
                leftStampConverted != originalLeftStampSource && rightStampConverted != originalRightStampSource;
        final ColumnSource<?> leftStampSource = convertStamps ? leftStampConverted : originalLeftStampSource;
        final ColumnSource<?> rightStampSource = convertStamps ? rightStampConverted : originalRightStampSource;
        // every SSA, stamp and dup compact kernel of this join is created with this single decision
        final boolean stampEqualsConsistent =
                BinarySearchKernelHelper.compareConsistentWithEquality(rightStampSource.getType());

        final WritableRowRedirection rowRedirection = JoinRowRedirection.makeRowRedirection(control, leftTable);
        if (keyColumnCount == 0) {
            return zeroKeyAj(control, leftTable, rightTable, columnsToAdd, stampPair, leftStampSource,
                    originalRightStampSource, rightStampSource, order, disallowExactMatch, stampEqualsConsistent,
                    rowRedirection);
        }

        if (rightTable.isRefreshing()) {
            if (leftTable.isRefreshing()) {
                return bothIncrementalAj(control, dataIndexOwner, leftTable, rightTable, columnsToMatch, columnsToAdd,
                        order,
                        disallowExactMatch, stampPair, originalLeftSources, leftSources, originalRightSources,
                        rightSources, leftStampSource, originalRightStampSource, rightStampSource,
                        stampEqualsConsistent, rowRedirection);
            }
            return rightTickingLeftStaticAj(control, dataIndexOwner, leftTable, rightTable, columnsToMatch,
                    columnsToAdd, order,
                    disallowExactMatch, stampPair, originalLeftSources, leftSources, originalRightSources, rightSources,
                    leftStampSource, originalRightStampSource, rightStampSource, stampEqualsConsistent, rowRedirection);
        } else {
            return rightStaticAj(control, dataIndexOwner, leftTable, rightTable, columnsToMatch, columnsToAdd, order,
                    disallowExactMatch, stampPair, originalLeftSources, leftSources, originalRightSources, rightSources,
                    leftStampSource, originalRightStampSource, rightStampSource, stampEqualsConsistent, rowRedirection);
        }
    }

    @NotNull
    private static QueryTable rightStaticAj(JoinControl control,
            LivenessManager dataIndexOwner,
            QueryTable leftTable,
            QueryTable rightTable,
            MatchPair[] columnsToMatch,
            MatchPair[] columnsToAdd,
            SortingOrder order,
            boolean disallowExactMatch,
            MatchPair stampPair,
            ColumnSource<?>[] originalLeftSources,
            ColumnSource<?>[] leftSources,
            ColumnSource<?>[] originalRightSources,
            ColumnSource<?>[] rightSources,
            ColumnSource<?> leftStampSource,
            ColumnSource<?> originalRightStampSource,
            ColumnSource<?> rightStampSource,
            boolean stampEqualsConsistent,
            WritableRowRedirection rowRedirection) {

        // region This block is mostly copied to other entry points
        final DataIndex leftCandidateIndex = control.dataIndexToUse(leftTable, originalLeftSources, dataIndexOwner);
        final ColumnSource<?>[] leftIndexKeySources =
                dataIndexKeySources(leftCandidateIndex, originalLeftSources, leftSources);
        final DataIndex leftDataIndex = leftIndexKeySources == null ? null : leftCandidateIndex;
        final Table leftDataIndexTable = leftDataIndex == null ? null : leftDataIndex.table();
        final DataIndex rightCandidateIndex = control.dataIndexToUse(rightTable, originalRightSources, dataIndexOwner);
        final ColumnSource<?>[] rightIndexKeySources =
                dataIndexKeySources(rightCandidateIndex, originalRightSources, rightSources);
        final DataIndex rightDataIndex = rightIndexKeySources == null ? null : rightCandidateIndex;
        final Table rightDataIndexTable = rightDataIndex == null ? null : rightDataIndex.table();
        final JoinControl.BuildParameters buildParameters =
                control.buildParameters(leftTable, leftDataIndexTable, rightTable, rightDataIndexTable);

        final RowSet leftRowSetToUse;
        final ColumnSource<?>[] leftSourcesToUse;
        final RowSet rightRowSetToUse;
        final ColumnSource<?>[] rightSourcesToUse;

        if (leftDataIndexTable != null) {
            Assert.neq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.LeftInput);
            leftRowSetToUse = leftDataIndexTable.getRowSet();
            leftSourcesToUse = leftIndexKeySources;
        } else {
            leftRowSetToUse = leftTable.getRowSet();
            leftSourcesToUse = leftSources;
        }
        if (rightDataIndexTable != null) {
            Assert.neq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.RightInput);
            rightRowSetToUse = rightDataIndexTable.getRowSet();
            rightSourcesToUse = rightIndexKeySources;
        } else {
            rightRowSetToUse = rightTable.getRowSet();
            rightSourcesToUse = rightSources;
        }
        // endregion This block is mostly copied to other entry points

        // the build reserves room for a whole chunk of new entries before each chunk, so the table starts large enough
        // to hold the first build chunk at the maximum load factor
        final boolean buildFromLeft = buildParameters.firstBuildFrom() == JoinControl.BuildParameters.From.LeftInput
                || buildParameters.firstBuildFrom() == JoinControl.BuildParameters.From.LeftDataIndex;
        final long firstBuildChunkSize =
                Math.min(JoinControl.CHUNK_SIZE, (buildFromLeft ? leftRowSetToUse : rightRowSetToUse).size());
        final int hashTableSize = (int) Math.min(JoinControl.MAX_TABLE_SIZE,
                Math.max(buildParameters.hashTableSize(), MathUtil.roundUpPowerOf2(
                        (long) Math.ceil(firstBuildChunkSize / control.getMaximumLoadFactor()))));
        final StaticHashedAsOfJoinStateManager asOfJoinStateManager = TypedHasherFactory.make(
                StaticAsOfJoinStateManagerTypedBase.class, leftSources, originalLeftSources,
                hashTableSize, control.getMaximumLoadFactor(), control.getTargetLoadFactor());
        final IntegerArraySource slots = new IntegerArraySource();

        final int slotCount;
        switch (buildParameters.firstBuildFrom()) {
            case LeftInput:
            case LeftDataIndex:
                slotCount = asOfJoinStateManager.buildFromLeftSide(leftRowSetToUse, leftSourcesToUse, slots);
                asOfJoinStateManager.probeRight(rightRowSetToUse, rightSourcesToUse);
                break;
            case RightInput:
            case RightDataIndex:
                slotCount = asOfJoinStateManager.buildFromRightSide(rightRowSetToUse, rightSourcesToUse, slots);
                asOfJoinStateManager.probeLeft(leftRowSetToUse, leftSourcesToUse);
                break;
            default:
                // noinspection DataFlowIssue
                throw Assert.statementNeverExecuted("Unknown build from " + buildParameters.firstBuildFrom());
        }

        if (rightDataIndex != null) {
            asOfJoinStateManager.populateRightRowSetsFromIndexTable(slots, slotCount, rightDataIndex.rowSetColumn());
        } else {
            asOfJoinStateManager.convertRightBuildersToRowSet(slots, slotCount);
        }
        final ArrayValuesCache arrayValuesCache = leftTable.isRefreshing()
                ? new ArrayValuesCache(asOfJoinStateManager.getTableSize())
                : null;
        final ColumnSource<RowSet> leftDataIndexRowSetColumn = leftDataIndexTable != null
                ? leftDataIndex.rowSetColumn()
                : null;
        // a static left table never reads a right row set again, and a failed build discards them all; a refreshing
        // left table keeps the right row sets of buckets it may stamp later
        boolean initialStampsComplete = false;
        try {
            try (final AsOfStampContext stampContext = new AsOfStampContext(order, disallowExactMatch, leftStampSource,
                    rightStampSource, originalRightStampSource, stampEqualsConsistent);
                    final ResettableWritableLongChunk<RowKeys> keyChunk =
                            ResettableWritableLongChunk.makeResettableChunk();
                    final ResettableWritableChunk<Values> valuesChunk =
                            rightStampSource.getChunkType().makeResettableWritableChunk()) {
                for (int slotIndex = 0; slotIndex < slotCount; ++slotIndex) {
                    final int slot = slots.getInt(slotIndex);
                    try (final RowSet slotLeftRowSet = asOfJoinStateManager.getLeftRowSet(slot)) {
                        if (slotLeftRowSet == null || slotLeftRowSet.isEmpty()) {
                            continue;
                        }

                        final RowSet rightRowSet = asOfJoinStateManager.getRightRowset(slot);
                        if (rightRowSet == null || rightRowSet.isEmpty()) {
                            continue;
                        }

                        // the slot's row set is built here and owned by this loop; a data index row set belongs to the
                        // index and outlives it
                        final RowSet leftRowSet;
                        if (leftDataIndexRowSetColumn != null) {
                            Assert.eq(slotLeftRowSet.size(), "Indexed left row set size", 1);
                            leftRowSet = leftDataIndexRowSetColumn.get(slotLeftRowSet.get(0));
                        } else {
                            leftRowSet = slotLeftRowSet;
                        }

                        if (arrayValuesCache != null) {
                            processLeftSlotWithRightCache(stampContext, leftRowSet, rightRowSet, rowRedirection,
                                    rightStampSource, keyChunk, valuesChunk, arrayValuesCache, slot);
                        } else {
                            stampContext.processEntry(leftRowSet, rightRowSet, rowRedirection);
                        }
                        // the slot's right stamps are now either consumed or cached, so its row set is no longer read
                        asOfJoinStateManager.releaseRightRowSet(slot);
                    }
                }
            }
            initialStampsComplete = true;
        } finally {
            if (!initialStampsComplete || !leftTable.isRefreshing()) {
                for (int slotIndex = 0; slotIndex < slotCount; ++slotIndex) {
                    asOfJoinStateManager.releaseRightRowSet(slots.getInt(slotIndex));
                }
            }
        }

        final QueryTable result =
                makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, leftTable.isRefreshing());
        if (!leftTable.isRefreshing()) {
            return result;
        }

        final ModifiedColumnSet leftKeysOrStamps =
                leftTable.newModifiedColumnSet(MatchPair.getLeftColumns(columnsToMatch));
        final IntegerArraySource updatedSlots = new IntegerArraySource();
        final ModifiedColumnSet allRightColumns = result.newModifiedColumnSet(MatchPair.getLeftColumns(columnsToAdd));
        final ModifiedColumnSet.Transformer leftTransformer =
                leftTable.newModifiedColumnSetTransformer(result, leftTable.getDefinition().getColumnNamesArray());

        leftTable.addUpdateListener(new BaseTable.ListenerImpl(makeListenerDescription(columnsToMatch,
                stampPair, columnsToAdd, order == SortingOrder.Descending, disallowExactMatch), leftTable, result) {
            @Override
            public void onUpdate(TableUpdate upstream) {
                rowRedirection.removeAll(upstream.removed());
                rowRedirection.releaseVacatedStorage(upstream.removed(), upstream.shifted(), leftTable.getRowSet());

                final boolean keysModified = upstream.modifiedColumnSet().containsAny(leftKeysOrStamps);

                final RowSet restampKeys;
                if (keysModified) {
                    rowRedirection.removeAll(upstream.getModifiedPreShift());
                    restampKeys = upstream.modified().union(upstream.added());
                } else {
                    restampKeys = upstream.added();
                }

                try (final SafeCloseable ignored = keysModified ? restampKeys : null) {
                    rowRedirection.applyShift(leftTable.getRowSet().prev(), upstream.shifted());

                    if (restampKeys.isNonempty()) {
                        // no restamped row is redirected at this point: added rows are new, and modified rows were
                        // removed above
                        final int slotCount = asOfJoinStateManager.probeLeft(restampKeys, leftSources, updatedSlots);

                        try (final AsOfStampContext stampContext = new AsOfStampContext(order, disallowExactMatch,
                                leftStampSource, rightStampSource, originalRightStampSource, stampEqualsConsistent);
                                final ResettableWritableLongChunk<RowKeys> keyChunk =
                                        ResettableWritableLongChunk.makeResettableChunk();
                                final ResettableWritableChunk<Values> valuesChunk =
                                        rightStampSource.getChunkType().makeResettableWritableChunk()) {
                            for (int ii = 0; ii < slotCount; ++ii) {
                                final int slot = updatedSlots.getInt(ii);

                                try (final RowSet leftRowSet = asOfJoinStateManager.getLeftRowSet(slot)) {
                                    final RowSet rightRowSet = asOfJoinStateManager.getRightRowset(slot);
                                    assert arrayValuesCache != null;
                                    // a refreshing left table is joined to a table built from the static right side,
                                    // so a bucket the left probe reports has right rows: its row set, or once that is
                                    // released, its cached stamps
                                    if (rightRowSet == null) {
                                        Assert.neqNull(arrayValuesCache.getKeys(slot), "cached right stamp keys");
                                    }
                                    try {
                                        processLeftSlotWithRightCache(stampContext, leftRowSet, rightRowSet,
                                                rowRedirection, rightStampSource, keyChunk, valuesChunk,
                                                arrayValuesCache, slot);
                                    } finally {
                                        // a failed update fails the result, which never stamps this bucket again
                                        asOfJoinStateManager.releaseRightRowSet(slot);
                                    }
                                }
                            }
                        }
                    }

                    final TableUpdateImpl downstream =
                            TableUpdateImpl.copy(upstream, result.getModifiedColumnSetForUpdates());
                    leftTransformer.clearAndTransform(upstream.modifiedColumnSet(), downstream.modifiedColumnSet());
                    if (keysModified) {
                        downstream.modifiedColumnSet().setAll(allRightColumns);
                    }

                    result.notifyListeners(downstream);
                }
            }
        });
        return result;
    }

    private static void checkColumnConflicts(QueryTable leftTable, MatchPair[] columnsToAdd) {
        final Set<String> rightColumnsToAdd = new HashSet<>(Arrays.asList(MatchPair.getLeftColumns(columnsToAdd)));
        rightColumnsToAdd.retainAll(leftTable.getDefinition().getColumnNames());
        if (!rightColumnsToAdd.isEmpty()) {
            throw new RuntimeException("Conflicting column names " + rightColumnsToAdd);
        }
    }

    private static class ArrayValuesCache {
        final ObjectArraySource<long[]> cacheStampKeys;
        final ObjectArraySource<Object> cacheStampValues;

        private ArrayValuesCache(int size) {
            cacheStampKeys = new ObjectArraySource<>(long[].class);
            cacheStampValues = new ObjectArraySource<>(Object.class);

            cacheStampKeys.ensureCapacity(size);
            cacheStampValues.ensureCapacity(size);
        }

        long[] getKeys(long slot) {
            return cacheStampKeys.get(slot);
        }

        Object getValues(long slot) {
            return cacheStampValues.get(slot);
        }

        void setKeysAndValues(long slot, long[] keyIndices, Object StampArray) {
            cacheStampKeys.set(slot, keyIndices);
            cacheStampValues.set(slot, StampArray);
        }
    }

    private static void processLeftSlotWithRightCache(AsOfStampContext stampContext,
            RowSet leftRowSet, RowSet rightRowSet, WritableRowRedirection rowRedirection,
            ColumnSource<?> rightStampSource,
            ResettableWritableLongChunk<RowKeys> keyChunk, ResettableWritableChunk<Values> valuesChunk,
            ArrayValuesCache arrayValuesCache,
            long slot) {
        final long[] rightStampKeys = arrayValuesCache.getKeys(slot);
        if (rightStampKeys == null) {
            final int rightSize = rightRowSet.intSize();
            long[] keyIndices = new long[rightSize];

            Object rightStampArray = rightStampSource.getChunkType().makeArray(rightSize);

            keyChunk.resetFromTypedArray(keyIndices, 0, rightSize);
            valuesChunk.resetFromArray(rightStampArray, 0, rightSize);

            stampContext.getAndCompactStamps(rightRowSet, keyChunk, valuesChunk);

            if (keyChunk.size() < rightSize) {
                // we will hold onto these things "forever", so we would like to avoid making them too large
                keyIndices = Arrays.copyOf(keyIndices, keyChunk.size());
                final Object compactedRightValues = rightStampSource.getChunkType().makeArray(keyChunk.size());
                // noinspection SuspiciousSystemArraycopy
                System.arraycopy(rightStampArray, 0, compactedRightValues, 0, keyChunk.size());
                rightStampArray = compactedRightValues;

                keyChunk.resetFromTypedArray(keyIndices, 0, keyChunk.size());
                valuesChunk.resetFromArray(rightStampArray, 0, keyChunk.size());
            }

            arrayValuesCache.setKeysAndValues(slot, keyIndices, rightStampArray);
        } else {
            keyChunk.resetFromTypedArray(rightStampKeys, 0, rightStampKeys.length);
            valuesChunk.resetFromArray(arrayValuesCache.getValues(slot), 0, rightStampKeys.length);
        }

        stampContext.processEntry(leftRowSet, valuesChunk, keyChunk, rowRedirection);
    }

    /**
     * If the asOfJoinStateManager is null, it means we are passing in the leftRowSet. If the leftRowSet is null; we are
     * passing in the asOfJoinStateManager and should obtain the leftRowSet from the state manager if necessary.
     */
    private static void getCachedLeftStampsAndKeys(RightIncrementalHashedAsOfJoinStateManager asOfJoinStateManager,
            RowSet leftRowSet,
            ColumnSource<?> leftStampSource,
            SizedSafeCloseable<ChunkSource.FillContext> fillContext,
            SizedSafeCloseable<LongSortKernel<Values, RowKeys>> sortContext,
            ResettableWritableLongChunk<RowKeys> keyChunk, ResettableWritableChunk<Values> valuesChunk,
            ArrayValuesCache arrayValuesCache,
            int slot) {
        final long[] leftStampKeys = arrayValuesCache.getKeys(slot);
        if (leftStampKeys == null) {
            // a row set fetched here is owned locally and released once its values are cached, while one supplied by
            // the caller belongs to the caller. Every slot is built from the left side and cached by the initial pass,
            // and nothing afterwards inserts a slot, so a caller that supplies no row set is only reached for a slot
            // that already holds one.
            final RowSet ownedLeftRowSet;
            if (leftRowSet == null) {
                ownedLeftRowSet = asOfJoinStateManager.getAndClearLeftRowSet(slot);
                Assert.neqNull(ownedLeftRowSet, "ownedLeftRowSet");
                leftRowSet = ownedLeftRowSet;
            } else {
                ownedLeftRowSet = null;
            }
            try (final RowSet ignored = ownedLeftRowSet) {
                final int leftSize = leftRowSet.intSize();
                final long[] keyIndices = new long[leftSize];

                final Object leftStampArray = leftStampSource.getChunkType().makeArray(leftSize);

                keyChunk.resetFromTypedArray(keyIndices, 0, leftSize);
                valuesChunk.resetFromArray(leftStampArray, 0, leftSize);

                leftRowSet.fillRowKeyChunk(keyChunk);

                leftStampSource.fillChunk(fillContext.ensureCapacity(leftSize), valuesChunk, leftRowSet);

                sortContext.ensureCapacity(leftSize).sort(keyChunk, valuesChunk);

                arrayValuesCache.setKeysAndValues(slot, keyIndices, leftStampArray);
            }
        } else {
            keyChunk.resetFromTypedArray(leftStampKeys, 0, leftStampKeys.length);
            valuesChunk.resetFromArray(arrayValuesCache.getValues(slot), 0, leftStampKeys.length);
        }
    }

    private static QueryTable zeroKeyAj(JoinControl control, QueryTable leftTable, QueryTable rightTable,
            MatchPair[] columnsToAdd, MatchPair stampPair, ColumnSource<?> leftStampSource,
            ColumnSource<?> originalRightStampSource, ColumnSource<?> rightStampSource, SortingOrder order,
            boolean disallowExactMatch, boolean stampEqualsConsistent, final WritableRowRedirection rowRedirection) {
        if (rightTable.isRefreshing() && leftTable.isRefreshing()) {
            return zeroKeyAjBothIncremental(control, leftTable, rightTable, columnsToAdd, stampPair, leftStampSource,
                    rightStampSource, order, disallowExactMatch, stampEqualsConsistent, rowRedirection);
        } else if (rightTable.isRefreshing()) {
            return zeroKeyAjRightIncremental(control, leftTable, rightTable, columnsToAdd, stampPair, leftStampSource,
                    rightStampSource, order, disallowExactMatch, stampEqualsConsistent, rowRedirection);
        } else {
            return zeroKeyAjRightStatic(leftTable, rightTable, columnsToAdd, stampPair, leftStampSource,
                    originalRightStampSource, rightStampSource, order, disallowExactMatch, stampEqualsConsistent,
                    rowRedirection);
        }
    }

    private static QueryTable rightTickingLeftStaticAj(JoinControl control,
            LivenessManager dataIndexOwner,
            QueryTable leftTable,
            QueryTable rightTable,
            MatchPair[] columnsToMatch,
            MatchPair[] columnsToAdd,
            SortingOrder order,
            boolean disallowExactMatch,
            MatchPair stampPair,
            ColumnSource<?>[] originalLeftSources,
            ColumnSource<?>[] leftSources,
            ColumnSource<?>[] originalRightSources,
            ColumnSource<?>[] rightSources,
            ColumnSource<?> leftStampSource,
            ColumnSource<?> originalRightStampSource,
            ColumnSource<?> rightStampSource,
            boolean stampEqualsConsistent,
            WritableRowRedirection rowRedirection) {
        if (leftTable.isRefreshing()) {
            throw new IllegalStateException();
        }

        final boolean reverse = order == SortingOrder.Descending;

        final ChunkType stampChunkType = rightStampSource.getChunkType();
        final Supplier<SegmentedSortedArray> ssaFactory =
                SegmentedSortedArray.makeFactory(stampChunkType, stampEqualsConsistent, reverse,
                        control.rightSsaNodeSize());
        final ChunkSsaStamp chunkSsaStamp = ChunkSsaStamp.make(stampChunkType, stampEqualsConsistent, reverse);

        // region This block is mostly copied from rightStaticAj
        final DataIndex leftCandidateIndex = control.dataIndexToUse(leftTable, originalLeftSources, dataIndexOwner);
        final ColumnSource<?>[] leftIndexKeySources =
                dataIndexKeySources(leftCandidateIndex, originalLeftSources, leftSources);
        final DataIndex leftDataIndex = leftIndexKeySources == null ? null : leftCandidateIndex;
        final Table leftDataIndexTable = leftDataIndex == null ? null : leftDataIndex.table();
        final DataIndex rightCandidateIndex = control.dataIndexToUse(rightTable, originalRightSources, dataIndexOwner);
        final ColumnSource<?>[] rightIndexKeySources =
                dataIndexKeySources(rightCandidateIndex, originalRightSources, rightSources);
        final DataIndex rightDataIndex = rightIndexKeySources == null ? null : rightCandidateIndex;
        final Table rightDataIndexTable = rightDataIndex == null ? null : rightDataIndex.table();
        final JoinControl.BuildParameters buildParameters =
                control.buildParameters(leftTable, leftDataIndexTable, rightTable, rightDataIndexTable);

        final RowSet leftRowSetToUse;
        final ColumnSource<?>[] leftSourcesToUse;
        final RowSet rightRowSetToUse;
        final ColumnSource<?>[] rightSourcesToUse;

        if (leftDataIndexTable != null) {
            Assert.eq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.LeftDataIndex);
            leftRowSetToUse = leftDataIndexTable.getRowSet();
            leftSourcesToUse = leftIndexKeySources;
        } else {
            Assert.eq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.LeftInput);
            leftRowSetToUse = leftTable.getRowSet();
            leftSourcesToUse = leftSources;
        }
        if (rightDataIndexTable != null) {
            rightRowSetToUse = rightDataIndexTable.getRowSet();
            rightSourcesToUse = rightIndexKeySources;
        } else {
            rightRowSetToUse = rightTable.getRowSet();
            rightSourcesToUse = rightSources;
        }
        // endregion This block is mostly copied from rightStaticAj

        final RightIncrementalHashedAsOfJoinStateManager asOfJoinStateManager = TypedHasherFactory.make(
                RightIncrementalAsOfJoinStateManagerTypedBase.class, leftSources, originalLeftSources,
                buildParameters.hashTableSize(), control.getMaximumLoadFactor(), control.getTargetLoadFactor());
        final IntegerArraySource slots = new IntegerArraySource();

        final int slotCount = asOfJoinStateManager.buildFromLeftSide(leftRowSetToUse, leftSourcesToUse, slots);
        asOfJoinStateManager.probeRightInitial(rightRowSetToUse, rightSourcesToUse);

        if (leftDataIndex != null) {
            asOfJoinStateManager.populateLeftRowSetsFromIndexTable(slots, slotCount, leftDataIndex.rowSetColumn());
        }
        if (rightDataIndex != null) {
            asOfJoinStateManager.populateRightRowSetsFromIndexTable(slots, slotCount, rightDataIndex.rowSetColumn());
        }

        final ArrayValuesCache leftValuesCache = new ArrayValuesCache(asOfJoinStateManager.getTableSize());
        final SizedSafeCloseable<LongSortKernel<Values, RowKeys>> sortContext =
                new SizedSafeCloseable<>(size -> LongSortKernel.makeContext(stampChunkType, order, size, true));
        final SizedSafeCloseable<ChunkSource.FillContext> leftStampFillContext =
                new SizedSafeCloseable<>(leftStampSource::makeFillContext);
        final SizedSafeCloseable<ChunkSource.FillContext> rightStampFillContext =
                new SizedSafeCloseable<>(rightStampSource::makeFillContext);
        final SizedChunk<Values> rightValues = new SizedChunk<>(stampChunkType);
        final SizedLongChunk<RowKeys> rightKeyIndices = new SizedLongChunk<>();
        final SizedLongChunk<RowKeys> rightKeysForLeft = new SizedLongChunk<>();

        // the sized contexts are closed on every exit from this block, including an exceptional one; the listener
        // installed below resurrects them on its first use
        try (final ResettableWritableLongChunk<RowKeys> leftKeyChunk =
                ResettableWritableLongChunk.makeResettableChunk();
                final ResettableWritableChunk<Values> leftValuesChunk =
                        rightStampSource.getChunkType().makeResettableWritableChunk();
                sortContext;
                leftStampFillContext;
                rightStampFillContext;
                rightValues;
                rightKeyIndices;
                rightKeysForLeft) {
            for (int slotIndex = 0; slotIndex < slotCount; ++slotIndex) {
                final int slot = slots.getInt(slotIndex);
                try (final RowSet leftRowSet = asOfJoinStateManager.getAndClearLeftRowSet(slot)) {
                    assert leftRowSet != null;
                    assert leftRowSet.isNonempty();

                    final SegmentedSortedArray rightSsa = asOfJoinStateManager.getRightSsa(slot, (rightRowSet) -> {
                        final SegmentedSortedArray ssa = ssaFactory.get();
                        final int slotSize = rightRowSet.intSize();
                        if (slotSize > 0) {
                            rightStampSource.fillChunk(rightStampFillContext.ensureCapacity(slotSize),
                                    rightValues.ensureCapacity(slotSize), rightRowSet);
                            rightRowSet.fillRowKeyChunk(rightKeyIndices.ensureCapacity(slotSize));
                            sortContext.ensureCapacity(slotSize).sort(rightKeyIndices.get(), rightValues.get());
                            ssa.insert(rightValues.get(), rightKeyIndices.get());
                        }
                        return ssa;
                    });

                    getCachedLeftStampsAndKeys(null, leftRowSet, leftStampSource, leftStampFillContext, sortContext,
                            leftKeyChunk, leftValuesChunk, leftValuesCache, slot);

                    if (rightSsa.size() == 0) {
                        continue;
                    }

                    final WritableLongChunk<RowKeys> rightKeysForLeftChunk =
                            rightKeysForLeft.ensureCapacity(leftRowSet.intSize());

                    chunkSsaStamp.processEntry(leftValuesChunk, leftKeyChunk, rightSsa, rightKeysForLeftChunk,
                            disallowExactMatch);

                    for (int ii = 0; ii < leftKeyChunk.size(); ++ii) {
                        final long index = rightKeysForLeftChunk.get(ii);
                        if (index != RowSequence.NULL_ROW_KEY) {
                            rowRedirection.put(leftKeyChunk.get(ii), index);
                        }
                    }
                }
            }
        }

        final QueryTable result = makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, true);

        final ModifiedColumnSet rightMatchColumns =
                rightTable.newModifiedColumnSet(MatchPair.getRightColumns(columnsToMatch));
        final ModifiedColumnSet rightStampColumn = rightTable.newModifiedColumnSet(stampPair.rightColumn());
        final ModifiedColumnSet rightColumnsToAdd =
                rightTable.newModifiedColumnSet(MatchPair.getRightColumns(columnsToAdd));
        final ModifiedColumnSet rightAddedColumns = result.newModifiedColumnSet(MatchPair.getLeftColumns(columnsToAdd));
        final ModifiedColumnSet.Transformer rightTransformer =
                rightTable.newModifiedColumnSetTransformer(result, columnsToAdd);

        final ObjectArraySource<RowSetBuilderSequential> sequentialBuilders =
                new ObjectArraySource<>(RowSetBuilderSequential.class);

        rightTable.addUpdateListener(new BaseTable.ListenerImpl(
                makeListenerDescription(columnsToMatch, stampPair, columnsToAdd, reverse, disallowExactMatch),
                rightTable, result) {
            @Override
            public void onUpdate(TableUpdate upstream) {
                final TableUpdateImpl downstream = new TableUpdateImpl();
                downstream.added = RowSetFactory.empty();
                downstream.removed = RowSetFactory.empty();
                downstream.shifted = RowSetShiftData.EMPTY;
                downstream.modifiedColumnSet = result.getModifiedColumnSetForUpdates();
                downstream.modifiedColumnSet().clear();

                final boolean keysModified = upstream.modifiedColumnSet().containsAny(rightMatchColumns);
                final boolean stampModified = upstream.modifiedColumnSet().containsAny(rightStampColumn);

                final RowSetBuilderRandom modifiedBuilder = RowSetFactory.builderRandom();

                final RowSet restampRemovals;
                final RowSet restampAdditions;
                if (keysModified || stampModified) {
                    restampAdditions = upstream.added().union(upstream.modified());
                    restampRemovals = upstream.removed().union(upstream.getModifiedPreShift());
                } else {
                    restampAdditions = upstream.added();
                    restampRemovals = upstream.removed();
                }

                try (final SafeCloseable ignoredAdditions = keysModified || stampModified ? restampAdditions : null;
                        final SafeCloseable ignoredRemovals = keysModified || stampModified ? restampRemovals : null;
                        final ChunkSsaStamp.RestampContext restampContext =
                                new ChunkSsaStamp.RestampContext(rowRedirection)) {
                    // We first do a probe pass, adding all of the removals to a builder in the as of join state manager
                    final int removedSlotCount =
                            asOfJoinStateManager.markForRemoval(restampRemovals, rightSources, slots,
                                    sequentialBuilders);

                    // Now that everything is marked, process the removals state by state, just as if we were doing the
                    // zero key case: when removing a row, record the stamp, redirection key, and prior redirection key.
                    // Binary search in the left for the removed key to find the smallest value geq the removed right.
                    // Update all rows with the removed redirection to the previous key.


                    try (final ResettableWritableLongChunk<RowKeys> leftKeyChunk =
                            ResettableWritableLongChunk.makeResettableChunk();
                            final ResettableWritableChunk<Values> leftValuesChunk =
                                    rightStampSource.getChunkType().makeResettableWritableChunk();
                            final SizedLongChunk<RowKeys> priorRedirections = new SizedLongChunk<>()) {
                        for (int slotIndex = 0; slotIndex < removedSlotCount; ++slotIndex) {
                            final int slot = slots.getInt(slotIndex);

                            final SegmentedSortedArray rightSsa = asOfJoinStateManager.getRightSsa(slot);

                            try (final RowSet rightRemoved = sequentialBuilders.get(slotIndex).build()) {
                                sequentialBuilders.set(slotIndex, null);
                                final int slotSize = rightRemoved.intSize();


                                rightStampSource.fillPrevChunk(rightStampFillContext.ensureCapacity(slotSize),
                                        rightValues.ensureCapacity(slotSize), rightRemoved);
                                rightRemoved.fillRowKeyChunk(rightKeyIndices.ensureCapacity(slotSize));
                                sortContext.ensureCapacity(slotSize).sort(rightKeyIndices.get(), rightValues.get());

                                getCachedLeftStampsAndKeys(asOfJoinStateManager, null, leftStampSource,
                                        leftStampFillContext, sortContext, leftKeyChunk, leftValuesChunk,
                                        leftValuesCache, slot);

                                priorRedirections.ensureCapacity(slotSize).setSize(slotSize);

                                rightSsa.removeAndGetPrior(rightValues.get(), rightKeyIndices.get(),
                                        priorRedirections.get());

                                chunkSsaStamp.processRemovals(leftValuesChunk, leftKeyChunk, rightValues.get(),
                                        rightKeyIndices.get(), priorRedirections.get(), rowRedirection, restampContext,
                                        disallowExactMatch);
                            }
                        }
                    }

                    // After all the removals are done, we do the shifts
                    if (upstream.shifted().nonempty()) {
                        final RowSet prevRowSet = rightTable.getRowSet().prev();
                        try (final RowSet relevantShiftedRows = ChunkedAjUtils.relevantShiftedRows(upstream.shifted(),
                                prevRowSet, restampRemovals)) {
                            if (relevantShiftedRows.isNonempty()) {
                                // every row set probed below is a subset of relevantShiftedRows
                                try (final ResettableWritableLongChunk<RowKeys> leftKeyChunk =
                                        ResettableWritableLongChunk.makeResettableChunk();
                                        final ResettableWritableChunk<Values> leftValuesChunk =
                                                rightStampSource.getChunkType().makeResettableWritableChunk();
                                        final Context shiftProbeContext = asOfJoinStateManager
                                                .makeProbeContext(rightSources, relevantShiftedRows.size())) {
                                    final RowSetShiftData.Iterator sit = upstream.shifted().applyIterator();
                                    while (sit.hasNext()) {
                                        sit.next();
                                        final int shiftedSlots;
                                        try (final RowSet rowSetToShift =
                                                relevantShiftedRows.subSetByKeyRange(sit.beginRange(),
                                                        sit.endRange())) {
                                            if (rowSetToShift.isEmpty()) {
                                                continue;
                                            }

                                            shiftedSlots = asOfJoinStateManager.gatherShiftRowSet(shiftProbeContext,
                                                    rowSetToShift, rightSources, slots, sequentialBuilders);
                                        }

                                        for (int slotIndex = 0; slotIndex < shiftedSlots; ++slotIndex) {
                                            final int slot = slots.getInt(slotIndex);
                                            try (final RowSet slotShiftRowSet =
                                                    sequentialBuilders.get(slotIndex).build()) {
                                                sequentialBuilders.set(slotIndex, null);

                                                final int shiftSize = slotShiftRowSet.intSize();

                                                getCachedLeftStampsAndKeys(asOfJoinStateManager, null, leftStampSource,
                                                        leftStampFillContext, sortContext, leftKeyChunk,
                                                        leftValuesChunk, leftValuesCache, slot);

                                                final SegmentedSortedArray rightSsa =
                                                        asOfJoinStateManager.getRightSsa(slot);
                                                final int chunkSize = Math.min(control.rightChunkSize(), shiftSize);
                                                rightStampFillContext.ensureCapacity(chunkSize);
                                                rightValues.ensureCapacity(chunkSize);
                                                rightKeyIndices.ensureCapacity(chunkSize);
                                                sortContext.ensureCapacity(chunkSize);

                                                if (sit.polarityReversed()) {
                                                    // a positive shift moves the highest row keys first, so no row is
                                                    // shifted onto a key that has yet to be shifted
                                                    for (long endPosition = shiftSize; endPosition > 0; endPosition -=
                                                            chunkSize) {
                                                        try (final RowSet chunkOk =
                                                                slotShiftRowSet.subSetByPositionRange(
                                                                        Math.max(0, endPosition - chunkSize),
                                                                        endPosition)) {
                                                            rightStampSource.fillPrevChunk(rightStampFillContext.get(),
                                                                    rightValues.get(), chunkOk);
                                                            chunkOk.fillRowKeyChunk(rightKeyIndices.get());
                                                            sortContext.get().sort(rightKeyIndices.get(),
                                                                    rightValues.get());
                                                            chunkSsaStamp.applyShift(leftValuesChunk, leftKeyChunk,
                                                                    rightValues.get(), rightKeyIndices.get(),
                                                                    sit.shiftDelta(), rowRedirection,
                                                                    disallowExactMatch);
                                                            rightSsa.applyShiftReverse(rightValues.get(),
                                                                    rightKeyIndices.get(), sit.shiftDelta());
                                                        }
                                                    }
                                                } else {
                                                    try (final RowSequence.Iterator shiftIt =
                                                            slotShiftRowSet.getRowSequenceIterator()) {
                                                        while (shiftIt.hasMore()) {
                                                            final RowSequence chunkOk =
                                                                    shiftIt.getNextRowSequenceWithLength(chunkSize);
                                                            rightStampSource.fillPrevChunk(rightStampFillContext.get(),
                                                                    rightValues.get(), chunkOk);
                                                            chunkOk.fillRowKeyChunk(rightKeyIndices.get());
                                                            sortContext.get().sort(rightKeyIndices.get(),
                                                                    rightValues.get());
                                                            chunkSsaStamp.applyShift(leftValuesChunk, leftKeyChunk,
                                                                    rightValues.get(), rightKeyIndices.get(),
                                                                    sit.shiftDelta(), rowRedirection,
                                                                    disallowExactMatch);
                                                            rightSsa.applyShift(rightValues.get(),
                                                                    rightKeyIndices.get(),
                                                                    sit.shiftDelta());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // next we do the additions
                    final int addedSlotCount =
                            asOfJoinStateManager.probeAdditions(restampAdditions, rightSources, slots,
                                    sequentialBuilders);

                    try (final SizedChunk<Values> nextRightValue = new SizedChunk<>(stampChunkType);
                            final SizedChunk<Values> rightStampChunk = new SizedChunk<>(stampChunkType);
                            final SizedLongChunk<RowKeys> insertedIndices = new SizedLongChunk<>();
                            final SizedBooleanChunk<Any> retainStamps = new SizedBooleanChunk<>();
                            final ResettableWritableLongChunk<RowKeys> leftKeyChunk =
                                    ResettableWritableLongChunk.makeResettableChunk();
                            final ResettableWritableChunk<Values> leftValuesChunk =
                                    rightStampSource.getChunkType().makeResettableWritableChunk()) {
                        final ChunkEquals stampChunkEquals = ChunkEquals.makeEqual(stampChunkType);
                        final CompactKernel stampCompact =
                                CompactKernel.makeCompact(stampChunkType, stampEqualsConsistent);

                        // When adding a row to the right hand side: we need to know which left hand side might be
                        // responsive. If we are a duplicate stamp and not the last one, we ignore it. Next, we should
                        // binary search in the left for the first value >=, everything up until the next extant right
                        // value should be restamped with our value
                        for (int slotIndex = 0; slotIndex < addedSlotCount; ++slotIndex) {
                            final int slot = slots.getInt(slotIndex);

                            final SegmentedSortedArray rightSsa = asOfJoinStateManager.getRightSsa(slot);

                            final int rightSize;
                            try (final RowSet rightAdded = sequentialBuilders.get(slotIndex).build()) {
                                sequentialBuilders.set(slotIndex, null);

                                rightSize = rightAdded.intSize();

                                rightStampSource.fillChunk(rightStampFillContext.ensureCapacity(rightSize),
                                        rightStampChunk.ensureCapacity(rightSize), rightAdded);
                                rightAdded.fillRowKeyChunk(insertedIndices.ensureCapacity(rightSize));
                            }
                            sortContext.ensureCapacity(rightSize).sort(insertedIndices.get(), rightStampChunk.get());

                            final int valuesWithNext = rightSsa.insertAndGetNextValue(rightStampChunk.get(),
                                    insertedIndices.get(), nextRightValue.ensureCapacity(rightSize));

                            final boolean endsWithLastValue = valuesWithNext != rightStampChunk.get().size();
                            if (endsWithLastValue) {
                                Assert.eq(valuesWithNext, "valuesWithNext", rightStampChunk.get().size() - 1,
                                        "rightStampChunk.size() - 1");
                                rightStampChunk.get().setSize(valuesWithNext);
                                stampChunkEquals.notEqual(rightStampChunk.get(), nextRightValue.get(),
                                        retainStamps.ensureCapacity(rightSize));
                                stampCompact.compact(nextRightValue.get(), retainStamps.get());

                                retainStamps.get().setSize(rightSize);
                                retainStamps.get().set(valuesWithNext, true);
                                rightStampChunk.get().setSize(rightSize);
                            } else {
                                // remove duplicates
                                stampChunkEquals.notEqual(rightStampChunk.get(), nextRightValue.get(),
                                        retainStamps.ensureCapacity(rightSize));
                                stampCompact.compact(nextRightValue.get(), retainStamps.get());
                            }
                            LongCompactKernel.compact(insertedIndices.get(), retainStamps.get());
                            stampCompact.compact(rightStampChunk.get(), retainStamps.get());

                            getCachedLeftStampsAndKeys(asOfJoinStateManager, null, leftStampSource,
                                    leftStampFillContext, sortContext, leftKeyChunk, leftValuesChunk, leftValuesCache,
                                    slot);

                            // noinspection unchecked
                            chunkSsaStamp.processInsertion(leftValuesChunk, leftKeyChunk, rightStampChunk.get(),
                                    insertedIndices.get(), nextRightValue.get(), rowRedirection, restampContext,
                                    endsWithLastValue, disallowExactMatch);
                        }

                        // and then finally we handle the case where the keys and stamps were not modified, but we must
                        // identify the responsive modifications; only a modified column that the result adds changes a
                        // responsive row
                        if (!keysModified && !stampModified && upstream.modified().isNonempty()
                                && upstream.modifiedColumnSet().containsAny(rightColumnsToAdd)) {
                            // next we do the additions
                            final int modifiedSlotCount = asOfJoinStateManager.gatherModifications(upstream.modified(),
                                    rightSources, slots, sequentialBuilders);

                            for (int slotIndex = 0; slotIndex < modifiedSlotCount; ++slotIndex) {
                                final int slot = slots.getInt(slotIndex);

                                try (final RowSet rightModified = sequentialBuilders.get(slotIndex).build()) {
                                    sequentialBuilders.set(slotIndex, null);
                                    final int rightSize = rightModified.intSize();

                                    rightStampSource.fillChunk(rightStampFillContext.ensureCapacity(rightSize),
                                            rightValues.ensureCapacity(rightSize), rightModified);
                                    rightModified.fillRowKeyChunk(rightKeyIndices.ensureCapacity(rightSize));
                                    sortContext.ensureCapacity(rightSize).sort(rightKeyIndices.get(),
                                            rightValues.get());

                                    getCachedLeftStampsAndKeys(asOfJoinStateManager, null, leftStampSource,
                                            leftStampFillContext, sortContext, leftKeyChunk, leftValuesChunk,
                                            leftValuesCache, slot);

                                    chunkSsaStamp.findModified(0, leftValuesChunk, leftKeyChunk, rowRedirection,
                                            rightValues.get(), rightKeyIndices.get(), modifiedBuilder,
                                            disallowExactMatch);
                                }
                            }

                            rightTransformer.transform(upstream.modifiedColumnSet(), downstream.modifiedColumnSet());
                        }
                    }

                    SafeCloseable.closeAll(sortContext, leftStampFillContext, rightStampFillContext, rightValues,
                            rightKeyIndices, rightKeysForLeft);

                    restampContext.addRestampedRowsTo(modifiedBuilder);
                    downstream.modified = modifiedBuilder.build();

                    final boolean processedAdditionsOrRemovals = removedSlotCount > 0 || addedSlotCount > 0;
                    if (keysModified || stampModified || processedAdditionsOrRemovals) {
                        downstream.modifiedColumnSet().setAll(rightAddedColumns);
                    }

                    result.notifyListeners(downstream);
                }
            }

            @Override
            protected void destroy() {
                super.destroy();
                getUpdateGraph().runWhenIdle(() -> SafeCloseable.closeAll(sortContext, leftStampFillContext,
                        rightStampFillContext, rightValues, rightKeyIndices, rightKeysForLeft));
            }
        });

        return result;
    }

    public interface SsaFactory extends Function<RowSet, SegmentedSortedArray>, SafeCloseable {
    }

    private static QueryTable bothIncrementalAj(JoinControl control,
            LivenessManager dataIndexOwner,
            QueryTable leftTable,
            QueryTable rightTable,
            MatchPair[] columnsToMatch,
            MatchPair[] columnsToAdd,
            SortingOrder order,
            boolean disallowExactMatch,
            MatchPair stampPair,
            ColumnSource<?>[] originalLeftSources,
            ColumnSource<?>[] leftSources,
            ColumnSource<?>[] originalRightSources,
            ColumnSource<?>[] rightSources,
            ColumnSource<?> leftStampSource,
            ColumnSource<?> originalRightStampSource,
            ColumnSource<?> rightStampSource,
            boolean stampEqualsConsistent,
            WritableRowRedirection rowRedirection) {
        final boolean reverse = order == SortingOrder.Descending;

        final ChunkType stampChunkType = rightStampSource.getChunkType();
        final Supplier<SegmentedSortedArray> leftSsaSupplier =
                SegmentedSortedArray.makeFactory(stampChunkType, stampEqualsConsistent, reverse,
                        control.leftSsaNodeSize());
        final Supplier<SegmentedSortedArray> rightSsaSupplier =
                SegmentedSortedArray.makeFactory(stampChunkType, stampEqualsConsistent, reverse,
                        control.rightSsaNodeSize());
        final SsaSsaStamp ssaSsaStamp = SsaSsaStamp.make(stampChunkType, stampEqualsConsistent, reverse);

        // region This block is mostly copied from rightStaticAj
        final DataIndex leftCandidateIndex = control.dataIndexToUse(leftTable, originalLeftSources, dataIndexOwner);
        final ColumnSource<?>[] leftIndexKeySources =
                dataIndexKeySources(leftCandidateIndex, originalLeftSources, leftSources);
        final DataIndex leftDataIndex = leftIndexKeySources == null ? null : leftCandidateIndex;
        final Table leftDataIndexTable = leftDataIndex == null ? null : leftDataIndex.table();
        final DataIndex rightCandidateIndex = control.dataIndexToUse(rightTable, originalRightSources, dataIndexOwner);
        final ColumnSource<?>[] rightIndexKeySources =
                dataIndexKeySources(rightCandidateIndex, originalRightSources, rightSources);
        final DataIndex rightDataIndex = rightIndexKeySources == null ? null : rightCandidateIndex;
        final Table rightDataIndexTable = rightDataIndex == null ? null : rightDataIndex.table();
        final JoinControl.BuildParameters buildParameters =
                control.buildParameters(leftTable, leftDataIndexTable, rightTable, rightDataIndexTable);

        final RowSet leftRowSetToUse;
        final ColumnSource<?>[] leftSourcesToUse;
        final RowSet rightRowSetToUse;
        final ColumnSource<?>[] rightSourcesToUse;

        if (leftDataIndexTable != null) {
            Assert.neq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.LeftInput);
            leftRowSetToUse = leftDataIndexTable.getRowSet();
            leftSourcesToUse = leftIndexKeySources;
        } else {
            leftRowSetToUse = leftTable.getRowSet();
            leftSourcesToUse = leftSources;
        }
        if (rightDataIndexTable != null) {
            Assert.neq(buildParameters.firstBuildFrom(), "build from", JoinControl.BuildParameters.From.RightInput);
            rightRowSetToUse = rightDataIndexTable.getRowSet();
            rightSourcesToUse = rightIndexKeySources;
        } else {
            rightRowSetToUse = rightTable.getRowSet();
            rightSourcesToUse = rightSources;
        }
        // endregion This block is mostly copied from rightStaticAj

        final RightIncrementalHashedAsOfJoinStateManager asOfJoinStateManager = TypedHasherFactory.make(
                RightIncrementalAsOfJoinStateManagerTypedBase.class, leftSources, originalLeftSources,
                buildParameters.hashTableSize(), control.getMaximumLoadFactor(), control.getTargetLoadFactor());
        final IntegerArraySource slots = new IntegerArraySource();

        int slotCount = asOfJoinStateManager.buildFromLeftSide(leftRowSetToUse, leftSourcesToUse, slots);
        slotCount = asOfJoinStateManager.buildFromRightSide(rightRowSetToUse, rightSourcesToUse, slots, slotCount);

        if (leftDataIndex != null) {
            asOfJoinStateManager.populateLeftRowSetsFromIndexTable(slots, slotCount, leftDataIndex.rowSetColumn());
        }
        if (rightDataIndex != null) {
            asOfJoinStateManager.populateRightRowSetsFromIndexTable(slots, slotCount, rightDataIndex.rowSetColumn());
        }

        // These contexts and chunks will be closed when the SSA factory itself is closed by the destroy function of the
        // BucketedChunkedAjMergedListener
        final SizedSafeCloseable<ColumnSource.FillContext> rightStampFillContext =
                new SizedSafeCloseable<>(rightStampSource::makeFillContext);
        final SizedSafeCloseable<LongSortKernel<Values, RowKeys>> sortKernel =
                new SizedSafeCloseable<>(size -> LongSortKernel.makeContext(stampChunkType, order, size, true));
        final SizedSafeCloseable<ColumnSource.FillContext> leftStampFillContext =
                new SizedSafeCloseable<>(leftStampSource::makeFillContext);
        final SizedLongChunk<RowKeys> leftStampKeys = new SizedLongChunk<>();
        final SizedChunk<Values> leftStampValues = new SizedChunk<>(stampChunkType);
        final SizedChunk<Values> rightStampValues = new SizedChunk<>(stampChunkType);
        final SizedLongChunk<RowKeys> rightStampKeys = new SizedLongChunk<>();

        final SsaFactory rightSsaFactory = new SsaFactory() {
            @Override
            public void close() {
                SafeCloseable.closeAll(rightStampFillContext, rightStampValues, rightStampKeys);
            }

            @Override
            public SegmentedSortedArray apply(RowSet rightRowSet) {
                final SegmentedSortedArray ssa = rightSsaSupplier.get();
                final int slotSize = rightRowSet.intSize();
                if (slotSize > 0) {
                    rightRowSet.fillRowKeyChunk(rightStampKeys.ensureCapacity(slotSize));
                    rightStampSource.fillChunk(rightStampFillContext.ensureCapacity(slotSize),
                            rightStampValues.ensureCapacity(slotSize), rightRowSet);
                    sortKernel.ensureCapacity(slotSize).sort(rightStampKeys.get(), rightStampValues.get());
                    ssa.insert(rightStampValues.get(), rightStampKeys.get());
                }
                return ssa;
            }
        };

        final SsaFactory leftSsaFactory = new SsaFactory() {
            @Override
            public void close() {
                SafeCloseable.closeAll(sortKernel, leftStampFillContext, leftStampValues, leftStampKeys);
            }

            @Override
            public SegmentedSortedArray apply(RowSet leftRowSet) {
                final SegmentedSortedArray ssa = leftSsaSupplier.get();
                final int slotSize = leftRowSet.intSize();
                if (slotSize > 0) {

                    leftStampSource.fillChunk(leftStampFillContext.ensureCapacity(slotSize),
                            leftStampValues.ensureCapacity(slotSize), leftRowSet);

                    leftRowSet.fillRowKeyChunk(leftStampKeys.ensureCapacity(slotSize));

                    sortKernel.ensureCapacity(slotSize).sort(leftStampKeys.get(), leftStampValues.get());

                    ssa.insert(leftStampValues.get(), leftStampKeys.get());
                }
                return ssa;
            }
        };

        final QueryTable result;
        // if we fail to create the table, then we should make sure to close the ssa factories, which contain a context.
        // if we are successful, then the mergedJoinListener will own them and be responsible for closing them
        try (final SafeCloseableList closeableList = new SafeCloseableList(leftSsaFactory, rightSsaFactory)) {
            for (int slotIndex = 0; slotIndex < slotCount; ++slotIndex) {
                final int slot = slots.getInt(slotIndex);

                // if either initial state is empty, we would prefer to leave things as a RowSet rather than process
                // them into an ssa
                final byte state = asOfJoinStateManager.getState(slot);
                if ((state
                        & RightIncrementalHashedAsOfJoinStateManager.ENTRY_RIGHT_MASK) == RightIncrementalHashedAsOfJoinStateManager.ENTRY_RIGHT_IS_EMPTY) {
                    continue;
                }
                if ((state
                        & RightIncrementalHashedAsOfJoinStateManager.ENTRY_LEFT_MASK) == RightIncrementalHashedAsOfJoinStateManager.ENTRY_LEFT_IS_EMPTY) {
                    continue;
                }

                final SegmentedSortedArray rightSsa = asOfJoinStateManager.getRightSsa(slot, rightSsaFactory);
                final SegmentedSortedArray leftSsa = asOfJoinStateManager.getLeftSsa(slot, leftSsaFactory);
                ssaSsaStamp.processEntry(leftSsa, rightSsa, rowRedirection, disallowExactMatch);
            }

            result = makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, true);
            closeableList.clear();
        }

        final String listenerDescription =
                makeListenerDescription(columnsToMatch, stampPair, columnsToAdd, reverse, disallowExactMatch);
        final JoinListenerRecorder leftRecorder =
                new JoinListenerRecorder(true, listenerDescription, leftTable, result);
        final JoinListenerRecorder rightRecorder =
                new JoinListenerRecorder(false, listenerDescription, rightTable, result);

        final BucketedChunkedAjMergedListener mergedJoinListener =
                new BucketedChunkedAjMergedListener(leftRecorder, rightRecorder,
                        listenerDescription, result, leftTable, rightTable, columnsToMatch, stampPair, columnsToAdd,
                        leftSources,
                        rightSources, leftStampSource, rightStampSource,
                        leftSsaFactory, rightSsaFactory, order, disallowExactMatch,
                        ssaSsaStamp, stampEqualsConsistent, control, asOfJoinStateManager, rowRedirection);

        leftRecorder.setMergedListener(mergedJoinListener);
        rightRecorder.setMergedListener(mergedJoinListener);

        mergedJoinListener.addRecordersToParents();

        result.addParentReference(mergedJoinListener);

        leftSsaFactory.close();
        rightSsaFactory.close();

        return result;
    }

    private static QueryTable zeroKeyAjBothIncremental(JoinControl control, QueryTable leftTable, QueryTable rightTable,
            MatchPair[] columnsToAdd, MatchPair stampPair, ColumnSource<?> leftStampSource,
            ColumnSource<?> rightStampSource, SortingOrder order, boolean disallowExactMatch,
            boolean stampEqualsConsistent, final WritableRowRedirection rowRedirection) {
        final boolean reverse = order == SortingOrder.Descending;

        final ChunkType stampChunkType = rightStampSource.getChunkType();
        final int leftNodeSize = control.leftSsaNodeSize();
        final int rightNodeSize = control.rightSsaNodeSize();
        final SegmentedSortedArray leftSsa =
                SegmentedSortedArray.make(stampChunkType, stampEqualsConsistent, reverse, leftNodeSize);
        final SegmentedSortedArray rightSsa =
                SegmentedSortedArray.make(stampChunkType, stampEqualsConsistent, reverse, rightNodeSize);

        fillSsaWithSort(rightTable, rightStampSource, rightSsa, order);
        fillSsaWithSort(leftTable, leftStampSource, leftSsa, order);

        final SsaSsaStamp ssaSsaStamp = SsaSsaStamp.make(stampChunkType, stampEqualsConsistent, reverse);
        ssaSsaStamp.processEntry(leftSsa, rightSsa, rowRedirection, disallowExactMatch);

        final QueryTable result = makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, true);

        final String listenerDescription = makeListenerDescription(MatchPair.ZERO_LENGTH_MATCH_PAIR_ARRAY, stampPair,
                columnsToAdd, reverse, disallowExactMatch);
        final JoinListenerRecorder leftRecorder =
                new JoinListenerRecorder(true, listenerDescription, leftTable, result);
        final JoinListenerRecorder rightRecorder =
                new JoinListenerRecorder(false, listenerDescription, rightTable, result);

        final ZeroKeyChunkedAjMergedListener mergedJoinListener =
                new ZeroKeyChunkedAjMergedListener(leftRecorder, rightRecorder,
                        listenerDescription, result, leftTable, rightTable, stampPair, columnsToAdd,
                        leftStampSource, rightStampSource, order, disallowExactMatch,
                        ssaSsaStamp, stampEqualsConsistent, leftSsa, rightSsa, rowRedirection, control);

        leftRecorder.setMergedListener(mergedJoinListener);
        rightRecorder.setMergedListener(mergedJoinListener);

        mergedJoinListener.addRecordersToParents();

        result.addParentReference(mergedJoinListener);

        return result;
    }

    @NotNull
    private static String makeListenerDescription(MatchPair[] columnsToMatch, MatchPair stampPair,
            MatchPair[] columnsToAdd, boolean reverse, boolean disallowExactMatch) {
        final String stampString = disallowExactMatch ? makeDisallowExactStampString(stampPair, reverse)
                : MatchPair.matchString(stampPair);
        return (reverse ? "r" : "") + "aj([" + MatchPair.matchString(columnsToMatch) + ", " + stampString + "], ["
                + MatchPair.matchString(columnsToAdd) + "])";
    }

    /**
     * Returns the key columns of {@code dataIndex} in the representation chosen for the corresponding table sources: a
     * key column is reinterpreted to a primitive exactly when its table source was. Returns null when there is no
     * index, or when a key column cannot take the chosen representation, in which case the index is not used.
     *
     * @param dataIndex the candidate data index, or null
     * @param originalSources the table's original key sources
     * @param chosenSources the table's key sources as they are hashed
     * @return the index key columns to hash, or null
     */
    @Nullable
    private static ColumnSource<?>[] dataIndexKeySources(
            final DataIndex dataIndex,
            final ColumnSource<?>[] originalSources,
            final ColumnSource<?>[] chosenSources) {
        if (dataIndex == null) {
            return null;
        }
        final ColumnSource<?>[] keyColumns = dataIndex.keyColumns(originalSources);
        final ColumnSource<?>[] result = new ColumnSource<?>[keyColumns.length];
        for (int ii = 0; ii < keyColumns.length; ++ii) {
            if (chosenSources[ii] == originalSources[ii]) {
                result[ii] = keyColumns[ii];
                continue;
            }
            final ColumnSource<?> converted = ReinterpretUtils.maybeConvertToPrimitive(keyColumns[ii]);
            if (converted == keyColumns[ii]) {
                return null;
            }
            result[ii] = converted;
        }
        return result;
    }

    @NotNull
    private static String makeDisallowExactStampString(MatchPair stampPair, boolean reverse) {
        final char operator = reverse ? '>' : '<';
        return stampPair.leftColumn + operator + stampPair.rightColumn;
    }


    /**
     * Fills, sorts and inserts the whole table in one operation. An insert into an empty SSA builds its leaves directly
     * from the sorted values, whereas each additional insert merges into every leaf it spans and splits leaves that
     * overflow. The SSA holds an int-sized number of values, so a single fill covers any table it can hold.
     */
    private static void fillSsaWithSort(QueryTable table, ColumnSource<?> stampSource, SegmentedSortedArray ssa,
            SortingOrder order) {
        final int size = table.getRowSet().intSize("as-of join SSA fill");
        if (size == 0) {
            return;
        }
        try (final ColumnSource.FillContext context = stampSource.makeFillContext(size);
                final WritableChunk<Values> stampChunk = stampSource.getChunkType().makeWritableChunk(size);
                final WritableLongChunk<RowKeys> keyChunk = WritableLongChunk.makeWritableChunk(size);
                final LongSortKernel<Values, RowKeys> sortKernel =
                        LongSortKernel.makeContext(stampSource.getChunkType(), order, size, true)) {
            stampSource.fillChunk(context, stampChunk, table.getRowSet());
            table.getRowSet().fillRowKeyChunk(keyChunk);

            sortKernel.sort(keyChunk, stampChunk);

            ssa.insert(stampChunk, keyChunk);
        }
    }

    private static QueryTable zeroKeyAjRightIncremental(JoinControl control, QueryTable leftTable,
            QueryTable rightTable,
            MatchPair[] columnsToAdd, MatchPair stampPair, ColumnSource<?> leftStampSource,
            ColumnSource<?> rightStampSource, SortingOrder order, boolean disallowExactMatch,
            boolean stampEqualsConsistent, final WritableRowRedirection rowRedirection) {
        final boolean reverse = order == SortingOrder.Descending;

        final ChunkType stampChunkType = rightStampSource.getChunkType();
        final int rightNodeSize = control.rightSsaNodeSize();
        final int rightChunkSize = control.rightChunkSize();
        final SegmentedSortedArray ssa =
                SegmentedSortedArray.make(stampChunkType, stampEqualsConsistent, reverse, rightNodeSize);

        fillSsaWithSort(rightTable, rightStampSource, ssa, order);

        final int leftSize = leftTable.intSize();
        final WritableChunk<Values> leftStampValues = stampChunkType.makeWritableChunk(leftSize);
        final WritableLongChunk<RowKeys> leftStampKeys = WritableLongChunk.makeWritableChunk(leftSize);
        final ChunkSsaStamp chunkSsaStamp = ChunkSsaStamp.make(stampChunkType, stampEqualsConsistent, reverse);
        final QueryTable result;
        // if we fail to create the table, then we should make sure to close the left stamp chunks; if we are
        // successful, then the listener owns them and is responsible for closing them
        try (final SafeCloseableList closeableList = new SafeCloseableList(leftStampValues, leftStampKeys)) {
            leftTable.getRowSet().fillRowKeyChunk(leftStampKeys);
            try (final ColumnSource.FillContext context = leftStampSource.makeFillContext(leftSize)) {
                leftStampSource.fillChunk(context, leftStampValues, leftTable.getRowSet());
            }

            try (final LongSortKernel<Values, RowKeys> sortKernel =
                    LongSortKernel.makeContext(stampChunkType, order, leftSize, true)) {
                sortKernel.sort(leftStampKeys, leftStampValues);
            }

            try (final WritableLongChunk<RowKeys> rightKeysForLeft = WritableLongChunk.makeWritableChunk(leftSize)) {
                chunkSsaStamp.processEntry(leftStampValues, leftStampKeys, ssa, rightKeysForLeft, disallowExactMatch);

                for (int ii = 0; ii < leftStampKeys.size(); ++ii) {
                    final long index = rightKeysForLeft.get(ii);
                    if (index != RowSequence.NULL_ROW_KEY) {
                        rowRedirection.put(leftStampKeys.get(ii), index);
                    }
                }
            }

            result = makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, true);
            closeableList.clear();
        }
        final ModifiedColumnSet rightStampColumn = rightTable.newModifiedColumnSet(stampPair.rightColumn());
        final ModifiedColumnSet allRightColumns = result.newModifiedColumnSet(MatchPair.getLeftColumns(columnsToAdd));
        final ModifiedColumnSet rightColumnsToAdd =
                rightTable.newModifiedColumnSet(MatchPair.getRightColumns(columnsToAdd));
        final ModifiedColumnSet.Transformer rightTransformer =
                rightTable.newModifiedColumnSetTransformer(result, columnsToAdd);
        final ChunkEquals stampChunkEquals = ChunkEquals.makeEqual(stampChunkType);
        final CompactKernel stampCompact = CompactKernel.makeCompact(stampChunkType, stampEqualsConsistent);

        rightTable.addUpdateListener(
                new BaseTable.ListenerImpl(makeListenerDescription(MatchPair.ZERO_LENGTH_MATCH_PAIR_ARRAY,
                        stampPair, columnsToAdd, reverse, disallowExactMatch), rightTable, result) {
                    @Override
                    public void onUpdate(TableUpdate upstream) {
                        final TableUpdateImpl downstream = new TableUpdateImpl();
                        downstream.added = RowSetFactory.empty();
                        downstream.removed = RowSetFactory.empty();
                        downstream.shifted = RowSetShiftData.EMPTY;
                        downstream.modifiedColumnSet = result.getModifiedColumnSetForUpdates();
                        downstream.modifiedColumnSet().clear();

                        final boolean stampModified = upstream.modifiedColumnSet().containsAny(rightStampColumn);

                        final RowSetBuilderRandom modifiedBuilder = RowSetFactory.builderRandom();

                        // chunks and sort contexts are sized to the rows this cycle touches, clamped to the
                        // configured maximum
                        final long work = upstream.added().size() + upstream.removed().size()
                                + upstream.modified().size() + upstream.shifted().getEffectiveSize();
                        final int cycleChunkSize = (int) Math.max(1, Math.min(rightChunkSize, work));

                        try (final ColumnSource.FillContext fillContext =
                                rightStampSource.makeFillContext(cycleChunkSize);
                                final LongSortKernel<Values, RowKeys> sortKernel =
                                        LongSortKernel.makeContext(stampChunkType, order, cycleChunkSize, true);
                                final ChunkSsaStamp.RestampContext restampContext =
                                        new ChunkSsaStamp.RestampContext(rowRedirection)) {

                            final RowSet restampRemovals;
                            final RowSet restampAdditions;
                            if (stampModified) {
                                restampAdditions = upstream.added().union(upstream.modified());
                                restampRemovals = upstream.removed().union(upstream.getModifiedPreShift());
                            } else {
                                restampAdditions = upstream.added();
                                restampRemovals = upstream.removed();
                            }

                            try (final SafeCloseable ignoredAdditions = stampModified ? restampAdditions : null;
                                    final SafeCloseable ignoredRemovals = stampModified ? restampRemovals : null) {
                                // When removing a row, record the stamp, redirection key, and prior redirection key.
                                // Binary search in the left for the removed key to find the smallest value geq the
                                // removed right. Update all rows with the removed redirection to the previous key.
                                try (final RowSequence.Iterator removeit = restampRemovals.getRowSequenceIterator();
                                        final WritableLongChunk<RowKeys> priorRedirections =
                                                WritableLongChunk.makeWritableChunk(cycleChunkSize);
                                        final WritableLongChunk<RowKeys> rightKeyIndices =
                                                WritableLongChunk.makeWritableChunk(cycleChunkSize);
                                        final WritableChunk<Values> rightStampChunk =
                                                stampChunkType.makeWritableChunk(cycleChunkSize)) {
                                    while (removeit.hasMore()) {
                                        final RowSequence chunkOk =
                                                removeit.getNextRowSequenceWithLength(cycleChunkSize);
                                        rightStampSource.fillPrevChunk(fillContext, rightStampChunk, chunkOk);
                                        chunkOk.fillRowKeyChunk(rightKeyIndices);

                                        sortKernel.sort(rightKeyIndices, rightStampChunk);

                                        ssa.removeAndGetPrior(rightStampChunk, rightKeyIndices, priorRedirections);
                                        chunkSsaStamp.processRemovals(leftStampValues, leftStampKeys, rightStampChunk,
                                                rightKeyIndices, priorRedirections, rowRedirection, restampContext,
                                                disallowExactMatch);
                                    }
                                }

                                if (upstream.shifted().nonempty()) {
                                    rightIncrementalApplySsaShift(upstream.shifted(), ssa, sortKernel, fillContext,
                                            restampRemovals, rightTable, cycleChunkSize, rightStampSource,
                                            chunkSsaStamp, leftStampValues, leftStampKeys, rowRedirection,
                                            disallowExactMatch);
                                }

                                // When adding a row to the right hand side: we need to know which left hand side might
                                // be responsive. If we are a duplicate stamp and not the last one, we ignore it. Next,
                                // we should binary search in the left for the first value >=, everything up until the
                                // next extant right value should be restamped with our value
                                try (final WritableChunk<Values> stampChunk =
                                        stampChunkType.makeWritableChunk(cycleChunkSize);
                                        final WritableChunk<Values> nextRightValue =
                                                stampChunkType.makeWritableChunk(cycleChunkSize);
                                        final WritableLongChunk<RowKeys> insertedIndices =
                                                WritableLongChunk.makeWritableChunk(cycleChunkSize);
                                        final WritableBooleanChunk<Any> retainStamps =
                                                WritableBooleanChunk.makeWritableChunk(cycleChunkSize)) {
                                    final long chunks = (restampAdditions.size() + cycleChunkSize - 1) / cycleChunkSize;
                                    for (long ii = 0; ii < chunks; ++ii) {
                                        final long startChunk = chunks - ii - 1;
                                        try (final RowSet chunkOk =
                                                restampAdditions.subSetByPositionRange(
                                                        startChunk * cycleChunkSize,
                                                        (startChunk + 1) * cycleChunkSize)) {
                                            rightStampSource.fillChunk(fillContext, stampChunk, chunkOk);
                                            insertedIndices.setSize(chunkOk.intSize());
                                            chunkOk.fillRowKeyChunk(insertedIndices);

                                            sortKernel.sort(insertedIndices, stampChunk);

                                            final int valuesWithNext =
                                                    ssa.insertAndGetNextValue(stampChunk, insertedIndices,
                                                            nextRightValue);

                                            final boolean endsWithLastValue = valuesWithNext != stampChunk.size();
                                            if (endsWithLastValue) {
                                                Assert.eq(valuesWithNext, "valuesWithNext", stampChunk.size() - 1,
                                                        "stampChunk.size() - 1");
                                                stampChunk.setSize(valuesWithNext);
                                                stampChunkEquals.notEqual(stampChunk, nextRightValue, retainStamps);
                                                stampCompact.compact(nextRightValue, retainStamps);

                                                retainStamps.setSize(chunkOk.intSize());
                                                retainStamps.set(valuesWithNext, true);
                                                stampChunk.setSize(chunkOk.intSize());
                                            } else {
                                                // remove duplicates
                                                stampChunkEquals.notEqual(stampChunk, nextRightValue, retainStamps);
                                                stampCompact.compact(nextRightValue, retainStamps);
                                            }
                                            LongCompactKernel.compact(insertedIndices, retainStamps);
                                            stampCompact.compact(stampChunk, retainStamps);

                                            chunkSsaStamp.processInsertion(leftStampValues, leftStampKeys, stampChunk,
                                                    insertedIndices, nextRightValue, rowRedirection, restampContext,
                                                    endsWithLastValue, disallowExactMatch);
                                        }
                                    }
                                }

                                // if the stamp was not modified, then we need to figure out the responsive rows to mark
                                // as modified; only a modified column that the result adds changes a responsive row
                                if (!stampModified && upstream.modified().isNonempty()
                                        && upstream.modifiedColumnSet().containsAny(rightColumnsToAdd)) {
                                    try (final RowSequence.Iterator modit =
                                            upstream.modified().getRowSequenceIterator();
                                            final WritableLongChunk<RowKeys> rightStampIndices =
                                                    WritableLongChunk.makeWritableChunk(cycleChunkSize);
                                            final WritableChunk<Values> rightStampChunk =
                                                    stampChunkType.makeWritableChunk(cycleChunkSize)) {
                                        while (modit.hasMore()) {
                                            final RowSequence chunkOk =
                                                    modit.getNextRowSequenceWithLength(cycleChunkSize);
                                            rightStampSource.fillChunk(fillContext, rightStampChunk, chunkOk);
                                            chunkOk.fillRowKeyChunk(rightStampIndices);

                                            sortKernel.sort(rightStampIndices, rightStampChunk);

                                            chunkSsaStamp.findModified(0, leftStampValues, leftStampKeys,
                                                    rowRedirection,
                                                    rightStampChunk, rightStampIndices, modifiedBuilder,
                                                    disallowExactMatch);
                                        }
                                    }
                                }
                            }
                            restampContext.addRestampedRowsTo(modifiedBuilder);
                        }

                        if (stampModified || upstream.added().isNonempty() || upstream.removed().isNonempty()) {
                            // If we kept track of whether or not something actually changed, then we could skip
                            // painting all
                            // the right columns as modified. It is not clear whether it is worth the additional
                            // complexity.
                            downstream.modifiedColumnSet().setAll(allRightColumns);
                        } else {
                            rightTransformer.transform(upstream.modifiedColumnSet(), downstream.modifiedColumnSet());
                        }

                        downstream.modified = modifiedBuilder.build();

                        result.notifyListeners(downstream);
                    }

                    @OverridingMethodsMustInvokeSuper
                    @Override
                    protected void destroy() {
                        super.destroy();
                        getUpdateGraph().runWhenIdle(() -> {
                            leftStampKeys.close();
                            leftStampValues.close();
                        });
                    }
                });

        return result;
    }

    private static void rightIncrementalApplySsaShift(RowSetShiftData shiftData, SegmentedSortedArray ssa,
            LongSortKernel<Values, RowKeys> sortKernel, ChunkSource.FillContext fillContext,
            RowSet restampRemovals, QueryTable table,
            int chunkSize, ColumnSource<?> stampSource, ChunkSsaStamp chunkSsaStamp,
            WritableChunk<Values> leftStampValues, WritableLongChunk<RowKeys> leftStampKeys,
            WritableRowRedirection rowRedirection, boolean disallowExactMatch) {

        final RowSet prevRowSet = table.getRowSet().prev();
        try (final RowSet relevantShiftedRows =
                ChunkedAjUtils.relevantShiftedRows(shiftData, prevRowSet, restampRemovals);
                final SizedChunk<Values> rightStampValues = new SizedChunk<>(stampSource.getChunkType());
                final SizedLongChunk<RowKeys> rightStampKeys = new SizedLongChunk<>()) {

            final RowSetShiftData.Iterator sit = shiftData.applyIterator();
            while (sit.hasNext()) {
                sit.next();
                try (final RowSet rowSetToShift =
                        relevantShiftedRows.subSetByKeyRange(sit.beginRange(), sit.endRange())) {
                    if (rowSetToShift.isEmpty()) {
                        continue;
                    }

                    if (sit.polarityReversed()) {
                        // a positive shift moves the highest row keys first, so no row is shifted onto a key that
                        // has yet to be shifted
                        final long rowsToShift = rowSetToShift.size();
                        for (long endPosition = rowsToShift; endPosition > 0; endPosition -= chunkSize) {
                            try (final RowSet chunkOk = rowSetToShift
                                    .subSetByPositionRange(Math.max(0, endPosition - chunkSize), endPosition)) {
                                final int shiftSize = chunkOk.intSize();
                                stampSource.fillPrevChunk(fillContext, rightStampValues.ensureCapacity(shiftSize),
                                        chunkOk);
                                chunkOk.fillRowKeyChunk(rightStampKeys.ensureCapacity(shiftSize));
                                sortKernel.sort(rightStampKeys.get(), rightStampValues.get());

                                chunkSsaStamp.applyShift(leftStampValues, leftStampKeys, rightStampValues.get(),
                                        rightStampKeys.get(), sit.shiftDelta(), rowRedirection, disallowExactMatch);
                                ssa.applyShiftReverse(rightStampValues.get(), rightStampKeys.get(),
                                        sit.shiftDelta());
                            }
                        }
                    } else {
                        if (rowSetToShift.size() > chunkSize) {
                            try (final RowSequence.Iterator shiftIt = rowSetToShift.getRowSequenceIterator()) {
                                while (shiftIt.hasMore()) {
                                    final RowSequence chunkOk = shiftIt.getNextRowSequenceWithLength(chunkSize);
                                    stampSource.fillPrevChunk(fillContext, rightStampValues.ensureCapacity(chunkSize),
                                            chunkOk);

                                    chunkOk.fillRowKeyChunk(rightStampKeys.ensureCapacity(chunkSize));

                                    sortKernel.sort(rightStampKeys.get(), rightStampValues.get());

                                    ssa.applyShift(rightStampValues.get(), rightStampKeys.get(), sit.shiftDelta());
                                    chunkSsaStamp.applyShift(leftStampValues, leftStampKeys, rightStampValues.get(),
                                            rightStampKeys.get(), sit.shiftDelta(), rowRedirection,
                                            disallowExactMatch);
                                }
                            }
                        } else {
                            stampSource.fillPrevChunk(fillContext,
                                    rightStampValues.ensureCapacity(rowSetToShift.intSize()), rowSetToShift);
                            rowSetToShift.fillRowKeyChunk(rightStampKeys.ensureCapacity(rowSetToShift.intSize()));

                            sortKernel.sort(rightStampKeys.get(), rightStampValues.get());

                            ssa.applyShift(rightStampValues.get(), rightStampKeys.get(), sit.shiftDelta());
                            chunkSsaStamp.applyShift(leftStampValues, leftStampKeys, rightStampValues.get(),
                                    rightStampKeys.get(), sit.shiftDelta(), rowRedirection, disallowExactMatch);
                        }
                    }
                }
            }
        }
    }

    private static QueryTable zeroKeyAjRightStatic(QueryTable leftTable, Table rightTable, MatchPair[] columnsToAdd,
            MatchPair stampPair, ColumnSource<?> leftStampSource, ColumnSource<?> originalRightStampSource,
            ColumnSource<?> rightStampSource, SortingOrder order, boolean disallowExactMatch,
            boolean stampEqualsConsistent, final WritableRowRedirection rowRedirection) {
        final RowSet rightRowSet = rightTable.getRowSet();

        final WritableLongChunk<RowKeys> rightStampKeys = WritableLongChunk.makeWritableChunk(rightRowSet.intSize());
        final WritableChunk<Values> rightStampValues =
                rightStampSource.getChunkType().makeWritableChunk(rightRowSet.intSize());

        try (final SafeCloseableList chunksToClose = new SafeCloseableList(rightStampKeys, rightStampValues)) {
            try (final AsOfStampContext stampContext = new AsOfStampContext(order, disallowExactMatch, leftStampSource,
                    rightStampSource, originalRightStampSource, stampEqualsConsistent)) {
                stampContext.getAndCompactStamps(rightRowSet, rightStampKeys, rightStampValues);
                stampContext.processEntry(leftTable.getRowSet(), rightStampValues, rightStampKeys, rowRedirection);
            }
            final QueryTable result =
                    makeResult(leftTable, rightTable, rowRedirection, columnsToAdd, leftTable.isRefreshing());
            if (!leftTable.isRefreshing()) {
                return result;
            }

            final ModifiedColumnSet leftStampColumn = leftTable.newModifiedColumnSet(stampPair.leftColumn());
            final ModifiedColumnSet allRightColumns =
                    result.newModifiedColumnSet(MatchPair.getLeftColumns(columnsToAdd));
            final ModifiedColumnSet.Transformer leftTransformer =
                    leftTable.newModifiedColumnSetTransformer(result, leftTable.getDefinition().getColumnNamesArray());

            final WritableLongChunk<RowKeys> compactedRightStampKeys;
            final WritableChunk<Values> compactedRightStampValues;
            if (rightStampKeys.size() < rightRowSet.size()) {
                // closed here if the copy fails; once the listener exists, its destroy() releases them
                try (final SafeCloseableList compactedChunksToClose = new SafeCloseableList()) {
                    compactedRightStampKeys =
                            compactedChunksToClose.add(WritableLongChunk.makeWritableChunk(rightStampKeys.size()));
                    compactedRightStampValues = compactedChunksToClose
                            .add(rightStampSource.getChunkType().makeWritableChunk(rightStampKeys.size()));

                    rightStampKeys.copyToChunk(0, compactedRightStampKeys, 0, rightStampKeys.size());
                    rightStampValues.copyToChunk(0, compactedRightStampValues, 0, rightStampKeys.size());
                    compactedChunksToClose.clear();
                }
            } else {
                chunksToClose.clear();
                compactedRightStampKeys = rightStampKeys;
                compactedRightStampValues = rightStampValues;
            }

            leftTable
                    .addUpdateListener(
                            new BaseTable.ListenerImpl(
                                    makeListenerDescription(MatchPair.ZERO_LENGTH_MATCH_PAIR_ARRAY,
                                            stampPair,
                                            columnsToAdd,
                                            order == SortingOrder.Descending,
                                            disallowExactMatch),
                                    leftTable, result) {
                                @Override
                                public void onUpdate(TableUpdate upstream) {
                                    rowRedirection.removeAll(upstream.removed());
                                    rowRedirection.releaseVacatedStorage(upstream.removed(), upstream.shifted(),
                                            leftTable.getRowSet());

                                    final boolean stampModified = upstream.modified().isNonempty()
                                            && upstream.modifiedColumnSet().containsAny(leftStampColumn);

                                    final RowSet restampKeys;
                                    if (stampModified) {
                                        rowRedirection.removeAll(upstream.getModifiedPreShift());
                                        restampKeys = upstream.modified().union(upstream.added());
                                    } else {
                                        restampKeys = upstream.added();
                                    }

                                    try (final SafeCloseable ignored = stampModified ? restampKeys : null) {
                                        rowRedirection.applyShift(leftTable.getRowSet().prev(), upstream.shifted());

                                        if (restampKeys.isNonempty()) {
                                            try (final AsOfStampContext stampContext =
                                                    new AsOfStampContext(order, disallowExactMatch, leftStampSource,
                                                            rightStampSource, originalRightStampSource,
                                                            stampEqualsConsistent)) {
                                                stampContext.processEntry(restampKeys, compactedRightStampValues,
                                                        compactedRightStampKeys, rowRedirection);
                                            }
                                        }

                                        final TableUpdateImpl downstream =
                                                TableUpdateImpl.copy(upstream,
                                                        result.getModifiedColumnSetForUpdates());
                                        leftTransformer.clearAndTransform(upstream.modifiedColumnSet(),
                                                downstream.modifiedColumnSet());
                                        if (stampModified) {
                                            downstream.modifiedColumnSet().setAll(allRightColumns);
                                        }

                                        result.notifyListeners(downstream);
                                    }
                                }

                                @OverridingMethodsMustInvokeSuper
                                @Override
                                protected void destroy() {
                                    super.destroy();
                                    getUpdateGraph().runWhenIdle(() -> {
                                        compactedRightStampKeys.close();
                                        compactedRightStampValues.close();
                                    });
                                }
                            });

            return result;
        }
    }


    private static QueryTable makeResult(QueryTable leftTable, Table rightTable, RowRedirection rowRedirection,
            MatchPair[] columnsToAdd, boolean refreshing) {
        final Map<String, ColumnSource<?>> columnSources = new LinkedHashMap<>(leftTable.getColumnSourceMap());
        Arrays.stream(columnsToAdd).forEach(mp -> {
            // note that we must always redirect the right-hand side, because unmatched rows will be redirected to null
            final ColumnSource<?> rightSource =
                    RedirectedColumnSource.alwaysRedirect(rowRedirection, rightTable.getColumnSource(mp.rightColumn()));
            if (refreshing) {
                rightSource.startTrackingPrevValues();
            }
            columnSources.put(mp.leftColumn(), rightSource);
        });
        if (refreshing) {
            rowRedirection.writableCast().startTrackingPrevValues();
        }
        return new QueryTable(leftTable.getRowSet(), columnSources);
    }
}
