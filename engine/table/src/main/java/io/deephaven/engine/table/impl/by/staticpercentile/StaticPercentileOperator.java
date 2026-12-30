//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by.staticpercentile;

import io.deephaven.base.ArrayUtil;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableBooleanChunk;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.by.IterativeChunkedAggregationOperator;
import io.deephaven.engine.table.impl.sources.IntegerArraySource;

import java.time.Instant;
import java.util.Collections;
import java.util.Map;

/**
 * Percentile operator for static tables. Each destination accumulates its non-null values into an array; when the
 * initial state is propagated, an introselect finds the value at the percentile's position in each array. The arrays
 * are released once the results are computed.
 * <p>
 * The selected positions match {@link io.deephaven.engine.table.impl.by.ssmpercentile.SsmChunkedPercentileOperator}.
 * With {@code averageEvenlyDivided}, the low count is {@code (int) ((size - 1) * percentile) + 1}, and when it is
 * exactly half of the values the result averages the low maximum with the high minimum. Otherwise the low count is
 * {@code Math.round((size - 1) * percentile) + 1} and the result is the low maximum.
 */
public abstract class StaticPercentileOperator implements IterativeChunkedAggregationOperator {
    final double percentile;
    final String name;
    /**
     * The number of values a destination's array grows to when its first array fills.
     */
    private final int expectedSize;

    /**
     * The number of values accumulated for each destination; meaningful only once the destination has an array.
     */
    final IntegerArraySource sizes = new IntegerArraySource();

    StaticPercentileOperator(final double percentile, final String name, final long expectedSize) {
        this.percentile = percentile;
        this.name = name;
        this.expectedSize = (int) Math.min(ArrayUtil.MAX_ARRAY_SIZE, expectedSize);
    }

    /**
     * Make a static percentile operator for {@code type}.
     *
     * @param type the data type of the values
     * @param equalsConsistent true when values of the type compare equal exactly when they are equal (see
     *        {@link io.deephaven.engine.table.impl.sources.regioned.kernel.BinarySearchKernelHelper#compareConsistentWithEquality(Class)});
     *        when false, an Object result is the first value received among those that compare equal to it
     * @param percentile the percentile to compute
     * @param averageEvenlyDivided see {@link io.deephaven.api.agg.spec.AggSpecPercentile#averageEvenlyDivided()}
     * @param ignoreNaN true to leave NaN values out of the arrays, as null values are; false for any NaN value to make
     *        the result NaN. Only applies to float and double values.
     * @param name the name of the result column
     * @param expectedSize the number of values a destination's array grows to when its first array fills, such as the
     *        table size when every row belongs to one group; the array still grows past it as needed
     * @return the operator
     */
    public static IterativeChunkedAggregationOperator make(final Class<?> type, final boolean equalsConsistent,
            final double percentile, final boolean averageEvenlyDivided, final boolean ignoreNaN, final String name,
            final long expectedSize) {
        if (type == char.class) {
            return new CharStaticPercentileOperator(percentile, averageEvenlyDivided, name, expectedSize);
        }
        if (type == byte.class) {
            return new ByteStaticPercentileOperator(percentile, averageEvenlyDivided, name, expectedSize);
        }
        if (type == short.class) {
            return new ShortStaticPercentileOperator(percentile, averageEvenlyDivided, name, expectedSize);
        }
        if (type == int.class) {
            return new IntStaticPercentileOperator(percentile, averageEvenlyDivided, name, expectedSize);
        }
        if (type == long.class) {
            return new LongStaticPercentileOperator(percentile, averageEvenlyDivided, name, expectedSize);
        }
        if (type == float.class) {
            return new FloatStaticPercentileOperator(ignoreNaN, percentile, averageEvenlyDivided, name,
                    expectedSize);
        }
        if (type == double.class) {
            return new DoubleStaticPercentileOperator(ignoreNaN, percentile, averageEvenlyDivided, name,
                    expectedSize);
        }
        if (type == Instant.class) {
            return new InstantStaticPercentileOperator(percentile, name, expectedSize);
        }
        if (type.isPrimitive()) {
            throw new UnsupportedOperationException("Percentile is not supported for " + type);
        }
        return new ObjectStaticPercentileOperator(type, equalsConsistent, percentile, name, expectedSize);
    }

    /**
     * @return the column source that holds the results
     */
    abstract WritableColumnSource<?> resultColumn();

    /**
     * Ensure that the per-destination state can hold destinations up to {@code capacity - 1}.
     */
    abstract void ensureArraysCapacity(long capacity);

    /**
     * @return the capacity for an array that holds {@code currentSize + length} values, given its current
     *         {@code capacity}
     */
    final int grownCapacity(final int capacity, final int currentSize, final int length) {
        final long required = (long) currentSize + length;
        // the first array holds the first run; the expected size applies once more values than that arrive, so a group
        // whose values are all null, or that receives a NaN early, never allocates it
        final long grown = capacity == 0 ? required : Math.max(required, Math.max(2L * capacity, expectedSize));
        return (int) Math.min(ArrayUtil.MAX_ARRAY_SIZE, grown);
    }

    @Override
    public void removeChunk(BucketedContext bucketedContext, Chunk<? extends Values> values,
            LongChunk<? extends RowKeys> inputRowKeys, IntChunk<RowKeys> destinations,
            IntChunk<ChunkPositions> startPositions, IntChunk<ChunkLengths> length,
            WritableBooleanChunk<Values> stateModified) {
        throw Assert.statementNeverExecuted("removeChunk on a static percentile operator");
    }

    @Override
    public boolean removeChunk(SingletonContext singletonContext, int chunkSize, Chunk<? extends Values> values,
            LongChunk<? extends RowKeys> inputRowKeys, long destination) {
        throw Assert.statementNeverExecuted("removeChunk on a static percentile operator");
    }

    @Override
    public void ensureCapacity(long tableSize) {
        resultColumn().ensureCapacity(tableSize);
        sizes.ensureCapacity(tableSize);
        ensureArraysCapacity(tableSize);
    }

    @Override
    public Map<String, ? extends ColumnSource<?>> getResultColumns() {
        return Collections.<String, ColumnSource<?>>singletonMap(name, resultColumn());
    }

    @Override
    public void startTrackingPrevValues() {
        throw Assert.statementNeverExecuted("startTrackingPrevValues on a static percentile operator");
    }
}
