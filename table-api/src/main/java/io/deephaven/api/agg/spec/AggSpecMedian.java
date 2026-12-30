//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api.agg.spec;

import io.deephaven.annotations.BuildableStyle;
import org.immutables.value.Value.Immutable;

import java.util.Optional;

/**
 * Specifier for a column aggregation that produces a median value from the input column's values for each group. Only
 * works for numeric or {@link Comparable} input types.
 */
@Immutable
@BuildableStyle
public abstract class AggSpecMedian extends AggSpecBase {

    public static final boolean AVERAGE_EVENLY_DIVIDED_DEFAULT = true;

    /**
     * Create a new AggSpecMedian with {@code averageEvenlyDivided} of {@value AVERAGE_EVENLY_DIVIDED_DEFAULT} and
     * {@link #ignoreNaN()} not specified.
     *
     * @return the agg spec
     */
    public static AggSpecMedian of() {
        return of(AVERAGE_EVENLY_DIVIDED_DEFAULT);
    }

    /**
     * Create a new AggSpecMedian with {@link #ignoreNaN()} not specified.
     *
     * @param averageEvenlyDivided see {@link #averageEvenlyDivided()}
     * @return the agg spec
     */
    public static AggSpecMedian of(boolean averageEvenlyDivided) {
        return ImmutableAggSpecMedian.builder()
                .averageEvenlyDivided(averageEvenlyDivided)
                .build();
    }

    /**
     * Create a new AggSpecMedian.
     *
     * @param averageEvenlyDivided see {@link #averageEvenlyDivided()}
     * @param ignoreNaN see {@link #ignoreNaN()}
     * @return the agg spec
     */
    public static AggSpecMedian of(boolean averageEvenlyDivided, boolean ignoreNaN) {
        return ImmutableAggSpecMedian.builder()
                .averageEvenlyDivided(averageEvenlyDivided)
                .ignoreNaN(ignoreNaN)
                .build();
    }

    @Override
    public final String description() {
        return "median" + (averageEvenlyDivided() ? " (averaging when evenly divided)" : "")
                + ignoreNaNDescription(ignoreNaN());
    }

    /**
     * Whether to average the highest low-bucket value and lowest high-bucket value, when the low-bucket and high-bucket
     * are of equal size. Only applies to numeric types.
     *
     * @return Whether to average the two result candidates for evenly-divided input sets of numeric types
     */
    public abstract boolean averageEvenlyDivided();

    /**
     * Whether to ignore NaN input values. When {@code true}, NaN is treated like {@code null}: NaN values are left out
     * of the group, and the result for a group whose values are all {@code null} or NaN is {@code null}. When
     * {@code false}, the result for a group that contains any NaN value is NaN. When not specified, the engine uses the
     * default from the {@code AggregationProcessor.percentileIgnoreNaN} configuration property. Only applies to
     * {@code float} and {@code double} input columns.
     *
     * @return Whether to ignore NaN input values, if specified
     */
    public abstract Optional<Boolean> ignoreNaN();

    @Override
    public final <V extends Visitor> V walk(V visitor) {
        visitor.visit(this);
        return visitor;
    }
}
