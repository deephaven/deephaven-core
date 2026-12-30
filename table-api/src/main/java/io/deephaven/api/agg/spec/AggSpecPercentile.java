//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api.agg.spec;

import io.deephaven.annotations.BuildableStyle;
import org.immutables.value.Value.Check;
import org.immutables.value.Value.Immutable;

import java.util.Optional;

/**
 * Specifier for a column aggregation that produces a percentile value from the input column's values for each group.
 * Only works for numeric or {@link Comparable} input types.
 */
@Immutable
@BuildableStyle
public abstract class AggSpecPercentile extends AggSpecBase {

    public static final boolean AVERAGE_EVENLY_DIVIDED = false;

    /**
     * Create a new AggSpecPercentile with {@code averageEvenlyDivided} of {@value AVERAGE_EVENLY_DIVIDED} and
     * {@link #ignoreNaN()} not specified.
     *
     * @param percentile the percentile
     * @return the agg spec
     */
    public static AggSpecPercentile of(double percentile) {
        return of(percentile, AVERAGE_EVENLY_DIVIDED);
    }

    /**
     * Create a new AggSpecPercentile with {@link #ignoreNaN()} not specified.
     *
     * @param percentile the percentile
     * @param averageEvenlyDivided see {@link #averageEvenlyDivided()}
     * @return the agg spec
     */
    public static AggSpecPercentile of(double percentile, boolean averageEvenlyDivided) {
        return ImmutableAggSpecPercentile.builder()
                .percentile(percentile)
                .averageEvenlyDivided(averageEvenlyDivided)
                .build();
    }

    /**
     * Create a new AggSpecPercentile.
     *
     * @param percentile the percentile
     * @param averageEvenlyDivided see {@link #averageEvenlyDivided()}
     * @param ignoreNaN see {@link #ignoreNaN()}
     * @return the agg spec
     */
    public static AggSpecPercentile of(double percentile, boolean averageEvenlyDivided, boolean ignoreNaN) {
        return ImmutableAggSpecPercentile.builder()
                .percentile(percentile)
                .averageEvenlyDivided(averageEvenlyDivided)
                .ignoreNaN(ignoreNaN)
                .build();
    }

    @Override
    public final String description() {
        return String.format("%.2f percentile%s%s",
                percentile(),
                averageEvenlyDivided() ? " (averaging when evenly divided)" : "",
                ignoreNaNDescription(ignoreNaN()));
    }

    /**
     * The percentile to calculate. Must be &gt;= 0.0 and &lt;= 1.0.
     *
     * @return The percentile to calculate
     */
    public abstract double percentile();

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

    @Check
    final void checkPercentile() {
        if (percentile() < 0.0 || percentile() > 1.0) {
            throw new IllegalArgumentException("Percentile must be in range [0.0, 1.0]");
        }
    }
}
