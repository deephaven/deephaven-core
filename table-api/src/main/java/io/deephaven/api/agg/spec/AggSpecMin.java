//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api.agg.spec;

import io.deephaven.annotations.BuildableStyle;
import io.deephaven.api.TableOperations;
import org.immutables.value.Value.Immutable;

import java.util.Optional;

/**
 * Specifies an aggregation that outputs the minimum value in the input column for each group. Only works for numeric or
 * {@link Comparable} input types.
 *
 * @see TableOperations#minBy
 */
@Immutable
@BuildableStyle
public abstract class AggSpecMin extends AggSpecBase {

    /**
     * Create a new AggSpecMin with {@link #ignoreNaN()} not specified.
     *
     * @return the agg spec
     */
    public static AggSpecMin of() {
        return ImmutableAggSpecMin.builder().build();
    }

    /**
     * Create a new AggSpecMin.
     *
     * @param ignoreNaN see {@link #ignoreNaN()}
     * @return the agg spec
     */
    public static AggSpecMin of(boolean ignoreNaN) {
        return ImmutableAggSpecMin.builder().ignoreNaN(ignoreNaN).build();
    }

    @Override
    public final String description() {
        return "min" + ignoreNaNDescription(ignoreNaN());
    }

    /**
     * Whether to ignore NaN input values. When {@code true}, NaN is treated like {@code null}: NaN values are left out
     * of the group, and the result for a group whose values are all {@code null} or NaN is {@code null}. When
     * {@code false}, the result for a group that contains any NaN value is NaN. When not specified, the engine uses the
     * default from the {@code AggregationProcessor.minMaxIgnoreNaN} configuration property. Only applies to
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
