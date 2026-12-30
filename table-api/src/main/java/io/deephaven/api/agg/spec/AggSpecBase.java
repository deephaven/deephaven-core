//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api.agg.spec;

import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.ColumnAggregation;
import io.deephaven.api.agg.ColumnAggregations;
import io.deephaven.api.Pair;

import java.util.Collection;
import java.util.Optional;

public abstract class AggSpecBase implements AggSpec {

    /**
     * @return the text to append to a description for {@code ignoreNaN}, which is blank when the option is unset
     */
    static String ignoreNaNDescription(Optional<Boolean> ignoreNaN) {
        return ignoreNaN.map(ignore -> ignore ? " (ignoring NaN)" : " (not ignoring NaN)").orElse("");
    }

    @Override
    public final ColumnAggregation aggregation(Pair pair) {
        return ColumnAggregation.of(this, pair);
    }

    @Override
    public final Aggregation aggregation(Pair... pairs) {
        if (pairs.length == 1) {
            return aggregation(pairs[0]);
        }
        return ColumnAggregations.builder().spec(this).addPairs(pairs).build();
    }

    @Override
    public final Aggregation aggregation(Collection<? extends Pair> pairs) {
        if (pairs.size() == 1) {
            return aggregation(pairs.iterator().next());
        }
        return ColumnAggregations.builder().spec(this).addAllPairs(pairs).build();
    }
}
