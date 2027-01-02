//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.validation;

import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.select.ConditionFilter;
import io.deephaven.engine.table.impl.select.ConjunctiveFilter;
import io.deephaven.engine.table.impl.select.DisjunctiveFilter;
import io.deephaven.engine.table.impl.select.MatchFilter;
import io.deephaven.engine.table.impl.select.RangeFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterInvertedImpl;
import io.deephaven.engine.table.impl.select.WhereFilterSerialImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithDeclaredBarriersImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithRespectedBarriersImpl;

import java.util.stream.Stream;

/**
 * The {@link ConditionFilter ConditionFilters} a filter compiles when applied to a table with a given definition.
 */
final class ExtractConditionFilters implements WhereFilter.Visitor<Stream<ConditionFilter>> {

    public static Stream<ConditionFilter> of(final WhereFilter filter, final TableDefinition definition) {
        return new ExtractConditionFilters(definition).extract(filter);
    }

    private final TableDefinition definition;

    private ExtractConditionFilters(final TableDefinition definition) {
        this.definition = definition;
    }

    private Stream<ConditionFilter> extract(final WhereFilter filter) {
        return filter.walk(this);
    }

    @Override
    public Stream<ConditionFilter> visitOther(WhereFilter filter) {
        if (filter instanceof ConditionFilter) {
            return Stream.of((ConditionFilter) filter);
        }
        // A match or range filter that cannot use its value compiles a ConditionFilter in its place.
        if (filter instanceof MatchFilter) {
            return Stream.ofNullable(((MatchFilter) filter).getFailoverFilterFor(definition));
        }
        if (filter instanceof RangeFilter) {
            return Stream.ofNullable(((RangeFilter) filter).getFailoverFilterFor(definition));
        }
        return Stream.empty();
    }

    @Override
    public Stream<ConditionFilter> visit(WhereFilterInvertedImpl filter) {
        return extract(filter.getWrappedFilter());
    }

    @Override
    public Stream<ConditionFilter> visit(WhereFilterSerialImpl filter) {
        return extract(filter.getWrappedFilter());
    }

    @Override
    public Stream<ConditionFilter> visit(WhereFilterWithDeclaredBarriersImpl filter) {
        return extract(filter.getWrappedFilter());
    }

    @Override
    public Stream<ConditionFilter> visit(WhereFilterWithRespectedBarriersImpl filter) {
        return extract(filter.getWrappedFilter());
    }

    @Override
    public Stream<ConditionFilter> visit(DisjunctiveFilter filter) {
        return filter.getFilters().stream().flatMap(this::extract);
    }

    @Override
    public Stream<ConditionFilter> visit(ConjunctiveFilter filter) {
        return filter.getFilters().stream().flatMap(this::extract);
    }
}
