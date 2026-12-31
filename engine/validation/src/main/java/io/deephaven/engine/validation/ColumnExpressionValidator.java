//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.validation;

import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.select.*;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

public interface ColumnExpressionValidator {
    WhereFilter[] validateSelectFilters(final String[] conditionalExpressions, final TableDefinition definition);

    void validateColumnExpressions(final SelectColumn[] selectColumns, final String[] originalExpressions,
            final TableDefinition definition);

    void validateConditionFilters(List<ConditionFilter> conditionFilters, TableDefinition definition);

    /**
     * Whether the engine may compile the string a filter was built from by {@link WhereFilterFactory}: as a
     * {@link ConditionFilter}, or as the formula a {@link MatchFilter} or {@link RangeFilter} fails over to when it
     * cannot use its value.
     *
     * @param filter the filter
     * @return whether the filter's string must be validated as a formula
     */
    static boolean mayCompile(final WhereFilter filter) {
        try (final Stream<ConditionFilter> compiled = ExtractConditionFilters.of(filter)) {
            return compiled.findAny().isPresent();
        }
    }

    default void validateWhereFilters(List<WhereFilter> whereFilter, TableDefinition definition) {
        validateConditionFilters(extractConditionFilters(whereFilter), definition);
    }

    private static List<ConditionFilter> extractConditionFilters(List<WhereFilter> whereFilters) {
        final List<ConditionFilter> conditionFilters = new ArrayList<>();
        for (final WhereFilter whereFilter : whereFilters) {
            try (final Stream<ConditionFilter> stream = ExtractConditionFilters.of(whereFilter)) {
                stream.forEachOrdered(conditionFilters::add);
            }
        }
        return conditionFilters;
    }
}
