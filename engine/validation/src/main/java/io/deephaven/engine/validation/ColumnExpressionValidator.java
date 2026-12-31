//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.validation;

import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.select.*;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Checks the formulas and filters a client sends before they run, and throws for any that calls a method or constructor
 * this validator does not allow.
 * <p>
 * Only the methods and constructors a formula calls by name are checked. Code that runs without the formula naming it
 * is not:
 * <ul>
 * <li>a value's own methods that the language calls, such as {@code toString} when a value is concatenated with a
 * string;</li>
 * <li>a class's static initializer, which reading one of the class's static fields may run;</li>
 * <li>the functions that carry out operators, casts and type conversions, such as unboxing a value, widening a
 * primitive, or passing a vector as an array.</li>
 * </ul>
 */
public interface ColumnExpressionValidator {
    WhereFilter[] validateSelectFilters(final String[] conditionalExpressions, final TableDefinition definition);

    void validateColumnExpressions(final SelectColumn[] selectColumns, final String[] originalExpressions,
            final TableDefinition definition);

    void validateConditionFilters(List<ConditionFilter> conditionFilters, TableDefinition definition);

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
