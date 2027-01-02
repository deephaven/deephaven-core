//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.filter;

import io.deephaven.engine.table.impl.select.AbstractConditionFilter;
import io.deephaven.engine.table.impl.select.ConditionFilter;
import io.deephaven.engine.table.impl.select.ConjunctiveFilter;
import io.deephaven.engine.table.impl.select.DisjunctiveFilter;
import io.deephaven.engine.table.impl.select.MatchFilter;
import io.deephaven.engine.table.impl.select.RangeFilter;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterFactory;
import io.deephaven.engine.table.impl.select.WhereFilterWithDeclaredBarriersImpl;
import io.deephaven.engine.table.impl.select.WhereFilterInvertedImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithRespectedBarriersImpl;
import io.deephaven.engine.table.impl.select.WhereFilterSerialImpl;

public enum TransformToFinalFormula implements WhereFilter.Visitor<WhereFilter> {
    TRANSFORM_TO_FINAL_FORMULA;

    public static WhereFilter of(final WhereFilter filter) {
        return filter.walk(TRANSFORM_TO_FINAL_FORMULA);
    }

    @Override
    public WhereFilter visitOther(WhereFilter filter) {
        if (filter instanceof AbstractConditionFilter
                && ((AbstractConditionFilter) filter).hasConstantArrayAccess()) {
            final String reprint = ((AbstractConditionFilter) filter).getFormulaShiftedColumnDefinitions().getFirst();
            // WhereFilterFactory's match and range filters take a literal's printed body as its value, and their
            // patterns stop at a line terminator. The reprint holds a backslash or line terminator only inside a
            // literal, so without them each literal's body is its value and those filters read it correctly.
            if (readsAsWritten(reprint)) {
                return WhereFilterFactory.getExpression(reprint);
            }
            // The reprint escapes an apostrophe as \047 only to keep it from the time-literal scan. A match or range
            // filter reads the apostrophe as written, and converts its value to the column type where a condition
            // filter may not (CompressedString).
            final String restored = restoreApostrophes(reprint);
            if (restored != null) {
                final WhereFilter typed = WhereFilterFactory.getExpression(restored);
                if (typed instanceof MatchFilter || typed instanceof RangeFilter) {
                    return typed;
                }
            }
            return ConditionFilter.createConditionFilter(reprint);
        }
        return filter;
    }

    private static boolean readsAsWritten(final String reprint) {
        return reprint.chars().noneMatch(c -> c == '\\' || c == '\n' || c == '\r' || c == '\u0085'
                || c == '\u2028' || c == '\u2029');
    }

    /**
     * Returns the reprint with each {@code \047} replaced by an apostrophe, or null if any other backslash remains or
     * the result does not read as written.
     */
    private static String restoreApostrophes(final String reprint) {
        final StringBuilder restored = new StringBuilder(reprint.length());
        for (int i = 0; i < reprint.length(); i++) {
            final char c = reprint.charAt(i);
            if (c != '\\') {
                restored.append(c);
            } else if (reprint.startsWith("047", i + 1)) {
                restored.append('\'');
                i += 3;
            } else {
                return null;
            }
        }
        return readsAsWritten(restored.toString()) ? restored.toString() : null;
    }

    @Override
    public WhereFilter visit(final WhereFilterInvertedImpl filter) {
        return WhereFilterInvertedImpl.of(of(filter.getWrappedFilter()));
    }

    @Override
    public WhereFilter visit(final WhereFilterSerialImpl filter) {
        return of(filter.getWrappedFilter()).withSerial();
    }

    @Override
    public WhereFilter visit(final WhereFilterWithDeclaredBarriersImpl filter) {
        return of(filter.getWrappedFilter()).withDeclaredBarriers(filter.declaredBarriers());
    }

    @Override
    public WhereFilter visit(final WhereFilterWithRespectedBarriersImpl filter) {
        return of(filter.getWrappedFilter()).withRespectedBarriers(filter.respectedBarriers());
    }

    @Override
    public WhereFilter visit(final DisjunctiveFilter filter) {
        return DisjunctiveFilter.of(
                filter.getFilters().stream()
                        .map(TransformToFinalFormula::of)
                        .toArray(WhereFilter[]::new));
    }

    @Override
    public WhereFilter visit(final ConjunctiveFilter filter) {
        return ConjunctiveFilter.of(
                filter.getFilters().stream()
                        .map(TransformToFinalFormula::of)
                        .toArray(WhereFilter[]::new));
    }
}
