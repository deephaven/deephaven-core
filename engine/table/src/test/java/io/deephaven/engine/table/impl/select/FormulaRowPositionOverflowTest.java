//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.datastructures.SizeException;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.junit.Assert.assertEquals;

/**
 * Pins {@code i} past {@code Integer.MAX_VALUE}: a formula throws {@code SizeException} from the first such row, and a
 * filter throws too. {@code ii} is correct everywhere. Filters see only the rows around the boundary, since a filter
 * over the whole table takes seconds on CI; ConditionFilterTest covers the whole-table path once.
 */
public class FormulaRowPositionOverflowTest extends FormulaBackendTestBase {

    private static final long MAX = Integer.MAX_VALUE;
    // Positions MAX + 1 .. MAX + 10 are past the int range.
    private static final long N = MAX + 11;
    private static final List<Long> PAST_MAX =
            LongStream.range(MAX + 1, N).boxed().collect(Collectors.toList());

    // The keys filter keeps among positions MAX - 4 .. N - 1; emptyTable keys equal positions.
    private static List<Long> filteredKeys(final String filter) {
        final Table huge = TableTools.emptyTable(N);
        final ConditionFilter condition = (ConditionFilter) ConditionFilter.createConditionFilter(filter);
        condition.init(huge.getDefinition());
        final List<Long> keys = new ArrayList<>();
        try (final RowSet selection = RowSetFactory.fromRange(MAX - 4, N - 1);
                final RowSet kept = condition.filter(selection, huge.getRowSet(), huge, false)) {
            kept.forAllRowKeys(keys::add);
        }
        return keys;
    }

    private static Object viewAt(final String expr, final long position) {
        final ColumnSource<?> source = TableTools.emptyTable(N).view("R = " + expr).getColumnSource("R");
        return source.get(position);
    }

    @Test
    public void formulaIThrowsPastMax() {
        assertEquals(Integer.MAX_VALUE, viewAt("i", MAX));
        for (final long position : List.of(MAX + 1, N - 1)) {
            assertCause("i at " + position, failure(() -> viewAt("i", position)), SizeException.class,
                    "i usage cannot proceed without losing precision");
        }
    }

    @Test
    public void filterIThrowsPastMax() {
        assertCause("filter i < 0", failure(() -> filteredKeys("i < 0")), SizeException.class,
                "i usage cannot proceed without losing precision");
    }

    @Test
    public void iiIsCorrect() {
        assertEquals(MAX + 1, viewAt("ii", MAX + 1));
        assertEquals(N - 1, viewAt("ii", N - 1));
        assertEquals(PAST_MAX, filteredKeys("ii > 2147483647L"));
    }

    private static RuntimeException failure(final Runnable action) {
        try {
            action.run();
        } catch (final RuntimeException e) {
            return e;
        }
        throw new AssertionError("nothing thrown");
    }
}
