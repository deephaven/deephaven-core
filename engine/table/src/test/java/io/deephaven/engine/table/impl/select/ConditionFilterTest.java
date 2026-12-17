//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.BaseTable;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.datastructures.SizeException;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.List;

import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link ConditionFilter}.
 */
public class ConditionFilterTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private Table table;

    @Before
    public void setUp() {
        table = TableTools.newTable(intCol("X", 1, 5, 9), intCol("Y", 2, 4, 6));
    }

    private static ConditionFilter initialized(final String formula, final Table table) {
        final ConditionFilter filter = (ConditionFilter) ConditionFilter.createConditionFilter(formula);
        filter.init(table.getDefinition());
        return filter;
    }

    @Test
    public void testGetNumInputsUsedCountsColumns() {
        assertEquals(1, initialized("X > 5", table).getNumInputsUsed());
        assertEquals(2, initialized("X > 5 && Y < 5", table).getNumInputsUsed());
        assertEquals("a column referenced twice is one input", 1, initialized("X > 5 && X < 9", table)
                .getNumInputsUsed());
    }

    /**
     * A copy of a filter initialized from a vectorizable Python function must still know it is a Python filter, so that
     * its {@code permitParallelization()} keeps consulting the interpreter's threading model. That method needs a
     * running interpreter, which this module's tests do not have, so the marker itself is checked reflectively.
     */
    @Test
    public void testCopyPreservesPythonFilterMarker() throws Exception {
        final ConditionFilter filter = initialized("X > 5", table);
        // Stand in for checkAndInitializeVectorization, which installs the vectorized function through this hook; the
        // filter's own generated kernel serves as the installed Filter here, only the marker matters.
        filter.setPythonFilter(filter.getFilter(table, table.getRowSet()));
        assertTrue("sanity: the original is marked as a Python filter", isPythonFilter(filter));

        assertTrue("the copy must remain a Python filter", isPythonFilter(filter.copy()));
    }

    private static boolean isPythonFilter(final ConditionFilter filter) throws Exception {
        final Field field = ConditionFilter.class.getDeclaredField("pythonFilter");
        field.setAccessible(true);
        return field.getBoolean(filter);
    }

    @Test
    public void testGetNumInputsUsedCountsVirtualRowVariables() {
        assertEquals("i is an input", 1, initialized("i > 0", table).getNumInputsUsed());
        assertEquals("a column plus ii is two inputs", 2, initialized("X > 5 && ii > 0", table).getNumInputsUsed());
        assertEquals("a column plus i, ii and k is four inputs", 4,
                initialized("X > 5 && i > 0 && ii > 0 && k > 0", table).getNumInputsUsed());
    }

    @Test
    public void testUnsafeRefreshingMessageNamesConfigurationProperty() {
        final BaseTable<?> refreshing = (BaseTable<?>) TstUtils.testRefreshingTable(intCol("X", 1))
                .withoutAttributes(List.of(BaseTable.TEST_SOURCE_TABLE_ATTRIBUTE));
        final ConditionFilter filter = initialized("X > ii", refreshing);
        final IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> filter.validateSafeForRefresh(refreshing));
        assertTrue(e.getMessage(),
                e.getMessage().endsWith(
                        " set the system property AbstractFormulaColumn.allowUnsafeRefreshingFormulas=true."));
    }

    @Test
    public void testWhereIPastIntMaxThrows() {
        final Table huge = TableTools.emptyTable(Integer.MAX_VALUE + 11L);
        final Exception e = assertThrows("where on i past Integer.MAX_VALUE must throw, not wrap to negative",
                Exception.class, () -> huge.where("i < 0"));
        assertSizeExceptionInChain(e);
    }

    @Test
    public void testIPastIntMaxThrowsOnFullSelection() {
        final Table huge = TableTools.emptyTable(Integer.MAX_VALUE + 11L);
        final ConditionFilter filter = initialized("i < 0", huge);
        final RowSet fullSet = huge.getRowSet();
        final Exception e = assertThrows("i past Integer.MAX_VALUE must throw, not wrap to negative",
                Exception.class, () -> filter.filter(fullSet, fullSet, huge, false).close());
        assertSizeExceptionInChain(e);
    }

    @Test
    public void testIPastIntMaxThrowsOnNarrowedSelection() {
        final Table huge = TableTools.emptyTable(Integer.MAX_VALUE + 11L);
        final ConditionFilter filter = initialized("i < 0", huge);
        try (final RowSet selection = RowSetFactory.fromRange(Integer.MAX_VALUE - 4L, Integer.MAX_VALUE + 10L)) {
            final Exception e = assertThrows("i past Integer.MAX_VALUE must throw, not wrap to negative",
                    Exception.class, () -> filter.filter(selection, huge.getRowSet(), huge, false).close());
            assertSizeExceptionInChain(e);
        }
    }

    /**
     * A filter that reads a column array binds it to the table of the where that uses it, so a second where refuses it,
     * and a copy reads the second table's column.
     */
    @Test
    public void testColumnArrayReuseRefused() {
        final Table first = TableTools.newTable(intCol("A", 1, 2, 3));
        final Table second = TableTools.newTable(intCol("A", 7, 8));
        final WhereFilter filter = WhereFilterFactory.getExpression("A_.size() == 2 && A_.get(0) == 7");

        assertEquals(0, first.where(filter).size());
        final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> second.where(filter));
        assertTrue(failure.getMessage(), failure.getMessage().contains("copy()"));
        TstUtils.assertTableEquals(second, second.where(filter.copy()));
    }

    /**
     * The virtual row variables of a filter over every row of a table are the rows' positions in the table, when the
     * selection is a copy of the table's row set rather than the row set itself, across several chunks.
     */
    @Test
    public void testVirtualRowVariablesOverEveryRow() {
        // the row keys are twice the positions
        final Table even = TableTools.emptyTable(20_000).where("ii % 2 == 0");
        for (final String formula : List.of("i % 1000 == 7", "ii % 1000 == 7")) {
            final ConditionFilter filter = initialized(formula, even);
            try (final RowSet selection = even.getRowSet().copy();
                    final RowSet matched = filter.filter(selection, even.getRowSet(), even, false)) {
                assertEquals(formula, RowSetFactory.fromKeys(14, 2014, 4014, 6014, 8014, 10014, 12014, 14014, 16014,
                        18014), matched);
            }
        }
    }

    private static void assertSizeExceptionInChain(final Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t instanceof SizeException) {
                return;
            }
        }
        throw new AssertionError("expected a SizeException in the cause chain", thrown);
    }
}
