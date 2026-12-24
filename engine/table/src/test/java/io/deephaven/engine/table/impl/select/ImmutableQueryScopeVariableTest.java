//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import org.junit.Rule;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.deephaven.engine.testutil.TstUtils.addToTable;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.testutil.TstUtils.testRefreshingTable;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertTrue;

/**
 * Query-scope variable values that count as immutable let a condition filter read previous values and let a formula
 * report itself stateless; other values do neither.
 */
public class ImmutableQueryScopeVariableTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private static final class Case {
        final String name;
        final Object value;
        final boolean immutable;

        Case(final String name, final Object value, final boolean immutable) {
            this.name = name;
            this.value = value;
            this.immutable = immutable;
        }
    }

    private static List<Case> cases() {
        return List.of(
                new Case("Integer", 5, true),
                new Case("String", "s", true),
                new Case("BigInteger", BigInteger.TEN, true),
                new Case("BigDecimal", BigDecimal.ONE, true),
                new Case("Instant", Instant.EPOCH, true),
                new Case("ZonedDateTime", ZonedDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC), true),
                new Case("Duration", Duration.ofSeconds(1), true),
                new Case("Period", Period.ofDays(1), true),
                new Case("LocalDate", LocalDate.of(2020, 1, 1), true),
                new Case("LocalTime", LocalTime.NOON, true),
                new Case("LocalDateTime", LocalDateTime.of(2020, 1, 1, 0, 0), true),
                new Case("ZoneId region", ZoneId.of("America/New_York"), true),
                new Case("ZoneOffset", ZoneOffset.ofHours(5), true),
                new Case("OffsetDateTime", OffsetDateTime.of(2020, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC), true),
                new Case("OffsetTime", OffsetTime.of(12, 0, 0, 0, ZoneOffset.UTC), true),
                new Case("Year", Year.of(2020), true),
                new Case("YearMonth", YearMonth.of(2020, 1), true),
                new Case("MonthDay", MonthDay.of(1, 1), true),
                new Case("DayOfWeek", DayOfWeek.MONDAY, true),
                new Case("Month", Month.JANUARY, true),
                new Case("UUID", new UUID(1, 2), true),
                new Case("null", null, true),
                new Case("Table", TableTools.emptyTable(1), true),
                // Exact class only: a subclass of a non-final type may be mutable.
                new Case("BigInteger subclass", new BigInteger("1") {}, false),
                new Case("int[]", new int[] {1}, false),
                new Case("ArrayList", new ArrayList<>(List.of(1)), false));
    }

    @Test
    public void prevFilteringAllowedOnlyForImmutableVariables() {
        final QueryTable source = testRefreshingTable(i(0, 1, 2).toTracking(), intCol("X", 1, 5, 9));
        // Always true, but reads v whatever its type.
        final String formula = "X > 2 && (isNull(v) || !isNull(v))";

        final Map<Case, ConditionFilter> filters = new LinkedHashMap<>();
        for (final Case c : cases()) {
            QueryScope.addParam("v", c.value);
            final ConditionFilter filter = (ConditionFilter) ConditionFilter.createConditionFilter(formula);
            filter.init(source.getDefinition());
            filters.put(c, filter);
        }

        final List<String> mismatches = new ArrayList<>();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            // Previous X is 1, 5, 9 (rows 1 and 2 match); current is 10, 0, 9 (rows 0 and 2).
            addToTable(source, i(0, 1), intCol("X", 10, 0));
            try (final RowSet prevRows = source.getRowSet().copyPrev();
                    final RowSet expected = RowSetFactory.fromKeys(1, 2)) {
                for (final Map.Entry<Case, ConditionFilter> e : filters.entrySet()) {
                    final Case c = e.getKey();
                    try (final WritableRowSet result = e.getValue().filter(prevRows, prevRows, source, true)) {
                        if (!c.immutable) {
                            mismatches.add(c.name + ": filtered previous values, expected refusal");
                        } else if (result.size() != expected.size() || !expected.subsetOf(result)) {
                            mismatches.add(c.name + ": previous-value rows " + result + ", expected " + expected);
                        }
                    } catch (final WhereFilter.PreviousFilteringNotSupported ex) {
                        if (c.immutable) {
                            mismatches.add(c.name + ": refused previous values: " + ex.getMessage());
                        }
                    }
                }
            }
        });
        assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }

    @Test
    public void prevFilteringRefusedWithColumnArrays() {
        final QueryTable source = testRefreshingTable(i(0, 1, 2).toTracking(), intCol("X", 1, 5, 9));
        QueryScope.addParam("v", 2);
        // Column arrays read current values, so X_[i] == X holds only where X did not change.
        final List<String> formulas = List.of("X > v && X_[i] == X", "X > 2 && X_[i] == X");

        final Map<String, ConditionFilter> filters = new LinkedHashMap<>();
        for (final String formula : formulas) {
            final ConditionFilter filter = (ConditionFilter) ConditionFilter.createConditionFilter(formula);
            filter.init(source.getDefinition());
            filters.put(formula, filter);
        }

        final List<String> mismatches = new ArrayList<>();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(source, i(0, 1), intCol("X", 10, 0));
            try (final RowSet prevRows = source.getRowSet().copyPrev()) {
                for (final Map.Entry<String, ConditionFilter> e : filters.entrySet()) {
                    try (final WritableRowSet result = e.getValue().filter(prevRows, prevRows, source, true)) {
                        mismatches.add(e.getKey() + ": filtered previous values (rows " + result
                                + "), expected refusal");
                    } catch (final WhereFilter.PreviousFilteringNotSupported expected) {
                    }
                }
            }
        });
        assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }

    @Test
    public void formulaStatelessOnlyForImmutableVariables() {
        final Table source = TableTools.newTable(intCol("X", 1));
        final boolean saved = QueryTable.STATELESS_SELECT_BY_DEFAULT;
        QueryTable.STATELESS_SELECT_BY_DEFAULT = false;
        try {
            final List<String> mismatches = new ArrayList<>();
            for (final Case c : cases()) {
                QueryScope.addParam("v", c.value);
                final SelectColumn column = SelectColumnFactory.getExpression("Z = v");
                column.initDef(source.getDefinition().getColumnNameMap());
                if (column.isStateless() != c.immutable) {
                    mismatches.add(c.name + ": isStateless " + column.isStateless() + ", expected " + c.immutable);
                }
            }
            assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
        } finally {
            QueryTable.STATELESS_SELECT_BY_DEFAULT = saved;
        }
    }
}
