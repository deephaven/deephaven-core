//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.UncheckedDeephavenException;
import io.deephaven.api.ColumnName;
import io.deephaven.api.Selectable;
import io.deephaven.api.SortColumn;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.snapshot.SnapshotWhenOptions.Flag;
import io.deephaven.auth.AuthContext;
import io.deephaven.base.FileUtils;
import io.deephaven.base.log.LogOutput;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.exceptions.UpdateGraphConflictException;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.liveness.SingletonLivenessManager;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.table.impl.select.*;
import io.deephaven.engine.table.impl.sources.BooleanAdaptiveSparseSource;
import io.deephaven.engine.table.impl.sources.ConvertibleTimeSource;
import io.deephaven.engine.table.impl.sources.DelegatingColumnSource;
import io.deephaven.engine.table.impl.sources.IntegerArraySource;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.engine.table.impl.sources.RedirectedColumnSource;
import io.deephaven.engine.table.impl.sources.InstantAdaptiveSparseSource;
import io.deephaven.engine.table.impl.sources.LongAsInstantColumnSource;
import io.deephaven.engine.table.impl.sources.LongAdaptiveSparseSource;
import io.deephaven.engine.table.impl.sources.ObjectAdaptiveSparseSource;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.sources.ZonedDateTimeAdaptiveSparseSource;
import io.deephaven.engine.table.impl.sources.NullValueColumnSource;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.table.impl.util.LongColumnSourceRowRedirection;
import io.deephaven.engine.table.impl.util.RowRedirection;
import io.deephaven.engine.table.impl.util.UpdateCoalescer;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.generator.*;
import io.deephaven.engine.updategraph.LogicalClock;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.updategraph.UpdateGraphLock;
import io.deephaven.engine.util.TableTools;
import io.deephaven.io.log.LogEntry;
import io.deephaven.parquet.table.ParquetInstructions;
import io.deephaven.parquet.table.ParquetTools;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.locks.AwareFunctionalLock;
import io.deephaven.util.type.ArrayTypeUtils;
import io.deephaven.vector.*;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.groovy.util.Maps;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.io.File;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.*;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.deephaven.api.agg.Aggregation.*;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.*;
import static org.junit.Assert.*;

/**
 * Test of QueryTable functionality.
 * <p>
 * This test used to be a catch-all, but at over 7,000 lines became unwieldy. It is still somewhat of a catch-all, but
 * some specific classes of tests have been broken out.
 * <p>
 * See also {@link QueryTableAggregationTest}, {@link QueryTableJoinTest}, {@link QueryTableSelectUpdateTest},
 * {@link QueryTableFlattenTest}, and {@link QueryTableSortTest}.
 */
@Category(OutOfBandTest.class)
public class QueryTableTest extends QueryTableTestBase {

    @Test
    public void testStupidCast() {
        QueryTable table = testRefreshingTable(i(2, 4, 6).toTracking());
        // noinspection UnusedAssignment
        table = (QueryTable) table.select("x =1.2", "x=(int)x");
    }

    /**
     * Test Table.validate() on a few positive and negative cases
     */
    @Test
    public void testFormulaValidation() {
        final String[][] positives = new String[][] {
                new String[] {"X = 12"},
                new String[] {"X = 12", "Y = X + 12"},
                new String[] {"X = 12", "Y = X + 12", "Z = Math.min(X_[i - 1], Y_[i - 1])"}
        };

        final String[][] negatives = new String[][] {
                new String[] {"X = twelve"},
                new String[] {"X = 12", "Y = WEIRD + 12"},
                new String[] {"X = 12", "Y = X + 12", "Z = Math.blob(X_[i - 1], Y_[i - 1])"}
        };

        for (String[] columns : positives) {
            ((QueryTable) TableTools.emptyTable(10)).validateSelect(SelectColumn.from(Selectable.from(columns)));
        }

        for (String[] columns : negatives) {
            try {
                ((QueryTable) TableTools.emptyTable(10)).validateSelect(SelectColumn.from(Selectable.from(columns)));
                fail("validation should have failed for: " + Arrays.toString(columns));
            } catch (FormulaCompilationException fce) {
                // Expected.
            }
        }
    }

    /**
     * Test that the formula can see the internal variable that DateTimeUtils introduces here. (Prior to IDS-6532 this
     * threw an exception).
     */
    @Test
    public void testIds6532() {
        final Table empty = emptyTable(5);
        final SelectColumn sc = SelectColumnFactory.getExpression("Result = '2020-03-15T09:45:00.000000000 UTC'");
        // First time ok
        // noinspection unused
        final Table t1 = empty.select(List.of(sc));
        // Second time throws exception
        // noinspection unused
        final Table t2 = empty.select(List.of(sc));
    }

    /**
     * Test that the formula behaves correctly when there are are two initDefs() without an intervening request to
     * compile the formula. Prior to the second update to IDS-6532, this threw an exception, although typically only by
     * OpenAPI code (because that code uses validateSelect() whereas other code tends not to). The issue is that this
     * sequence of operations works:
     * <p>
     * initDef() get compiled formula initDef() get compiled formula
     * <p>
     * But (prior to this change) this sequence of operations would not work: initDef() initDef() get compiled formula
     * <p>
     * The reason the second one breaks is that (prior to this change), when using certain Time literals, the second
     * initDef() changes Formula state in such a way that a subsequent compilation would not succeed. The reason this
     * break was not observed in practice is that most usages are like the first example: there is a compilation request
     * interposed between initDefs() and, thanks to formula caching, the second compilation uses the cached Formula
     * object from the first compilation and doesn't actually invoke the compiler again.
     */
    @Test
    public void testIds6532_part2() {
        final Table empty = emptyTable(5);
        final SelectColumn sc = SelectColumnFactory.getExpression("Result = '2020-03-15T09:45:00.000000000 UTC'");
        ((QueryTable) empty).validateSelect(sc);
        empty.select(List.of(sc));
    }

    /**
     * The formula generation code used to create internal variables called "__chunk" + columnName; it also created an
     * internal variable called "__chunkPos". Prior to the change that fixed this, a formula compilation error can
     * happen if the customer names their column "Pos".
     */
    @Test
    public void testIds6614() {
        final Table empty = emptyTable(5);
        final Table table1 = empty.select("Pos = 1");
        table1.select("Result = Pos + 2");
    }

    /**
     * Confirm that the system behaves correctly with select validation and the new "flatten" code QueryTable#select().
     * Prior to the change that fixed this, "validateSelect" would cause the SelectColumn to get associated with one
     * RowSet, but then select() would want to flatten that RowSet, so a later initDef would try to associate it with a
     * different RowSet, and then the assertion would fail at AbstractFormulaColumn.java:86. The simple fix is that
     * validateSelect() should copy its select columns before using them and then throw away the copies.
     */
    @Test
    public void testIds6760() {
        final Table t = emptyTable(10).select("II = ii").where("II > 5");
        final SelectColumn sc = SelectColumnFactory.getExpression("XX = II + 1000");
        ((QueryTable) t).validateSelect(sc);
        t.select(List.of(sc));
    }

    @Test
    public void testIds1822() {
        // formula column preserving types
        final Table t = emptyTable(5).select("I=i", "X=i=0?null:42");
        final Table t2 = t.update("X=isNull(X) ? 0 : X", "Y=(X)");
        final Table t3 = t.update("X=isNull(X) ? 0 : X", "Y=X");
        final Table t4 = t.update("X=isNull(X) ? 0 : X").update("Y=X");

        assertTableEquals(t2, t4);
        assertTableEquals(t3, t4);

        // formula column changing types
        final Table u = emptyTable(5).select("I=i", "X=i=0?null:42");
        final Table u2 = u.update("X=isNull(X) ? 0.1 : (double)X", "Y=(X)");
        final Table u3 = u.update("X=isNull(X) ? 0.1 : (double)X", "Y=X");
        final Table u4 = u.update("X=isNull(X) ? 0.1 : (double)X").update("Y=X");

        assertTableEquals(u2, u4);
        assertTableEquals(u3, u4);

        // source column
        final Table v = emptyTable(5).select("I=i", "X=i=0?null:42");
        final Table v3 = v.update("Z=isNull(X) ? 0 : X", "Y=Z");
        final Table v4 = v.update("Z=isNull(X) ? 0 : X").update("Y=Z");

        assertTableEquals(v3, v4);
    }

    @Test
    public void testViewIncremental() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columnInfo;
        final int size = 50;
        final QueryTable queryTable = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>("a", "b", "c", "d", "e"),
                        new IntGenerator(10, 100),
                        new SetGenerator<>(10.1, 20.1, 30.1)));

        final Table sortedTable = queryTable.sort("intCol");

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> queryTable.updateView("intCol=intCol * 2")),
                EvalNugget.from(() -> queryTable.updateView("intCol=intCol + doubleCol")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol / 2", "newCol2=newCol * 4")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol / 2").updateView("newCol2=newCol * 4")),
                EvalNugget.from(() -> queryTable.view("intCol=intCol * 2")),
                EvalNugget.from(() -> queryTable.view("intCol=intCol + doubleCol")),
                EvalNugget.from(() -> queryTable.view("newCol=intCol / 2").updateView("newCol2=newCol * 4")),
                EvalNugget.from(() -> sortedTable.updateView("intCol=intCol * 2")),
                EvalNugget.from(() -> sortedTable.updateView("intCol=intCol + doubleCol")),
                EvalNugget.from(() -> sortedTable.updateView("newCol=intCol / 2", "newCol2=newCol * 4")),
                EvalNugget.from(() -> sortedTable.updateView("newCol=intCol / 2").updateView("newCol2=newCol * 4")),
                EvalNugget.from(() -> sortedTable.view("intCol=intCol * 2")),
                EvalNugget.from(() -> sortedTable.view("intCol=intCol + doubleCol")),
                EvalNugget.from(() -> sortedTable.view("newCol=intCol / 2").updateView("newCol2=newCol * 4")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol / 2", "newCol2=newCol_[i-1] * 4")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol / 2", "newCol2=newCol_[i-1] * newCol")),
                EvalNugget.from(() -> queryTable.updateView("repeatedCol=doubleCol - 0.5", "newCol=intCol / 2",
                        "repeatedCol=newCol_[i-1] * repeatedCol")),
                EvalNugget.from(() -> queryTable.updateView("newCol2=intCol / 2", "newCol=newCol2_[i-1] + 7")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol_[i-1]")),
                EvalNugget.from(() -> sortedTable.updateView("newCol=intCol / 2", "newCol2=newCol_[i-1] * 4")),
                EvalNugget.from(() -> sortedTable.updateView("newCol=intCol / 2", "newCol2=newCol_[i-1] * newCol")),
                EvalNugget.from(() -> sortedTable.updateView("repeatedCol=doubleCol - 0.5", "newCol=intCol / 2",
                        "repeatedCol=newCol_[i-1] * repeatedCol")),
                EvalNugget.from(() -> sortedTable.updateView("newCol2=intCol / 2", "newCol=newCol2_[i-1] + 7")),
                EvalNugget.from(() -> sortedTable.updateView("newCol=intCol_[i-1]")),
                EvalNugget.from(() -> queryTable.view("newCol=intCol_[i-1]")),
                EvalNugget.from(() -> queryTable.view("newCol=intCol / 2", "newCol2=newCol_[i-1] * 4")),
                EvalNugget.from(() -> queryTable.view("newCol=intCol / 2", "newCol2=newCol_[i-1] * newCol")),
                EvalNugget.from(() -> queryTable.view("repeatedCol=doubleCol - 0.5", "newCol=intCol / 2",
                        "repeatedCol=newCol_[i-1] * repeatedCol")),
                EvalNugget.from(() -> queryTable.view("newCol2=intCol / 2", "newCol=newCol2_[i-1] + 7")),
                EvalNugget.from(() -> sortedTable.view("newCol=intCol_[i-1]")),
                EvalNugget.from(() -> sortedTable.view("newCol=intCol / 2", "newCol2=newCol_[i-1] * 4")),
                EvalNugget.from(() -> sortedTable.view("newCol=intCol / 2", "newCol2=newCol_[i-1] * newCol")),
                EvalNugget.from(() -> sortedTable.view("repeatedCol=doubleCol - 0.5", "newCol=intCol / 2",
                        "repeatedCol=newCol_[i-1] * repeatedCol")),
                EvalNugget.from(() -> sortedTable.view("newCol2=intCol / 2", "newCol=newCol2_[i-1] + 7")),
                EvalNugget.from(() -> queryTable.updateView("newCol2=intCol / 2", "newCol=newCol2",
                        "newCol=newCol_[i-1] + 7")),
                EvalNugget.from(() -> queryTable.updateView("newCol=intCol / 2", "newCol=newCol_[i-1] + 7")),
        };

        for (int i = 0; i < 10; i++) {
            simulateShiftAwareStep(size, random, queryTable, columnInfo, en);
        }
    }

    @Test
    public void testView() {
        QueryScope.addParam("indexMinEdge", 2.0);
        QueryScope.addParam("IsIndex", true);
        QueryScope.addParam("MEF", 1.0);
        QueryScope.addParam("LnRatioStd", 1.0);
        QueryScope.addParam("VegaPer", 1.0);
        TableTools.emptyTable(3).updateView("MinEdge = (IsIndex ? indexMinEdge : MEF * LnRatioStd) * VegaPer");

        final QueryTable table0 = (QueryTable) TableTools.emptyTable(3).view("x = i*2", "y = \"\" + x");
        assertArrayEquals(new int[] {0, 2, 4}, ColumnVectors.ofInt(table0, "x").toArray());
        assertArrayEquals(new String[] {"0", "2", "4"}, ColumnVectors.ofObject(table0, "y", String.class).toArray());

        final QueryTable table = (QueryTable) table0.updateView("z = x + 1", "x = z + 1", "t = x - 3");
        assertArrayEquals(new int[] {1, 3, 5}, ColumnVectors.ofInt(table, "z").toArray());
        assertArrayEquals(new int[] {2, 4, 6}, ColumnVectors.ofInt(table, "x").toArray());
        assertArrayEquals(new int[] {-1, 1, 3}, ColumnVectors.ofInt(table, "t").toArray());

        final QueryTable table1 = testRefreshingTable(i(2, 4, 6).toTracking(),
                col("x", 1, 2, 3), col("y", 'a', 'b', 'c'));
        final QueryTable table2 = (QueryTable) table1.updateView("z = x", "x = z + 1", "t = x - 3");
        final ShiftObliviousListener table2Listener = newListenerWithGlobals(table2);
        table2.addUpdateListener(table2Listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table1, i(7, 9), col("x", 4, 5), col("y", 'd', 'e'));
            table1.notifyListeners(i(7, 9), i(), i());
        });
        assertEquals(5, table1.size());
        assertEquals(5, table2.size());
        assertTableEquals(table2, table1.update("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i(7, 9));
        assertEquals(modified, i());
        assertEquals(removed, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table1, i(7, 9), col("x", 3, 10), col("y", 'e', 'd'));
            table1.notifyListeners(i(), i(), i(7, 9));
        });
        assertEquals(5, table1.size());
        assertEquals(5, table2.size());
        assertTableEquals(table2, table1.update("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i());
        assertEquals(modified, i(7, 9));
        assertEquals(removed, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table1, i(2, 6, 7));
            table1.notifyListeners(i(), i(2, 6, 7), i());
        });

        assertEquals(2, table1.size());
        assertEquals(2, table2.size());
        assertTableEquals(table2, table1.update("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i());
        assertEquals(removed, i(2, 6, 7));
        assertEquals(modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table1, i(9));
            addToTable(table1, i(2, 4, 6), col("x", 1, 22, 3), col("y", 'a', 'x', 'c'));
            table1.notifyListeners(i(2, 6), i(9), i(4));
        });

        assertEquals(3, table1.size());
        assertEquals(3, table2.size());
        assertTableEquals(table2, table1.update("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i(2, 6));
        assertEquals(removed, i(9));
        assertEquals(modified, i(4));

        final QueryTable table3 = testRefreshingTable(i(2, 4, 6).toTracking(),
                col("x", 1, 2, 3), col("y", 'a', 'b', 'c'));
        final QueryTable table4 = (QueryTable) table3.view("z = x", "x = z + 1", "t = x - 3");
        final ShiftObliviousListener table4Listener = newListenerWithGlobals(table4);
        table4.addUpdateListener(table4Listener);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table3, i(7, 9), col("x", 4, 5), col("y", 'd', 'e'));
            table3.notifyListeners(i(7, 9), i(), i());
        });

        assertEquals(5, table3.size());
        assertEquals(5, table4.size());
        assertTableEquals(table4, table3.select("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i(7, 9));
        assertEquals(modified, i());
        assertEquals(removed, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table3, i(7, 9), col("x", 3, 10), col("y", 'e', 'd'));
            table3.notifyListeners(i(), i(), i(7, 9));
        });

        assertEquals(5, table3.size());
        assertEquals(5, table4.size());
        assertTableEquals(table4, table3.select("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i());
        assertEquals(modified, i(7, 9));
        assertEquals(removed, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table3, i(2, 6, 7));
            table3.notifyListeners(i(), i(2, 6, 7), i());
        });

        assertEquals(2, table4.size());
        assertEquals(2, table3.size());
        assertTableEquals(table4, table3.select("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i());
        assertEquals(removed, i(2, 6, 7));
        assertEquals(modified, i());

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table3, i(9));
            addToTable(table3, i(2, 4, 6), col("x", 1, 22, 3), col("y", 'a', 'x', 'c'));
            table3.notifyListeners(i(2, 6), i(9), i(4));
        });

        assertEquals(3, table1.size());
        assertEquals(3, table3.size());
        assertTableEquals(table4, table3.select("z = x", "x = z + 1", "t = x - 3"));
        assertEquals(added, i(2, 6));
        assertEquals(removed, i(9));
        assertEquals(modified, i(4));
    }

    @Test
    public void testView1() {
        final Table t = testRefreshingTable(col("x", true, false, true));
        final Table t1 = t.select("y=x && true");
        final Table t2 = t.view("y=x && true");
        TableTools.merge(t1, t2);
        TableTools.merge(t2, t1);
        Table table2 = t.updateView("nullD = NULL_DOUBLE + 0");
        assertNull(table2.getColumnSource("nullD").get(table2.getRowSet().firstRowKey()));

        Table table1 = emptyTable(4).updateView("b1 = (i%2 = 0)?null:true").updateView("x = b1 == null?1:2")
                .select("x");
        assertArrayEquals(new int[] {1, 2, 1, 2}, ColumnVectors.ofInt(table1, "x").toArray());

        Table table = newTable(3, Arrays.asList("String", "Int"),
                Arrays.asList(TableTools.objColSource("c", "e", "g"), TableTools.colSource(2, 4, 6)));
        assertEquals(2, table.view(ArrayTypeUtils.EMPTY_STRING_ARRAY).numColumns());
        assertEquals(table.getDefinition().getColumns().get(0).getName(),
                table.view(ArrayTypeUtils.EMPTY_STRING_ARRAY).getDefinition().getColumns().get(0).getName());
        assertEquals(table.getDefinition().getColumns().get(1).getName(),
                table.view(ArrayTypeUtils.EMPTY_STRING_ARRAY).getDefinition().getColumns().get(1).getName());

        assertEquals(2, table.view("String", "Int").numColumns());
        assertEquals(table.getDefinition().getColumns().get(0).getName(),
                table.view("String", "Int").getDefinition().getColumns().get(0).getName());
        assertEquals(table.getDefinition().getColumns().get(1).getName(),
                table.view("String", "Int").getDefinition().getColumns().get(1).getName());

        assertEquals(2, table.view("Int", "String").numColumns());
        assertEquals(table.getDefinition().getColumns().get(0).getName(),
                table.view("Int", "String").getDefinition().getColumns().get(1).getName());
        assertEquals(table.getDefinition().getColumns().get(1).getName(),
                table.view("Int", "String").getDefinition().getColumns().get(0).getName());

        assertEquals(2, table.view("Int1=Int", "String1=String").numColumns());
        assertSame(table.getDefinition().getColumns().get(0).getDataType(),
                table.view("Int1=Int", "String1=String").getDefinition().getColumns().get(1).getDataType());
        assertSame(table.getDefinition().getColumns().get(1).getDataType(),
                table.view("Int1=Int", "String1=String").getDefinition().getColumns().get(0).getDataType());
        assertEquals("Int1", table.view("Int1=Int", "String1=String").getDefinition().getColumns().get(0).getName());
        assertEquals("String1", table.view("Int1=Int", "String1=String").getDefinition().getColumns().get(1).getName());

        table = TableTools.emptyTable(3);
        table = table.view("x = i*2", "y = \"\" + x");
        assertArrayEquals(new int[] {0, 2, 4}, ColumnVectors.ofInt(table, "x").toArray());
        assertArrayEquals(new String[] {"0", "2", "4"}, ColumnVectors.ofObject(table, "y", String.class).toArray());

        table = table.updateView("z = x + 1", "x = z + 1", "t = x - 3");
        assertArrayEquals(new int[] {1, 3, 5}, ColumnVectors.ofInt(table, "z").toArray());
        assertArrayEquals(new int[] {2, 4, 6}, ColumnVectors.ofInt(table, "x").toArray());
        assertArrayEquals(new int[] {-1, 1, 3}, ColumnVectors.ofInt(table, "t").toArray());
    }

    @Test
    public void testReinterpret() {
        final Table source = emptyTable(5).select("dt = epochNanosToInstant(ii)", "n = ii");
        final Table result = source.updateView(List.of(
                new ReinterpretedColumn<>("dt", Instant.class, "dt", long.class)));
        assertArrayEquals(LongStream.range(0, 5).toArray(),
                ColumnVectors.ofLong(result, result.getDefinition().getColumns().get(0).getName()).toArray());
        final Table reflexive = result.updateView(List.of(
                new ReinterpretedColumn<>("dt", long.class, "dt", Instant.class)));
        assertTableEquals(reflexive, source);
        final Table sortedSource = source.sortDescending("dt").dropColumns("dt");
        final Table sortedResult = result.sortDescending("dt").dropColumns("dt");
        assertTableEquals(sortedResult, sortedSource);
    }

    @Test
    public void testStaticSelectIntermediateColumn() {
        final Table et = emptyTable(3);
        final Table result = et.select("A = i").join(et).select("B = A", "C = A + B");
        assertTrue(result.isFlat());

        final List<String> exNames = Arrays.asList("B", "C");
        final List<ColumnSource<?>> exSources = Arrays.asList(
                TableTools.colSource(0, 0, 0, 1, 1, 1, 2, 2, 2),
                TableTools.colSource(0, 0, 0, 2, 2, 2, 4, 4, 4));
        final Table expected = newTable(9, exNames, exSources);
        assertTableEquals(expected, result);
    }

    @Test
    public void testDropColumns() {
        final List<String> colNames = Arrays.asList("String", "Int", "Double");
        final List<ColumnSource<?>> colSources =
                Arrays.asList(TableTools.objColSource("c", "e", "g"), colSource(2, 4, 6), colSource(1.0, 2.0, 3.0));
        final Table table = newTable(3, colNames, colSources);
        assertEquals(3, table.dropColumns(Collections.emptyList()).getColumnSources().size());
        Collection<? extends ColumnSource<?>> columnSourcesAfterDrop = table.getColumnSources();
        ColumnSource<?>[] columnsAfterDrop =
                columnSourcesAfterDrop.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        Collection<? extends ColumnSource<?>> columnSources =
                table.dropColumns(Collections.emptyList()).getColumnSources();
        ColumnSource<?>[] columns = columnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        assertSame(columns[0], columnsAfterDrop[0]);
        assertSame(columns[1], columnsAfterDrop[1]);
        assertSame(columns[2], columnsAfterDrop[2]);
        assertSame(table.getColumnSource("String"),
                table.dropColumns(Collections.emptyList()).getColumnSource("String"));
        assertSame(table.getColumnSource("Int"), table.dropColumns(Collections.emptyList()).getColumnSource("Int"));
        assertSame(table.getColumnSource("Double"),
                table.dropColumns(Collections.emptyList()).getColumnSource("Double"));

        assertEquals(2, table.dropColumns("Int").getColumnSources().size());
        columnSourcesAfterDrop = table.dropColumns("Int").getColumnSources();
        columnsAfterDrop = columnSourcesAfterDrop.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        columnSources = table.getColumnSources();
        columns = columnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        assertSame(columns[0], columnsAfterDrop[0]);
        assertSame(columns[2], columnsAfterDrop[1]);
        assertSame(table.getColumnSource("String"), table.dropColumns("Int").getColumnSource("String"));
        assertSame(table.getColumnSource("Double"), table.dropColumns("Int").getColumnSource("Double"));
        try {
            table.dropColumns("Int").getColumnSource("Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        columnSourcesAfterDrop = table.dropColumns("String", "Int").getColumnSources();
        columnsAfterDrop = columnSourcesAfterDrop.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        columnSources = table.getColumnSources();
        columns = columnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        assertEquals(1, table.dropColumns("String", "Int").getColumnSources().size());
        assertSame(columns[2], columnsAfterDrop[0]);
        assertSame(table.getColumnSource("Double"), table.dropColumns("String", "Int").getColumnSource("Double"));
        try {
            table.dropColumns("String", "Int").getColumnSource("String");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }
        try {
            Table table1 = table.dropColumns("String", "Int");
            ColumnVectors.of(table1, "Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        assertEquals(1, table.dropColumns("String").dropColumns("Int").numColumns());
        columnSourcesAfterDrop = table.dropColumns("String").dropColumns("Int").getColumnSources();
        columnsAfterDrop = columnSourcesAfterDrop.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        columnSources = table.getColumnSources();
        columns = columnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        assertSame(columnsAfterDrop[0], columns[2]);
        assertSame(table.getColumnSource("Double"),
                table.dropColumns("String").dropColumns("Int").getColumnSource("Double"));
        try {
            table.dropColumns("String").dropColumns("Int").getColumnSource("String");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }
        try {
            table.dropColumns("String").dropColumns("Int").getColumnSource("Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        try {
            table.dropColumns(Collections.singletonList("DoesNotExist"));
            fail("Expected NoSuchColumnException");
        } catch (NoSuchColumnException e) {
            assertEquals("Unknown column names [DoesNotExist], available column names are [String, Int, Double]",
                    e.getMessage());
        }
        try {
            table.dropColumns(Arrays.asList("Int", "DoesNotExist"));
            fail("Expected NoSuchColumnException");
        } catch (NoSuchColumnException e) {
            assertEquals("Unknown column names [DoesNotExist], available column names are [String, Int, Double]",
                    e.getMessage());
        }
    }

    @Test
    public void testRenameColumns() {
        final Table table = newTable(3,
                Arrays.asList("String", "Int", "Double"),
                Arrays.asList(TableTools.objColSource("c", "e", "g"), colSource(2, 4, 6), colSource(1.0, 2.0, 3.0)));
        assertEquals(3, table.renameColumns(ArrayTypeUtils.EMPTY_STRING_ARRAY).getColumnSources().size());
        final Collection<? extends ColumnSource<?>> columnSources = table.getColumnSources();
        final ColumnSource<?>[] columns = columnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        final Collection<? extends ColumnSource<?>> renamedColumnSources =
                table.renameColumns(ArrayTypeUtils.EMPTY_STRING_ARRAY).getColumnSources();
        final ColumnSource<?>[] renamedColumns =
                renamedColumnSources.toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        assertSame(columns[0], renamedColumns[0]);
        assertSame(columns[1], renamedColumns[1]);
        assertSame(columns[2], renamedColumns[2]);
        assertSame(table.getColumnSource("String"),
                table.renameColumns(ArrayTypeUtils.EMPTY_STRING_ARRAY).getColumnSource("String"));
        assertSame(table.getColumnSource("Int"),
                table.renameColumns(ArrayTypeUtils.EMPTY_STRING_ARRAY).getColumnSource("Int"));
        assertSame(table.getColumnSource("Double"),
                table.renameColumns(ArrayTypeUtils.EMPTY_STRING_ARRAY).getColumnSource("Double"));

        assertEquals(3, table.renameColumns("NewInt=Int").numColumns());
        assertEquals(table.getColumnSources().toArray()[0],
                table.renameColumns("NewInt=Int").getColumnSources().toArray()[0]);
        Table table5 = table.renameColumns("NewInt=Int");
        assertEquals(
                ColumnVectors.of(table, table.getDefinition().getColumns().get(1).getName()),
                ColumnVectors.of(table5, table5.getDefinition().getColumns().get(1).getName()));
        assertEquals(table.getColumnSources().toArray()[2],
                table.renameColumns("NewInt=Int").getColumnSources().toArray()[2]);
        assertEquals(table.getColumnSource("String"), table.renameColumns("NewInt=Int").getColumnSource("String"));
        Table table11 = table.renameColumns("NewInt=Int");
        assertEquals(ColumnVectors.of(table, "Int"), ColumnVectors.of(table11, "NewInt"));
        assertEquals(table.getColumnSource("Double"), table.renameColumns("NewInt=Int").getColumnSource("Double"));
        try {
            Table table1 = table.renameColumns("NewInt=Int");
            ColumnVectors.of(table1, "Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        assertEquals(3, table.renameColumns("NewInt=Int", "NewString=String").numColumns());
        Table table4 = table.renameColumns("NewInt=Int", "NewString=String");
        assertEquals(
                ColumnVectors.of(table, table.getDefinition().getColumns().get(0).getName()),
                ColumnVectors.of(table4, table4.getDefinition().getColumns().get(0).getName()));
        Table table3 = table.renameColumns("NewInt=Int");
        assertEquals(
                ColumnVectors.of(table, table.getDefinition().getColumns().get(1).getName()),
                ColumnVectors.of(table3, table3.getDefinition().getColumns().get(1).getName()));
        assertEquals(table.getColumnSources().toArray()[2],
                table.renameColumns("NewInt=Int", "NewString=String").getColumnSources().toArray()[2]);
        Table table10 = table.renameColumns("NewInt=Int", "NewString=String");
        assertEquals(ColumnVectors.of(table, "String"), ColumnVectors.of(table10, "NewString"));
        Table table9 = table.renameColumns("NewInt=Int");
        assertEquals(ColumnVectors.of(table, "Int"), ColumnVectors.of(table9, "NewInt"));
        assertEquals(table.getColumnSource("Double"),
                table.renameColumns("NewInt=Int", "NewString=String").getColumnSource("Double"));
        try {
            Table table1 = table.renameColumns("NewInt=Int", "NewString=String");
            ColumnVectors.of(table1, "Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }
        try {
            Table table1 = table.renameColumns("NewInt=Int", "NewString=String");
            ColumnVectors.of(table1, "String");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        assertEquals(3, table.renameColumns("NewInt=Int").renameColumns("NewString=String").numColumns());
        Table table2 = table.renameColumns("NewInt=Int", "NewString=String");
        assertEquals(
                ColumnVectors.of(table, table.getDefinition().getColumns().get(0).getName()),
                ColumnVectors.of(table2, table2.getDefinition().getColumns().get(0).getName()));
        Table table1 = table.renameColumns("NewInt=Int");
        assertEquals(
                ColumnVectors.of(table, table.getDefinition().getColumns().get(1).getName()),
                ColumnVectors.of(table1, table1.getDefinition().getColumns().get(1).getName()));
        assertEquals(table.getColumnSources().toArray()[2],
                table.renameColumns("NewInt=Int").renameColumns("NewString=String").getColumnSources().toArray()[2]);
        Table table8 = table.renameColumns("NewInt=Int", "NewString=String");
        assertEquals(ColumnVectors.of(table, "String"), ColumnVectors.of(table8, "NewString"));
        Table table7 = table.renameColumns("NewInt=Int");
        assertEquals(ColumnVectors.of(table, "Int"), ColumnVectors.of(table7, "NewInt"));
        assertEquals(table.getColumnSource("Double"),
                table.renameColumns("NewInt=Int").renameColumns("NewString=String").getColumnSource("Double"));
        try {
            Table table6 = table.renameColumns("NewInt=Int").renameColumns("NewString=String");
            ColumnVectors.of(table6, "Int");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }
        try {
            Table table6 = table.renameColumns("NewInt=Int").renameColumns("NewString=String");
            ColumnVectors.of(table6, "String");
            fail("Expected exception");
        } catch (RuntimeException ignored) {
        }

        // Can't rename to a dest column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.renameColumns("O = Int", "O = Int");
        });

        // Check what happens when we override a column by name
        final Table override = table.renameColumns("Double = Int");
        Assert.assertEquals(override.getColumnSource("Double").getType(), int.class);
        Assert.assertFalse(override.getColumnSourceMap().containsKey("Int"));
        // Check that ordering of source columns does not matter
        final Table override2 = table.renameColumns("Int = Double");
        Assert.assertEquals(override2.getColumnSource("Int").getType(), double.class);
        Assert.assertFalse(override2.getColumnSourceMap().containsKey("Double"));

        // Validate that we can swap two columns simultaneously
        final Table swapped = table.renameColumns("Double = Int", "Int = Double");
        Assert.assertEquals(swapped.getColumnSource("Double").getType(), int.class);
        Assert.assertEquals(swapped.getColumnSource("Int").getType(), double.class);
    }

    @Test
    public void testRenameColumnsIncremental() {
        final Random random = new Random(0);

        final int size = 100;
        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable queryTable = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>("a", "b", "c", "d"),
                        new IntGenerator(10, 100),
                        new SetGenerator<>(10.1, 20.1, 30.1)));

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> queryTable.renameColumns(List.of())),
                EvalNugget.from(() -> queryTable.renameColumns("Symbol=Sym")),
                EvalNugget.from(() -> queryTable.renameColumns("Sym2=Sym", "intCol2=intCol", "doubleCol2=doubleCol")),
        };

        final int steps = 100;
        for (int i = 0; i < steps; i++) {
            if (printTableUpdates) {
                System.out.println("\n == Simple Step i = " + i);
            }
            simulateShiftAwareStep("step == " + i, size, random, queryTable, columnInfo, en);
        }
    }

    @Test
    public void testRenameColumnCollision() {
        // Create a test table with a String column and an array column
        final Table testTable = TableTools.newTable(
                TableTools.stringCol("ColumnA", "A", "B", "C"),
                TableTools.intCol("ColumnB", 1, 2, 3),
                TableTools.longCol("ColumnC", 10L, 20L, 30L));

        Table result;

        // Dummy with no renames
        result = testTable.renameColumns();
        assertEquals(3, result.numColumns());
        // Verify column names and datatypes
        assertEquals(String.class, result.getColumnSource("ColumnA").getType());
        assertEquals(int.class, result.getColumnSource("ColumnB").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.renameColumns("ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.where("ColumnA=`A`").renameColumns("ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.renameColumns("ColumnX=ColumnA", "ColumnA=ColumnB");
        assertEquals(3, result.numColumns());
        // Verify column names and datatypes
        assertEquals(String.class, result.getColumnSource("ColumnX").getType());
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.renameColumns("ColumnC=ColumnC", "ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        // Repeat with refreshing
        testTable.setRefreshing(true);

        result = testTable.renameColumns("ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.where("ColumnA=`A`").renameColumns("ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.renameColumns("ColumnX=ColumnA", "ColumnA=ColumnB");
        assertEquals(3, result.numColumns());
        // Verify column names and datatypes
        assertEquals(String.class, result.getColumnSource("ColumnX").getType());
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());

        result = testTable.renameColumns("ColumnC=ColumnC", "ColumnA=ColumnB");
        assertEquals(2, result.numColumns());
        // Verify column names and datatypes
        assertEquals(int.class, result.getColumnSource("ColumnA").getType());
        assertEquals(long.class, result.getColumnSource("ColumnC").getType());
    }

    @Test
    public void testRenameColumnExceptions() {
        // Create a test table with a String column and an array column
        final Table testTable = TableTools.newTable(
                TableTools.stringCol("ColumnA", "A", "B", "C"),
                TableTools.intCol("ColumnB", 1, 2, 3),
                TableTools.intCol("ColumnC", 10, 20, 30));

        Exception e;

        // Column not found.
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnY");
        });
        assertTrue(e.getMessage().contains("Column(s) not found: ColumnY"));

        // Duplicate source.
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnY=ColumnA");
        });
        assertTrue(e.getMessage().contains("Duplicate source column(s): ColumnA"));

        // Duplicate destination.
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnX=ColumnB");
        });
        assertTrue(e.getMessage().contains("Duplicate destination column(s): ColumnX"));

        // Multiple errors: Not Found + Duplicate source
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnY=ColumnA", "ColumnZ=ColumnQ");
        });
        assertTrue(e.getMessage().contains("Column(s) not found: ColumnQ"));
        assertTrue(e.getMessage().contains("Duplicate source column(s): ColumnA"));

        // Multiple errors: Not Found + Duplicate destination
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnX=ColumnB", "ColumnZ=ColumnQ");
        });
        assertTrue(e.getMessage().contains("Column(s) not found: ColumnQ"));
        assertTrue(e.getMessage().contains("Duplicate destination column(s): ColumnX"));

        // Multiple errors: Duplicate source + Duplicate destination
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnX=ColumnB", "ColumnY=ColumnA");
        });
        assertTrue(e.getMessage().contains("Duplicate source column(s): ColumnA"));
        assertTrue(e.getMessage().contains("Duplicate destination column(s): ColumnX"));

        // Multiple errors: Not Found + Duplicate source + Duplicate destination
        e = Assert.assertThrows(IllegalArgumentException.class, () -> {
            testTable.renameColumns("ColumnX=ColumnA", "ColumnX=ColumnB", "ColumnY=ColumnA", "ColumnZ=ColumnQ");
        });
        assertTrue(e.getMessage().contains("Column(s) not found: ColumnQ"));
        assertTrue(e.getMessage().contains("Duplicate source column(s): ColumnA"));
        assertTrue(e.getMessage().contains("Duplicate destination column(s): ColumnX"));
    }

    @Test
    public void testMoveColumnsUp() {
        final Table table = emptyTable(1).update("A = 1", "B = 2", "C = 3", "D = 4", "E = 5");

        assertTableEquals(
                emptyTable(1).update("C = 3", "A = 1", "B = 2", "D = 4", "E = 5"),
                table.moveColumnsUp("C"));

        assertTableEquals(
                emptyTable(1).update("C = 3", "B = 2", "A = 1", "D = 4", "E = 5"),
                table.moveColumnsUp("C", "B"));

        assertTableEquals(
                emptyTable(1).update("D = 4", "A = 1", "C = 3", "B = 2", "E = 5"),
                table.moveColumnsUp("D", "A", "C"));

        // test trivial do nothing case
        assertTableEquals(table, table.moveColumnsUp());

        // Can't move a column up twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsUp("C", "C");
        });

        // Can't rename a source column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsUp("A1 = A", "A2 = A");
        });

        // Can't rename to a dest column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsUp("O = A", "O = B");
        });

        assertTableEquals(
                emptyTable(1).update("B = 3", "A = 1", "D = 4", "E = 5"),
                table.moveColumnsUp("B = C"));
        assertTableEquals(
                emptyTable(1).update("B = 1", "C = 3", "D = 4", "E = 5"),
                table.moveColumnsUp("B = A"));
        assertTableEquals(
                emptyTable(1).update("B = 1", "A = 2", "C = 3", "D = 4", "E = 5"),
                table.moveColumnsUp("B = A", "A = B"));
    }

    @Test
    public void testMoveColumnsDown() {
        final Table table = emptyTable(1).update("A = 1", "B = 2", "C = 3", "D = 4", "E = 5");

        assertTableEquals(
                emptyTable(1).update("A = 1", "B = 2", "D = 4", "E = 5", "C = 3"),
                table.moveColumnsDown("C"));

        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "E = 5", "C = 3", "B = 2"),
                table.moveColumnsDown("C", "B"));

        assertTableEquals(
                emptyTable(1).update("B = 2", "E = 5", "D = 4", "A = 1", "C = 3"),
                table.moveColumnsDown("D", "A", "C"));

        // test trivial do nothing case
        assertTableEquals(table, table.moveColumnsDown());

        // Can't move a column down twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsDown("C", "C");
        });

        // Can't rename a source column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsDown("A1 = A", "A2 = A");
        });

        // Can't rename to a dest column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumnsDown("O = A", "O = B");
        });

        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "E = 5", "B = 3"),
                table.moveColumnsDown("B = C"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "D = 4", "E = 5", "B = 1"),
                table.moveColumnsDown("B = A"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "D = 4", "E = 5", "B = 1", "A = 2"),
                table.moveColumnsDown("B = A", "A = B"));
    }

    @Test
    public void testMoveColumns() {
        final Table table = emptyTable(1).update("A = 1", "B = 2", "C = 3", "D = 4", "E = 5");

        // single column
        assertTableEquals(
                emptyTable(1).update("C = 3", "A = 1", "B = 2", "D = 4", "E = 5"),
                table.moveColumns(-1, "C"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "A = 1", "B = 2", "D = 4", "E = 5"),
                table.moveColumns(0, "C"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "C = 3", "B = 2", "D = 4", "E = 5"),
                table.moveColumns(1, "C"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "B = 2", "C = 3", "D = 4", "E = 5"),
                table.moveColumns(2, "C"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "B = 2", "D = 4", "C = 3", "E = 5"),
                table.moveColumns(3, "C"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "B = 2", "D = 4", "E = 5", "C = 3"),
                table.moveColumns(4, "C"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "B = 2", "D = 4", "E = 5", "C = 3"),
                table.moveColumns(10, "C"));

        // two columns
        assertTableEquals(
                emptyTable(1).update("C = 3", "B = 2", "A = 1", "D = 4", "E = 5"),
                table.moveColumns(-1, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "B = 2", "A = 1", "D = 4", "E = 5"),
                table.moveColumns(0, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "C = 3", "B = 2", "D = 4", "E = 5"),
                table.moveColumns(1, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "C = 3", "B = 2", "E = 5"),
                table.moveColumns(2, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "E = 5", "C = 3", "B = 2"),
                table.moveColumns(3, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "E = 5", "C = 3", "B = 2"),
                table.moveColumns(4, "C", "B"));
        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "E = 5", "C = 3", "B = 2"),
                table.moveColumns(10, "C", "B"));

        // test trivial do nothing case
        for (int ii = -1; ii < 10; ++ii) {
            assertTableEquals(table, table.moveColumns(ii));
        }

        // Can't move a column down twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumns(2, "C", "C");
        });

        // Can't rename a source column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumns(2, "A1 = A", "A2 = A");
        });

        // Can't rename to a dest column twice.
        Assert.assertThrows(IllegalArgumentException.class, () -> {
            table.moveColumns(2, "O = A", "O = B");
        });

        assertTableEquals(
                emptyTable(1).update("A = 1", "D = 4", "B = 3", "E = 5"),
                table.moveColumns(2, "B = C"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "D = 4", "B = 1", "E = 5"),
                table.moveColumns(2, "B = A"));
        assertTableEquals(
                emptyTable(1).update("C = 3", "D = 4", "B = 1", "A = 2", "E = 5"),
                table.moveColumns(2, "B = A", "A = B"));

        // Original `C = 3` column missing after move and rename
        assertTableEquals(
                emptyTable(1).update("E = 5", "C = 4", "B = 1", "A = 2"),
                table.moveColumns(1, "C = D", "B = A", "A = B"));

        // Original `A = 1` column missing after move and rename
        assertTableEquals(
                emptyTable(1).update("E = 5", "C = 4", "B = 3", "A = 2"),
                table.moveColumns(1, "C = D", "B = C", "A = B"));

        // Original `B = 2` column missing after move and rename
        assertTableEquals(
                emptyTable(1).update("C = 4", "B = 3", "A = 1", "E = 5"),
                table.moveColumns(0, "C = D", "B = C"));
    }

    public static WhereFilter stringContainsFilter(
            @NotNull final MatchOptions matchOptions,
            @NotNull final String columnName,
            final String... values) {
        return WhereFilterFactory.stringContainsFilter(matchOptions, columnName, true, false, values);
    }

    @Test
    public void testStringContainsFilter() {
        Function<String, WhereFilter> filter = ConditionFilter::createConditionFilter;
        final Random random = new Random(0);

        final int size = 500;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random, columnInfo = initColumnInfos(new String[] {"S1", "S2"},
                new StringGenerator(),
                new StringGenerator()));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(
                        table.where(filter.apply("S1.contains(`aab`)")),
                        table.where(stringContainsFilter(MatchOptions.REGULAR, "S1", "aab"))),
                new TableComparator(
                        table.where(filter.apply("S2.contains(`m`)")),
                        table.where(stringContainsFilter(MatchOptions.REGULAR, "S2", "m"))),
                new TableComparator(
                        table.where(filter.apply("!S2.contains(`ma`)")),
                        table.where(stringContainsFilter(MatchOptions.INVERTED, "S2", "ma"))),
                new TableComparator(
                        table.where(filter.apply("S2.toLowerCase().contains(`ma`)")),
                        table.where(stringContainsFilter(MatchOptions.builder().caseInsensitive(true).build(),
                                "S2", "mA"))),
                new TableComparator(
                        table.where(filter.apply("S2.contains(`mA`)")),
                        table.where(stringContainsFilter(MatchOptions.REGULAR, "S2", "mA"))),
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testIndexRetentionThroughGC() {
        final QueryTable parentTable;
        final Table childTable;

        // We don't need this liveness scope for liveness management, but rather to opt out of the enclosing scope's
        // enforceStrongReachability
        try (final SafeCloseable ignored = LivenessScopeStack.open()) {
            final Map<String, Object> retained = new HashMap<>();
            final Random random = new Random(0);
            final int size = 500;
            parentTable = getTable(false, size, random,
                    initColumnInfos(new String[] {"S1", "S2"},
                            new SetGenerator<>("aa", "bb", "cc", "dd", "AA", "BB", "CC", "DD"),
                            new SetGenerator<>("aaa", "bbb", "ccc", "ddd", "AAA", "BBB", "CCC", "DDD")));

            // Explicitly retain the index references.
            retained.put("di1", DataIndexer.getOrCreateDataIndex(parentTable, "S1"));
            retained.put("di2", DataIndexer.getOrCreateDataIndex(parentTable, "S2"));
            childTable = parentTable.update("isEven = ii % 2 == 0");

            // While retained, the indexes will survive GC
            System.gc();

            // While the references are held, the parent and child tables should have the indexes.
            Assert.assertTrue(DataIndexer.hasDataIndex(parentTable, "S1"));
            Assert.assertTrue(DataIndexer.hasDataIndex(parentTable, "S2"));
            Assert.assertTrue(DataIndexer.hasDataIndex(childTable, "S1"));
            Assert.assertTrue(DataIndexer.hasDataIndex(childTable, "S2"));

            // Explicitly release the references.
            retained.clear();
        }
        // The parent table holds the static indexes through a GC until they are removed for it, and the child table,
        // which shares its row set, finds them.
        System.gc();
        Assert.assertTrue(DataIndexer.hasDataIndex(childTable, "S1"));
        Assert.assertTrue(DataIndexer.hasDataIndex(childTable, "S2"));

        // The indexes are not held for the child table, so removing them for it leaves them held for the parent.
        Assert.assertFalse(DataIndexer.removeDataIndex(childTable, "S1"));
        Assert.assertTrue(DataIndexer.hasDataIndex(childTable, "S1"));

        Assert.assertTrue(DataIndexer.removeDataIndex(parentTable, "S1"));
        Assert.assertTrue(DataIndexer.removeDataIndex(parentTable, "S2"));
        Assert.assertFalse(DataIndexer.hasDataIndex(childTable, "S1"));
        Assert.assertFalse(DataIndexer.hasDataIndex(childTable, "S2"));
    }

    @Test
    public void testStringMatchFilterIndexed() {
        // MatchFilters (currently) only use indexes on initial creation but this incremental test will recreate
        // index-enabled match filtered tables and compare them against incremental non-indexed filtered tables.

        final Random random = new Random(0);

        final int size = 500;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random, columnInfo = initColumnInfos(new String[] {"S1", "S2"},
                new SetGenerator<>("aa", "bb", "cc", "dd", "AA", "BB", "CC", "DD"),
                new SetGenerator<>("aaa", "bbb", "ccc", "ddd", "AAA", "BBB", "CCC", "DDD")));

        DataIndexer.getOrCreateDataIndex(table, "S1");
        DataIndexer.getOrCreateDataIndex(table, "S2");

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                EvalNugget.from(() -> table.where("S1 in 'aa'")),
                EvalNugget.from(() -> table.where("S2 in 'bbb'")),
                EvalNugget.from(() -> table.where("S2 not in 'ccc', 'dddd'")),
                EvalNugget.from(() -> table.where("S1 not in 'aa', 'bb'")),

                EvalNugget.from(() -> table.where("S1 icase in 'aa'")),
                EvalNugget.from(() -> table.where("S2 icase in 'bbb'")),
                EvalNugget.from(() -> table.where("S2 icase not in 'ccc', 'dddd'")),
                EvalNugget.from(() -> table.where("S1 icase not in 'aa', 'bb'")),
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testDoubleRangeFilterSimple() {
        final Table t = TableTools.newTable(doubleCol("DV", 1.0, 2.0, -3.0, Double.NaN, QueryConstants.NULL_DOUBLE, 6.0,
                Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 9.0)).update("IV=i+1");
        Table leq1 = t.where("DV <= 1.0");
        Table leq1b = t.where("DV <= 1.0 && true");

        assertTableEquals(leq1b, leq1);
        assertTableEquals(
                TableTools.newTable(doubleCol("DV", 1.0, -3.0, QueryConstants.NULL_DOUBLE, Double.NEGATIVE_INFINITY),
                        intCol("IV", 1, 3, 5, 8)),
                leq1);

        Table geq1 = t.where("DV >= 1.0");
        Table geq1b = t.where("DV >= 1.0 && true");
        TableTools.showWithRowSet(geq1);
        TableTools.showWithRowSet(geq1b);

        assertTableEquals(geq1b, geq1);
        // NOTE: NaN is not included (following IEEE 754)
        assertTableEquals(TableTools.newTable(doubleCol("DV", 1.0, 2.0, 6.0, Double.POSITIVE_INFINITY, 9.0),
                intCol("IV", 1, 2, 6, 7, 9)), geq1);
    }

    @Test
    public void testLongRangeFilterSimple() {
        final Table t = TableTools.newTable(longCol("LV", 1, 2, -3, Long.MAX_VALUE, QueryConstants.NULL_LONG, 6))
                .update("IV=i+1");
        Table leq1 = t.where("LV <= 1");
        Table leq1b = t.where("LV <= 1 && true");

        assertTableEquals(leq1b, leq1);
        assertTableEquals(TableTools.newTable(longCol("LV", 1, -3, QueryConstants.NULL_LONG), intCol("IV", 1, 3, 5)),
                leq1);

        Table geq1 = t.where("LV >= 1");
        Table geq1b = t.where("LV >= 1 && true");
        TableTools.showWithRowSet(geq1);
        TableTools.showWithRowSet(geq1b);

        assertTableEquals(geq1b, geq1);
        assertTableEquals(TableTools.newTable(longCol("LV", 1, 2, Long.MAX_VALUE, 6), intCol("IV", 1, 2, 4, 6)), geq1);
    }

    @Test
    public void testComparableRangeFilterSimple() {
        final Table t = TableTools.newTable(longCol("LV", 1, 2, -3, Long.MAX_VALUE, QueryConstants.NULL_LONG, 6))
                .update("IV=i+1", "LV=LV==null ? null : java.math.BigInteger.valueOf(LV)");
        Table leq1 = t.where("LV <= 1");
        Table leq1b = t.where("io.deephaven.util.compare.ObjectComparisons.leq(LV, java.math.BigInteger.ONE)");
        Table leq1c = t.where("LV <= java.math.BigInteger.ONE");

        assertTableEquals(leq1b, leq1);
        assertTableEquals(leq1c, leq1);
        assertTableEquals(TableTools.newTable(intCol("IV", 1, 3, 5)), leq1.dropColumns("LV"));

        Table geq1 = t.where("LV >= 1");
        Table geq1b = t.where("io.deephaven.util.compare.ObjectComparisons.geq(LV, java.math.BigInteger.ONE)");
        Table geq1c = t.where("LV >= java.math.BigInteger.ONE");
        TableTools.showWithRowSet(geq1);
        TableTools.showWithRowSet(geq1b);

        assertTableEquals(geq1b, geq1);
        assertTableEquals(geq1c, geq1);
        assertTableEquals(TableTools.newTable(intCol("IV", 1, 2, 4, 6)), geq1.dropColumns("LV"));
    }

    @Test
    public void testDoubleRangeFilter() {
        Function<String, WhereFilter> filter = ConditionFilter::createConditionFilter;
        final Random random = new Random(0);

        final int size = 500;

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"D1", "D2", "F1", "F2"},
                        new DoubleGenerator(),
                        new DoubleGenerator(0, 1000, 0.1, 0.1),
                        new FloatGenerator(),
                        new FloatGenerator(0, 1000, 0.1, 0.1)));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(table.where(filter.apply("D1 > 500 && D1 <= 501")),
                        table.where(new DoubleRangeFilter("D1", 500, 501, false, true))),
                new TableComparator(table.where(filter.apply("D1 > 500.7 && D1 <= 500.8")),
                        table.where(new DoubleRangeFilter("D1", 500.7, 500.8, false, true))),
                new TableComparator(table.where(filter.apply("D2 >= 250.02 && D2 < 250.03")),
                        table.where(DoubleRangeFilter.makeRange("D2", "250.02"))),
                new TableComparator(table.where(filter.apply("F1 > 500 && F1 <= 501")),
                        table.where(new FloatRangeFilter("F1", 500, 501, false, true))),
                new TableComparator(table.where(filter.apply("F1 > 500.7 && F1 <= 500.8")),
                        table.where(new FloatRangeFilter("F1", 500.7f, 500.8f, false, true))),
                new TableComparator(table.where(filter.apply("F2 >= 250.02 && F2 < 250.03")),
                        table.where(FloatRangeFilter.makeRange("F2", "250.02"))),

                new TableComparator(table.where(filter.apply("F1 <= -250.02 && F1 > -250.03")),
                        table.where(FloatRangeFilter.makeRange("F1", "-250.02"))),
                new TableComparator(table.where(filter.apply("F1 <= -37.0002 && F1 > -37.0003")),
                        table.where(FloatRangeFilter.makeRange("F1", "-37.0002"))),
                new TableComparator(table.where(filter.apply("D1 <= -250.02 && D1 > -250.03")),
                        table.where(DoubleRangeFilter.makeRange("D1", "-250.02"))),
                new TableComparator(table.where(filter.apply("D1 <= -37.0002 && D1 > -37.0003")),
                        table.where(DoubleRangeFilter.makeRange("D1", "-37.0002")))
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testInstantRangeFilter() {
        Function<String, WhereFilter> filter = ConditionFilter::createConditionFilter;
        final Random random = new Random(0);

        final int size = 500;

        final Instant startTime = DateTimeUtils.parseInstant("2019-04-30T16:00:00 NY");
        final Instant endTime = DateTimeUtils.parseInstant("2019-04-30T16:01:00 NY");

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Timestamp", "Ts2", "Sentinel"},
                        new UnsortedInstantGenerator(startTime, endTime),
                        new UnsortedInstantLongGenerator(startTime, endTime),
                        new IntGenerator(0, 1000)));

        final Instant lower = DateTimeUtils.plus(startTime, DateTimeUtils.SECOND);
        final Instant upper = DateTimeUtils.plus(startTime, DateTimeUtils.SECOND * 2);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(
                        table.where(filter.apply("Timestamp >= '" + lower + "' && Timestamp <= '" + upper + "'")),
                        "Condition", table.where(new InstantRangeFilter("Timestamp", lower, upper, true, true)),
                        "Range"),
                new TableComparator(
                        table.where(filter.apply("Timestamp >= '" + lower + "' && Timestamp < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, true, false))),
                new TableComparator(
                        table.where(filter.apply("Timestamp > '" + lower + "' && Timestamp <= '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, true, true))),
                new TableComparator(
                        table.where(filter.apply("Timestamp > '" + lower + "' && Timestamp < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, false, false))),

                new TableComparator(
                        table.where(filter.apply("Ts2 >= '" + lower + "' && Ts2 <= '" + upper + "'")),
                        "Condition", table.where(new InstantRangeFilter("Ts2", lower, upper, true, true)), "Range"),
                new TableComparator(
                        table.where(filter.apply("Ts2 >= '" + lower + "' && Ts2 < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Ts2", lower, upper, true, false))),
                new TableComparator(
                        table.where(filter.apply("Ts2 > '" + lower + "' && Ts2 <= '" + upper + "'")),
                        table.where(new InstantRangeFilter("Ts2", lower, upper, true, true))),
                new TableComparator(
                        table.where(filter.apply("Ts2 > '" + lower + "' && Ts2 < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Ts2", lower, upper, false, false)))
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testInstantRangeFilterNulls() {
        final Function<String, WhereFilter> filter = ConditionFilter::createConditionFilter;
        final Random random = new Random(0);

        final int size = 500;

        final Instant startTime = DateTimeUtils.parseInstant("2019-04-30T16:00:00 NY");
        final Instant endTime = DateTimeUtils.parseInstant("2019-04-30T16:01:00 NY");

        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Timestamp", "Sentinel"},
                        new UnsortedInstantGenerator(startTime, endTime, 0.1),
                        new IntGenerator(0, 1000)));

        final Instant lower = DateTimeUtils.plus(startTime, DateTimeUtils.SECOND);
        final Instant upper = DateTimeUtils.plus(startTime, DateTimeUtils.SECOND * 2);

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(
                        table.where(filter.apply("Timestamp >= '" + lower + "' && Timestamp <= '" + upper + "'")),
                        "Condition", table.where(new InstantRangeFilter("Timestamp", lower, upper, true, true)),
                        "Range"),
                new TableComparator(
                        table.where(filter.apply("Timestamp >= '" + lower + "' && Timestamp < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, true, false))),
                new TableComparator(
                        table.where(filter.apply("Timestamp > '" + lower + "' && Timestamp <= '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, true, true))),
                new TableComparator(
                        table.where(filter.apply("Timestamp > '" + lower + "' && Timestamp < '" + upper + "'")),
                        table.where(new InstantRangeFilter("Timestamp", lower, upper, false, false))),
        };

        for (int i = 0; i < 500; i++) {
            simulateShiftAwareStep(size, random, table, columnInfo, en);
        }
    }

    @Test
    public void testReverse() {
        final QueryTable table = testRefreshingTable(i(1, 2, 3).toTracking(),
                col("Ticker", "AAPL", "IBM", "TSLA"),
                col("Timestamp", 1L, 10L, 50L));

        final Table reversed = table.reverse();
        show(reversed);

        checkReverse(table, reversed, "Ticker");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            final ColumnHolder<?>[] columnAdditions =
                    new ColumnHolder<?>[] {col("Ticker", "SPY", "VXX"), col("Timestamp", 60L, 70L)};
            addToTable(table, i(2048, 2049), columnAdditions);
            table.notifyListeners(i(2048, 2049), i(), i());
        });

        show(reversed);

        checkReverse(table, reversed, "Ticker");

        assertEquals("TSLA", reversed.getColumnSource("Ticker").getPrev(reversed.getRowSet().prev().firstRowKey()));

        updateGraph.runWithinUnitTestCycle(() -> {
        });

        assertEquals("VXX", reversed.getColumnSource("Ticker").getPrev(reversed.getRowSet().prev().firstRowKey()));

        final ColumnSource<Long> longIdentityColumnSource =
                new AbstractColumnSource.DefaultedImmutable<>(long.class) {
                    @Override
                    public void startTrackingPrevValues() { /* nothing to do */ }

                    @Override
                    public Long get(long rowKey) {
                        return getLong(rowKey);
                    }

                    @Override
                    public long getLong(long rowKey) {
                        return rowKey;
                    }
                };

        final QueryTable bigTable = new QueryTable(
                i(0, Integer.MAX_VALUE, (long) Integer.MAX_VALUE * 2L).toTracking(),
                Collections.singletonMap("LICS", longIdentityColumnSource));
        bigTable.setRefreshing(true);
        final Table bigReversed = bigTable.reverse();
        final LongVector licsr = ColumnVectors.ofLong(bigReversed, "LICS");
        assertEquals((long) Integer.MAX_VALUE * 2L, licsr.get(0));
        assertEquals(Integer.MAX_VALUE, licsr.get(1));
        assertEquals(0, licsr.get(2));

        updateGraph.runWithinUnitTestCycle(() -> {
            bigTable.getRowSet().writableCast().insert(Long.MAX_VALUE);
            bigTable.notifyListeners(i(Long.MAX_VALUE), i(), i());
        });

        assertEquals(4, bigReversed.size());

        assertEquals(Long.MAX_VALUE, licsr.get(0));
        assertEquals((long) Integer.MAX_VALUE * 2L, licsr.get(1));
        assertEquals(Integer.MAX_VALUE, licsr.get(2));
        assertEquals(0, licsr.get(3));

    }

    @Test
    public void testReverse2() {
        final QueryTable table = testRefreshingTable(i(1).toTracking(), col("Timestamp", 1L));

        final Table reversed = table.reverse();
        show(reversed);

        checkReverse(table, reversed, "Timestamp");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            final ColumnHolder<?>[] columnAdditions1 = new ColumnHolder<?>[] {col("Timestamp", 2048L, 2049L)};
            addToTable(table, i(2048, 2049), columnAdditions1);
            table.notifyListeners(i(2048, 2049), i(), i());
        });

        show(reversed);

        checkReverse(table, reversed, "Timestamp");

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(table, i(1, 2048, 2049));
            table.notifyListeners(i(), i(1, 2048, 2049), i());
        });

        assertEquals(0, reversed.size());

        updateGraph.runWithinUnitTestCycle(() -> {
            final ColumnHolder<?>[] columnAdditions = new ColumnHolder<?>[] {col("Timestamp", 8192L)};
            addToTable(table, i(8192L), columnAdditions);
            table.notifyListeners(i(8192L), i(), i());
        });

        checkReverse(table, reversed, "Timestamp");

    }

    private void checkReverse(QueryTable table, Table reversed, String columnName) {
        assertEquals(table.size(), reversed.size());
        final ColumnSource<?> tableSource = table.getColumnSource(columnName);
        final ColumnSource<?> reversedSource = reversed.getColumnSource(columnName);
        try (final RowSet.Iterator tableRows = table.getRowSet().iterator();
                final RowSet.Iterator reverseRows = reversed.getRowSet().reverseIterator()) {
            while (tableRows.hasNext()) {
                assertTrue(reverseRows.hasNext());
                final long tableRow = tableRows.nextLong();
                final long reverseRow = reverseRows.nextLong();
                assertEquals(tableSource.get(tableRow), reversedSource.get(reverseRow));
            }
        }
    }

    /**
     * A reversed column reinterprets and converts between time types exactly as the column it wraps, for current and
     * previous values, and a reversed ZonedDateTime column keeps its zone.
     */
    @Test
    public void testReverseReinterpret() {
        final ZoneId newYork = ZoneId.of("America/New_York");
        final long day = DateTimeUtils.SECOND * 86_400;
        final LongAdaptiveSparseSource nanos = new LongAdaptiveSparseSource();
        final InstantAdaptiveSparseSource instants = new InstantAdaptiveSparseSource();
        final ZonedDateTimeAdaptiveSparseSource zoned = new ZonedDateTimeAdaptiveSparseSource(newYork);
        final ObjectAdaptiveSparseSource<ZonedDateTime> objectZoned =
                new ObjectAdaptiveSparseSource<>(ZonedDateTime.class, null);
        final BooleanAdaptiveSparseSource booleans = new BooleanAdaptiveSparseSource();
        final WritableColumnSource<?>[] writableSources = {nanos, instants, zoned, objectZoned, booleans};
        final LongConsumer setRow = rowKey -> {
            final long epochNanos = (rowKey % 1000) * day + (rowKey % 24) * DateTimeUtils.HOUR;
            nanos.set(rowKey, epochNanos);
            instants.set(rowKey, DateTimeUtils.epochNanosToInstant(epochNanos));
            zoned.set(rowKey, DateTimeUtils.epochNanosToZonedDateTime(epochNanos, newYork));
            objectZoned.set(rowKey, DateTimeUtils.epochNanosToZonedDateTime(epochNanos, newYork));
            booleans.set(rowKey, rowKey % 3 == 0 ? null : rowKey % 3 == 1);
        };
        LongStream.of(1, 2, 3).forEach(setRow);

        final Map<String, ColumnSource<?>> columns = new LinkedHashMap<>();
        columns.put("Nanos", nanos);
        columns.put("Instant", instants);
        columns.put("Zoned", zoned);
        columns.put("ObjectZoned", objectZoned);
        columns.put("Boolean", booleans);
        columns.put("LocalDate", nanos.toLocalDate(newYork));
        final QueryTable table = new QueryTable(i(1, 2, 3).toTracking(), columns);
        table.setRefreshing(true);
        for (final WritableColumnSource<?> source : writableSources) {
            source.startTrackingPrevValues();
        }
        final Table reversed = table.reverse();

        checkReverseReinterpret(table, reversed);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.startCycleForUnitTests();
        try {
            final long addedKey = 1L << 20;
            for (final WritableColumnSource<?> source : writableSources) {
                source.ensureCapacity(addedKey + 1);
            }
            setRow.accept(addedKey);
            setRow.accept(5);
            nanos.set(2, 7 * day);
            instants.set(2, DateTimeUtils.epochNanosToInstant(7 * day));
            zoned.set(2, DateTimeUtils.epochNanosToZonedDateTime(7 * day, newYork));
            objectZoned.set(2, DateTimeUtils.epochNanosToZonedDateTime(7 * day, newYork));
            booleans.set(2, true);
            table.getRowSet().writableCast().update(i(5, addedKey), i(1));
            table.notifyListeners(new TableUpdateImpl(i(5, addedKey), i(1), i(2), RowSetShiftData.EMPTY,
                    table.newModifiedColumnSet(columns.keySet().toArray(String[]::new))));
            updateGraph.flushAllNormalNotificationsForUnitTests();

            checkReverseReinterpret(table, reversed);
        } finally {
            updateGraph.completeCycleForUnitTests();
        }

        checkReverseReinterpret(table, reversed);
    }

    private static void checkReverseReinterpret(final QueryTable table, final Table reversed) {
        final ZoneId tokyo = ZoneId.of("Asia/Tokyo");
        for (final String name : table.getDefinition().getColumnNames()) {
            final ColumnSource<?> original = table.getColumnSource(name);
            final ColumnSource<?> reversedSource = reversed.getColumnSource(name);
            checkReversedValues(name, table, original, reversed, reversedSource);

            for (final Class<?> alternateType : new Class<?>[] {long.class, byte.class, Boolean.class, Instant.class,
                    ZonedDateTime.class, LocalDate.class}) {
                final String context = name + " reinterpret " + alternateType;
                assertEquals(context, original.allowsReinterpret(alternateType),
                        reversedSource.allowsReinterpret(alternateType));
                if (original.allowsReinterpret(alternateType)) {
                    checkReversedValues(context, table, original.reinterpret(alternateType), reversed,
                            reversedSource.reinterpret(alternateType));
                }
            }

            assertEquals(name, original instanceof ConvertibleTimeSource.Zoned,
                    reversedSource instanceof ConvertibleTimeSource.Zoned);
            if (original instanceof ConvertibleTimeSource.Zoned) {
                assertEquals(name, ((ConvertibleTimeSource.Zoned) original).getZone(),
                        ((ConvertibleTimeSource.Zoned) reversedSource).getZone());
            }

            final ColumnSource<?> originalPrimitive = ReinterpretUtils.maybeConvertToPrimitive(original);
            final ColumnSource<?> reversedPrimitive = ReinterpretUtils.maybeConvertToPrimitive(reversedSource);
            assertEquals(name, originalPrimitive == original, reversedPrimitive == reversedSource);
            assertEquals(name, originalPrimitive.getType(), reversedPrimitive.getType());
            checkReversedValues(name + " primitive", table, originalPrimitive, reversed, reversedPrimitive);
            if (originalPrimitive != original) {
                checkReversedValues(name + " original type", table, original, reversed,
                        ReinterpretUtils.convertToOriginalType(reversedSource, reversedPrimitive));
            }

            final boolean convertible = original instanceof ConvertibleTimeSource
                    && ((ConvertibleTimeSource) original).supportsTimeConversion();
            assertEquals(name, convertible, reversedSource instanceof ConvertibleTimeSource
                    && ((ConvertibleTimeSource) reversedSource).supportsTimeConversion());
            if (convertible) {
                final ConvertibleTimeSource originalTime = (ConvertibleTimeSource) original;
                final ConvertibleTimeSource reversedTime = (ConvertibleTimeSource) reversedSource;
                checkReversedValues(name + " toEpochNano", table, originalTime.toEpochNano(), reversed,
                        reversedTime.toEpochNano());
                checkReversedValues(name + " toInstant", table, originalTime.toInstant(), reversed,
                        reversedTime.toInstant());
                checkReversedValues(name + " toZonedDateTime", table, originalTime.toZonedDateTime(tokyo), reversed,
                        reversedTime.toZonedDateTime(tokyo));
                checkReversedValues(name + " toLocalDate", table, originalTime.toLocalDate(tokyo), reversed,
                        reversedTime.toLocalDate(tokyo));
                checkReversedValues(name + " toLocalTime", table, originalTime.toLocalTime(tokyo), reversed,
                        reversedTime.toLocalTime(tokyo));
                assertTrue(name, reversedTime.toZonedDateTime(tokyo) instanceof ConvertibleTimeSource.Zoned);
            }
        }
    }

    private static void checkReversedValues(final String context, final Table table, final ColumnSource<?> expected,
            final Table reversed, final ColumnSource<?> actual) {
        assertEquals(context, expected.getType(), actual.getType());
        for (final boolean usePrev : new boolean[] {false, true}) {
            final RowSet tableRowSet = usePrev ? table.getRowSet().prev() : table.getRowSet();
            final RowSet reversedRowSet = usePrev ? reversed.getRowSet().prev() : reversed.getRowSet();
            assertEquals(context, tableRowSet.size(), reversedRowSet.size());
            final Object[] expectedValues = new Object[tableRowSet.intSize()];
            final Object[] actualValues = new Object[reversedRowSet.intSize()];
            try (final RowSet.Iterator tableRows = tableRowSet.iterator();
                    final RowSet.Iterator reversedRows = reversedRowSet.reverseIterator()) {
                for (int ii = 0; ii < expectedValues.length; ++ii) {
                    final long tableRow = tableRows.nextLong();
                    final long reversedRow = reversedRows.nextLong();
                    expectedValues[ii] = usePrev ? expected.getPrev(tableRow) : expected.get(tableRow);
                    actualValues[ii] = usePrev ? actual.getPrev(reversedRow) : actual.get(reversedRow);
                }
            }
            assertArrayEquals(context + (usePrev ? " prev" : ""), expectedValues, actualValues);
        }
    }

    @Test
    public void testReverseClipping() {
        final QueryTable table = testRefreshingTable(i(1).toTracking(), col("Sentinel", 1));

        final QueryTable reverseTable = (QueryTable) table.reverse();
        final SimpleListener listener = new SimpleListener(reverseTable);
        reverseTable.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TableUpdateImpl downstream = new TableUpdateImpl();
            downstream.added = i();
            downstream.removed = i();
            downstream.modified = i(1);
            downstream.modifiedColumnSet = ModifiedColumnSet.ALL;

            final RowSetShiftData.Builder builder = new RowSetShiftData.Builder();
            builder.shiftRange(1 << 29, 1 << 30, 1024);
            downstream.shifted = builder.build();
            table.notifyListeners(downstream);
        });

        assertNotNull(listener.update);
        assertNotNull(listener.update.shifted());
        assertEquals(0, listener.update.shifted().size());
    }

    @Test
    public void testReverseClippingDuringShift() {
        final QueryTable table = testRefreshingTable(i(1).toTracking(), col("Sentinel", 1));
        final QueryTable reversedTable = (QueryTable) table.reverse();

        final SimpleListener listener = new SimpleListener(reversedTable);
        reversedTable.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TableUpdateImpl downstream = new TableUpdateImpl();
            downstream.added = i();
            downstream.removed = i();
            downstream.modified = i();
            downstream.modifiedColumnSet = ModifiedColumnSet.EMPTY;

            final RowSetShiftData.Builder builder = new RowSetShiftData.Builder();
            builder.shiftRange(0, 1024, 1 << 20);
            builder.shiftRange(1 << 29, 1 << 30, 1024);
            downstream.shifted = builder.build();

            try (final WritableRowSet rowSetCopy = table.getRowSet().copy()) {
                downstream.shifted().apply(rowSetCopy);
                removeRows(table, table.getRowSet());
                addToTable(table, rowSetCopy, col("Sentinel", 1));
            }

            table.notifyListeners(downstream);
        });

        assertNotNull(listener.update);
        assertNotNull(listener.update.shifted());
        assertEquals(1, listener.update.shifted().size());
        assertEquals(table.reverse().getRowSet(), reversedTable.getRowSet());
    }

    @Test
    public void testReverseIncremental() throws ParseException {
        final Random random = new Random(0);

        final int size = 1000;
        // Increase this number if your BigIntegers collide
        final int bitSize = 1000;
        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable table = getTable(size, random,
                columnInfo = initColumnInfos(new String[] {"Date", "C1", "C2", "KEY"},
                        new DateGenerator(format.parse("2011-02-02"), format.parse("2011-02-03")),
                        new SetGenerator<>("a", "b"),
                        new SetGenerator<>(10, 20, 30),
                        new SortedBigIntegerGenerator(bitSize)));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                EvalNugget.from(() -> table.update("K=KEY").reverse()),
                new TableComparator(table.update("K=KEY").reverse(), table.update("K=KEY").sortDescending("K"))
        };

        final int updateSize = (int) Math.ceil(Math.sqrt(size));
        for (int step = 0; step < 500; step++) {
            simulateShiftAwareStep(updateSize, random, table, columnInfo, en);
        }
    }

    @Test
    public void testReverseBlink() {
        final Table table = testRefreshingTable(RowSetFactory.flat(1).toTracking(), intCol("Sentinel", 100))
                .withAttributes(Map.of(Table.BLINK_TABLE_ATTRIBUTE, true));
        final Table reverseTable = table.reverse();
        final SimpleListener listener = new SimpleListener(reverseTable);
        reverseTable.addUpdateListener(listener);

        final long nextSize = ReverseOperation.MINIMUM_PIVOT + 2;
        final int[] data = new int[Math.toIntExact(nextSize - 1)];
        Arrays.fill(data, 200);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(table, RowSetFactory.fromRange(1, nextSize - 1), intCol("Sentinel", data));
            final TableUpdateImpl downstream = new TableUpdateImpl();
            downstream.added = RowSetFactory.flat(nextSize);
            downstream.removed = RowSetFactory.flat(1);
            downstream.modified = i();
            downstream.modifiedColumnSet = ModifiedColumnSet.EMPTY;
            downstream.shifted = RowSetShiftData.EMPTY;
            ((QueryTable) table).notifyListeners(downstream);
        });

        assertNotNull(listener.update);
        assertNotNull(listener.update.shifted());
        assertEquals(0, listener.update.shifted().size());
    }

    @Test
    public void testSnapshot() {
        final QueryTable base = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));
        final QueryTable trigger1 = testRefreshingTable(col("T", 1));
        final Table expected = base.naturalJoin(trigger1, "", "T");
        TableTools.showWithRowSet(expected);
        final Table actual = base.snapshotWhen(trigger1, Flag.INITIAL);
        validateUpdates(actual);
        assertTableEquals(expected, actual);

        assertTableEquals(base.head(0).updateView("T=1"), base.snapshotWhen(trigger1));

        final QueryTable trigger2 = testRefreshingTable(col("T", 1, 2));
        final Table snapshot = base.snapshotWhen(trigger2, Flag.INITIAL);
        validateUpdates(snapshot);

        final Table expect1 = newTable(col("A", 3, 1, 2), col("B", "c", "a", "b"), col("T", 2, 2, 2));
        assertTableEquals(expect1, snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            base.notifyListeners(i(20, 40), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(expect1, snapshot);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(3), col("T", 5));
            trigger2.notifyListeners(i(3), i(), i());
        });
        show(snapshot, 50);
        final Table expect2 =
                newTable(col("A", 3, 30, 1, 2, 50), col("B", "c", "aa", "a", "b", "bc"), col("T", 5, 5, 5, 5, 5));
        assertTableEquals(expect2, snapshot);

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(25), col("A", 11), col("B", "A"));
            base.notifyListeners(i(), i(10, 20, 30), i(25));
        });
        show(snapshot, 50);
        assertTableEquals(expect2, snapshot);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(4, 5), col("T", 7, 8));
            trigger2.notifyListeners(i(4, 5), i(), i());
        });
        show(base, 50);
        show(snapshot, 50);
        final Table expect3 = newTable(col("A", 11, 50), col("B", "A", "bc"), col("T", 8, 8));
        assertTableEquals(expect3, snapshot);
    }

    @Test
    public void testSnapshotStaticBase() {
        final Table source = newTable(intCol("A", 3, 1, 2), stringCol("B", "c", "a", "b"));
        final AtomicInteger baseReads = new AtomicInteger();
        final ColumnSource<Integer> countingSource =
                new DelegatingColumnSource<>(int.class, null, source.getColumnSource("A", int.class)) {
                    @Override
                    public Chunk<? extends Values> getChunk(
                            @NotNull final GetContext context,
                            @NotNull final RowSequence rowSequence) {
                        baseReads.incrementAndGet();
                        return super.getChunk(context, rowSequence);
                    }
                };
        final Map<String, ColumnSource<?>> baseColumns = new LinkedHashMap<>();
        baseColumns.put("A", countingSource);
        baseColumns.put("B", source.getColumnSource("B"));
        final QueryTable base = new QueryTable(source.getRowSet().copy().toTracking(), baseColumns);

        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table initial = base.snapshotWhen(trigger, Flag.INITIAL);
        final Table deferred = base.snapshotWhen(trigger);
        validateUpdates(initial);
        validateUpdates(deferred);
        assertTableEquals(source.updateView("T=1"), initial);
        assertTableEquals(source.head(0).updateView("T=1"), deferred);
        assertEquals(1, baseReads.get());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int tt = 2; tt <= 3; ++tt) {
            final int stamp = tt;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(trigger, i(stamp), intCol("T", stamp));
                trigger.notifyListeners(i(stamp), i(), i());
            });
            assertTableEquals(source.updateView("T=" + stamp), initial);
            assertTableEquals(source.updateView("T=" + stamp), deferred);
        }
        assertEquals(2, baseReads.get());
    }

    @Test
    public void testSnapshotLazyBase() {
        final TestLazySnapshotTable lazy = TestLazySnapshotTable.create();
        assertFalse(lazy.isRefreshing());
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = lazy.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snapshot);
        assertTableEquals(newTable(intCol("V", 1, 10), intCol("T", 1, 1)), snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int tt = 2; tt <= 3; ++tt) {
            final int stamp = tt;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(trigger, i(stamp), intCol("T", stamp));
                trigger.notifyListeners(i(stamp), i(), i());
            });
            assertTableEquals(newTable(intCol("V", stamp, stamp * 10), intCol("T", stamp, stamp)), snapshot);
        }
    }

    /**
     * A table that does not refresh on the update cycle; each refresh for a snapshot sets its rows to the number of
     * refreshes so far and ten times that number.
     */
    private static final class TestLazySnapshotTable extends QueryTable
            implements LazySnapshotTable, LazySnapshotTableProvider {
        private final IntegerArraySource values;
        private int refreshes;

        private TestLazySnapshotTable(final IntegerArraySource values) {
            super(RowSetFactory.flat(2).toTracking(), Map.of("V", values));
            this.values = values;
        }

        static TestLazySnapshotTable create() {
            final IntegerArraySource values = new IntegerArraySource();
            values.ensureCapacity(2);
            return new TestLazySnapshotTable(values);
        }

        @Override
        public void refreshForSnapshot() {
            ++refreshes;
            values.set(0, refreshes);
            values.set(1, refreshes * 10);
        }

        @Override
        public LazySnapshotTable getLazySnapshotTable() {
            return this;
        }
    }

    @Test
    public void testSnapshotHistoryTriggerNotAppendOnly() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), intCol("A", 1));
        final QueryTable trigger = testRefreshingTable(i(0, 1).toTracking(), intCol("T", 1, 2));
        final Table history = base.snapshotWhen(trigger, Flag.HISTORY);
        assertEquals(2, history.size());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(() -> {
                removeRows(trigger, i(0));
                trigger.notifyListeners(i(), i(0), i());
            });
        }
        assertTrue(history.isFailed());
        assertEquals(2, history.size());
    }

    @Test
    public void testSnapshotBaseFailure() {
        final QueryTable base = testRefreshingTable(i(10, 20).toTracking(), intCol("A", 1, 2));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table plain = base.snapshotWhen(trigger, Flag.INITIAL);
        final Table incremental = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        final Table history = base.snapshotWhen(trigger, Flag.HISTORY);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        try (final SafeCloseable ignored = new ErrorExpectation()) {
            updateGraph.runWithinUnitTestCycle(
                    () -> base.notifyListenersOnError(new RuntimeException("simulated base failure"), null));
        }
        assertTrue(plain.isFailed());
        assertTrue(incremental.isFailed());
        assertTrue(history.isFailed());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });
        assertEquals(2, plain.size());
        assertEquals(2, incremental.size());
        assertEquals(2, history.size());
    }

    @Test
    public void testSnapshotSharesRedirection() {
        final Table source = newTable(intCol("A", 1, 2, 3), intCol("B", 10, 20, 30));
        final LongArraySource innerKeys = new LongArraySource();
        innerKeys.ensureCapacity(3);
        for (int ii = 0; ii < 3; ++ii) {
            innerKeys.set(ii, 2L - ii);
        }
        final AtomicInteger redirectionReads = new AtomicInteger();
        final ColumnSource<Long> countingKeys = new DelegatingColumnSource<>(long.class, null, innerKeys) {
            @Override
            public void fillChunk(
                    @NotNull final FillContext context,
                    @NotNull final WritableChunk<? super Values> destination,
                    @NotNull final RowSequence rowSequence) {
                redirectionReads.incrementAndGet();
                super.fillChunk(context, destination, rowSequence);
            }
        };
        final RowRedirection redirection = new LongColumnSourceRowRedirection<>(countingKeys);
        final Map<String, ColumnSource<?>> baseColumns = new LinkedHashMap<>();
        baseColumns.put("A", RedirectedColumnSource.maybeRedirect(redirection, source.getColumnSource("A")));
        baseColumns.put("B", RedirectedColumnSource.maybeRedirect(redirection, source.getColumnSource("B")));
        final QueryTable base = new QueryTable(RowSetFactory.flat(3).toTracking(), baseColumns);

        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table expected = newTable(intCol("A", 3, 2, 1), intCol("B", 30, 20, 10), intCol("T", 1, 1, 1));
        for (final Flag[] flags : new Flag[][] {{Flag.INITIAL}, {Flag.INCREMENTAL, Flag.INITIAL}}) {
            redirectionReads.set(0);
            final Table snapshot = base.snapshotWhen(trigger, flags);
            assertTableEquals(expected, snapshot);
            // one chunk of rows, whose redirection both columns share
            assertEquals(Arrays.toString(flags), 1, redirectionReads.get());
        }
    }

    @Test
    public void testSnapshotLargeColumnlessTables() {
        final long size = 1L << 31;
        assertEquals(size, emptyTable(size).snapshot().size());

        final QueryTable trigger = testRefreshingTable(i(0).toTracking());
        assertEquals(size, emptyTable(size).snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL).size());

        final QueryTable base = testRefreshingTable(RowSetFactory.empty().toTracking());
        final Table incremental = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        assertEquals(0, incremental.size());
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            base.getRowSet().writableCast().insertRange(0, size - 1);
            base.notifyListeners(RowSetFactory.flat(size), i(), i());
            trigger.getRowSet().writableCast().insert(1);
            trigger.notifyListeners(i(1), i(), i());
        });
        assertEquals(size, incremental.size());
    }

    @Test
    public void testSnapshotArrayTrigger() {
        final QueryTable base = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));

        final QueryTable left1 = testRefreshingTable(col("T", 1));
        final Table leftBy = left1.aggBy(AggGroup("T"));

        final Table expected = base.naturalJoin(leftBy, "", "T");
        TableTools.showWithRowSet(expected);
        final Table actual = base.snapshotWhen(leftBy, Flag.INITIAL);
        validateUpdates(actual);
        assertTableEquals(expected, actual);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            base.notifyListeners(i(20, 40), i(), i());
        });
        assertTableEquals(expected.where("A in 1, 2, 3"), actual);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(left1, i(3), col("T", 5));
            left1.notifyListeners(i(3), i(), i());
        });
        assertTableEquals(expected, actual);
    }

    @Test
    public void testSnapshotVectorStampComponentType() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), intCol("A", 1));
        final Table trigger = testRefreshingTable(i(0, 1).toTracking(), stringCol("K", "a", "a"),
                stringCol("S", "x", "y")).groupBy("K");
        final ColumnDefinition<?> stampDefinition = trigger.getDefinition().getColumn("S");
        assertEquals(String.class, stampDefinition.getComponentType());
        for (final Flag[] flags : new Flag[][] {{Flag.INITIAL}, {Flag.INCREMENTAL, Flag.INITIAL}, {Flag.HISTORY}}) {
            final Table snapshot = base.snapshotWhen(trigger, flags);
            assertEquals(Arrays.toString(flags), stampDefinition, snapshot.getDefinition().getColumn("S"));
            assertEquals(Arrays.toString(flags), String.class, snapshot.getColumnSource("S").getComponentType());
        }
    }

    @Test
    public void testSnapshotArrayValues() {
        final QueryTable right = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));
        final Table rightBy = right.aggAllBy(AggSpec.group());

        final QueryTable trigger1 = testRefreshingTable(col("T", 1));
        // noinspection RedundantArrayCreation
        final Table ex1 = newTable(col("A", new IntVector[] {new IntVectorDirect(3, 1, 2)}),
                col("B", new ObjectVector[] {new ObjectVectorDirect<>("c", "a", "b")}), intCol("T", 1));
        TableTools.showWithRowSet(ex1);

        final Table actual = rightBy.snapshotWhen(trigger1, Flag.INITIAL);
        validateUpdates(actual);
        assertTableEquals(ex1, actual);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(right, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            right.notifyListeners(i(20, 40), i(), i());
        });
        assertTableEquals(ex1, actual);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger1, i(3), col("T", 5));
            trigger1.notifyListeners(i(3), i(), i());
        });
        final Table ex2 = newTable(col("A", new IntVector[] {new IntVectorDirect(3, 30, 1, 2, 50)}),
                col("B", new ObjectVector[] {new ObjectVectorDirect<>("c", "aa", "a", "b", "bc")}), intCol("T", 5));
        assertTableEquals(ex2, actual);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(right, i(20), intCol("A", 31), stringCol("B", "aaa"));
            right.notifyListeners(i(), i(), i(20));
        });
        assertTableEquals(ex2, actual);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger1, i(4), col("T", 6));
            trigger1.notifyListeners(i(4), i(), i());
        });

        final Table ex3 = newTable(col("A", new IntVector[] {new IntVectorDirect(3, 31, 1, 2, 50)}),
                col("B", new ObjectVector[] {new ObjectVectorDirect<>("c", "aaa", "a", "b", "bc")}), intCol("T", 6));
        assertTableEquals(ex3, actual);
    }

    @Test
    public void testSnapshotHistoryAppendOnly() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), intCol("A", 1));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final QueryTable history = (QueryTable) base.snapshotWhen(trigger, Flag.HISTORY);
        assertTrue(history.isRefreshing());
        assertTrue(history.isAppendOnly());
    }

    @Test
    public void testSnapshotHistoryMultipleTriggers() {
        final int size = 20000;
        final Table source = emptyTable(size).update("X=ii", "S=Long.toString(ii)");
        final AtomicInteger baseReads = new AtomicInteger();
        final ColumnSource<Long> countingSource =
                new DelegatingColumnSource<>(long.class, null, source.getColumnSource("X", long.class)) {
                    @Override
                    public Chunk<? extends Values> getChunk(
                            @NotNull final GetContext context,
                            @NotNull final RowSequence rowSequence) {
                        baseReads.incrementAndGet();
                        return super.getChunk(context, rowSequence);
                    }
                };
        final Map<String, ColumnSource<?>> baseColumns = new LinkedHashMap<>();
        baseColumns.put("X", countingSource);
        baseColumns.put("S", source.getColumnSource("S"));
        final QueryTable base = new QueryTable(source.getRowSet().copy().toTracking(), baseColumns);

        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table history = base.snapshotWhen(trigger, Flag.HISTORY);
        validateUpdates(history);
        assertTableEquals(source.updateView("T=1").view("T", "X", "S"), history);
        final int readsPerSnapshot = baseReads.get();

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1, 2, 3), intCol("T", 2, 3, 4));
            trigger.notifyListeners(i(1, 2, 3), i(), i());
        });
        assertTableEquals(TableTools.merge(
                source.updateView("T=1").view("T", "X", "S"),
                source.updateView("T=2").view("T", "X", "S"),
                source.updateView("T=3").view("T", "X", "S"),
                source.updateView("T=4").view("T", "X", "S")), history);
        assertEquals(2 * readsPerSnapshot, baseReads.get());
    }

    @Test
    public void testSnapshotStampTypes() {
        final Table base = emptyTable(20000).update("X=ii");
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(),
                charCol("C", 'a'), byteCol("By", (byte) 1), shortCol("Sh", (short) 2), intCol("I", 3),
                longCol("L", 4L), floatCol("F", 5.0f), doubleCol("D", 6.0), booleanCol("Bo", true),
                stringCol("S", "s"), instantCol("In", DateTimeUtils.epochNanosToInstant(7)),
                col("V", new IntVector[] {new IntVectorDirect(8, 9)}));
        final Table history = base.snapshotWhen(trigger, Flag.HISTORY);
        final Table incremental = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        assertTableEquals(trigger.join(base), history);
        assertTableEquals(base.naturalJoin(trigger.tail(1), ""), incremental);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1, 2),
                    charCol("C", QueryConstants.NULL_CHAR, 'b'),
                    byteCol("By", QueryConstants.NULL_BYTE, (byte) 11),
                    shortCol("Sh", QueryConstants.NULL_SHORT, (short) 12),
                    intCol("I", QueryConstants.NULL_INT, 13),
                    longCol("L", QueryConstants.NULL_LONG, 14L),
                    floatCol("F", QueryConstants.NULL_FLOAT, 15.0f),
                    doubleCol("D", QueryConstants.NULL_DOUBLE, 16.0),
                    booleanCol("Bo", null, false),
                    stringCol("S", null, "t"),
                    instantCol("In", null, DateTimeUtils.epochNanosToInstant(17)),
                    col("V", new IntVector[] {null, new IntVectorDirect(18, 19)}));
            trigger.notifyListeners(i(1, 2), i(), i());
        });
        assertTableEquals(trigger.join(base), history);
    }

    @Test
    public void testSnapshotColumnConflict() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), intCol("A", 1), intCol("B", 2));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), stringCol("A", "a"));
        for (final Flag[] flags : new Flag[][] {{}, {Flag.INCREMENTAL}, {Flag.HISTORY}}) {
            final RuntimeException conflict = assertThrows(Arrays.toString(flags), RuntimeException.class,
                    () -> base.snapshotWhen(trigger, flags));
            assertEquals("Column name conflicts: A", conflict.getMessage());
        }
    }

    @Test
    public void testSnapshotHistorical() {
        final QueryTable base = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));
        final QueryTable trigger1 = testRefreshingTable(col("T", 1));
        show(base.snapshotWhen(trigger1, Flag.HISTORY));
        assertEquals("", diff(base.snapshotWhen(trigger1, Flag.HISTORY),
                testRefreshingTable(col("T", 1, 1, 1), col("A", 3, 1, 2), col("B", "c", "a", "b")), 10));

        final QueryTable trigger2 = testRefreshingTable(col("T", 1, 2));
        final Table snapshot = base.snapshotWhen(trigger2, Flag.HISTORY);
        show(snapshot);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2),
                col("A", 3, 1, 2, 3, 1, 2),
                col("B", "c", "a", "b", "c", "a", "b")));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            base.notifyListeners(i(20, 40), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2),
                col("A", 3, 1, 2, 3, 1, 2),
                col("B", "c", "a", "b", "c", "a", "b")));

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(3), col("T", 5));
            trigger2.notifyListeners(i(3), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2, 5, 5, 5, 5, 5),
                col("A", 3, 1, 2, 3, 1, 2, 3, 30, 1, 2, 50),
                col("B", "c", "a", "b", "c", "a", "b", "c", "aa", "a", "b", "bc")));

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(25), col("A", 11), col("B", "A"));
            base.notifyListeners(i(), i(10, 20, 30), i(25));
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2, 5, 5, 5, 5, 5),
                col("A", 3, 1, 2, 3, 1, 2, 3, 30, 1, 2, 50),
                col("B", "c", "a", "b", "c", "a", "b", "c", "aa", "a", "b", "bc")));

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(4, 5), col("T", 7, 8));
            trigger2.notifyListeners(i(4, 5), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2, 5, 5, 5, 5, 5, 7, 7, 8, 8),
                col("A", 3, 1, 2, 3, 1, 2, 3, 30, 1, 2, 50, 11, 50, 11, 50),
                col("B", "c", "a", "b", "c", "a", "b", "c", "aa", "a", "b", "bc", "A", "bc", "A", "bc")));

        updateGraph.runWithinUnitTestCycle(() -> {
            final RowSet rowsToRemove = base.getRowSet().copy();
            removeRows(base, rowsToRemove);
            base.notifyListeners(i(), rowsToRemove, i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2, 5, 5, 5, 5, 5, 7, 7, 8, 8),
                col("A", 3, 1, 2, 3, 1, 2, 3, 30, 1, 2, 50, 11, 50, 11, 50),
                col("B", "c", "a", "b", "c", "a", "b", "c", "aa", "a", "b", "bc", "A", "bc", "A", "bc")));

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(6), col("T", 9));
            trigger2.notifyListeners(i(6), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("T", 1, 1, 1, 2, 2, 2, 5, 5, 5, 5, 5, 7, 7, 8, 8),
                col("A", 3, 1, 2, 3, 1, 2, 3, 30, 1, 2, 50, 11, 50, 11, 50),
                col("B", "c", "a", "b", "c", "a", "b", "c", "aa", "a", "b", "bc", "A", "bc", "A", "bc")));
    }

    @Test
    public void testSnapshotDependencies() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), col("A", 1));
        final QueryTable trigger = testRefreshingTable(col("T", 1));

        QueryScope.addParam("testSnapshotDependenciesCounter", new AtomicInteger());

        final Table snappedFirst = base.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snappedFirst);
        final Table snappedDep = snappedFirst.select("B=testSnapshotDependenciesCounter.incrementAndGet()");
        final Table snappedOfSnap = snappedDep.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snappedOfSnap);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
        });

        // This will do the notification for left; at which point we can do the first snapshot
        // This should flush the TUV and the select
        // Now we should flush the second snapshot
        // This should flush the second TUV
        // And now we should be done
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(2), col("T", 2));
            trigger.notifyListeners(i(2), i(), i());
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // These flush the listener recorders of both snapshots on the trigger
            for (int recorder = 0; recorder < 2; ++recorder) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
                assertFalse(snappedFirst
                        .satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
                assertFalse(snappedDep
                        .satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
                assertFalse(snappedOfSnap
                        .satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            }

            // This will do the merged notification of the first snapshot, which takes the snapshot
            boolean flushed = updateGraph.flushOneNotificationForUnitTests();

            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // This should flush the TUV and the select (which will produce a "onComplete" notification)
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now flush select complete notification
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // Now we should flush the select's pass-through and the second snapshot's recorder on the select
            for (int notification = 0; notification < 2; ++notification) {
                assertTrue(updateGraph.flushOneNotificationForUnitTests());
                assertFalse(snappedOfSnap
                        .satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            }
            // And the merged notification of the second snapshot, which takes the snapshot
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // This should flush the second TUV
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            // Which also generates a result notification as a pass-through
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);

            // And now we should be done
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertFalse(flushed);
        });
        TableTools.show(snappedOfSnap);

        assertEquals(1, snappedOfSnap.size());
        assertEquals(2, snappedOfSnap.getColumnSource("B").getInt(snappedOfSnap.getRowSet().firstRowKey()));
    }

    @Test
    public void testSnapshotAdditions() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), col("A", 1));
        final QueryTable trigger = testRefreshingTable(col("T", 1));

        final Table snapshot = base.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(20), col("A", 2));
            trigger.notifyListeners(i(), i(), i(0));
        });

        assertEquals(2, snapshot.size());
        assertTableEquals(testTable(col("A", 1, 2), col("T", 1, 1)), snapshot);
    }

    @Test
    public void testSnapshotRemovals() {
        final QueryTable base = testRefreshingTable(i(10, 20).toTracking(), col("A", 1, 2));
        final QueryTable trigger = testRefreshingTable(col("T", 1));

        final Table snapshot = base.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(20));
            trigger.notifyListeners(i(), i(), i(0));
        });

        assertEquals(1, snapshot.size());
        assertTableEquals(testTable(col("A", 1), col("T", 1)), snapshot);
    }

    @Test
    public void testSnapshotModifies() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), col("A", 1));
        final QueryTable trigger = testRefreshingTable(col("T", 1));

        final Table snapshot = base.snapshotWhen(trigger, Flag.INITIAL);
        validateUpdates(snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            base.notifyListeners(i(), i(), i(10));
            trigger.notifyListeners(i(), i(), i(0));
        });

        assertEquals(1, snapshot.size());
        assertTableEquals(testTable(col("A", 1), col("T", 1)), snapshot);
    }

    @Test
    public void testSnapshotIncrementalDependencies() {
        final QueryTable base = testRefreshingTable(i(10).toTracking(), col("A", 1));
        final QueryTable trigger = testRefreshingTable(col("T", 1));

        QueryScope.addParam("testSnapshotDependenciesCounter", new AtomicInteger());

        final Table snappedFirst = base.snapshotWhen(trigger, Flag.INCREMENTAL);
        final Table snappedDep = snappedFirst.select("B=testSnapshotDependenciesCounter.incrementAndGet()");
        final Table snappedOfSnap = snappedDep.snapshotWhen(trigger, Flag.INCREMENTAL);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            System.out.println("Checking everything is satisfied with no updates.");
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            System.out.println("Simple Update Cycle Complete.");
        });

        updateGraph.runWithinUnitTestCycle(() -> {
            System.out.println("Adding Table.");
            addToTable(trigger, i(2), col("T", 2));
            trigger.notifyListeners(i(2), i(), i());

            System.out.println("Checking initial satisfaction.");
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing first notification.");
            // this will do the notification for left
            boolean flushed2 = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #1.");
            assertTrue(flushed2);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing second notification, which should be our listener recorder");
            flushed2 = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #2.");
            assertTrue(flushed2);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing third notification, which should be our merged listener");

            System.out.println("Checking satisfaction after #3.");
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            // this will do the merged notification; which means the snapshot is satisfied
            assertTrue(flushed2);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the select, will produce a "onComplete" notification
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed2);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now flush select complete notification
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed2);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the second snapshot recorder
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed2);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the second snapshot merged listener
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed2);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // nothing left
            flushed2 = updateGraph.flushOneNotificationForUnitTests();
            assertFalse(flushed2);
        });
        TableTools.show(snappedOfSnap);

        assertEquals(snappedOfSnap.size(), 1);
        assertEquals(snappedOfSnap.getColumnSource("B").getInt(snappedOfSnap.getRowSet().firstRowKey()), 1);

        // this will do the notification for right; at which point we can should get the update going through
        // nothing left
        updateGraph.runWithinUnitTestCycle(() -> {
            System.out.println("Adding Right Table.");
            addToTable(base, i(2), col("A", 3));
            base.notifyListeners(i(2), i(), i());

            System.out.println("Checking initial satisfaction.");
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing first notification.");
            // this will do the notification for right; at which point we can should get the update going through
            boolean flushed1 = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #1.");
            assertTrue(flushed1);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing second notification, which should be our merged listener");
            flushed1 = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #2.");
            assertTrue(flushed1);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // nothing left
            flushed1 = updateGraph.flushOneNotificationForUnitTests();
            assertFalse(flushed1);
        });
        TableTools.show(snappedOfSnap);

        assertEquals(snappedOfSnap.size(), 1);
        assertEquals(snappedOfSnap.getColumnSource("B").getInt(snappedOfSnap.getRowSet().firstRowKey()), 1);

        // now we should flush the select
        // now we should flush the second snapshot recorder
        // now we should flush the second snapshot merged listener
        // nothing left
        updateGraph.runWithinUnitTestCycle(() -> {
            System.out.println("Adding Right Table.");
            addToTable(base, i(2), col("A", 3));
            base.notifyListeners(i(2), i(), i());

            System.out.println("Adding Left Table.");
            addToTable(trigger, i(3), col("T", 3));
            trigger.notifyListeners(i(3), i(), i());

            System.out.println("Checking initial satisfaction.");
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing first notification.");
            boolean flushed = updateGraph.flushOneNotificationForUnitTests();
            System.out.println("Checking satisfaction after #1.");
            assertTrue(flushed);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing second notification, which should be the recorder for our second snapshot");
            flushed = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #2.");
            assertTrue(flushed);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing third notification, which should be our right recorder");
            flushed = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #3.");
            assertTrue(flushed);
            assertFalse(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            System.out.println("Flushing fourth notification, which should be our MergedListener");
            flushed = updateGraph.flushOneNotificationForUnitTests();

            System.out.println("Checking satisfaction after #4.");
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the select, will produce a "onComplete" notification
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now flush select complete notification
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the second snapshot recorder
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertFalse(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // now we should flush the second snapshot merged listener
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertTrue(flushed);
            assertTrue(
                    snappedFirst.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedDep.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));
            assertTrue(
                    snappedOfSnap.satisfied(ExecutionContext.getContext().getUpdateGraph().clock().currentStep()));

            // nothing left
            flushed = updateGraph.flushOneNotificationForUnitTests();
            assertFalse(flushed);
        });
        TableTools.show(snappedOfSnap);

        assertEquals(snappedOfSnap.size(), 2);
        assertEquals(snappedOfSnap.getColumnSource("B").getInt(snappedOfSnap.getRowSet().firstRowKey()), 2);
    }

    @Test
    public void testWhereInScope() {
        final Table toBeFiltered = testRefreshingTable(
                TableTools.col("Key", "A", "B", "C", "D", "E"),
                TableTools.intCol("Value", 1, 2, 3, 4, 5));

        // The setScope will own the set table. rc == 1
        final SafeCloseable setScope = LivenessScopeStack.open();
        final QueryTable setTable = testRefreshingTable(TableTools.stringCol("Key"));

        // Owned by setScope, rc == 1
        // It will also manage setTable whose rc == 3 after (1 SwapListener, 1 SwapListener from groupBy)
        final Table whereIn = toBeFiltered.whereIn(setTable, "Key");

        // Manage it rcs == (2,3)
        final SingletonLivenessManager singletonManager = new SingletonLivenessManager(whereIn);

        // This will release setTable once and whereIn once, Rcs are now (1,2)
        ExecutionContext.getContext().getUpdateGraph().exclusiveLock().doLocked(setScope::close);

        assertEquals(0, whereIn.size());

        ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().startCycleForUnitTests();
        addToTable(setTable, i(0), col("Key", "B"));
        setTable.notifyListeners(i(0), i(), i());
        ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().completeCycleForUnitTests();

        assertEquals(1, whereIn.size());
        assertArrayEquals(new Object[] {"B", 2}, getRowData(whereIn, 0));

        assertTrue(whereIn.tryRetainReference());
        whereIn.dropReference();

        assertTrue(setTable.tryRetainReference());
        setTable.dropReference();

        ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().startCycleForUnitTests();
        addToTable(setTable, i(1), col("Key", "D"));
        setTable.notifyListeners(i(1), i(), i());
        ExecutionContext.getContext().getUpdateGraph().<ControlledUpdateGraph>cast().completeCycleForUnitTests();

        assertEquals(2, whereIn.size());
        assertArrayEquals(new Object[] {"B", 2}, getRowData(whereIn, 0));
        assertArrayEquals(new Object[] {"D", 4}, getRowData(whereIn, 1));

        // Everything is dropped after this, the singletonManager was holding everything.
        ExecutionContext.getContext().getUpdateGraph().exclusiveLock().doLocked(singletonManager::release);

        assertFalse(whereIn.tryRetainReference());
        assertFalse(setTable.tryRetainReference());
    }

    @Test
    public void testSnapshotIncremental() {
        QueryTable base = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));
        QueryTable trigger = testRefreshingTable(col("T", 1));
        Table empty = base.snapshotWhen(trigger, Flag.INCREMENTAL);
        assertEquals("", diff(empty, testRefreshingTable(intCol("A"), stringCol("B"), intCol("T")), 10));

        final QueryTable trigger2 = testRefreshingTable(col("T", 1, 2));

        final Table snapshot = base.snapshotWhen(trigger2, Flag.INCREMENTAL);
        System.out.println("Initial table:");
        show(snapshot);
        System.out.println("Initial prev:");
        show(prevTableCopy(snapshot));
        assertTableEquals(snapshot, testRefreshingTable(intCol("A"), stringCol("B"), intCol("T")));

        final SimpleListener listener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            base.notifyListeners(i(20, 40), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(intCol("A"), stringCol("B"), intCol("T")));
        assertEquals(listener.getCount(), 0);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(3), col("T", 5));
            trigger2.notifyListeners(i(3), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("A", 3, 30, 1, 2, 50),
                col("B", "c", "aa", "a", "b", "bc"),
                col("T", 5, 5, 5, 5, 5)));
        assertEquals(listener.getCount(), 1);
        assertEquals(base.getRowSet(), listener.getUpdate().added());
        assertEquals(i(), listener.getUpdate().modified());
        assertEquals(i(), listener.getUpdate().removed());
        listener.reset();

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(25, 75), col("A", 11, 34), col("B", "A", "Q"));
            base.notifyListeners(i(75), i(10, 20, 30), i(25));
        });
        TableTools.showWithRowSet(snapshot, 50);
        assertTableEquals(snapshot, testRefreshingTable(
                col("A", 3, 30, 1, 2, 50),
                col("B", "c", "aa", "a", "b", "bc"),
                col("T", 5, 5, 5, 5, 5)));
        assertEquals(listener.getCount(), 0);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger2, i(4, 5), col("T", 7, 8));
            trigger2.notifyListeners(i(4, 5), i(), i());
        });
        System.out.println("Right Table:");
        TableTools.showWithRowSet(base, 50);
        System.out.println("Snapshot Table:");
        TableTools.showWithRowSet(snapshot, 50);

        assertTableEquals(snapshot, testRefreshingTable(
                col("A", 11, 50, 34),
                col("B", "A", "bc", "Q"),
                col("T", 8, 5, 8)));
        assertEquals(listener.getCount(), 1);
        assertEquals(i(75), listener.getUpdate().added());
        assertEquals(i(25), listener.getUpdate().modified());
        assertEquals(i(10, 20, 30), listener.getUpdate().removed());
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalBigInitial() {
        final int size = 1000000;
        final Table base = emptyTable(size).update("X=Long.toString(ii)", "I=ii");
        final QueryTable trigger = testRefreshingTable(col("T", 1));
        final Table result = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        final Table expected = emptyTable(size).updateView("X=Long.toString(ii)", "I=ii", "T=1");
        assertTableEquals(expected, result);

        final Table result2 = base.snapshotWhen(trigger, Flag.INCREMENTAL);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1), col("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });
        final Table expected2 = emptyTable(size).updateView("X=Long.toString(ii)", "I=ii", "T=2");
        assertTableEquals(expected2, result2);
    }

    @Test
    public void testSnapshotIncrementalReaddBeforeSecondSnapshot() {
        final QueryTable base = testRefreshingTable(i(10, 20, 30).toTracking(), col("A", 1, 2, 3));
        final QueryTable trigger = testRefreshingTable(col("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);

        final SimpleListener listener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(30));
            addToTable(base, i(10), col("A", 100));
            base.notifyListeners(new TableUpdateImpl(i(10), i(10, 30), i(), RowSetShiftData.EMPTY,
                    ModifiedColumnSet.EMPTY));
        });
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1), col("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });

        assertTableEquals(testRefreshingTable(i(10, 20).toTracking(), col("A", 100, 2), col("T", 2, 1)), snapshot);
        assertEquals(1, listener.getCount());
        // row 10 was removed and added again
        assertEquals(i(10), listener.getUpdate().added());
        assertEquals(i(10, 30), listener.getUpdate().removed());
        assertEquals(i(), listener.getUpdate().modified());
        assertTrue(listener.getUpdate().shifted().empty());
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalShiftBeforeSecondSnapshot() {
        final QueryTable base = testRefreshingTable(i(10, 20, 30).toTracking(), col("A", 1, 2, 3));
        final QueryTable trigger = testRefreshingTable(col("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);

        final SimpleListener listener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(listener);

        final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
        shiftBuilder.shiftRange(20, 30, -5);
        final RowSetShiftData shifted = shiftBuilder.build();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(15, 25), col("A", 2, 3));
            base.notifyListeners(new TableUpdateImpl(i(), i(10), i(), shifted, ModifiedColumnSet.EMPTY));
        });
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1), col("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });

        // the shifted rows did not change, so they keep the stamp of the snapshot that last copied them
        assertTableEquals(testRefreshingTable(i(15, 25).toTracking(), col("A", 2, 3), col("T", 1, 1)), snapshot);
        assertEquals(1, listener.getCount());
        assertEquals(i(), listener.getUpdate().added());
        assertEquals(i(10), listener.getUpdate().removed());
        assertEquals(i(), listener.getUpdate().modified());
        assertEquals(shifted, listener.getUpdate().shifted());
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalModifiedColumns() {
        final QueryTable source = testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("A", 1, 2, 3), intCol("B", 10, 20, 30));
        final AtomicInteger aReads = new AtomicInteger();
        final ColumnSource<Integer> countingSource =
                new DelegatingColumnSource<>(int.class, null, source.getColumnSource("A", int.class)) {
                    @Override
                    public Chunk<? extends Values> getChunk(
                            @NotNull final GetContext context,
                            @NotNull final RowSequence rowSequence) {
                        aReads.incrementAndGet();
                        return super.getChunk(context, rowSequence);
                    }
                };
        final Map<String, ColumnSource<?>> baseColumns = new LinkedHashMap<>();
        baseColumns.put("A", countingSource);
        baseColumns.put("B", source.getColumnSource("B"));
        final QueryTable base = new QueryTable(source.getRowSet(), baseColumns);
        final ModifiedColumnSet.Transformer transformer = source.newModifiedColumnSetIdentityTransformer(base);
        source.addUpdateListener(new BaseTable.ListenerImpl("pass-through", source, base) {
            @Override
            public void onUpdate(final TableUpdate upstream) {
                final TableUpdateImpl downstream =
                        TableUpdateImpl.copy(upstream, base.getModifiedColumnSetForUpdates());
                transformer.clearAndTransform(upstream.modifiedColumnSet(), downstream.modifiedColumnSet());
                base.notifyListeners(downstream);
            }
        });

        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final QueryTable snapshot = (QueryTable) base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);
        final SimpleListener listener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(listener);
        final int initialReads = aReads.get();

        // row 20 moves to 15 and changes only B; row 30 moves to 25 unchanged
        final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
        shiftBuilder.shiftRange(20, 30, -5);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(source, i(10, 20, 30));
            addToTable(source, i(15, 25), intCol("A", 2, 3), intCol("B", 200, 30));
            source.notifyListeners(new TableUpdateImpl(i(), i(10), i(15), shiftBuilder.build(),
                    source.newModifiedColumnSet("B")));
        });
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });

        assertTableEquals(testRefreshingTable(i(15, 25).toTracking(),
                intCol("A", 2, 3), intCol("B", 200, 30), intCol("T", 2, 1)), snapshot);
        assertEquals(initialReads, aReads.get());
        assertEquals(1, listener.getCount());
        assertEquals(i(15), listener.getUpdate().modified());
        final ModifiedColumnSet modifiedColumns = listener.getUpdate().modifiedColumnSet();
        assertTrue(modifiedColumns.containsAll(snapshot.newModifiedColumnSet("B", "T")));
        assertFalse(modifiedColumns.containsAny(snapshot.newModifiedColumnSet("A")));
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalShiftsReinterpretedColumns() {
        final Instant[] instants = {DateTimeUtils.epochNanosToInstant(1000), DateTimeUtils.epochNanosToInstant(2000),
                DateTimeUtils.epochNanosToInstant(3000)};
        final QueryTable base = testRefreshingTable(i(10, 20, 30).toTracking(), instantCol("Ts", instants),
                booleanCol("Bo", true, null, false), stringCol("S", "a", "b", "c"));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);

        final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
        shiftBuilder.shiftRange(20, 30, -5);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(15, 25), instantCol("Ts", instants[1], instants[2]), booleanCol("Bo", null, false),
                    stringCol("S", "b", "c"));
            base.notifyListeners(new TableUpdateImpl(i(), i(10), i(), shiftBuilder.build(),
                    ModifiedColumnSet.EMPTY));
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });

        assertTableEquals(base, snapshot.dropColumns("T"));
        assertTableEquals(testRefreshingTable(i(15, 25).toTracking(), intCol("T", 1, 1)), snapshot.view("T"));
    }

    @Test
    public void testSnapshotIncrementalPrependShiftsRows() {
        final int size = 10000;
        final QueryTable base = testRefreshingTable(RowSetFactory.flat(size).toTracking(),
                intCol("A", IntStream.range(0, size).toArray()));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);

        final SimpleListener listener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(listener);

        final RowSetShiftData.Builder shiftBuilder = new RowSetShiftData.Builder();
        shiftBuilder.shiftRange(0, size - 1, 1);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, RowSetFactory.flat(size));
            addToTable(base, RowSetFactory.flat(size + 1), intCol("A", IntStream.range(-1, size).toArray()));
            base.notifyListeners(
                    new TableUpdateImpl(i(0), i(), i(), shiftBuilder.build(), ModifiedColumnSet.EMPTY));
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });

        final int[] expectedStamps = new int[size + 1];
        Arrays.fill(expectedStamps, 1);
        expectedStamps[0] = 2;
        assertTableEquals(newTable(intCol("A", IntStream.range(-1, size).toArray()), intCol("T", expectedStamps)),
                snapshot);
        assertEquals(1, listener.getCount());
        assertEquals(i(0), listener.getUpdate().added());
        assertEquals(i(), listener.getUpdate().removed());
        assertEquals(i(), listener.getUpdate().modified());
        assertTrue(listener.getUpdate().shifted().nonempty());
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalEmptyTrigger() {
        final QueryTable base = testRefreshingTable(i(10, 20).toTracking(), intCol("A", 1, 2));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        assertTableEquals(testRefreshingTable(i(10, 20).toTracking(), intCol("A", 1, 2), intCol("T", 1, 1)),
                snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(10, 30), intCol("A", 5, 3));
            base.notifyListeners(i(30), i(), i(10));
            removeRows(trigger, i(0));
            trigger.notifyListeners(i(), i(0), i());
        });

        assertTableEquals(testRefreshingTable(i(10, 20, 30).toTracking(),
                intCol("A", 5, 2, 3), intCol("T", QueryConstants.NULL_INT, 1, QueryConstants.NULL_INT)), snapshot);
    }

    @Test
    public void testSnapshotReleasesRemovedValues() throws InterruptedException {
        testSnapshotReleasesRemovedValues(Flag.INITIAL);
    }

    @Test
    public void testSnapshotIncrementalReleasesRemovedValues() throws InterruptedException {
        testSnapshotReleasesRemovedValues(Flag.INITIAL, Flag.INCREMENTAL);
    }

    private void testSnapshotReleasesRemovedValues(final Flag... flags) throws InterruptedException {
        final List<WeakReference<String>> references = new ArrayList<>();
        final QueryTable base = testRefreshingTable(i(10, 20).toTracking(),
                stringCol("S", trackedStrings(references, "kept", "removed")));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, flags);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(20));
            base.notifyListeners(i(), i(20), i());
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });
        // A further cycle leaves no previous values from the removal.
        updateGraph.runWithinUnitTestCycle(() -> {
        });
        assertEquals(1, snapshot.size());

        for (int attempt = 0; attempt < 100 && references.get(1).get() != null; ++attempt) {
            System.gc();
            Thread.sleep(10);
        }
        assertNotNull(references.get(0).get());
        assertNull("removed value still reachable", references.get(1).get());
    }

    @Test
    public void testSnapshotReleasesRemovedValuesKeepsInstants() throws InterruptedException {
        testSnapshotReleasesRemovedValuesKeepsInstants(Flag.INITIAL);
        testSnapshotReleasesRemovedValuesKeepsInstants(Flag.INITIAL, Flag.INCREMENTAL);
    }

    /**
     * An Instant column has an Object chunk type but holds its values in a reinterpretable long source; clearing the
     * removed rows must leave the remaining rows' Instants, current and previous, intact.
     */
    private void testSnapshotReleasesRemovedValuesKeepsInstants(final Flag... flags) throws InterruptedException {
        final Instant[] instants = {DateTimeUtils.epochNanosToInstant(1000), DateTimeUtils.epochNanosToInstant(2000),
                DateTimeUtils.epochNanosToInstant(3000)};
        final List<WeakReference<String>> references = new ArrayList<>();
        final QueryTable base = testRefreshingTable(i(10, 20, 30).toTracking(), instantCol("Ts", instants),
                stringCol("S", trackedStrings(references, "first", "removed", "last")));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("T", 1));
        final Table snapshot = base.snapshotWhen(trigger, flags);
        validateUpdates(snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(20));
            base.notifyListeners(i(), i(20), i());
            addToTable(trigger, i(1), intCol("T", 2));
            trigger.notifyListeners(i(1), i(), i());
        });
        // A further cycle leaves no previous values from the removal.
        updateGraph.runWithinUnitTestCycle(() -> {
        });

        final String context = Arrays.toString(flags);
        assertTableEquals(context, base, snapshot.dropColumns("T"));
        final ColumnSource<Instant> timestamps = snapshot.getColumnSource("Ts", Instant.class);
        final ColumnSource<?> timestampNanos = ReinterpretUtils.maybeConvertToPrimitive(timestamps);
        assertEquals(context, long.class, timestampNanos.getType());
        final long[] expectedNanos = {1000, 3000};
        final int[] position = {0};
        snapshot.getRowSet().forAllRowKeys(rowKey -> {
            assertEquals(context, instants[position[0] * 2], timestamps.get(rowKey));
            assertEquals(context, expectedNanos[position[0]], timestampNanos.getLong(rowKey));
            ++position[0];
        });
        assertEquals(context, 2, position[0]);

        for (int attempt = 0; attempt < 100 && references.get(1).get() != null; ++attempt) {
            System.gc();
            Thread.sleep(10);
        }
        assertNull(context + ": removed value still reachable", references.get(1).get());
    }

    private static String[] trackedStrings(final List<WeakReference<String>> references, final String... values) {
        final String[] result = new String[values.length];
        for (int ii = 0; ii < values.length; ++ii) {
            result[ii] = new String(values[ii]);
            references.add(new WeakReference<>(result[ii]));
        }
        return result;
    }

    @Test
    public void testSnapshotIncrementalPrev() {
        final QueryTable base = testRefreshingTable(i(10, 25, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));
        final QueryTable trigger = testRefreshingTable(col("T", 1, 2));

        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);

        System.out.println("Initial table:");
        show(snapshot);
        System.out.println("Initial prev:");
        show(prevTableCopy(snapshot));
        final QueryTable firstResult =
                testRefreshingTable(col("A", 3, 1, 2), col("B", "c", "a", "b"), col("T", 2, 2, 2));
        assertTableEquals(snapshot, firstResult);
        assertTableEquals(prevTableCopy(snapshot), firstResult);

        final SimpleListener listener;
        snapshot.addUpdateListener(listener = new SimpleListener(snapshot));
        listener.reset();

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            assertTableEquals(prevTableCopy(snapshot), firstResult);
            assertTableEquals(snapshot, firstResult);

            addToTable(base, i(20, 40), col("A", 30, 50), col("B", "aa", "bc"));
            base.notifyListeners(i(20, 40), i(), i());
        });
        show(snapshot, 50);
        assertTableEquals(snapshot, firstResult);
        assertTableEquals(prevTableCopy(snapshot), firstResult);
        assertEquals(listener.getCount(), 0);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(3), col("T", 5));
            trigger.notifyListeners(i(3), i(), i());
            assertEquals("", diff(prevTableCopy(snapshot), firstResult, 10));
        });

        show(snapshot, 50);
        final QueryTable secondResult =
                testRefreshingTable(col("A", 3, 30, 1, 2, 50), col("B", "c", "aa", "a", "b", "bc"),
                        col("T", 2, 5, 2, 2, 5));
        assertTableEquals(snapshot, secondResult);
        assertEquals(listener.getCount(), 1);
        assertEquals(i(20, 40), listener.update.added());
        assertEquals(i(), listener.update.modified());
        assertEquals(i(), listener.update.removed());
        assertTrue(listener.update.shifted().empty());
        listener.reset();

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(base, i(10, 20, 30));
            addToTable(base, i(25, 75), col("A", 11, 34), col("B", "A", "Q"));
            base.notifyListeners(i(75), i(10, 20, 30), i(25));
        });
        TableTools.showWithRowSet(snapshot, 50);
        assertTableEquals(snapshot, secondResult);
        assertEquals(listener.getCount(), 0);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(4, 5), col("T", 7, 8));
            trigger.notifyListeners(i(4, 5), i(), i());
        });

        final QueryTable thirdResult =
                testRefreshingTable(col("A", 11, 50, 34), col("B", "A", "bc", "Q"), col("T", 8, 5, 8));
        assertTableEquals(snapshot, thirdResult);
        assertEquals(listener.getCount(), 1);
        assertEquals(i(75), listener.update.added());
        assertEquals(i(25), listener.update.modified());
        assertEquals(i(10, 20, 30), listener.update.removed());
        assertTrue(listener.update.shifted().empty());
        listener.reset();

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(base, i(25), col("A", 12), col("B", "R"));
            base.notifyListeners(i(), i(), i(25));
        });

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(trigger, i(6), col("T", 9));
            trigger.notifyListeners(i(6), i(), i());
        });

        final QueryTable fourthResult =
                testRefreshingTable(col("A", 12, 50, 34), col("B", "R", "bc", "Q"), col("T", 9, 5, 8));
        assertTableEquals(snapshot, fourthResult);
        assertEquals(listener.getCount(), 1);
        assertEquals(i(), listener.update.added());
        assertEquals(i(25), listener.update.modified());
        assertEquals(i(), listener.update.removed());
        assertTrue(listener.update.shifted().empty());
        listener.reset();

        TableTools.showWithRowSet(snapshot);
        listener.close();
    }

    @Test
    public void testSnapshotIncrementalRandomShifts() {
        for (int seed = 0; seed < 50; ++seed) {
            testSnapshotIncrementalRandomShifts(seed);
        }
    }

    private void testSnapshotIncrementalRandomShifts(final int seed) {
        final Random random = new Random(seed);
        final ColumnInfo<?, ?>[] baseInfo;
        final QueryTable base = getTable(50, random,
                baseInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>("aa", "bb", "bc", "cc", "dd", "ee", "ff", "gg", "hh", "ii"),
                        new IntGenerator(0, 100),
                        new DoubleGenerator(0, 100)));
        final QueryTable trigger = testRefreshingTable(i(0).toTracking(), intCol("Stamp", 0));
        final Table snapshot = base.snapshotWhen(trigger, Flag.INCREMENTAL, Flag.INITIAL);
        validateUpdates(snapshot);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 1; step <= 50; ++step) {
            final int stamp = step;
            final boolean tickTrigger = random.nextInt(3) == 0;
            updateGraph.runWithinUnitTestCycle(() -> {
                GenerateTableUpdates.generateShiftAwareTableUpdates(GenerateTableUpdates.DEFAULT_PROFILE, 10,
                        random, base, baseInfo);
                if (tickTrigger) {
                    addToTable(trigger, i(stamp), intCol("Stamp", stamp));
                    trigger.notifyListeners(i(stamp), i(), i());
                }
            });
            if (tickTrigger) {
                assertTableEquals("seed=" + seed + ", step=" + step, base, snapshot.dropColumns("Stamp"));
            }
        }
    }

    @Test
    public void testSnapshotIncrementalRandom() {
        final ColumnInfo<?, ?>[] stampInfo;
        final ColumnInfo<?, ?>[] rightInfo;

        final int stampSize = 10;
        final int filteredSize = 500;
        final Random random = new Random(0);

        final QueryTable stampTable = getTable(stampSize, random, stampInfo = initColumnInfos(new String[] {"Stamp"},
                new IntGenerator(0, 100)));
        final QueryTable base = getTable(stampSize, random,
                rightInfo = initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                        new SetGenerator<>("aa", "bb", "bc", "cc", "dd", "ee", "ff", "gg", "hh", "ii"),
                        new IntGenerator(0, 100),
                        new DoubleGenerator(0, 100)));

        final QueryTable snapshot = (QueryTable) base.snapshotWhen(stampTable, Flag.INCREMENTAL);

        final SimpleListener simpleListener = new SimpleListener(snapshot);
        snapshot.addUpdateListener(simpleListener);

        final UpdateCoalescingListener coalescingListener = new UpdateCoalescingListener(base);
        base.addUpdateListener(coalescingListener);

        Table lastSnapshot = snapshot.silent().select();
        RowSet lastRowSet = RowSetFactory.empty();
        boolean firstSnapshot = true;

        try {
            for (int step = 0; step < 200; step++) {
                final int fstep = step;
                final boolean modStamp = random.nextInt(3) < 1;
                final boolean modRight = random.nextBoolean();
                final boolean modifyRightFirst = modRight && modStamp && random.nextBoolean();

                final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
                updateGraph.runWithinUnitTestCycle(() -> {
                    if (printTableUpdates) {
                        System.out.println("Step = " + fstep + ", modStamp=" + modStamp + ", modRight=" + modRight
                                + ", modifyRightFirst=" + modifyRightFirst);
                    }

                    if (modifyRightFirst) {
                        GenerateTableUpdates.generateTableUpdates(filteredSize, random, base, rightInfo);
                    }
                    if (modStamp) {
                        final long lastStamp1 = stampTable.getRowSet().lastRowKey();
                        final int numAdditions = 1 + random.nextInt(stampSize);
                        final RowSet stampsToAdd =
                                RowSetFactory.fromRange(lastStamp1 + 1, lastStamp1 + numAdditions);

                        final ColumnHolder<?>[] columnAdditions = new ColumnHolder<?>[stampInfo.length];
                        for (int ii = 0; ii < columnAdditions.length; ii++) {
                            columnAdditions[ii] = stampInfo[ii].generateUpdateColumnHolder(stampsToAdd, random);
                        }
                        addToTable(stampTable, stampsToAdd, columnAdditions);
                        stampTable.notifyListeners(stampsToAdd, RowSetFactory.empty(),
                                RowSetFactory.empty());
                    }
                    if (!modifyRightFirst && modRight) {
                        GenerateTableUpdates.generateTableUpdates(filteredSize, random, base, rightInfo);
                    }
                });
                if (modStamp) {
                    System.out.println("Snapshot Size: " + snapshot.size());
                    TableTools.showWithRowSet(snapshot);

                    assertTableEquals(base, snapshot.dropColumns("Stamp"));

                    final TableUpdate baseUpdate = coalescingListener.take();
                    if (firstSnapshot) {
                        // the first snapshot copies the whole base
                        assertEquals(1, simpleListener.getCount());
                        assertEquals(base.getRowSet(), simpleListener.getUpdate().added());
                        assertEquals(i(), simpleListener.getUpdate().removed());
                        assertEquals(i(), simpleListener.getUpdate().modified());
                        if (baseUpdate != null) {
                            baseUpdate.release();
                        }
                        firstSnapshot = false;
                    } else if (baseUpdate != null) {
                        final TableUpdate snapshotUpdate = simpleListener.getUpdate();
                        System.out.println("Snapshot Update: " + simpleListener);
                        System.out.println("Right Coalesced Update: " + baseUpdate);

                        final RowSet modified = snapshotUpdate.added().union(snapshotUpdate.modified());
                        final RowSet unmodified = snapshot.getRowSet().minus(modified);
                        System.out.println("Modified: " + modified);
                        System.out.println("Unmodified: " + unmodified);

                        // verify the modified stamps
                        final int lastStamp =
                                stampTable.getColumnSource("Stamp").getInt(stampTable.getRowSet().lastRowKey());
                        final ColumnSource<Integer> stamps = snapshot.getColumnSource("Stamp");
                        for (final RowSet.Iterator it = modified.iterator(); it.hasNext();) {
                            final long next = it.nextLong();
                            final int stamp = stamps.getInt(next);
                            assertEquals(lastStamp, stamp);
                        }

                        // and anything unmodified should be the same as last time
                        final ColumnSource<Integer> lastStamps = lastSnapshot.getColumnSource("Stamp", int.class);
                        for (final RowSet.Iterator it = unmodified.iterator(); it.hasNext();) {
                            final long next = it.nextLong();
                            final int priorStamp = lastStamps.getInt(next);
                            final int stamp = stamps.getInt(next);
                            assertEquals(priorStamp, stamp);
                        }

                        assertEquals(1, simpleListener.getCount());

                        assertEquals(baseUpdate.added(), snapshotUpdate.added());
                        assertEquals(baseUpdate.removed(), snapshotUpdate.removed());
                        assertEquals(baseUpdate.modified(), snapshotUpdate.modified());
                        assertEquals(baseUpdate.shifted(), snapshotUpdate.shifted());
                        baseUpdate.release();
                    } else {
                        assertEquals(0, simpleListener.getCount());
                    }

                    // make sure everything from the right table matches the snapshot
                    lastSnapshot = new QueryTable(snapshot.getRowSet().copy().toTracking(),
                            snapshot.getColumnSourceMap());
                    lastRowSet = base.getRowSet().copy();
                    simpleListener.reset();
                } else {
                    assertEquals(0, simpleListener.getCount());
                    // make sure there were no changes
                    assertTableEquals(lastSnapshot, snapshot);
                }
            }
        } finally {
            simpleListener.close();
            coalescingListener.close();
        }
    }

    /**
     * Coalesces the updates of a table between calls to {@link #take()}.
     */
    private static final class UpdateCoalescingListener extends InstrumentedTableUpdateListenerAdapter {
        private final Table source;
        private UpdateCoalescer coalescer;

        private UpdateCoalescingListener(final Table source) {
            super(source, false);
            this.source = source;
        }

        @Override
        public void onUpdate(final TableUpdate upstream) {
            if (coalescer == null) {
                coalescer = new UpdateCoalescer(source.getRowSet().prev(), upstream);
            } else {
                coalescer.update(upstream);
            }
        }

        /**
         * @return the updates since the last call as one update, which the caller must release, or {@code null} if
         *         there were none
         */
        TableUpdate take() {
            if (coalescer == null) {
                return null;
            }
            try (final UpdateCoalescer taken = coalescer) {
                coalescer = null;
                return taken.coalesce();
            }
        }

        void close() {
            if (coalescer != null) {
                coalescer.close();
                coalescer = null;
            }
        }
    }

    @Test
    public void testSelectModifications() {
        testShiftingModifications(arg -> (QueryTable) arg.select());
    }

    static void testLegacyFlattenModifications(UnaryOperator<QueryTable> function) {
        final QueryTable queryTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("intCol", 10, 20, 40, 60));

        final QueryTable selected = function.apply(queryTable);
        final SimpleListener simpleListener = new SimpleListener(selected);
        selected.addUpdateListener(simpleListener);

        final Supplier<TableUpdateImpl> newUpdate =
                () -> new TableUpdateImpl(i(), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3), col("intCol", 30));
            removeRows(queryTable, i(2));
            final TableUpdateImpl update3 = newUpdate.get();
            update3.added = i(3);
            update3.removed = i(2);
            queryTable.notifyListeners(update3);
        });

        Assert.assertEquals("simpleListener.getCount() == 1", 1, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());
        Assert.assertEquals("simpleListener.update.added.size() = 1", 1, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 1", 1, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.modified.size() = 0", 0, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.added = {1}", i(1), simpleListener.update.added());
        Assert.assertEquals("simpleListener.update.removed = {1}", i(1), simpleListener.update.removed());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3), col("intCol", 30));
            final TableUpdateImpl update2 = newUpdate.get();
            update2.modified = i(3);
            update2.modifiedColumnSet = queryTable.newModifiedColumnSet("intCol");
            queryTable.notifyListeners(update2);
        });

        Assert.assertEquals("simpleListener.getCount() == 2", 2, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.added.size() = 0", 0, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 0", 0, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.modified.size() = 1", 1, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.modified = {1}", i(1), simpleListener.update.modified());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3, 5), col("intCol", 30, 50));
            final TableUpdateImpl update1 = newUpdate.get();
            update1.added = i(5);
            update1.modified = i(3);
            update1.modifiedColumnSet = queryTable.newModifiedColumnSet("intCol");
            queryTable.notifyListeners(update1);
        });

        Assert.assertEquals("simpleListener.getCount() == 3", 3, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.removed.size() = 0", 0, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.added.size() = 1", 1, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.added = {3}", i(3), simpleListener.update.added());
        Assert.assertEquals("simpleListener.update.modified.size() = 1", 1, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.modified = {1}", i(1), simpleListener.update.modified());
        Assert.assertEquals("simpleListener.update.shifted.size() = 1", 1, simpleListener.update.shifted().size());
        Assert.assertEquals("simpleListener.update.shifted.getBeginRange(0) = 3", 3,
                simpleListener.update.shifted().getBeginRange(0));
        Assert.assertEquals("simpleListener.update.shifted.getEndRange(0) = 3", 3,
                simpleListener.update.shifted().getEndRange(0));
        Assert.assertEquals("simpleListener.update.shifted.getShiftDelta(0) = 1", 1,
                simpleListener.update.shifted().getShiftDelta(0));

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(queryTable, i(4));
            final TableUpdateImpl update = newUpdate.get();
            update.removed = i(4);
            queryTable.notifyListeners(update);
        });

        Assert.assertEquals("simpleListener.getCount() == 4", 4, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.added.size() = 0", 0, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 1", 1, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.removed = {2}", i(2), simpleListener.update.removed());
        Assert.assertEquals("simpleListener.update.modified.size() = 0", 0, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.shifted.size() = 1", 1, simpleListener.update.shifted().size());
        Assert.assertEquals("simpleListener.update.shifted.getBeginRange(0) = 3", 3,
                simpleListener.update.shifted().getBeginRange(0));
        Assert.assertEquals("simpleListener.update.shifted.getEndRange(0) = 4", 4,
                simpleListener.update.shifted().getEndRange(0));
        Assert.assertEquals("simpleListener.update.shifted.getShiftDelta(0) = -1", -1,
                simpleListener.update.shifted().getShiftDelta(0));

        simpleListener.close();
    }

    static void testShiftingModifications(UnaryOperator<QueryTable> function) {
        final QueryTable queryTable = testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("intCol", 10, 20, 40, 60));

        final QueryTable selected = function.apply(queryTable);
        final SimpleListener simpleListener = new SimpleListener(selected);
        selected.addUpdateListener(simpleListener);

        final Supplier<TableUpdateImpl> newUpdate =
                () -> new TableUpdateImpl(i(), i(), i(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3), col("intCol", 30));
            removeRows(queryTable, i(2));
            final TableUpdateImpl update3 = newUpdate.get();
            update3.added = i(3);
            update3.removed = i(2);
            queryTable.notifyListeners(update3);
        });

        Assert.assertEquals("simpleListener.getCount() == 1", 1, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());
        Assert.assertEquals("simpleListener.update.added.size() = 1", 1, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 1", 1, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.modified.size() = 0", 0, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.added = {3}", i(3), simpleListener.update.added());
        Assert.assertEquals("simpleListener.update.removed = {2}", i(2), simpleListener.update.removed());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3), col("intCol", 30));
            final TableUpdateImpl update2 = newUpdate.get();
            update2.modified = i(3);
            update2.modifiedColumnSet = queryTable.newModifiedColumnSet("intCol");
            queryTable.notifyListeners(update2);
        });

        Assert.assertEquals("simpleListener.getCount() == 2", 2, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.added.size() = 0", 0, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 0", 0, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.modified.size() = 1", 1, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.modified = {3}", i(3), simpleListener.update.modified());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3, 5), col("intCol", 30, 50));
            final TableUpdateImpl update1 = newUpdate.get();
            update1.added = i(5);
            update1.modified = i(3);
            update1.modifiedColumnSet = queryTable.newModifiedColumnSet("intCol");
            queryTable.notifyListeners(update1);
        });

        Assert.assertEquals("simpleListener.getCount() == 3", 3, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.removed.size() = 0", 0, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.added.size() = 1", 1, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.added = {5}", i(5), simpleListener.update.added());
        Assert.assertEquals("simpleListener.update.modified.size() = 1", 1, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.modified = {1}", i(3), simpleListener.update.modified());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());
        // Assert.assertEquals("simpleListener.update.shifted.getBeginRange(0) = 3", 3,
        // simpleListener.update.shifted.getBeginRange(0));
        // Assert.assertEquals("simpleListener.update.shifted.getEndRange(0) = 3", 3,
        // simpleListener.update.shifted.getEndRange(0));
        // Assert.assertEquals("simpleListener.update.shifted.getShiftDelta(0) = 1", 1,
        // simpleListener.update.shifted.getShiftDelta(0));

        updateGraph.runWithinUnitTestCycle(() -> {
            removeRows(queryTable, i(4));
            final TableUpdateImpl update = newUpdate.get();
            update.removed = i(4);
            queryTable.notifyListeners(update);
        });

        Assert.assertEquals("simpleListener.getCount() == 4", 4, simpleListener.getCount());
        Assert.assertEquals("simpleListener.update.added.size() = 0", 0, simpleListener.update.added().size());
        Assert.assertEquals("simpleListener.update.removed.size() = 1", 1, simpleListener.update.removed().size());
        Assert.assertEquals("simpleListener.update.removed = {4}", i(4), simpleListener.update.removed());
        Assert.assertEquals("simpleListener.update.modified.size() = 0", 0, simpleListener.update.modified().size());
        Assert.assertEquals("simpleListener.update.shifted.size() = 0", 0, simpleListener.update.shifted().size());
        // Assert.assertEquals("simpleListener.update.shifted.getBeginRange(0) = 3", 3,
        // simpleListener.update.shifted.getBeginRange(0));
        // Assert.assertEquals("simpleListener.update.shifted.getEndRange(0) = 4", 4,
        // simpleListener.update.shifted.getEndRange(0));
        // Assert.assertEquals("simpleListener.update.shifted.getShiftDelta(0) = -1", -1,
        // simpleListener.update.shifted.getShiftDelta(0));

        simpleListener.close();
    }

    @Test
    public void testInstantColumns() {
        final QueryTable queryTable = testRefreshingTable(
                col("Sym", "aa", "bc", "aa", "aa"),
                col("Timestamp", DateTimeUtils.now(),
                        DateTimeUtils.now(),
                        DateTimeUtils.now(),
                        DateTimeUtils.now()));
        assertEquals(queryTable.groupBy("Sym").getDefinition().getColumn("Timestamp").getComponentType(),
                Instant.class);
        show(queryTable.update("x = Timestamp_[0]"));
        show(queryTable.update("TimeinSeconds=round((maxObj(Timestamp_)-minObj(Timestamp_))/1000000000)"));
        show(queryTable.groupBy("Sym").view("Sym", "x = Timestamp[0]"));
        show(queryTable.groupBy("Sym").view("Sym",
                "TimeinSeconds=round((maxObj(Timestamp)-minObj(Timestamp))/1000000000)"));
    }

    @Test
    public void testEmptyTableSnapshot() {
        final Table emptyTableNoColumns = emptyTable(0);
        final Table emptyTableWithSingleColumn = emptyTable(0).update("X = i");
        final Table emptyTableWithMultipleColumns = emptyTable(0).update("X = i", "Y = 2*i", "Z = 3*i");
        try (final BarrageMessage snap =
                ConstructSnapshot.constructBackplaneSnapshot(this, (BaseTable<?>) emptyTableNoColumns)) {
            assertTrue(snap.rowsIncluded.isEmpty());
            assertTrue(snap.addColumnData.length == 0);
            assertTrue(snap.modColumnData.length == 0);
        }

        try (final BarrageMessage snap =
                ConstructSnapshot.constructBackplaneSnapshot(this, (BaseTable<?>) emptyTableWithSingleColumn)) {
            assertTrue(snap.rowsIncluded.isEmpty());
            assertTrue(snap.addColumnData.length == 1);
            assertTrue(snap.modColumnData.length == 1);
            assertTrue(snap.addColumnData[0].data.isEmpty());
            assertTrue(snap.modColumnData[0].data.isEmpty());
        }

        try (final BarrageMessage snap =
                ConstructSnapshot.constructBackplaneSnapshot(this, (BaseTable<?>) emptyTableWithMultipleColumns)) {
            assertTrue(snap.rowsIncluded.isEmpty());
            assertTrue(snap.addColumnData.length == 3);
            assertTrue(snap.modColumnData.length == 3);
            assertTrue(snap.addColumnData[0].data.isEmpty());
            assertTrue(snap.addColumnData[1].data.isEmpty());
            assertTrue(snap.addColumnData[2].data.isEmpty());
            assertTrue(snap.modColumnData[0].data.isEmpty());
            assertTrue(snap.modColumnData[1].data.isEmpty());
            assertTrue(snap.modColumnData[2].data.isEmpty());
        }
    }

    private void testMemoize(QueryTable source, UnaryOperator<Table> op) {
        testMemoize(source, true, op);
    }

    private void testMemoize(QueryTable source, boolean withCopy, UnaryOperator<Table> op) {
        final Table result = op.apply(source);
        final Table result2 = op.apply(source);
        Assert.assertSame(result, result2);

        // copy may or may not preserve the operation
        final Table result3 = op.apply(source.copy());
        if (withCopy) {
            assertTrue(result3 instanceof QueryTable.CopiedTable);
            assertTrue(((QueryTable.CopiedTable) result3).checkParent(result));
        } else {
            Assert.assertNotSame(result, result3);
        }
    }

    private void testNoMemoize(Table source, UnaryOperator<Table> op1, UnaryOperator<Table> op2) {
        final Table result = op1.apply(source);
        final Table result2 = op2.apply(source);
        Assert.assertNotSame(result, result2);
    }

    private void testMemoize(Table source, UnaryOperator<Table> op1, UnaryOperator<Table> op2) {
        final Table result = op1.apply(source);
        final Table result2 = op2.apply(source);
        Assert.assertSame(result, result2);
    }

    private void testNoMemoize(QueryTable source, UnaryOperator<Table> op) {
        final Table result = op.apply(source);
        final Table result2 = op.apply(source);
        Assert.assertNotSame(result, result2);
        // copying shouldn't make anything memoize magically
        final Table result3 = op.apply(source.copy());
        Assert.assertNotSame(result, result3);
    }

    private void testNoMemoize(QueryTable source, QueryTable copy, UnaryOperator<Table> op) {
        final Table result = op.apply(source);
        final Table result2 = op.apply(copy);
        Assert.assertNotSame(result, result2);
    }

    @Test
    public void testMemoize() {
        final Random random = new Random(0);
        final QueryTable source = getTable(1000, random, initColumnInfos(new String[] {"Sym", "intCol", "doubleCol"},
                new SetGenerator<>("aa", "bb", "bc", "cc", "dd", "ee", "ff", "gg", "hh", "ii"),
                new IntGenerator(0, 100),
                new DoubleGenerator(0, 100)));

        final Table grouped = source.groupBy();

        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            testMemoize(source, Table::flatten);

            testMemoize(source, t -> t.view("Sym"));
            testMemoize(source, t -> t.view("intCol"));
            testMemoize(source, t -> t.view("intCol", "doubleCol"));
            testMemoize(source, t -> t.view("doubleCol", "intCol"));
            testNoMemoize(source, t -> t.view("doubleCol", "intCol"), t -> t.view("doubleCol"));
            testNoMemoize(source, t -> t.view("doubleCol", "intCol"), t -> t.view("intCol", "doubleCol"));
            // we are not smart enough to handle formulas, because they might have different query scopes
            testNoMemoize(source, t -> t.view("doubleCol=doubleCol/2.0"));
            // we don't handle renames, because the SwitchColumn is hard to get right
            testNoMemoize(source, t -> t.view("intCol2=intCol", "doubleCol"));

            testMemoize(source, t -> t.sort("intCol", "doubleCol"));
            testMemoize(source, t -> t.sort("intCol"));
            testMemoize(source, t -> t.sort("Sym"));
            testMemoize(source, t -> ((QueryTable) t)
                    .sort(ComparatorSortColumn.asc("Sym", String.CASE_INSENSITIVE_ORDER)));
            testNoMemoize(source, t -> t.sort(List.of(SortColumn.asc(ColumnName.of("Sym")))),
                    t -> ((QueryTable) t)
                            .sort(ComparatorSortColumn.asc("Sym", String.CASE_INSENSITIVE_ORDER)));
            testNoMemoize(source,
                    t -> ((QueryTable) t)
                            .sort(ComparatorSortColumn.asc("Sym", Comparator.naturalOrder())),
                    t -> ((QueryTable) t)
                            .sort(ComparatorSortColumn.asc("Sym", String.CASE_INSENSITIVE_ORDER)));
            testNoMemoize(source,
                    t -> ((QueryTable) t)
                            .sort(ComparatorSortColumn.asc("Sym", String.CASE_INSENSITIVE_ORDER)),
                    t -> ((QueryTable) t)
                            .sort(ComparatorSortColumn.desc("Sym", String.CASE_INSENSITIVE_ORDER)));
            testMemoize(source, t -> t.sortDescending("intCol"));
            testNoMemoize(source, t -> t.sort("intCol"), t -> t.sort("doubleCol"));
            testNoMemoize(source, t -> t.sort("intCol"), t -> t.sortDescending("intCol"));

            testMemoize(source, Table::reverse);

            testNoMemoize(source, t -> t.where("Sym.startsWith(`a`)"));
            testMemoize(source, t -> t.where("Sym=`aa`"));
            testMemoize(source, t -> t.where("Sym in `aa`, `bb`"));
            testMemoize(source,
                    t -> t.where(Filter.or(Filter.from("Sym in `aa`, `bb`", "intCol=7"))));
            testMemoize(source, t -> t.where(DisjunctiveFilter
                    .makeDisjunctiveFilter(WhereFilterFactory.getExpressions("Sym in `aa`, `bb`", "intCol=7"))));
            testMemoize(source, t -> t.where(ConjunctiveFilter
                    .makeConjunctiveFilter(WhereFilterFactory.getExpressions("Sym in `aa`, `bb`", "intCol=7"))));
            testNoMemoize(source,
                    t -> t.where(ConjunctiveFilter.makeConjunctiveFilter(
                            WhereFilterFactory.getExpressions("Sym in `aa`, `bb`", "intCol=7"))),
                    t -> t.where(DisjunctiveFilter.makeDisjunctiveFilter(
                            WhereFilterFactory.getExpressions("Sym in `aa`, `bb`", "intCol=7"))));
            testNoMemoize(source, t -> t.where("Sym in `aa`, `bb`"), t -> t.where("Sym not in `aa`, `bb`"));
            testNoMemoize(source, t -> t.where("Sym in `aa`, `bb`"), t -> t.where("Sym in `aa`, `cc`"));
            testNoMemoize(source, t -> t.where("Sym.startsWith(`a`)"));

            testMemoize(source, t -> t.wouldMatch("A=intCol == 7"), t -> t.wouldMatch("A=intCol == 7"));
            testNoMemoize(source, t -> t.wouldMatch("A=intCol == 7"), t -> t.wouldMatch("A=intCol == 6"));
            testNoMemoize(source, t -> t.wouldMatch("A=intCol == 7"), t -> t.wouldMatch("B=intCol == 7"));
            testNoMemoize(source, t -> t.wouldMatch("A=intCol < 7"), t -> t.wouldMatch("A=intCol < 7"));

            testMemoize(source, t -> t.countBy("Count", "Sym"));
            testMemoize(source, t -> t.countBy("Sym"));
            testMemoize(source, t -> t.sumBy("Sym"));
            testMemoize(source, t -> t.avgBy("Sym"));
            testMemoize(source, t -> t.minBy("Sym"));
            testMemoize(source, t -> t.dropColumns("Sym"));
            testMemoize(source, t -> t.dropColumns("Sym", "intCol"));
            testMemoize(source, t -> t.dropColumns("Sym", "intCol"), t -> t.dropColumns("intCol", "Sym"));
            testMemoize(source, t -> t.dropColumns("intCol", "Sym"));
            testNoMemoize(source, t -> t.dropColumns("Sym"), t -> t.dropColumns("intCol"));
            testMemoize(source, t -> t.maxBy("Sym"));
            testMemoize(source, t -> t.aggBy(List.of(AggSum("intCol"), AggAbsSum("absInt=intCol"), AggMax("doubleCol"),
                    AggFirst("Sym"), AggCountDistinct("UniqueCountSym=Sym"), AggDistinct("UniqueSym=Sym"))));
            testMemoize(source, t -> t.aggBy(List.of(AggCountDistinct("UniqueCountSym=Sym"))));
            testMemoize(source, t -> t.aggBy(List.of(AggCountDistinct(true, "UniqueCountSym=Sym"))));
            testNoMemoize(source, t -> t.aggBy(List.of(AggCountDistinct("UniqueCountSym=Sym"))),
                    t -> t.aggBy(List.of(AggCountDistinct(true, "UniqueCountSym=Sym"))));
            testMemoize(source, t -> t.aggBy(List.of(AggDistinct("UniqueSym=Sym"))));
            testMemoize(source, t -> t.aggBy(List.of(AggDistinct(true, "UniqueSym=Sym"))));
            testNoMemoize(source, t -> t.aggBy(List.of(AggCountDistinct("UniqueCountSym=Sym"))),
                    t -> t.aggBy(List.of(AggDistinct("UniqueCountSym=Sym"))));
            testNoMemoize(source, t -> t.aggBy(List.of(AggDistinct("UniqueSym=Sym"))),
                    t -> t.aggBy(List.of(AggDistinct(true, "UniqueSym=Sym"))));
            testNoMemoize(source, t -> t.countBy("Sym"), t -> t.countBy("Count", "Sym"));
            testNoMemoize(source, t -> t.sumBy("Sym"), t -> t.countBy("Count", "Sym"));
            testNoMemoize(source, t -> t.sumBy("Sym"), t -> t.avgBy("Sym"));
            testNoMemoize(source, t -> t.minBy("Sym"), t -> t.maxBy("Sym"));
            testMemoize(grouped, t -> t.ungroup("Sym"), t -> t.ungroup("Sym"));
            testNoMemoize(grouped, t -> t.ungroup("Sym"), t -> t.ungroup("intCol"));
            testMemoize(grouped, t -> t.ungroup(true, "Sym", "intCol"), t -> t.ungroup(true, "intCol", "Sym"));
            testNoMemoize(grouped, t -> t.ungroup(true, "Sym", "intCol"), t -> t.ungroup(false, "Sym", "intCol"));

            final List<String> value = new ArrayList<>();
            value.add("aa");
            value.add("bb");
            QueryScope.addParam("memoizeTestVariable", value);
            testMemoize(source, t -> t.where("Sym in memoizeTestVariable"));
            testNoMemoize(source, t -> t.where("Sym in memoizeTestVariable"), t -> {
                value.add("cc");
                return t.where("Sym in memoizeTestVariable");
            });

            final Table withRestrictions = source.copy().restrictSortTo("intCol", "doubleCol");
            testNoMemoize(source, (QueryTable) withRestrictions, t -> t.sort("intCol", "doubleCol"));
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A sort of a copy shares its parent's memoized sort and carries the sort result attributes: it is marked sorted,
     * and its row redirection and reverse lookup map between the copy and the sort result.
     */
    @Test
    public void testMemoizedSortOfCopiedTable() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = testRefreshingTable(i(2, 4, 6, 8).toTracking(),
                    intCol("A", 30, 10, 40, 20), intCol("B", 1, 3, 2, 4));
            final Table copy = source.assertAddOnly();
            final Table copySorted = copy.sort("A");
            final Table sorted = source.sort("A");
            assertTrue(((QueryTable.CopiedTable) copySorted).checkParent(sorted));
            assertMemoizedSortResult(copy, copySorted, "A");
            assertMemoizedSortResult(source, sorted, "A");

            final Table sortedCopy = sorted.assertAddOnly();
            final Table sortedCopySorted = sortedCopy.sort("B");
            assertTrue(((QueryTable.CopiedTable) sortedCopySorted).checkParent(sorted.sort("B")));
            assertMemoizedSortResult(sortedCopy, sortedCopySorted, "B");
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A sort of a static copy shares its parent's memoized sort and is marked sorted, so sorting it again by the same
     * column returns it.
     */
    @Test
    public void testMemoizedSortOfStaticCopiedTable() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = (QueryTable) newTable(intCol("A", 30, 10, 40, 20));
            final Table sorted = source.sort("A");
            final Table copy = source.assertAddOnly();
            final Table copySorted = copy.sort("A");
            assertTrue(((QueryTable.CopiedTable) copySorted).checkParent(sorted));
            assertMemoizedSortResult(copy, copySorted, "A");
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A sort of a copy that changes or removes the original table's layout hints and description shares the original
     * table's memoized sort, and carries the copy's own layout hints and description.
     */
    @Test
    public void testMemoizedSortOfCopyKeepsItsOwnAttributes() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = testRefreshingTable(i(2, 4, 6, 8).toTracking(), intCol("A", 30, 10, 40, 20));
            source.setAttribute(Table.LAYOUT_HINTS_ATTRIBUTE, "parentHints");
            source.setAttribute(Table.DESCRIPTION_ATTRIBUTE, "parentDescription");
            final Table sorted = source.sort("A");

            final Table changedCopy = source.withAttributes(Map.of(
                    Table.LAYOUT_HINTS_ATTRIBUTE, "copyHints",
                    Table.DESCRIPTION_ATTRIBUTE, "copyDescription"));
            final Table changedCopySorted = changedCopy.sort("A");
            assertTrue(((QueryTable.CopiedTable) changedCopySorted).checkParent(sorted));
            assertEquals("copyHints", changedCopySorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("copyDescription", changedCopySorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertMemoizedSortResult(changedCopy, changedCopySorted, "A");

            final Table removedCopy =
                    source.withoutAttributes(List.of(Table.LAYOUT_HINTS_ATTRIBUTE, Table.DESCRIPTION_ATTRIBUTE));
            final Table removedCopySorted = removedCopy.sort("A");
            assertTrue(((QueryTable.CopiedTable) removedCopySorted).checkParent(sorted));
            assertNull(removedCopySorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertNull(removedCopySorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertMemoizedSortResult(removedCopy, removedCopySorted, "A");

            assertEquals("parentHints", sorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("parentDescription", sorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A reverse of a copy that changes the original table's layout hints shares the original table's memoized reverse,
     * and carries the copy's own layout hints.
     */
    @Test
    public void testMemoizedReverseOfCopyKeepsItsOwnLayoutHints() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = testRefreshingTable(i(2, 4, 6, 8).toTracking(), intCol("A", 30, 10, 40, 20));
            source.setAttribute(Table.LAYOUT_HINTS_ATTRIBUTE, "parentHints");
            final Table reversed = source.reverse();

            final Table copy = source.withAttributes(Map.of(Table.LAYOUT_HINTS_ATTRIBUTE, "copyHints"));
            final Table copyReversed = copy.reverse();
            assertTrue(((QueryTable.CopiedTable) copyReversed).checkParent(reversed));
            assertEquals("copyHints", copyReversed.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("parentHints", reversed.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertTableEquals(reversed, copyReversed);
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * Reversing a copy without the parent's layout hints, when the parent's reverse is already memoized, gives a result
     * without layout hints, as reversing the copy directly would.
     */
    @Test
    public void testMemoizedReverseOfCopyWithoutLayoutHintsHasNone() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source = testRefreshingTable(i(2, 4, 6, 8).toTracking(), intCol("A", 30, 10, 40, 20));
            source.setAttribute(Table.LAYOUT_HINTS_ATTRIBUTE, "parentHints");
            final Table reversed = source.reverse();

            final Table copy = source.withoutAttributes(List.of(Table.LAYOUT_HINTS_ATTRIBUTE));
            final Table copyReversed = copy.reverse();
            assertTrue(((QueryTable.CopiedTable) copyReversed).checkParent(reversed));
            assertNull(copyReversed.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("parentHints", reversed.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertTableEquals(reversed, copyReversed);
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A blink table and its {@code removeBlink()} view each get their own sort, whichever is sorted first: the blink
     * table's sort result is a blink table, so an aggregation of it accumulates every cycle, and the view's sort result
     * is a regular sort with a reverse lookup.
     */
    @Test
    public void testMemoizedSortOfBlinkTableAndRemoveBlinkView() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable viewFirstSource = testRefreshingTable(i().toTracking(), intCol("A"));
            viewFirstSource.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);
            final Table viewFirstSorted = viewFirstSource.removeBlink().sort("A");
            final Table blinkSorted = viewFirstSource.sort("A");
            assertFalse(((BaseTable<?>) viewFirstSorted).isBlink());
            assertTrue(((BaseTable<?>) blinkSorted).isBlink());
            final Table summed = blinkSorted.view("A").sumBy();

            final QueryTable blinkFirstSource = testRefreshingTable(i().toTracking(), intCol("A"));
            blinkFirstSource.setAttribute(Table.BLINK_TABLE_ATTRIBUTE, true);
            assertTrue(((BaseTable<?>) blinkFirstSource.sort("A")).isBlink());
            final Table blinkFirstView = blinkFirstSource.removeBlink();
            final Table blinkFirstViewSorted = blinkFirstView.sort("A");
            assertFalse(((BaseTable<?>) blinkFirstViewSorted).isBlink());
            assertNotNull(SortOperation.getReverseLookup(blinkFirstView, blinkFirstViewSorted));

            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            for (int cycle = 0; cycle < 3; ++cycle) {
                final long firstRowKey = 10L * cycle;
                updateGraph.runWithinUnitTestCycle(() -> {
                    final RowSet removed = viewFirstSource.getRowSet().copy();
                    removeRows(viewFirstSource, removed);
                    addToTable(viewFirstSource, i(firstRowKey, firstRowKey + 1), intCol("A", 2, 1));
                    viewFirstSource.notifyListeners(i(firstRowKey, firstRowKey + 1), removed, i());
                });
            }
            assertEquals(2, viewFirstSorted.size());
            assertEquals(2, blinkSorted.size());
            assertEquals(9L, ColumnVectors.ofLong(summed, "A").get(0));
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A sort of a copy with an attribute of its own carries that attribute, and a sort of the original table does not,
     * whichever is sorted first.
     */
    @Test
    public void testMemoizedSortOfCopyKeepsAttributesSeparate() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable copyFirstSource = (QueryTable) newTable(intCol("A", 30, 10, 40, 20));
            final Table copyFirstSorted =
                    copyFirstSource.withAttributes(Map.of("MemoizeTestMarker", "copy-only")).sort("A");
            final Table sorted = copyFirstSource.sort("A");
            assertEquals("copy-only", copyFirstSorted.getAttribute("MemoizeTestMarker"));
            assertNull(sorted.getAttribute("MemoizeTestMarker"));

            final QueryTable sourceFirstSource = testRefreshingTable(i(2, 4, 6, 8).toTracking(),
                    intCol("A", 30, 10, 40, 20));
            final Table sourceFirstSorted = sourceFirstSource.sort("A");
            final Table copySorted =
                    sourceFirstSource.withAttributes(Map.of("MemoizeTestMarker", "copy-only")).sort("A");
            assertEquals("copy-only", copySorted.getAttribute("MemoizeTestMarker"));
            assertNull(sourceFirstSorted.getAttribute("MemoizeTestMarker"));
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A copy that changes, adds or removes attributes the sort does not depend on shares the original table's memoized
     * sort even when the copy sorts first: the original table's sort result has the original table's attributes, and
     * the copy's sort result has the copy's.
     */
    @Test
    public void testMemoizedSortOfCopyFirstSharesWithOriginal() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable changedSource = testRefreshingTable(i(2, 4, 6, 8).toTracking(),
                    intCol("A", 30, 10, 40, 20));
            changedSource.setAttribute(Table.LAYOUT_HINTS_ATTRIBUTE, "parentHints");
            changedSource.setAttribute(Table.DESCRIPTION_ATTRIBUTE, "parentDescription");
            final Table changedCopy = changedSource.withAttributes(Map.of(
                    Table.LAYOUT_HINTS_ATTRIBUTE, "copyHints",
                    Table.DESCRIPTION_ATTRIBUTE, "copyDescription",
                    "MemoizeTestMarker", "copy-only"));
            final Table changedCopySorted = changedCopy.sort("A");
            final Table changedSourceSorted = changedSource.sort("A");
            assertTrue(((QueryTable.CopiedTable) changedCopySorted).checkParent(changedSourceSorted));
            assertEquals("copyHints", changedCopySorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("copyDescription", changedCopySorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertEquals("copy-only", changedCopySorted.getAttribute("MemoizeTestMarker"));
            assertEquals("parentHints", changedSourceSorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("parentDescription", changedSourceSorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertNull(changedSourceSorted.getAttribute("MemoizeTestMarker"));
            assertMemoizedSortResult(changedCopy, changedCopySorted, "A");
            assertMemoizedSortResult(changedSource, changedSourceSorted, "A");

            final QueryTable removedSource = testRefreshingTable(i(2, 4, 6, 8).toTracking(),
                    intCol("A", 30, 10, 40, 20));
            removedSource.setAttribute(Table.LAYOUT_HINTS_ATTRIBUTE, "parentHints");
            removedSource.setAttribute(Table.DESCRIPTION_ATTRIBUTE, "parentDescription");
            final Table removedCopy = removedSource
                    .withoutAttributes(List.of(Table.LAYOUT_HINTS_ATTRIBUTE, Table.DESCRIPTION_ATTRIBUTE));
            final Table removedCopySorted = removedCopy.sort("A");
            final Table removedSourceSorted = removedSource.sort("A");
            assertTrue(((QueryTable.CopiedTable) removedCopySorted).checkParent(removedSourceSorted));
            assertNull(removedCopySorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertNull(removedCopySorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertEquals("parentHints", removedSourceSorted.getAttribute(Table.LAYOUT_HINTS_ATTRIBUTE));
            assertEquals("parentDescription", removedSourceSorted.getAttribute(Table.DESCRIPTION_ATTRIBUTE));
            assertMemoizedSortResult(removedCopy, removedCopySorted, "A");
            assertMemoizedSortResult(removedSource, removedSourceSorted, "A");
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    /**
     * A sort that leaves an ordered table's rows in place, applied to a copy of that table's sort result, carries the
     * copy's attributes, and the same sort of the original table does not.
     */
    @Test
    public void testMemoizedSortOfCopyOfOrderedSortResult() {
        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final QueryTable source =
                    (QueryTable) newTable(intCol("A", 10, 20, 20, 30), intCol("B", 1, 1, 2, 1));
            final Table copy = source.sort("A").withAttributes(Map.of("MemoizeTestMarker", "copy-only"));
            final Table copySorted = copy.sort("A", "B");
            final Table sourceSorted = source.sort("A", "B");
            assertEquals("copy-only", copySorted.getAttribute("MemoizeTestMarker"));
            assertNull(sourceSorted.getAttribute("MemoizeTestMarker"));
            assertEquals("A=Ascending", copySorted.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));
            assertEquals("A=Ascending", sourceSorted.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));
            assertTableEquals(source, copySorted);
            assertTableEquals(source, sourceSorted);
        } finally {
            QueryTable.setMemoizeResults(old);
        }
    }

    private static void assertMemoizedSortResult(final Table sortInput, final Table sortResult, final String column) {
        assertEquals(column + "=Ascending", sortResult.getAttribute(Table.SORTED_COLUMNS_ATTRIBUTE));
        assertSame(sortResult, sortResult.sort(column));

        final RowRedirection redirection = SortOperation.getRowRedirection(sortResult);
        final LongUnaryOperator reverseLookup = SortOperation.getReverseLookup(sortInput, sortResult);
        assertNotNull(redirection);
        assertNotNull(reverseLookup);
        final ColumnSource<Integer> inputSource = sortInput.getColumnSource(column, int.class);
        final ColumnSource<Integer> resultSource = sortResult.getColumnSource(column, int.class);
        sortResult.getRowSet().forAllRowKeys(outerRowKey -> {
            final long innerRowKey = redirection.get(outerRowKey);
            assertEquals(inputSource.getInt(innerRowKey), resultSource.getInt(outerRowKey));
            assertEquals(outerRowKey, reverseLookup.applyAsLong(innerRowKey));
        });
    }

    @Test
    public void testMemoizeConcurrent() {
        final ExecutorService dualPool = Executors.newFixedThreadPool(2, runnable -> {
            ExecutionContext captured = ExecutionContext.getContext();
            return new Thread(() -> captured.apply(runnable));
        });

        final boolean old = QueryTable.setMemoizeResults(true);
        try {
            final AtomicInteger counterValue = new AtomicInteger();
            final IntSupplier counter = () -> {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ignored) {
                }
                return counterValue.incrementAndGet();
            };
            QueryScope.addParam("supplier", counter);

            final Table source = emptyTable(1);
            final QueryTable updated = (QueryTable) source.updateView("Int=supplier.getAsInt()");

            final Future<Table> resultFuture = dualPool.submit((Callable<Table>) updated::select);
            Thread.sleep(1);
            final Future<Table> resultFuture2 = dualPool.submit((Callable<Table>) updated::select);

            final Table result = resultFuture.get();
            final Table result2 = resultFuture2.get();

            Assert.assertSame(result, result2);

            assertEquals(1, counterValue.get());
        } catch (InterruptedException | ExecutionException e) {
            e.printStackTrace();
            fail(e.getMessage());
        } finally {
            QueryTable.setMemoizeResults(old);
        }

        dualPool.shutdownNow();
    }

    /**
     * While one caller computes a memoized result, a caller that may not wait computes its own result without waiting,
     * and that result is not cached; the first caller's result is.
     */
    @Test
    public void testMemoizedResultCallerThatMayNotWait() throws Exception {
        final MemoizedResult<Object> memoizedResult = new MemoizedResult<>();
        final Object firstResult = new Object();
        final Object uncachedResult = new Object();
        final CountDownLatch firstComputing = new CountDownLatch(1);
        final CountDownLatch releaseFirst = new CountDownLatch(1);

        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<Object> firstCall = executor.submit(() -> memoizedResult.getOrCompute(() -> {
                firstComputing.countDown();
                try {
                    assertTrue(releaseFirst.await(30, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    throw new AssertionError(e);
                }
                return firstResult;
            }, true));
            try {
                assertTrue(firstComputing.await(30, TimeUnit.SECONDS));
                final Future<Object> mayNotWaitCall =
                        executor.submit(() -> memoizedResult.getOrCompute(() -> uncachedResult, false));
                // completes while the first computation is still in progress
                assertSame(uncachedResult, mayNotWaitCall.get(30, TimeUnit.SECONDS));
                assertFalse(firstCall.isDone());
            } finally {
                releaseFirst.countDown();
            }
            assertSame(firstResult, firstCall.get(30, TimeUnit.SECONDS));
            assertSame(firstResult, memoizedResult.getOrCompute(() -> {
                throw new AssertionError("the cached result should be reused");
            }, false));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testWhereInGrouped() throws IOException {
        diskBackedTestHarness(t -> {
            // Create the data index by asking for it.
            DataIndexer.getOrCreateDataIndex(t, "Symbol");

            final Table result = t.whereIn(t.where("Truthiness=true"), "Symbol", "Timestamp");
            TableTools.showWithRowSet(result);
        });
    }

    private void diskBackedTestHarness(Consumer<Table> testFunction) throws IOException {
        final File testDirectory = Files.createTempDirectory("SymbolTableTest").toFile();

        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.ofInt("Sentinel"),
                ColumnDefinition.ofString("Symbol"),
                ColumnDefinition.ofTime("Timestamp"),
                ColumnDefinition.ofBoolean("Truthiness"));

        final String[] syms = new String[] {"Apple", "Banana", "Cantaloupe"};
        final Instant baseTime = DateTimeUtils.parseInstant("2019-04-11T09:30 NY");
        final long[] dateOffset = new long[] {0, 5, 10, 15, 1, 6, 11, 16, 2, 7};
        final Boolean[] booleans = new Boolean[] {true, false, null, true, false, null, true, false, null, true, false};
        QueryScope.addParam("syms", syms);
        QueryScope.addParam("baseTime", baseTime);
        QueryScope.addParam("dateOffset", dateOffset);
        QueryScope.addParam("booleans", booleans);

        final Table source = emptyTable(10)
                .updateView("Sentinel=i", "Symbol=syms[i % syms.length]",
                        "Timestamp=baseTime+dateOffset[i]*3600L*1000000000L", "Truthiness=booleans[i]")
                .groupBy("Symbol").ungroup();

        // Create the index for "Symbol" column.
        DataIndexer.getOrCreateDataIndex(source, "Symbol");

        testDirectory.mkdirs();
        final File dest = new File(testDirectory, "Table.parquet");
        try {
            ParquetTools.writeTable(source, dest.getPath(), ParquetInstructions.EMPTY.withTableDefinition(definition));
            final Table table = ParquetTools.readTable(dest.getPath());
            testFunction.accept(table);
            table.close();
        } finally {
            FileUtils.deleteRecursively(testDirectory);
        }
    }

    @Test
    public void testIds7153() {
        final QueryTable lTable =
                testRefreshingTable(RowSetFactory.fromKeys(10, 12, 14, 16).toTracking(),
                        col("X", "a", "b", "c", "d"));
        final QueryTable rTable = testRefreshingTable(col("X", "a", "b", "c", "d"), col("R", 0, 1, 2, 3));

        final MutableObject<QueryTable> nj = new MutableObject<>();
        final MutableObject<QueryTable> ft = new MutableObject<>();

        // now is safe to create the nj
        // The real test happens here. Off of the UGP thread we do an operation, one that supports concurrent
        // instantiation, such that we use prev values when applicable. Assume the parent table has not ticked
        // this cycle: 1) if the parent table pre-existed then we want to use prev values (to handle when parent
        // is mid-tick but unpublished) 2) if the parent table was created this cycle, then A) prev values are
        // undefined, B) it must have been created AFTER any of its dependencies may have ticked this cycle and
        // C) the table is not allowed to tick this cycle.
        // The specific scenario we are trying to catch is when the parent re-uses data structures (i.e. RowSet)
        // from its parent, which have valid prev values, but the prev values must not be used during the first
        // cycle.
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            final RowSet newRows = i(2, 4, 18, 20);
            addToTable(lTable, newRows, col("X", "e", "f", "g", "h"));
            final TableUpdateImpl update = new TableUpdateImpl();
            update.added = newRows;
            update.removed = i();
            update.modified = i();
            update.modifiedColumnSet = ModifiedColumnSet.EMPTY;
            update.shifted = RowSetShiftData.EMPTY;
            lTable.notifyListeners(update);

            // now is safe to create the nj
            nj.setValue((QueryTable) lTable.naturalJoin(rTable, "X"));

            try {
                // The real test happens here. Off of the UGP thread we do an operation, one that supports concurrent
                // instantiation, such that we use prev values when applicable. Assume the parent table has not ticked
                // this cycle: 1) if the parent table pre-existed then we want to use prev values (to handle when parent
                // is mid-tick but unpublished) 2) if the parent table was created this cycle, then A) prev values are
                // undefined, B) it must have been created AFTER any of its dependencies may have ticked this cycle and
                // C) the table is not allowed to tick this cycle.

                // The specific scenario we are trying to catch is when the parent re-uses data structures (i.e. RowSet)
                // from its parent, which have valid prev values, but the prev values must not be used during the first
                // cycle.
                final Thread offugp = new Thread(() -> {
                    try (final SafeCloseable ignored =
                            ExecutionContext.getContext().withAuthContext(new AuthContext.Anonymous()).open()) {
                        ft.setValue((QueryTable) nj.getValue().flatten());
                    }
                });
                offugp.start();
                offugp.join();
            } catch (final Exception e) {
                throw new UncheckedDeephavenException("test failed", e);
            }
        });

        Assert.assertEquals(lTable.getRowSet().size(), ft.getValue().getRowSet().sizePrev());
        Assert.assertTrue(ft.getValue().isFlat());
        Assert.assertEquals(ft.getValue().getRowSet().size(), 8);
    }

    @Test
    public void testNoCoalesceOnNotification() {
        // SourceTable is an uncoalesced table that also has an idempotent "start" despite whether or not the coalesced
        // table continues to be live and managed. When the source table ticks and it is currently uncoalesced, there
        // was a regression inside of BaseTable#notifyListeners that would invoke build() and cause this table to be
        // coalesced and for the new result table to receive and propagate that update. IDS-7153 made it explicitly
        // illegal
        // to publish an update on a table's very first cycle if it was initiated under the UGP lock. It's also not
        // great
        // to coalesce a table and immediately make it garbage.

        // This regression check verifies that we do not see a lastNotificationStep !=
        // ExecutionContext.getContext().getUpdateGraph().logicalClock().currentStep()
        // assertion error when notifying from an uncoalesced table.

        final TrackingWritableRowSet parentRowSet = RowSetFactory.empty().toTracking();
        final Supplier<QueryTable> supplier = () -> testRefreshingTable(parentRowSet);

        final UncoalescedTable<?> table = new MockUncoalescedTable(supplier);
        table.setRefreshing(true);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            final TableUpdateImpl update = new TableUpdateImpl();

            update.added = RowSetFactory.fromKeys(parentRowSet.size());
            update.removed = RowSetFactory.empty();
            update.modified = RowSetFactory.empty();
            update.modifiedColumnSet = ModifiedColumnSet.EMPTY;
            update.shifted = RowSetShiftData.EMPTY;

            parentRowSet.insert(update.added());
            table.notifyListeners(update);
            Assert.assertEquals(ExecutionContext.getContext().getUpdateGraph().clock().currentStep(),
                    table.getLastNotificationStep());
        });
    }

    @Test
    public void testNotifyListenersReleasesUpdateEmptyUpdate() {
        final QueryTable src = testRefreshingTable(RowSetFactory.flat(100).toTracking());
        final TableUpdateImpl update = simpleAddUpdate(TstUtils.i());

        // any listener will do for this empty update test
        final TableUpdateListener listener = new SimpleListener(src);
        src.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(src, update.added());
            src.notifyListeners(update);
        });
        Assert.assertNull(update.added());
    }

    @Test
    public void testNotifyListenersReleasesUpdateNoListeners() {
        final QueryTable src = testRefreshingTable(RowSetFactory.flat(100).toTracking());
        final TableUpdateImpl update = simpleAddUpdate(RowSetFactory.fromRange(200, 220));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(src, update.added());
            src.notifyListeners(update);
        });
        Assert.assertNull(update.added());
    }

    @Test
    public void testNotifyListenersReleasesUpdateChildListener() {
        final QueryTable src = testRefreshingTable(RowSetFactory.flat(100).toTracking());
        final TableUpdateImpl update = simpleAddUpdate(RowSetFactory.fromRange(200, 220));

        // we want to specifically test non-shift-aware-listener path
        final ShiftObliviousListener listener = new SimpleShiftObliviousListener(src);
        src.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(src, update.added());
            src.notifyListeners(update);
        });
        Assert.assertNull(update.added());
    }

    @Test
    public void testNotifyListenersReleasesUpdateShiftAwareChildListener() {
        final QueryTable src = testRefreshingTable(RowSetFactory.flat(100).toTracking());
        final TableUpdateImpl update = simpleAddUpdate(RowSetFactory.fromRange(200, 220));

        // we want to specifically test shift-aware-listener path
        final SimpleListener listener = new SimpleListener(src);
        src.addUpdateListener(listener);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(src, update.added());
            src.notifyListeners(update);
        });
        listener.close(); // we typically grab and ref-count this for testing

        Assert.assertNull(update.added());
    }

    @Test
    public void testRegressionIssue544() {
        // The expression that fails in the console is:
        // x = merge(newTable(byteCol("Q", (byte)0)), timeTable("PT00:00:01").view("Q=(byte)(i%2)"))
        // .tail(1)
        // .view("Q=Q*i")
        // .sumBy()
        //
        // The exception we were getting was: java.lang.IllegalArgumentException: keys argument has elements not in the
        // row set
        //
        final Table t0 = newTable(byteCol("Q", (byte) 0));
        final QueryTable t1 = testRefreshingTable(i().toTracking(), intCol("T"));
        final Table t2 = t1.view("Q=(byte)(i%2)");
        final Table result = merge(t0, t2).tail(1)
                .withAttributes(Map.of(BaseTable.TEST_SOURCE_TABLE_ATTRIBUTE, true))
                .view("Q=Q*i")
                .sumBy();
        int i = 1;
        for (int step = 0; step < 2; ++step) {
            final int key = i++;
            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            updateGraph.runWithinUnitTestCycle(() -> {
                final RowSet addRowSet = i(key);
                addToTable(t1, addRowSet, intCol("T", key));
                t1.notifyListeners(addRowSet, i(), i());
                TableTools.show(result);
            });
        }
        assertEquals(0, getUpdateErrors().size());
    }

    private static class TestInstantGroupingSource
            extends LongAsInstantColumnSource
            implements ColumnSource<Instant> {

        TestInstantGroupingSource(ColumnSource<Long> realSource) {
            super(realSource);
        }
    }

    @Test
    public void testDeferredGroupingPropagationInstantCol() {
        // This is a regression test on a class cast exception in QueryTable#propagateGrouping.
        // RegionedColumnSourceInstant is a grouping source, but is not an InMemoryColumnSource. The select column
        // destination is not a grouping source as it is reinterpreted.

        TrackingRowSet rowSet = RowSetFactory.flat(4).toTracking();

        // This dance with a custom column is because an InMemoryColumnSource will be reused at the select layer
        // which skips propagation of grouping, and avoids the class cast exception.
        final TestInstantGroupingSource cs = new TestInstantGroupingSource(colSource(0L, 1, 2, 3));
        final Map<String, ? extends ColumnSource<?>> columns = Maps.of("T", cs);
        final QueryTable t1 = new QueryTable(rowSet, columns);

        // Create an index for "T"
        DataIndexer.getOrCreateDataIndex(t1, "T");

        final Table t2 = t1.select("T");

        final ColumnSource<?> result = t2.getColumnSource("T");
        final ColumnSource<?> reinterpreted = result.reinterpret(long.class);

        assertTrue(DataIndexer.of(t1.getRowSet()).hasDataIndex(cs));
        assertTrue(DataIndexer.of(t2.getRowSet()).hasDataIndex(result));

        assertFalse(DataIndexer.of(t2.getRowSet()).hasDataIndex(reinterpreted));
    }

    @Test
    public void testDropColumnsValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        result = sourceTable.dropColumns("String");
        // Assert the remaining columns are still correct
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = sourceTable.dropColumns("Int");
        // Assert the remaining columns are still correct
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = sourceTable.dropColumns("Double");
        // Assert the remaining columns are still correct
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
    }

    @Test
    public void testRenameColumnsValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        result = sourceTable.renameColumns("renamed=String");
        assertTrue(result.getDefinition().getColumn("renamed").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = sourceTable.renameColumns("renamed=Int");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("renamed").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = sourceTable.renameColumns("renamed=Double");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("renamed").isDirect());

        final Table refreshingTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);
        refreshingTable.setRefreshing(true);

        result = refreshingTable.renameColumns("renamed=String");
        assertTrue(result.getDefinition().getColumn("renamed").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = refreshingTable.renameColumns("renamed=Int");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("renamed").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        result = refreshingTable.renameColumns("renamed=Double");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("renamed").isDirect());
    }

    @Test
    public void testUpdateValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        result = sourceTable.update("X = Int + 1");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        final Table refreshingTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);
        refreshingTable.setRefreshing(true);

        result = refreshingTable.update("X = Int + 1");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());
    }

    @Test
    public void testUpdateViewValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        result = sourceTable.updateView("X = Int + 1");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        final Table refreshingTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);
        refreshingTable.setRefreshing(true);

        result = refreshingTable.updateView("X = Int + 1");
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());
    }

    @Test
    public void testSelectValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        result = sourceTable.select();
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        final Table refreshingTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);
        refreshingTable.setRefreshing(true);

        result = refreshingTable.select();
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());
    }

    @Test
    public void testUpdateListeners() {
        final QueryTable source = testRefreshingTable(intCol("A", 1, 2, 3));
        assertFalse(source.hasListeners());

        final SimpleListener listener = new SimpleListener(source);
        source.addUpdateListener(listener);
        assertTrue(source.hasListeners());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        listenerTestAddition(updateGraph, source, 4);

        assertEquals(1, listener.count);

        final SimpleListener listener2 = new SimpleListener(source);
        source.addUpdateListener(listener2);
        assertTrue(source.hasListeners());

        listenerTestAddition(updateGraph, source, 5);

        assertEquals(2, listener.count);
        assertEquals(1, listener2.count);

        source.removeUpdateListener(listener);
        listenerTestAddition(updateGraph, source, 6);
        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);

        source.removeUpdateListener(listener2);
        assertFalse(source.hasListeners());
        listenerTestAddition(updateGraph, source, 7);
        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);

        final SimpleShiftObliviousListener listener3 = new SimpleShiftObliviousListener(source);
        source.addUpdateListener(listener3);
        // shouldn't matter
        source.removeUpdateListener(listener2);
        assertTrue(source.hasListeners());

        listenerTestAddition(updateGraph, source, 8);
        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);
        assertEquals(1, listener3.count);

        final SimpleShiftObliviousListener listener4 = new SimpleShiftObliviousListener(source);
        source.removeUpdateListener(listener3);
        source.addUpdateListener(listener4);
        assertTrue(source.hasListeners());

        listenerTestAddition(updateGraph, source, 9);
        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);
        assertEquals(1, listener3.count);
        assertEquals(1, listener4.count);

        listenerTestAddition(updateGraph, source, 10);

        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);
        assertEquals(1, listener3.count);
        assertEquals(2, listener4.count);

        source.removeUpdateListener(listener4);
        assertFalse(source.hasListeners());

        listenerTestAddition(updateGraph, source, 11);
        assertEquals(2, listener.count);
        assertEquals(2, listener2.count);
        assertEquals(1, listener3.count);
        assertEquals(2, listener4.count);
    }

    @Test
    public void testUpdateListeners2() {
        final QueryTable source = testRefreshingTable(intCol("A", 1, 2, 3));
        assertFalse(source.hasListeners());

        final SimpleListener listener = new SimpleListener(source);
        source.addUpdateListener(listener);
        assertTrue(source.hasListeners());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        listenerTestAddition(updateGraph, source, 4);

        assertEquals(1, listener.count);

        source.removeUpdateListener(listener);
        assertFalse(source.hasListeners());
        listenerTestAddition(updateGraph, source, 5);

        assertEquals(1, listener.count);

        final SimpleShiftObliviousListener listener2 = new SimpleShiftObliviousListener(source);
        source.addUpdateListener(listener2);
        assertTrue(source.hasListeners());
        listenerTestAddition(updateGraph, source, 6);
        assertEquals(1, listener.count);
        assertEquals(1, listener2.count);

        source.removeUpdateListener(listener2);
        assertFalse(source.hasListeners());

        listenerTestAddition(updateGraph, source, 8);
        assertEquals(1, listener.count);
        assertEquals(1, listener2.count);
    }

    @Test
    public void testUpdateListenersConcurrency() throws InterruptedException {
        final int tests = 10; // we do this 10 times so that we have some confidence we are actually adding the
                              // listeners
        for (int ii = 0; ii < tests; ++ii) {
            updateListenersConcurrencyStep();
        }
    }

    private void updateListenersConcurrencyStep() throws InterruptedException {
        final QueryTable source = testRefreshingTable(intCol("A", 1, 2, 3));
        assertFalse(source.hasListeners());

        int listenerCount = 10;

        final SimpleListener[] listeners = new SimpleListener[listenerCount];
        final Thread[] threads = new Thread[listenerCount];
        final CountDownLatch latch = new CountDownLatch(listenerCount);
        for (int ii = 0; ii < listenerCount; ++ii) {
            final SimpleListener thisListener = new SimpleListener(source);
            listeners[ii] = thisListener;
            threads[ii] = new Thread(() -> {
                latch.countDown();
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                source.addUpdateListener(thisListener);
            });
        }

        for (int ii = 0; ii < listenerCount; ++ii) {
            threads[ii].start();
        }

        for (int ii = 0; ii < listenerCount; ++ii) {
            threads[ii].join();
        }

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        listenerTestAddition(updateGraph, source, 4);

        for (int ii = 0; ii < listenerCount; ++ii) {
            assertEquals("listeners[" + ii + "]", 1, listeners[ii].count);
        }
    }

    @Test
    public void testUpdateListenersRemoveConcurrency() throws InterruptedException {
        final int tests = 100; // we do this 100 times so that we have some confidence we are actually adding the
                               // listeners
        for (int ii = 0; ii < tests; ++ii) {
            updateListenersRemoveConcurrency();
        }
    }

    private void updateListenersRemoveConcurrency() throws InterruptedException {
        final QueryTable source = testRefreshingTable(intCol("A", 1, 2, 3));
        assertFalse(source.hasListeners());

        int listenerCount = 4;

        final SimpleListener[] listeners = new SimpleListener[listenerCount];
        final Thread[] threads = new Thread[listenerCount];
        final CountDownLatch latch = new CountDownLatch(listenerCount);
        for (int ii = 0; ii < listenerCount; ++ii) {
            final SimpleListener thisListener = new SimpleListener(source);
            listeners[ii] = thisListener;
            threads[ii] = new Thread(() -> {
                latch.countDown();
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                source.addUpdateListener(thisListener);
                assertTrue(source.hasListeners());
                source.removeUpdateListener(thisListener);
            });
        }

        for (int ii = 0; ii < listenerCount; ++ii) {
            threads[ii].start();
        }

        for (int ii = 0; ii < listenerCount; ++ii) {
            threads[ii].join();
        }

        if (source.hasListeners()) {
            System.err.println("source.hasListeners() = true");
            // Which one doesn't matter, we just want to reap the collected refs single-threaded to work around a
            // SimpleReferenceManager bug.
            source.removeUpdateListener(listeners[0]);
        }

        assertFalse(source.hasListeners());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        listenerTestAddition(updateGraph, source, 4);

        for (int ii = 0; ii < listenerCount; ++ii) {
            assertEquals("listeners[" + ii + "]", 0, listeners[ii].count);
        }
    }

    private static void listenerTestAddition(ControlledUpdateGraph updateGraph, QueryTable source, final int rowKey) {
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(source, i(rowKey), intCol("A", rowKey));
            source.notifyListeners(simpleAddUpdate(TstUtils.i(rowKey)));
        });
    }

    private static @NotNull TableUpdateImpl simpleAddUpdate(final RowSet added) {
        final TableUpdateImpl update = new TableUpdateImpl();
        update.added = added;
        update.removed = i();
        update.modified = i();
        update.shifted = RowSetShiftData.EMPTY;
        update.modifiedColumnSet = ModifiedColumnSet.EMPTY;
        return update;
    }

    @Test
    public void testFlattenValidateDefinition() {
        final Map<String, ColumnSource<?>> columnSourceMap = Map.of(
                "String", TableTools.objColSource("c", "e", "g"),
                "Int", colSource(2, 4, 6),
                "Double", colSource(1.0, 2.0, 3.0));

        final TableDefinition partitioningDef = TableDefinition.of(
                ColumnDefinition.ofString("String").withPartitioning(),
                ColumnDefinition.ofInt("Int"),
                ColumnDefinition.ofDouble("Double").withNormal());
        final Table sourceTable = new QueryTable(partitioningDef, i(0, 1, 2).toTracking(), columnSourceMap);

        Table result;

        // This flatten is a no-op since we are static and dense.
        result = sourceTable.flatten();
        assertTrue(result.getDefinition().getColumn("String").isPartitioning());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        // This flatten results in new dense column sources, column defs re-written.
        final Table sparseTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);

        result = sparseTable.flatten();
        assertTrue(result.getDefinition().getColumn("String").isDirect());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());

        // This flatten results in redirected sources, column defs re-written.
        final Table refreshingTable = new QueryTable(partitioningDef, i(0, 2).toTracking(), columnSourceMap);
        refreshingTable.setRefreshing(true);

        result = refreshingTable.flatten();
        assertTrue(result.getDefinition().getColumn("String").isDirect());
        assertTrue(result.getDefinition().getColumn("Int").isDirect());
        assertTrue(result.getDefinition().getColumn("Double").isDirect());
    }

    static void validateUpdates(final Table table) {
        final TableUpdateValidator validator = TableUpdateValidator.make((QueryTable) table);
        final QueryTable validatorTable = validator.getResultTable();
        final TableUpdateListener validatorTableListener =
                // NB: We specify retain=true to ensure the listener is not GC'd. It will be dropped when
                // the enclosing LivenessScope is released.
                new InstrumentedTableUpdateListenerAdapter(validatorTable, true) {
                    @Override
                    public void onUpdate(TableUpdate upstream) {}

                    @Override
                    public void onFailureInternal(Throwable originalException, Entry sourceEntry) {
                        fail(originalException.getMessage());
                    }
                };
        validatorTable.addUpdateListener(validatorTableListener);
    }

    private static class MockUncoalescedTable extends UncoalescedTableImpl<MockUncoalescedTable> {

        private final Supplier<QueryTable> supplier;

        public MockUncoalescedTable(Supplier<QueryTable> supplier) {
            super(supplier.get().getDefinition(), "mock un-coalesced table");
            this.supplier = supplier;
        }

        @Override
        protected Table doCoalesce() {
            final QueryTable table = supplier.get();
            copyAttributes(table, CopyAttributeOperation.Coalesce);
            return table;
        }

        @Override
        protected MockUncoalescedTable copy(final Map<String, Object> attributes) {
            return new MockUncoalescedTable(supplier);
        }
    }

    @Test
    public void testMergedListenerWithFailure() {
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Note: parent1 and parent2 have no parents; they will be satisfied as long as the update graph is satisfied.
        final QueryTable parent1 = (QueryTable) emptyTable(100).updateView("AnInt=1").coalesce();
        parent1.setRefreshing(true);
        final ListenerRecorder listenerRecorder1 = new ListenerRecorder("ONE", parent1, null);
        parent1.addUpdateListener(listenerRecorder1);
        final QueryTable parent2 = (QueryTable) emptyTable(100).updateView("AnInt=2").coalesce();
        parent2.setRefreshing(true);
        final ListenerRecorder listenerRecorder2 = new ListenerRecorder("TWO", parent2, null);
        parent2.addUpdateListener(listenerRecorder2);

        // Result is just a place to record last notification step and satisfy MergedListener's constructor
        final QueryTable result = new QueryTable(
                RowSetFactory.flat(100).toTracking(),
                Map.of("NullString", NullValueColumnSource.getInstance(String.class, null)));
        result.setRefreshing(true);
        assertEquals(updateGraph.clock().currentStep(), result.getLastNotificationStep());
        assertFalse(result.isFailed());

        // Re-usable "fake update" that we'll propagate
        final TableUpdate fakeUpdate = new TableUpdateImpl(RowSetFactory.flat(100), RowSetFactory.flat(100),
                RowSetFactory.empty(), RowSetShiftData.EMPTY, ModifiedColumnSet.EMPTY);

        // Merged listener should properly combine the two upstream notifications
        final AtomicLong processedStep = new AtomicLong();
        final MergedListener mergedListener = new MergedListener(
                List.of(listenerRecorder1, listenerRecorder2), List.of(), "MERGED", result) {
            @Override
            protected void process() {
                processedStep.set(getUpdateGraph().clock().currentStep());
                result.notifyListeners(fakeUpdate.acquire());
            }
        };
        result.addParentReference(mergedListener);
        listenerRecorder1.setMergedListener(mergedListener);
        listenerRecorder2.setMergedListener(mergedListener);

        updateGraph.runWithinUnitTestCycle(() -> parent1.notifyListeners(fakeUpdate.acquire()));
        assertEquals(updateGraph.clock().currentStep(), processedStep.get());
        assertEquals(updateGraph.clock().currentStep(), result.getLastNotificationStep());
        assertFalse(result.isFailed());

        try (final SafeCloseable ignoredCompleter = updateGraph::completeCycleForUnitTests) {
            final long previousStep = updateGraph.clock().currentStep();
            updateGraph.startCycleForUnitTests(false);
            final long currentStep = updateGraph.clock().currentStep();

            // We start out unsatisfied
            assertFalse(listenerRecorder1.satisfied(currentStep));
            assertFalse(listenerRecorder2.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Adding an update notification changes nothing
            parent1.notifyListeners(fakeUpdate.acquire());
            assertFalse(listenerRecorder1.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Adding an error notification changes nothing
            parent2.notifyListenersOnError(new RuntimeException("FAKE ERROR"), null);
            assertFalse(listenerRecorder2.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Since we have notifications enqueued, marking the update graph satisfied changes nothing
            updateGraph.markSourcesRefreshedForUnitTests();
            assertFalse(listenerRecorder1.satisfied(currentStep));
            assertFalse(listenerRecorder2.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Flushing the first parent's table update notification satisfies just its listener recorder
            updateGraph.flushOneNotificationForUnitTests();
            assertTrue(listenerRecorder1.satisfied(currentStep));
            assertFalse(listenerRecorder2.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Flushing the second parent's table update notification satisfies just its listener recorder
            try (final SafeCloseable ignoredErrorExpectation = new ErrorExpectation()) {
                updateGraph.flushOneNotificationForUnitTests();
            }
            assertTrue(listenerRecorder1.satisfied(currentStep));
            assertTrue(listenerRecorder2.satisfied(currentStep));
            assertFalse(mergedListener.satisfied(currentStep));
            assertFalse(result.satisfied(currentStep));

            // Make sure our recorded steps are the expected values: nothing has been delivered to the result yet
            assertEquals(previousStep, processedStep.get());
            assertEquals(previousStep, result.getLastNotificationStep());
            assertFalse(result.isFailed());

            // Flushing the merged listener's notification satisfies everything
            try (final SafeCloseable ignoredErrorExpectation = new ErrorExpectation()) {
                updateGraph.flushOneNotificationForUnitTests();
            }
            assertTrue(listenerRecorder1.satisfied(currentStep));
            assertTrue(listenerRecorder2.satisfied(currentStep));
            assertTrue(mergedListener.satisfied(currentStep));
            assertTrue(result.satisfied(currentStep));

            // Make sure our recorded steps are the expected values: we delivered a failure notification to the result,
            // but the merged listener never processed a table update
            assertEquals(previousStep, processedStep.get());
            assertEquals(currentStep, result.getLastNotificationStep());
            assertTrue(result.isFailed());
        }
    }

    @Test
    public void testMultipleUpdateGraphs() {
        final QueryTable r1, s1, r2, s2;
        final UpdateGraph g1 = new DummyUpdateGraph("one");
        final UpdateGraph g2 = new DummyUpdateGraph("two");

        try (final SafeCloseable ignored = ExecutionContext.getContext().withUpdateGraph(g1).open()) {
            r1 = testRefreshingTable(i().toTracking(), intCol("T"));
            s1 = testTable(i().toTracking(), intCol("T"));
        }
        try (final SafeCloseable ignored = ExecutionContext.getContext().withUpdateGraph(g2).open()) {
            r2 = testRefreshingTable(i().toTracking(), intCol("T"));
            s2 = testTable(i().toTracking(), intCol("T"));
        }

        try {
            g1.sharedLock().computeLocked(() -> g2.sharedLock().computeLocked(() -> merge(r1, r2)));
            fail("Expected conflict");
        } catch (UpdateGraphConflictException expected) {
        }

        try {
            g1.sharedLock().computeLocked(() -> g2.sharedLock().computeLocked(() -> merge(s1, r1, s2, r2)));
            fail("Expected conflict");
        } catch (UpdateGraphConflictException expected) {
        }

        assertEquals(g1, g1.sharedLock().computeLocked(() -> merge(r1, s2).getUpdateGraph()));
        assertEquals(g1, g1.sharedLock().computeLocked(() -> merge(s2, r1).getUpdateGraph()));
        assertEquals(g1, g1.sharedLock().computeLocked(() -> merge(r1, s1, s2).getUpdateGraph()));
        assertEquals(g1, g1.sharedLock().computeLocked(() -> merge(s2, s1, r1).getUpdateGraph()));

        assertEquals(g2, g2.sharedLock().computeLocked(() -> merge(r2, s1).getUpdateGraph()));
        assertEquals(g2, g2.sharedLock().computeLocked(() -> merge(s1, r2).getUpdateGraph()));
        assertEquals(g2, g2.sharedLock().computeLocked(() -> merge(r2, s2, s1).getUpdateGraph()));
        assertEquals(g2, g2.sharedLock().computeLocked(() -> merge(s1, s2, r2).getUpdateGraph()));
    }

    @Test
    public void testColumnSourceCast() {
        // Create a test table with a String column and an array column
        final Table testTable = TableTools.newTable(
                TableTools.stringCol("MyTestStrCol", "A", "B", "C"),
                TableTools.col("MyTestArrCol", new String[] {"A0", "A1"}, new String[] {"B0", "B1"},
                        new String[] {"C0", "C1"}));

        /* Test getting column sources with checked types */

        // Test getColumnSource for MyTestStrCol
        ColumnSource<CharSequence> stringColSource = testTable.getColumnSource("MyTestStrCol", CharSequence.class);
        assertNotNull(stringColSource);
        assertEquals(String.class, stringColSource.getType()); // actual type is still String

        // Test getColumnSource for MyTestStrCol with wrong type and verify exception message
        ClassCastException colTypeException = Assert.assertThrows(ClassCastException.class, () -> {
            ColumnSource<Integer> intColSource = testTable.getColumnSource("MyTestStrCol", Integer.class);
        });
        assertEquals("Cannot convert ColumnSource[MyTestStrCol] of type java.lang.String to type java.lang.Integer",
                colTypeException.getMessage());

        // Test getColumnSource for MyTestArrCol
        ColumnSource<CharSequence[]> arrColSource =
                testTable.getColumnSource("MyTestArrCol", CharSequence[].class, CharSequence.class);
        assertNotNull(arrColSource);
        assertEquals(String[].class, arrColSource.getType());
        assertEquals(String.class, arrColSource.getComponentType());

        // Test getColumnSource for MyTestArrCol with a wrong component type and verify exception message
        ClassCastException wrongComponentException = Assert.assertThrows(ClassCastException.class, () -> {
            ColumnSource<CharSequence[]> wrongComponentTypeSource =
                    testTable.getColumnSource("MyTestArrCol", CharSequence[].class, Integer.class);
        });
        assertEquals(
                "Cannot convert ColumnSource[MyTestArrCol] componentType of type java.lang.String to java.lang.Integer (for [Ljava.lang.String; / [Ljava.lang.CharSequence;)",
                wrongComponentException.getMessage());

        /* Verify exception messages of underlying ColumnSource.cast method, with and without column name specified */

        ColumnSource<?> rawStrColSource = testTable.getColumnSource("MyTestStrCol");
        // cast() without component type, with column name specified
        ClassCastException castExceptionNoCompWithColName = Assert.assertThrows(ClassCastException.class, () -> {
            rawStrColSource.cast(Boolean.class, "MyTestStrCol");
        });
        assertEquals("Cannot convert ColumnSource[MyTestStrCol] of type java.lang.String to type java.lang.Boolean",
                castExceptionNoCompWithColName.getMessage());

        // cast() without component type and no column name specified
        ClassCastException castExceptionNoCompNoColName = Assert.assertThrows(ClassCastException.class, () -> {
            rawStrColSource.cast(Boolean.class);
        });
        assertEquals("Cannot convert ColumnSource of type java.lang.String to type java.lang.Boolean",
                castExceptionNoCompNoColName.getMessage());

        ColumnSource<Object> rawArrColSource = testTable.getColumnSource("MyTestArrCol");
        // cast() with component type and column name specified
        ClassCastException castExceptionWithCompAndColName = Assert.assertThrows(ClassCastException.class, () -> {
            rawArrColSource.cast(Object[].class, Integer.class, "MyTestArrCol");
        });
        assertEquals(
                "Cannot convert ColumnSource[MyTestArrCol] componentType of type java.lang.String to java.lang.Integer (for [Ljava.lang.String; / [Ljava.lang.Object;)",
                castExceptionWithCompAndColName.getMessage());

        // cast() with component type and no column name specified
        ClassCastException castExceptionWithCompNoColName = Assert.assertThrows(ClassCastException.class, () -> {
            rawArrColSource.cast(Object[].class, Integer.class);
        });
        assertEquals(
                "Cannot convert ColumnSource componentType of type java.lang.String to java.lang.Integer (for [Ljava.lang.String; / [Ljava.lang.Object;)",
                castExceptionWithCompNoColName.getMessage());
    }

    private static final class DummyUpdateGraph implements UpdateGraph {

        private final String name;
        private final UpdateGraphLock lock;

        private final ThreadLocal<Boolean> serialTableOperationsSafe = ThreadLocal.withInitial(() -> false);

        private DummyUpdateGraph(@NotNull final String name) {
            this.name = name;
            lock = UpdateGraphLock.create(this, true);
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public LogOutput append(LogOutput logOutput) {
            return logOutput.append(getClass().getName());
        }

        @Override
        public boolean satisfied(long step) {
            throw new UnsupportedOperationException();
        }

        @Override
        public UpdateGraph getUpdateGraph() {
            return this;
        }

        @Override
        public void addNotification(@NotNull Notification notification) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addNotifications(@NotNull Collection<? extends Notification> notifications) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean maybeAddNotification(@NotNull Notification notification, long deliveryStep) {
            throw new UnsupportedOperationException();
        }

        @Override
        public AwareFunctionalLock sharedLock() {
            return lock.sharedLock();
        }

        @Override
        public AwareFunctionalLock exclusiveLock() {
            return lock.exclusiveLock();
        }

        @Override
        public LogicalClock clock() {
            return () -> 1;
        }

        @Override
        public long cycleStartNanoTime() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant cycleStartTime() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int parallelismFactor() {
            return 1;
        }

        @Override
        public LogEntry logDependencies() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean currentThreadProcessesUpdates() {
            return false;
        }

        @Override
        public boolean serialTableOperationsSafe() {
            return serialTableOperationsSafe.get();
        }

        @Override
        public boolean setSerialTableOperationsSafe(final boolean newValue) {
            final boolean oldValue = serialTableOperationsSafe.get();
            serialTableOperationsSafe.set(newValue);
            return oldValue;
        }

        @Override
        public boolean supportsRefreshing() {
            return true;
        }

        @Override
        public void addSource(@NotNull Runnable updateSource) {}

        @Override
        public void removeSource(@NotNull Runnable updateSource) {}

        @Override
        public void requestRefresh() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void stop() {}
    }
}
