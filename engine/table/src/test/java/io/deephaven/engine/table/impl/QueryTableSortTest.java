//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.ColumnName;
import io.deephaven.api.SortColumn;
import io.deephaven.api.SortSpec;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.base.FileUtils;
import io.deephaven.base.verify.Assert;
import io.deephaven.csv.util.MutableObject;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderRandom;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.rowset.TrackingWritableRowSet;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.SharedContext;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.impl.indexer.DataIndexer;
import io.deephaven.engine.table.impl.sources.ConvertibleTimeSource;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.generator.*;
import io.deephaven.parquet.table.ParquetInstructions;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.parquet.table.ParquetTools;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.table.impl.select.IncrementalReleaseFilter;
import io.deephaven.engine.table.impl.util.*;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.mutable.MutableInt;
import it.unimi.dsi.fastutil.ints.IntList;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigInteger;
import java.nio.file.Files;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.LongBinaryOperator;
import java.util.function.LongUnaryOperator;
import java.util.stream.IntStream;

import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import static io.deephaven.engine.util.TableTools.*;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.util.QueryConstants.*;
import static org.junit.Assert.*;

@Category(OutOfBandTest.class)
public class QueryTableSortTest extends QueryTableTestBase {

    private static final float DELTA = 0.000001f;

    @Test
    public void testSortStatic() {
        Table source;
        Table result;

        // Single column sort

        // Double sort with nulls
        source = newTable(col("Unsorted", 3.0, null, 2.0), col("DataToSort", "c", "a", "b"));
        show(source.sort("Unsorted"));
        result = source.sort("Unsorted");
        assertArrayEquals(new double[] {NULL_DOUBLE, 2.0, 3.0}, ColumnVectors.ofDouble(result, "Unsorted").toArray(),
                DELTA);
        show(result.sortDescending("Unsorted"));
        result = result.sortDescending("Unsorted");
        assertArrayEquals(new double[] {3.0, 2.0, NULL_DOUBLE}, ColumnVectors.ofDouble(result, "Unsorted").toArray(),
                DELTA);

        // Double sort with NaNs
        source = newTable(col("Unsorted", 4.0, 3.0, 1.1, Double.NaN, 2.0, 1.0, 5.0),
                col("DataToSort", "e", "d", "b", "g", "c", "a", "f"));
        result = source.sort("Unsorted");
        show(result);
        assertArrayEquals(new double[] {1.0, 1.1, 2.0, 3.0, 4.0, 5.0, Double.NaN},
                ColumnVectors.ofDouble(result, "Unsorted").toArray(), DELTA);
        assertArrayEquals(new String[] {"a", "b", "c", "d", "e", "f", "g"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Double sort with NaNs and nulls
        source = newTable(col("Unsorted", 4.0, 3.0, 1.1, Double.NaN, 2.0, NULL_DOUBLE, 5.0),
                col("DataToSort", "e", "d", "b", "g", "c", "a", "f"));
        result = source.sort("Unsorted");
        show(result);
        assertArrayEquals(new double[] {NULL_DOUBLE, 1.1, 2.0, 3.0, 4.0, 5.0, Double.NaN},
                ColumnVectors.ofDouble(result, "Unsorted").toArray(), DELTA);
        assertArrayEquals(new String[] {"a", "b", "c", "d", "e", "f", "g"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Float sort with NaNs
        source = newTable(col("Unsorted", 4.1f, 3.1f, 1.2f, Float.NaN, 2.1f, 1.1f, 5.1f),
                col("DataToSort", "e", "d", "b", "g", "c", "a", "f"));
        result = source.sort("Unsorted");
        System.out.println("source");
        show(source);
        System.out.println("result");
        show(result);
        assertArrayEquals(new float[] {1.1f, 1.2f, 2.1f, 3.1f, 4.1f, 5.1f, Float.NaN},
                ColumnVectors.ofFloat(result, "Unsorted").toArray(), DELTA);
        assertArrayEquals(new String[] {"a", "b", "c", "d", "e", "f", "g"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Float sort with nulls
        source = newTable(col("Unsorted", 3.0f, null, 2.0f), col("DataToSort", "c", "a", "b"));
        show(source.sort("Unsorted"));
        result = source.sort("Unsorted");
        assertArrayEquals(new float[] {NULL_FLOAT, 2.0f, 3.0f}, ColumnVectors.ofFloat(result, "Unsorted").toArray(),
                DELTA);
        show(result.sortDescending("Unsorted"));
        result = result.sortDescending("Unsorted");
        assertArrayEquals(new float[] {3.0f, 2.0f, NULL_FLOAT}, ColumnVectors.ofFloat(result, "Unsorted").toArray(),
                DELTA);

        // Float sort with NaNs and nulls
        source = newTable(col("Unsorted", 4.0f, 3.0f, 1.1f, Float.NaN, 2.0f, NULL_FLOAT, 5.0f),
                col("DataToSort", "e", "d", "b", "g", "c", "a", "f"));
        result = source.sort("Unsorted");
        show(result);
        assertArrayEquals(new float[] {NULL_FLOAT, 1.1f, 2.0f, 3.0f, 4.0f, 5.0f, Float.NaN},
                ColumnVectors.ofFloat(result, "Unsorted").toArray(), DELTA);
        assertArrayEquals(new String[] {"a", "b", "c", "d", "e", "f", "g"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        result = result.sortDescending("Unsorted");
        show(result);
        assertArrayEquals(new float[] {Float.NaN, 5.0f, 4.0f, 3.0f, 2.0f, 1.1f, NULL_FLOAT},
                ColumnVectors.ofFloat(result, "Unsorted").toArray(), DELTA);
        assertArrayEquals(new String[] {"g", "f", "e", "d", "c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Int sort
        result = newTable(col("Unsorted", 3, 1, 2), col("DataToSort", "c", "a", "b")).sort("DataToSort");
        assertArrayEquals(new int[] {1, 2, 3}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        result = newTable(col("Unsorted", 3, 1, 2), col("DataToSort", "c", "a", "b")).sortDescending("DataToSort");
        assertArrayEquals(new int[] {3, 2, 1}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Int sort with nulls
        result = newTable(col("Unsorted", 3, NULL_INT, 2), col("DataToSort", "c", "a", "b")).sort("DataToSort");
        assertArrayEquals(new int[] {NULL_INT, 2, 3}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        result = newTable(col("Unsorted", 3, NULL_INT, 2), col("DataToSort", "c", "a", "b"))
                .sortDescending("DataToSort");
        assertArrayEquals(new int[] {3, 2, NULL_INT}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Char sort
        result = newTable(col("Unsorted", '3', '1', '2'), col("DataToSort", "c", "a", "b")).sort("Unsorted");
        assertArrayEquals(new char[] {'1', '2', '3'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        result = newTable(col("Unsorted", '3', '1', '2'), col("DataToSort", "c", "a", "b")).sortDescending("Unsorted");
        assertArrayEquals(new char[] {'3', '2', '1'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Char sort with nulls
        result = newTable(col("Unsorted", '3', NULL_CHAR, '2'), col("DataToSort", "c", "a", "b")).sort("Unsorted");
        assertArrayEquals(new char[] {NULL_CHAR, '2', '3'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        result = newTable(col("Unsorted", '3', NULL_CHAR, '2'), col("DataToSort", "c", "a", "b"))
                .sortDescending("Unsorted");
        assertArrayEquals(new char[] {'3', '2', NULL_CHAR}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Indexed string sorts
        final ColumnHolder<?> c1 = colIndexed("Unsorted", 3, 1, 2);
        source = newTable(c1, col("DataToSort", "c", "a", "b"));
        result = source.sort("DataToSort");
        assertArrayEquals(new int[] {1, 2, 3}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        final ColumnHolder<?> c11 = colIndexed("Unsorted", 3, 1, 2);
        result = newTable(c11, col("DataToSort", "c", "a", "b")).sortDescending("DataToSort");
        assertArrayEquals(new int[] {3, 2, 1}, ColumnVectors.ofInt(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Indexed char sorts
        final ColumnHolder<?> c2 = colIndexed("Unsorted", '3', '1', '2');
        result = newTable(c2, col("DataToSort", "c", "a", "b")).sort("Unsorted");
        assertArrayEquals(new char[] {'1', '2', '3'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        final ColumnHolder<?> c22 = colIndexed("Unsorted", '3', '1', '2');
        result = newTable(c22, col("DataToSort", "c", "a", "b")).sortDescending("Unsorted");
        assertArrayEquals(new char[] {'3', '2', '1'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());

        // Multicolumn sort, int then char
        source = newTable(col("C1", 2, 4, 2, 4), col("C2", '1', '1', '2', '2'), col("Witness", "a", "b", "c", "d"));
        System.out.println("Input:");
        showWithRowSet(source);
        result = source.sort("C1", "C2");
        System.out.println("Result:");
        showWithRowSet(result);
        assertArrayEquals(new int[] {2, 2, 4, 4}, ColumnVectors.ofInt(result, "C1").toArray());
        assertArrayEquals(new char[] {'1', '2', '1', '2'}, ColumnVectors.ofChar(result, "C2").toArray());
        assertArrayEquals(new String[] {"a", "c", "b", "d"},
                ColumnVectors.ofObject(result, "Witness", String.class).toArray());

        // Multicolumn sort, char then int
        result = newTable(col("C1", 2, 4, 2, 4), col("C2", '2', '2', '1', '1'), col("Witness", "a", "b", "c", "d"))
                .sort("C2",
                        "C1");
        assertArrayEquals(new int[] {2, 4, 2, 4}, ColumnVectors.ofInt(result, "C1").toArray());
        assertArrayEquals(new char[] {'1', '1', '2', '2'}, ColumnVectors.ofChar(result, "C2").toArray());
        assertArrayEquals(new String[] {"c", "d", "a", "b"},
                ColumnVectors.ofObject(result, "Witness", String.class).toArray());

        // Multicolumn descending sort, int then char
        result = newTable(col("C1", 2, 4, 2, 4), col("C2", '1', '1', '2', '2'), col("Witness", "a", "b", "c", "d"))
                .sortDescending("C1", "C2");
        assertArrayEquals(new int[] {4, 4, 2, 2}, ColumnVectors.ofInt(result, "C1").toArray());
        assertArrayEquals(new char[] {'2', '1', '2', '1'}, ColumnVectors.ofChar(result, "C2").toArray());
        assertArrayEquals(new String[] {"d", "b", "c", "a"},
                ColumnVectors.ofObject(result, "Witness", String.class).toArray());

        // Multicolumn descending sort, char then int
        result = newTable(col("C1", 2, 4, 2, 4), col("C2", '2', '2', '1', '1'), col("Witness", "a", "b", "c", "d"))
                .sortDescending("C2", "C1");
        assertArrayEquals(new int[] {4, 2, 4, 2}, ColumnVectors.ofInt(result, "C1").toArray());
        assertArrayEquals(new char[] {'2', '2', '1', '1'}, ColumnVectors.ofChar(result, "C2").toArray());
        assertArrayEquals(new String[] {"b", "a", "d", "c"},
                ColumnVectors.ofObject(result, "Witness", String.class).toArray());

        // Indexed char sorts with nulls
        final ColumnHolder<?> c3 = colIndexed("Unsorted", '3', '1', '2', null);
        result = newTable(c3, col("DataToSort", "c", "a", "b", "d")).sort("Unsorted");
        show(result);
        assertArrayEquals(new char[] {NULL_CHAR, '1', '2', '3'}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"d", "a", "b", "c"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
        final ColumnHolder<?> c4 = colIndexed("Unsorted", '3', '1', null, '2');
        result = newTable(c4, col("DataToSort", "c", "a", "d", "b")).sortDescending("Unsorted");
        assertArrayEquals(new char[] {'3', '2', '1', NULL_CHAR}, ColumnVectors.ofChar(result, "Unsorted").toArray());
        assertArrayEquals(new String[] {"c", "b", "a", "d"},
                ColumnVectors.ofObject(result, "DataToSort", String.class).toArray());
    }

    @Test
    public void testSortRefreshing() {
        final QueryTable table = testRefreshingTable(i(10, 20, 30).toTracking(),
                col("A", 3, 1, 2), col("B", "c", "a", "b"));

        final QueryTable sorted = (QueryTable) table.sort("A");
        show(sorted);
        assertTableEquals(testTable(col("A", 1, 2, 3), col("B", "a", "b", "c")), sorted);
        assertTrue(SortedColumnsAttribute.isSortedBy(sorted, "A", SortingOrder.Ascending));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(20), col("A", 1), col("B", "A"));
            table.notifyListeners(i(), i(), i(20));
        });
        show(sorted);

        assertTableEquals(testTable(col("A", 1, 2, 3), col("B", "A", "b", "c")), sorted);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(20), col("A", 1), col("B", "A2"));
            addToTable(table, i(25), col("A", 1), col("B", "A2'"));
            table.notifyListeners(i(25), i(), i(20));
        });
        show(sorted);

        assertTableEquals(testTable(col("A", 1, 1, 2, 3), col("B", "A2", "A2'", "b", "c")), sorted);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(table, i(20, 25), col("A", 1, 3), col("B", "A3", "C2"));
            table.notifyListeners(i(), i(), i(20, 25));
        });
        show(sorted);

        assertTableEquals(testRefreshingTable(col("A", 1, 2, 3, 3), col("B", "A3", "b", "c", "C2")), sorted);

        final Table sortedTwice = sorted.sort("A");
        assertSame(sorted, sortedTwice);

        final Table backwards = sorted.sortDescending("A");
        assertNotSame(sorted, backwards);

        final Table sortBA = sorted.sortDescending("B", "A");
        assertNotSame(sorted, sortBA);

        final Table sortB = sortBA.sortDescending("B");
        assertSame(sortB, sortBA);

        final Table sortA = sortBA.sort("A");
        assertNotSame(sortA, sortBA);

        assertTableEquals(sorted, sortA);
    }

    @Test
    public void testGroupedSortRefreshing() {
        final Table table = testRefreshingTable(RowSetFactory.flat(9).toTracking(),
                colIndexed("A", "Apple", "Apple", "Apple", "Banana", "Banana", "Banana", "Canteloupe", "Canteloupe",
                        "Canteloupe"),
                col("Secondary", "C", "A", "B", "C", "A", "B", "C", "A", "B")).update("Sentinel=i");

        final QueryTable sorted = (QueryTable) table.dropColumns("Secondary").sortDescending("A");
        show(sorted);
        assertTableEquals(newTable(col("A", "Canteloupe", "Canteloupe", "Canteloupe", "Banana", "Banana", "Banana",
                "Apple", "Apple", "Apple"), col("Sentinel", 6, 7, 8, 3, 4, 5, 0, 1, 2)), sorted);

        final QueryTable sorted2 = (QueryTable) table.sort(List.of(
                SortColumn.desc(ColumnName.of("A")),
                SortColumn.asc(ColumnName.of("Secondary"))));
        show(sorted2);
        assertTableEquals(newTable(
                col("A", "Canteloupe", "Canteloupe", "Canteloupe", "Banana", "Banana", "Banana", "Apple", "Apple",
                        "Apple"),
                col("Secondary", "A", "B", "C", "A", "B", "C", "A", "B", "C"),
                col("Sentinel", 7, 8, 6, 4, 5, 3, 1, 2, 0)), sorted2);

        // Add a new index covering both columns.
        DataIndexer.getOrCreateDataIndex(table, "A", "Secondary");

        final QueryTable sorted3 = (QueryTable) table.sort(List.of(
                SortColumn.desc(ColumnName.of("A")),
                SortColumn.asc(ColumnName.of("Secondary"))));
        show(sorted3);
        assertTableEquals(newTable(
                col("A", "Canteloupe", "Canteloupe", "Canteloupe", "Banana", "Banana", "Banana", "Apple", "Apple",
                        "Apple"),
                col("Secondary", "A", "B", "C", "A", "B", "C", "A", "B", "C"),
                col("Sentinel", 7, 8, 6, 4, 5, 3, 1, 2, 0)), sorted3);
    }

    @Test
    public void testIndexedSortHistorical() {
        testIndexedSortHistorical(10000);
        testIndexedSortHistorical(1000000);
    }

    private void testIndexedSortHistorical(int size) {
        final String[] choices = new String[] {"Hornigold", "Jennings", "Vane", "Bellamy"};
        final String[] letters = new String[] {"D", "C", "A", "B"};

        assertEquals(0, size % choices.length);
        assertEquals(0, size % letters.length);

        final String[] values = new String[size];
        final String[] letterValues = new String[size];
        for (int ii = 0; ii < values.length; ++ii) {
            values[ii] = choices[ii % choices.length];
            letterValues[ii] = letters[ii % letters.length];
        }

        // Single column index on "Captain"
        Table indexed = testTable(RowSetFactory.flat(values.length).toTracking(),
                colIndexed("Captain", values),
                col("Secondary", values)).update("Sentinel=i");
        Table nogroups = testTable(RowSetFactory.flat(values.length).toTracking(),
                col("Captain", values),
                col("Secondary", values)).update("Sentinel=i");

        Table sortedIndexed = indexed.sortDescending("Captain");
        Table sortedNoGroups = nogroups.sortDescending("Captain");
        show(sortedIndexed);
        assertTableEquals(sortedNoGroups, sortedIndexed);

        // Single column indexes on both "Captain" and "Secondary"
        indexed = testTable(RowSetFactory.flat(values.length).toTracking(),
                colIndexed("Captain", values),
                colIndexed("Secondary", values)).update("Sentinel=i");
        nogroups = testTable(RowSetFactory.flat(values.length).toTracking(),
                col("Captain", values),
                col("Secondary", values)).update("Sentinel=i");

        sortedIndexed = indexed.sortDescending("Captain", "Secondary");
        sortedNoGroups = nogroups.sortDescending("Captain", "Secondary");
        show(sortedIndexed);
        assertTableEquals(sortedNoGroups, sortedIndexed);

        sortedIndexed = indexed.sortDescending("Secondary", "Captain");
        sortedNoGroups = nogroups.sortDescending("Secondary", "Captain");
        show(sortedIndexed);
        assertTableEquals(sortedNoGroups, sortedIndexed);

        // Multi-column indexes on "Captain" and "Secondary"
        indexed = testTable(RowSetFactory.flat(values.length).toTracking(),
                col("Captain", values),
                col("Secondary", values)).update("Sentinel=i");
        DataIndexer.getOrCreateDataIndex(indexed, "Captain", "Secondary");
        nogroups = testTable(RowSetFactory.flat(values.length).toTracking(),
                col("Captain", values),
                col("Secondary", values)).update("Sentinel=i");

        sortedIndexed = indexed.sortDescending("Captain", "Secondary");
        sortedNoGroups = nogroups.sortDescending("Captain", "Secondary");
        show(sortedIndexed);
        assertTableEquals(sortedNoGroups, sortedIndexed);
    }

    @Test
    public void testComparatorSortOfReinterpretedColumns() {
        // a comparator orders an Instant, Boolean or ZonedDateTime column's own values, though natural order sorts
        // such a column as a primitive
        final Instant first = Instant.ofEpochSecond(1);
        final Instant second = Instant.ofEpochSecond(2);
        final Instant third = Instant.ofEpochSecond(3);
        final ZoneId zone = ZoneId.of("America/New_York");
        final Table table = withZonedCopy(newTable(intCol("Id", 0, 1, 2, 3),
                instantCol("T", third, null, first, second),
                col("B", true, null, false, true)), zone);
        final Comparator<Comparable<Object>> reverseNullsLast = Comparator.nullsLast(Comparator.reverseOrder());
        for (final String column : new String[] {"T", "B", "Z"}) {
            final Table sorted = ((QueryTable) table).sort(ComparatorSortColumn.asc(column, reverseNullsLast, true));
            assertArrayEquals(column, new int[] {0, 3, 2, 1}, ColumnVectors.ofInt(sorted, "Id").toArray());
        }

        // descending natural order also puts nulls last, so the two sorts agree as rows are added
        final QueryTable source = testRefreshingTable(i(2, 4, 6).toTracking(),
                intCol("Id", 0, 1, 2), instantCol("T", third, null, first));
        final Table comparatorSorted = source.sort(ComparatorSortColumn.asc("T", reverseNullsLast, true));
        final Table descending = source.sortDescending("T");
        assertTableEquals(descending, comparatorSorted);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(source, i(3, 8), intCol("Id", 3, 4), instantCol("T", second, null));
            source.notifyListeners(i(3, 8), i(), i());
        });
        assertTableEquals(descending, comparatorSorted);
    }

    @Test
    public void testIndexedComparatorSortOfReinterpretedColumns() {
        // a data index on the column, alone or leading a multi-column sort, keeps the comparator's own values
        final Comparator<Comparable<Object>> reverseNullsLast = Comparator.nullsLast(Comparator.reverseOrder());
        for (final String column : new String[] {"T", "B", "Z"}) {
            final Table fullIndexed = comparatorIndexTable();
            DataIndexer.getOrCreateDataIndex(fullIndexed, column);
            assertTableEquals(column + " with a full index", fullIndexed.sortDescending(column),
                    ((QueryTable) fullIndexed).sort(ComparatorSortColumn.asc(column, reverseNullsLast, true)));

            final Table leadingIndexed = comparatorIndexTable();
            DataIndexer.getOrCreateDataIndex(leadingIndexed, column);
            assertTableEquals(column + " with a leading-column index",
                    leadingIndexed.sort(List.of(SortColumn.desc(ColumnName.of(column)),
                            SortColumn.desc(ColumnName.of("Id")))),
                    ((QueryTable) leadingIndexed).sort(ComparatorSortColumn.asc(column, reverseNullsLast, true),
                            SortColumn.desc(ColumnName.of("Id"))));
        }
    }

    /**
     * Instant, Boolean and ZonedDateTime columns with repeated values and nulls, so data index groups hold several
     * rows.
     */
    private static Table comparatorIndexTable() {
        final Instant first = Instant.ofEpochSecond(1);
        final Instant second = Instant.ofEpochSecond(2);
        return withZonedCopy(newTable(intCol("Id", 0, 1, 2, 3, 4, 5, 6, 7),
                instantCol("T", second, null, first, second, null, first, second, first),
                col("B", true, null, false, true, null, false, true, false)), ZoneId.of("America/New_York"));
    }

    /**
     * The table with a column Z holding its Instant column T at the given zone, from a zoned time source, which natural
     * order sorts as a long.
     */
    private static Table withZonedCopy(final Table table, final ZoneId zone) {
        final Map<String, ColumnSource<?>> columns = new LinkedHashMap<>(table.getColumnSourceMap());
        final ColumnSource<ZonedDateTime> zoned =
                ((ConvertibleTimeSource) table.getColumnSource("T")).toZonedDateTime(zone);
        assertTrue(zoned instanceof ConvertibleTimeSource.Zoned);
        columns.put("Z", zoned);
        return new QueryTable(RowSetFactory.flat(table.size()).toTracking(), columns);
    }

    @Test
    public void testSortColumnLimit() {
        // the widest method of the generated multi-column kernel takes one parameter per sort column
        checkSortColumnLimit(false, 250);
        // a comparator column adds the comparator context to the comparison methods, and an Object column's galloping
        // insertion continues its search with two more parameters
        checkSortColumnLimit(true, 248);
    }

    private static void checkSortColumnLimit(final boolean withComparator, final int maximumColumns) {
        final QueryTable atLimit = sortColumnLimitTable(maximumColumns, withComparator);
        final Table sorted = atLimit.sort(sortColumnLimitSpecs(maximumColumns, withComparator));
        assertArrayEquals(new int[] {0, 0, 1, 1, 1}, ColumnVectors.ofInt(sorted, "C0").toArray());
        assertArrayEquals(new int[] {1, 3, 0, 2, 4},
                ColumnVectors.ofInt(sorted, "C" + (maximumColumns - 1)).toArray());

        final QueryTable overLimit = sortColumnLimitTable(maximumColumns + 1, withComparator);
        final UnsupportedOperationException tooMany = assertThrows(UnsupportedOperationException.class,
                () -> overLimit.sort(sortColumnLimitSpecs(maximumColumns + 1, withComparator)));
        assertEquals("Cannot sort by " + (maximumColumns + 1) + " columns; at most " + maximumColumns
                + " sort columns are supported", tooMany.getMessage());
    }

    /**
     * A table of int columns C0..C(numColumns-1) where C0 alternates, the last column descends, and the rest are zero,
     * so a sort by every column orders C0 first and breaks its ties by the last column. With a comparator, C1 is a
     * String column of equal values for the comparator to order.
     */
    private static QueryTable sortColumnLimitTable(final int numColumns, final boolean withComparator) {
        final ColumnHolder<?>[] holders = new ColumnHolder[numColumns];
        for (int ci = 0; ci < numColumns; ++ci) {
            if (ci == 0) {
                holders[ci] = intCol("C" + ci, 1, 0, 1, 0, 1);
            } else if (ci == numColumns - 1) {
                holders[ci] = intCol("C" + ci, 4, 3, 2, 1, 0);
            } else if (ci == 1 && withComparator) {
                holders[ci] = stringCol("C" + ci, "a", "a", "a", "a", "a");
            } else {
                holders[ci] = intCol("C" + ci, 0, 0, 0, 0, 0);
            }
        }
        return (QueryTable) TableTools.newTable(holders);
    }

    private static SortSpec[] sortColumnLimitSpecs(final int numColumns, final boolean withComparator) {
        final SortSpec[] specs = new SortSpec[numColumns];
        for (int ci = 0; ci < numColumns; ++ci) {
            specs[ci] = SortColumn.asc(ColumnName.of("C" + ci));
        }
        if (withComparator) {
            specs[1] = ComparatorSortColumn.asc("C1", Comparator.naturalOrder());
        }
        return specs;
    }

    @Test
    public void testSortBool() {
        final QueryTable table = testRefreshingTable(i(10, 20, 30, 40, 50).toTracking(),
                col("boolCol", false, true, null, true, false));

        final QueryTable sorted = (QueryTable) table.sort("boolCol");
        show(sorted);
        assertTableEquals(sorted, testRefreshingTable(col("boolCol", null, false, false, true, true)));
        final QueryTable descending = (QueryTable) table.sort(List.of(SortColumn.desc(ColumnName.of("boolCol"))));
        show(descending);
        assertTableEquals(descending, testRefreshingTable(col("boolCol", true, true, false, false, null)));
    }

    /**
     * The reverse lookup must never hold {@link RowSequence#NULL_ROW_KEY}: a slot the listener vacates during spreading
     * is recorded as a NULL_ROW_KEY mapping, sorted by slot among the kept mappings, and only the kept ones belong in
     * the reverse lookup. Interleaving many new rows into a dense sorted run forces spreading and its gap evictions.
     */
    @Test
    public void testReverseLookupNeverHoldsNullRowKey() {
        final int initial = 2000;
        final QueryTable table = testRefreshingTable(RowSetFactory.flat(initial).toTracking(),
                intCol("A", IntStream.range(0, initial).map(ii -> ii * 100).toArray()));
        final QueryTable sorted = (QueryTable) table.sort("A");
        final LongUnaryOperator reverse = SortOperation.getReverseLookup(table, sorted);
        final RowRedirection forward = SortOperation.getRowRedirection(sorted);
        assertNotNull(forward);
        checkReverseLookup(table, sorted, forward, reverse);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final Random random = new Random(20261002);
        long nextKey = initial;
        for (int cycle = 0; cycle < 10; ++cycle) {
            final int count = 300;
            final long[] keys = new long[count];
            final int[] values = new int[count];
            for (int ii = 0; ii < count; ++ii) {
                keys[ii] = nextKey++;
                // between existing values, and past both ends, so that every cycle spreads somewhere
                values[ii] = random.nextInt((initial + 20) * 100) - 1000;
            }
            final RowSet removed = table.getRowSet().subSetForPositions(
                    RowSetFactory.fromKeys(IntStream.range(0, 100).mapToLong(ii -> 7L * ii).toArray()));
            updateGraph.runWithinUnitTestCycle(() -> {
                removeRows(table, removed);
                addToTable(table, RowSetFactory.fromKeys(keys), intCol("A", values));
                table.notifyListeners(RowSetFactory.fromKeys(keys), removed, i());
            });
            checkReverseLookup(table, sorted, forward, reverse);
        }
    }

    /**
     * A refreshing sort laid out with the largest run size holds every row, and stays sorted as rows are added past
     * both ends.
     */
    @Test
    public void testInitialLayoutLargestRunSize() {
        final int savedRunSize = SortOperation.INITIAL_LAYOUT_RUN_SIZE;
        try {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = Integer.MAX_VALUE;
            checkSortAddingAtBothEnds(100);
        } finally {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = savedRunSize;
        }
    }

    /**
     * A refreshing sort whose initial layout spans more keys than lie below the rebalance midpoint starts one stride
     * above key 0, and accepts rows that sort before all of its rows.
     */
    @Test
    public void testInitialLayoutWiderThanMidpoint() {
        final int savedRunSize = SortOperation.INITIAL_LAYOUT_RUN_SIZE;
        final int savedStride = SortOperation.INITIAL_LAYOUT_STRIDE;
        try {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = 1;
            SortOperation.INITIAL_LAYOUT_STRIDE = 1 << 30;
            final int initial = 1000;
            // 1000 runs every 2^30 keys span about 2^40 keys, more than twice the midpoint.
            assertTrue(999L * SortOperation.INITIAL_LAYOUT_STRIDE > 2 * SortListener.REBALANCE_MIDPOINT);
            final QueryTable sorted = checkSortAddingAtBothEnds(initial);
            assertTrue(sorted.getRowSet().firstRowKey() > 0);
        } finally {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = savedRunSize;
            SortOperation.INITIAL_LAYOUT_STRIDE = savedStride;
        }
    }

    /**
     * Sort a refreshing table of {@code initial} rows, then add rows that sort before and after all of them, checking
     * the sorted result and its reverse lookup after each step.
     */
    private static QueryTable checkSortAddingAtBothEnds(final int initial) {
        final QueryTable table = testRefreshingTable(RowSetFactory.flat(initial).toTracking(),
                intCol("A", IntStream.range(0, initial).map(ii -> ii * 10).toArray()));
        final QueryTable sorted = (QueryTable) table.sort("A");
        final LongUnaryOperator reverse = SortOperation.getReverseLookup(table, sorted);
        final RowRedirection forward = SortOperation.getRowRedirection(sorted);
        assertNotNull(forward);
        checkReverseLookup(table, sorted, forward, reverse);
        assertTableEquals(table.snapshot().sort("A"), sorted);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int cycle = 0; cycle < 3; ++cycle) {
            final long firstKey = initial + 2L * cycle;
            final int low = -10 * (cycle + 1);
            final int high = initial * 10 + cycle;
            updateGraph.runWithinUnitTestCycle(() -> {
                final RowSet added = RowSetFactory.fromRange(firstKey, firstKey + 1);
                addToTable(table, added, intCol("A", low, high));
                table.notifyListeners(added, i(), i());
            });
            checkReverseLookup(table, sorted, forward, reverse);
            assertTableEquals(table.snapshot().sort("A"), sorted);
        }
        return sorted;
    }

    /**
     * The initial layout with sub-runs of 112 rows every 128 keys ({@link SortOperation#INITIAL_LAYOUT_SUB_RUN_SIZE}
     * and {@link SortOperation#INITIAL_LAYOUT_SUB_RUN_STRIDE}): a 1024-key run is 8 sub-runs of 112 rows followed by 16
     * free keys, so a run holds 896 rows. The test checks three things:
     * <ul>
     * <li>every row is at the key that layout puts it at</li>
     * <li>the sort stays correct when rows are added before the first row and after the last</li>
     * <li>a sort that starts from this layout and goes through cycles of adds, removes and modifies still equals a
     * fresh sort</li>
     * </ul>
     */
    @Test
    public void testInitialLayoutSubRuns() {
        final int savedRunSize = SortOperation.INITIAL_LAYOUT_RUN_SIZE;
        final int savedSubRunSize = SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE;
        final int savedSubRunStride = SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE;
        try {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = 1024;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE = 112;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE = 128;
            final int initial = 5_000;
            final QueryTable sorted = checkSortAddingAtBothEnds(initial);
            // checkSortAddingAtBothEnds added three rows before the first row and three after the last; the rows in
            // between are still where the initial layout put them.
            final RowSet layout = sorted.getRowSet();
            final long firstInitialKey = layout.get(3);
            assertEquals(0, firstInitialKey % SortOperation.INITIAL_LAYOUT_STRIDE);
            for (int nn = 0; nn < initial; ++nn) {
                // Row n is in run n / 896, in sub-run (n % 896) / 112 of that run, at offset (n % 896) % 112 of the
                // sub-run.
                final long inRun = nn % 896;
                assertEquals("row " + nn, firstInitialKey + nn / 896 * (long) SortOperation.INITIAL_LAYOUT_STRIDE
                        + inRun / 112 * 128 + inRun % 112, layout.get(3 + nn));
            }
            for (final boolean descending : new boolean[] {false, true}) {
                sortChurn(20_000, 800, 2_000, 40, descending);
            }
        } finally {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = savedRunSize;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE = savedSubRunSize;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE = savedSubRunStride;
        }
    }

    /**
     * Sub-runs are on only when {@code 0 < sub-run size < sub-run stride <= run size}; see
     * {@link SortOperation#INITIAL_LAYOUT_SUB_RUN_SIZE}. This test checks the settings that break that rule, and one
     * that keeps it but does not divide evenly:
     * <ul>
     * <li>only one of the two settings set: the layout is the same as with sub-runs off</li>
     * <li>a size equal to or larger than the stride: the same as off</li>
     * <li>a stride larger than the run size: the same as off</li>
     * <li>no runs at all (run size 0): the same as a dense layout with sub-runs off</li>
     * <li>a stride that does not divide the run size: the last sub-run of each run is cut short. With a run size of
     * 1000, a run is 7 sub-runs of 112 rows and 16 free keys, then 104 keys that all hold rows, so it holds 888
     * rows</li>
     * </ul>
     * In the last case the test also checks that a sort starting from that layout stays correct through cycles of adds,
     * removes and modifies.
     */
    @Test
    public void testInitialLayoutSubRunsOddValues() {
        final int savedRunSize = SortOperation.INITIAL_LAYOUT_RUN_SIZE;
        final int savedSubRunSize = SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE;
        final int savedSubRunStride = SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE;
        try {
            final int initial = 5_000;
            // {sub-run size, sub-run stride} pairs that leave sub-runs off in a 1024-key run.
            final int[][] off = {{112, 0}, {0, 128}, {-1, 128}, {128, 128}, {500, 128}, {112, 2048}};
            try (final RowSet full = initialLayout(initial, 1024, 0, 0)) {
                for (final int[] pair : off) {
                    try (final RowSet layout = initialLayout(initial, 1024, pair[0], pair[1])) {
                        assertEquals("sub-run size " + pair[0] + ", stride " + pair[1], full, layout);
                    }
                }
            }
            try (final RowSet dense = initialLayout(initial, 0, 0, 0);
                    final RowSet layout = initialLayout(initial, 0, 112, 128)) {
                assertEquals("no runs", dense, layout);
            }
            try (final RowSet layout = initialLayout(initial, 1000, 112, 128)) {
                final long firstKey = layout.firstRowKey();
                assertEquals(0, firstKey % SortOperation.INITIAL_LAYOUT_STRIDE);
                for (int nn = 0; nn < initial; ++nn) {
                    // A run holds 7 * 112 + 104 = 888 rows. Rows 784 to 887 of a run are in its short last sub-run.
                    final long inRun = nn % 888;
                    assertEquals("row " + nn, firstKey + nn / 888 * (long) SortOperation.INITIAL_LAYOUT_STRIDE
                            + inRun / 112 * 128 + inRun % 112, layout.get(nn));
                }
            }
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = 1000;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE = 112;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE = 128;
            for (final boolean descending : new boolean[] {false, true}) {
                sortChurn(20_000, 800, 2_000, 40, descending);
            }
        } finally {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = savedRunSize;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE = savedSubRunSize;
            SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE = savedSubRunStride;
        }
    }

    /** The row set that a refreshing sort of {@code size} rows starts with, under the given layout settings. */
    private static RowSet initialLayout(final int size, final int runSize, final int subRunSize,
            final int subRunStride) {
        SortOperation.INITIAL_LAYOUT_RUN_SIZE = runSize;
        SortOperation.INITIAL_LAYOUT_SUB_RUN_SIZE = subRunSize;
        SortOperation.INITIAL_LAYOUT_SUB_RUN_STRIDE = subRunStride;
        final QueryTable table = testRefreshingTable(RowSetFactory.flat(size).toTracking(),
                intCol("A", IntStream.range(0, size).toArray()));
        return table.sort("A").getRowSet().copy();
    }

    /** One cycle of a refreshing sort: what it sent downstream and the row set it was left with. */
    private static final class SortCycle {
        final RowSet added;
        final RowSet removed;
        final RowSet modified;
        final long[] shifts;
        final RowSet result;

        SortCycle(final TableUpdate update, final RowSet result) {
            added = update.added().copy();
            removed = update.removed().copy();
            modified = update.modified().copy();
            final RowSetShiftData shifted = update.shifted();
            shifts = new long[3 * shifted.size()];
            for (int ii = 0; ii < shifted.size(); ++ii) {
                shifts[3 * ii] = shifted.getBeginRange(ii);
                shifts[3 * ii + 1] = shifted.getEndRange(ii);
                shifts[3 * ii + 2] = shifted.getShiftDelta(ii);
            }
            this.result = result.copy();
        }
    }

    /**
     * {@link SortListener#PLACE_RUNS_BEFORE_NEXT_ROW} is meant to change only how fast new rows are placed, never where
     * they go. This test runs the same sequence of adds, removes and modifies twice, once with the setting off and once
     * with it on, and requires the sorted table to send the same update downstream and hold the same rows after every
     * cycle.
     * <p>
     * The values come from a small range, so many rows tie and the tie-breaking is exercised. Some new values sort
     * before every existing row and some after.
     */
    @Test
    public void testPlaceRunsBeforeNextRowMatchesSearch() {
        final boolean savedRuns = SortListener.PLACE_RUNS_BEFORE_NEXT_ROW;
        try {
            // {initial rows, rows added per cycle, value range, cycles}
            final int[][] shapes = {{20, 6, 5, 200}, {2_000, 40, 50, 200}, {50_000, 500, 1_000, 40}};
            for (final int[] shape : shapes) {
                for (final boolean descending : new boolean[] {false, true}) {
                    SortListener.PLACE_RUNS_BEFORE_NEXT_ROW = false;
                    final List<SortCycle> searched = sortChurn(shape[0], shape[1], shape[2], shape[3], descending);
                    SortListener.PLACE_RUNS_BEFORE_NEXT_ROW = true;
                    final List<SortCycle> placedInRuns = sortChurn(shape[0], shape[1], shape[2], shape[3], descending);
                    for (int cycle = 0; cycle < searched.size(); ++cycle) {
                        final String where = shape[0] + " rows, " + (descending ? "descending" : "ascending")
                                + ", cycle " + cycle;
                        final SortCycle expected = searched.get(cycle);
                        final SortCycle actual = placedInRuns.get(cycle);
                        assertEquals("added, " + where, expected.added, actual.added);
                        assertEquals("removed, " + where, expected.removed, actual.removed);
                        assertEquals("modified, " + where, expected.modified, actual.modified);
                        assertArrayEquals("shifted, " + where, expected.shifts, actual.shifts);
                        assertEquals("result row set, " + where, expected.result, actual.result);
                    }
                }
            }
        } finally {
            SortListener.PLACE_RUNS_BEFORE_NEXT_ROW = savedRuns;
        }
    }

    /**
     * Sort a refreshing table of {@code initial} rows and drive it through {@code cycles} cycles, each adding
     * {@code perCycle} rows and removing and modifying others. The updates depend only on the arguments.
     */
    private static List<SortCycle> sortChurn(final int initial, final int perCycle, final int valueRange,
            final int cycles, final boolean descending) {
        final Random random = new Random(initial);
        final int[] initialValues = new int[initial];
        for (int ii = 0; ii < initial; ++ii) {
            initialValues[ii] = random.nextInt(valueRange);
        }
        final QueryTable table =
                testRefreshingTable(RowSetFactory.flat(initial).toTracking(), intCol("A", initialValues));
        final QueryTable sorted = (QueryTable) (descending ? table.sortDescending("A") : table.sort("A"));
        final SimpleListener listener = new SimpleListener(sorted);
        sorted.addUpdateListener(listener);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final List<SortCycle> result = new ArrayList<>();
        long nextKey = initial;
        for (int cycle = 0; cycle < cycles; ++cycle) {
            final RowSet live = table.getRowSet();
            final int liveSize = live.intSize();
            final Set<Long> picked = new HashSet<>();
            final RowSetBuilderRandom removedBuilder = RowSetFactory.builderRandom();
            final RowSetBuilderRandom modifiedBuilder = RowSetFactory.builderRandom();
            final int removes = Math.min(perCycle / 2, liveSize / 4);
            final int modifies = Math.min(perCycle, liveSize / 4);
            while (picked.size() < removes) {
                final long key = live.get(random.nextInt(liveSize));
                if (picked.add(key)) {
                    removedBuilder.addKey(key);
                }
            }
            while (picked.size() < removes + modifies) {
                final long key = live.get(random.nextInt(liveSize));
                if (picked.add(key)) {
                    modifiedBuilder.addKey(key);
                }
            }
            final RowSet removedKeys = removedBuilder.build();
            final RowSet modifiedKeys = modifiedBuilder.build();
            final RowSet addedKeys = RowSetFactory.fromRange(nextKey, nextKey + perCycle - 1);
            nextKey += perCycle;
            final int[] modifiedValues = churnValues(random, modifiedKeys.intSize(), valueRange);
            final int[] addedValues = churnValues(random, perCycle, valueRange);
            updateGraph.runWithinUnitTestCycle(() -> {
                removeRows(table, removedKeys);
                addToTable(table, modifiedKeys, intCol("A", modifiedValues));
                addToTable(table, addedKeys, intCol("A", addedValues));
                table.notifyListeners(addedKeys, removedKeys, modifiedKeys);
            });
            result.add(new SortCycle(listener.getUpdate(), sorted.getRowSet()));
        }
        assertTableEquals(descending ? table.snapshot().sortDescending("A") : table.snapshot().sort("A"), sorted);
        sorted.removeUpdateListener(listener);
        listener.close();
        return result;
    }

    /** Values from {@code [0, valueRange)}, with an occasional value below or above that range. */
    private static int[] churnValues(final Random random, final int count, final int valueRange) {
        final int[] values = new int[count];
        for (int ii = 0; ii < count; ++ii) {
            final int roll = random.nextInt(50);
            values[ii] = roll == 0 ? -1 - random.nextInt(3)
                    : roll == 1 ? valueRange + random.nextInt(3) : random.nextInt(valueRange);
        }
        return values;
    }

    private static void checkReverseLookup(final QueryTable source, final QueryTable sorted,
            final RowRedirection forward, final LongUnaryOperator reverse) {
        assertEquals(RowSequence.NULL_ROW_KEY, reverse.applyAsLong(RowSequence.NULL_ROW_KEY));
        assertEquals(source.size(), sorted.size());
        sorted.getRowSet().forAllRowKeys(outer -> {
            final long inner = forward.get(outer);
            assertTrue(source.getRowSet().containsRange(inner, inner));
            assertEquals(outer, reverse.applyAsLong(inner));
        });
    }

    /**
     * Guards one detail of bounded spread mode. When it asks "do the rows I am carrying fit in the free space ahead?",
     * it must count every row still to be added in that space, not only the ones close by.
     * <p>
     * The table starts as one long dense run. Each cycle:
     * <ul>
     * <li>adds 64 rows at one spot, which starts spread mode</li>
     * <li>adds 100 more rows a little further on</li>
     * <li>frees 150 keys beyond those</li>
     * </ul>
     * At the first check, spread mode is carrying 128 rows. Counting only those, they fit in the 150 free keys, so it
     * would stop leaving gaps and shift the whole dense run, every cycle. Counting the 100 rows further on as well,
     * they do not fit, so it keeps leaving gaps and opens up the dense run. The test requires the total number of rows
     * shifted over all cycles to stay under a limit.
     */
    @Test
    public void testBoundedSpreadBeforeDenseRun() {
        final int savedRunSize = SortOperation.INITIAL_LAYOUT_RUN_SIZE;
        try {
            // A single dense run of rows.
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = 0;
            final int initial = 40_000;
            final QueryTable table = testRefreshingTable(RowSetFactory.flat(initial).toTracking(),
                    intCol("A", IntStream.range(0, initial).map(ii -> ii * 10).toArray()));
            final QueryTable sorted = (QueryTable) table.sort("A");
            final SimpleListener listener = new SimpleListener(sorted);
            sorted.addUpdateListener(listener);

            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            final int cycles = 10;
            final long[] shiftedRows = new long[cycles];
            long nextKey = initial;
            for (int cycle = 0; cycle < cycles; ++cycle) {
                // Source row key ii holds 10 * ii; these rows sort above the median, so they are placed forward.
                final int first = initial / 2 + 2000 + 1000 * cycle;
                final RowSet removed = RowSetFactory.fromRange(first + 550, first + 699);
                final int[] values = new int[164];
                // A cluster right after row first, then rows past the first check's window.
                Arrays.fill(values, 0, 64, 10 * first + 5);
                Arrays.fill(values, 64, values.length, 10 * (first + 400) + 5);
                final RowSet added = RowSetFactory.fromRange(nextKey, nextKey + values.length - 1);
                nextKey += values.length;
                try (final RowSet before = sorted.getRowSet().copy()) {
                    updateGraph.runWithinUnitTestCycle(() -> {
                        removeRows(table, removed);
                        addToTable(table, added, intCol("A", values));
                        table.notifyListeners(added, removed, i());
                    });
                    final TableUpdate update = listener.getUpdate();
                    try (final RowSet kept = before.minus(update.removed())) {
                        final RowSetShiftData shifted = update.shifted();
                        for (int ii = 0; ii < shifted.size(); ++ii) {
                            try (final RowSet moved =
                                    kept.subSetByKeyRange(shifted.getBeginRange(ii), shifted.getEndRange(ii))) {
                                shiftedRows[cycle] += moved.size();
                            }
                        }
                    }
                }
                assertTableEquals(table.snapshot().sort("A"), sorted);
            }
            // A respread ends once its backlog fits ahead in keys at most three quarters full. With a backlog of b
            // rows that is at most 3b rows ahead, and the respread has left about b rows behind it, so of the 5b rows
            // at most 4b are still dense: four fifths. The run's respreads therefore shift at most five times its
            // rows in all. Each cycle's own placement shifts fewer than a thousand rows.
            final long denseRun = initial - (initial / 2 + 2000);
            assertTrue("shifted rows per cycle " + Arrays.toString(shiftedRows),
                    Arrays.stream(shiftedRows).sum() < 5 * denseRun + 1000L * cycles);
        } finally {
            SortOperation.INITIAL_LAYOUT_RUN_SIZE = savedRunSize;
        }
    }

    @Test
    public void testSortIncremental2() {
        final int[] sizes = {10, 100, 1000};
        for (int size : sizes) {
            testSortIncremental("size == " + size, size, 0, new MutableInt(50));
        }
    }

    @Test
    public void testMultiColumnRuns() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columnInfo;
        final int tableSize;
        if (SHORT_TESTS) {
            tableSize = 1_000;
        } else {
            tableSize = 10_000;
        }
        final QueryTable queryTable = getTable(tableSize, random,
                columnInfo = initColumnInfos(new String[] {"bool1", "bool2", "bool3", "bool4", "bool5", "Sentinel"},
                        new BooleanGenerator(0.25, 0.25),
                        new BooleanGenerator(0.50, 0.25),
                        new BooleanGenerator(),
                        new BooleanGenerator(),
                        new BooleanGenerator(),
                        new IntGenerator(0, 100000)));

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> queryTable.sort("bool1")),
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sort("bool1", "bool2", "bool3", "bool4", "bool5");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sort("bool5", "bool4", "bool3", "bool2", "bool1");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sortDescending("bool1", "bool2", "bool3", "bool4", "bool5");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sortDescending("bool5", "bool4", "bool3", "bool2", "bool1");
                    }
                },
        };
        final int steps = 50;
        for (int step = 0; step < steps; step++) {
            simulateShiftAwareStep(" step == " + step, tableSize, random, queryTable, columnInfo, en);
        }
    }

    private ColumnInfo<?, ?>[] getIncrementalColumnInfo() {
        return initColumnInfos(
                new String[] {"Sym", "intCol", "doubleCol", "floatCol", "longCol", "shortCol", "byteCol", "charCol",
                        "boolCol", "bigI", "bigD", "Indices"},
                new SetGenerator<>("a", "b", "c", "d"),
                new IntGenerator(10, 100),
                new SetGenerator<>(10.1, 20.1, 30.1),
                new FloatGenerator(100.0f, 2000.f),
                new LongGenerator(),
                new ShortGenerator(),
                new ByteGenerator(),
                new CharGenerator('A', 'Z'),
                new BooleanGenerator(),
                new BigIntegerGenerator(BigInteger.valueOf(100000), BigInteger.valueOf(100100)),
                new BigDecimalGenerator(BigInteger.valueOf(100000), BigInteger.valueOf(100100)),
                new SortedLongGenerator(0, Long.MAX_VALUE - 1));
    }

    private void testSortIncremental(final String ctxt, final int size, int seed, MutableInt numSteps) {
        final int maxSteps = numSteps.get();
        final Random random = new Random(seed);
        final ColumnInfo<?, ?>[] columnInfo = getIncrementalColumnInfo();
        final QueryTable queryTable = getTable(size, random, columnInfo);

        final EvalNugget[] en = new EvalNugget[] {
                EvalNugget.from(() -> queryTable.sort("Sym")),
                EvalNugget.from(() -> queryTable.update("x = Indices").sortDescending("intCol")),
                EvalNugget.from(() -> queryTable.updateView("x = Indices").sort("Sym", "intCol"))
                        .hasUnstableColumns("x"),
                EvalNugget.from(() -> queryTable.groupBy("Sym").sort("Sym")),
                EvalNugget.from(() -> queryTable.groupBy("Sym", "intCol").sort("Sym", "intCol")),
                EvalNugget.from(() -> queryTable.sort("Sym").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.sortDescending("intCol").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.sort("Sym", "intCol").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.groupBy("Sym").sort("Sym").update("x=sum(intCol)")),
                EvalNugget.from(() -> queryTable.groupBy("Sym", "intCol").sort("Sym", "intCol").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.sort(List.of(
                        SortColumn.asc(ColumnName.of("Sym")), SortColumn.desc(ColumnName.of("intCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(
                        SortColumn.asc(ColumnName.of("Sym")), SortColumn.desc(ColumnName.of("intCol")),
                        SortColumn.asc(ColumnName.of("doubleCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("floatCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("doubleCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("byteCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("shortCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("intCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("boolCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("longCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("charCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("bigI"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.asc(ColumnName.of("bigD"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("floatCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("doubleCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("byteCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("shortCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("intCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("boolCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("longCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("charCol"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("bigI"))))),
                EvalNugget.from(() -> queryTable.sort(List.of(SortColumn.desc(ColumnName.of("bigD"))))),
        };

        for (numSteps.set(0); numSteps.get() < maxSteps; numSteps.increment()) {
            simulateShiftAwareStep(ctxt + " step == " + numSteps.get(), size, random, queryTable, columnInfo, en);
        }
    }

    @Test
    public void testComparators() {
        final int[] sizes = {10, 100, 1000};
        for (int size : sizes) {
            testComparators("size == " + size, size, 0, new MutableInt(50));
        }
    }

    private ColumnInfo<?, ?>[] getComparatorColumnInfo() {
        return initColumnInfos(
                new String[] {"Sym", "ArrCol", "bigI", "bigD"},
                new SetGenerator<>("a", "b", "c", "d"),
                new SetGenerator<>(new int[0], new int[] {1, 3, 5}, new int[] {4, 8}, new int[] {9, 10, 11, 12, 13},
                        new int[] {12, 13}),
                new BigIntegerGenerator(BigInteger.valueOf(100000), BigInteger.valueOf(100100)),
                new BigDecimalGenerator(BigInteger.valueOf(100000), BigInteger.valueOf(100100)));
    }

    private void testComparators(final String ctxt, final int size, int seed, MutableInt numSteps) {
        final int maxSteps = numSteps.get();
        final Random random = new Random(seed);
        final ColumnInfo<?, ?>[] columnInfo = getComparatorColumnInfo();
        final QueryTable queryTable = getTable(size, random, columnInfo);

        final Comparator<?> naturalOrder = Comparator.nullsFirst(Comparator.naturalOrder());
        final Comparator<?> reverseOrder = Comparator.nullsLast(Comparator.reverseOrder());
        final Comparator<Object> arrayLength = (l, r) -> {
            final int ll = Array.getLength(l);
            final int rl = Array.getLength(r);
            return ll - rl;
        };
        final Comparator<Object> vecLength = ((l, r) -> {
            final long ll = ((io.deephaven.vector.Vector<?>) l).size();
            final long rl = ((io.deephaven.vector.Vector<?>) r).size();
            return Long.compare(ll, rl);
        });

        final Comparator<Object> arrayLex = (l, r) -> Arrays.compare((int[]) l, (int[]) r);

        final QueryTable grouped = (QueryTable) (queryTable.groupBy("Sym"));
        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                new TableComparator(queryTable.sort(List.of(SortColumn.asc(ColumnName.of("bigD")))), "Default Sort",
                        queryTable.sort(ComparatorSortColumn.asc("bigD", naturalOrder, true)),
                        "Comparator Sort"),
                new TableComparator(queryTable.sort(List.of(SortColumn.desc(ColumnName.of("bigD")))), "Default Sort",
                        queryTable.sort(ComparatorSortColumn.desc("bigD", naturalOrder, true)),
                        "Comparator Sort"),
                new TableComparator(
                        queryTable.sort(
                                List.of(SortColumn.asc(ColumnName.of("Sym")), SortColumn.desc(ColumnName.of("bigD")))),
                        "Default Sort",
                        queryTable.sort(
                                ComparatorSortColumn.asc("Sym", naturalOrder),
                                ComparatorSortColumn.asc("bigD", reverseOrder)),
                        "Comparator Sort"),
                EvalNugget.from(() -> grouped.sort(ComparatorSortColumn.asc("bigI", vecLength))),
                new TableComparator(grouped.sort(ComparatorSortColumn.asc("bigI", vecLength)),
                        "comparator", grouped.update("L=bigI.size()").sort("L").dropColumns("L"), "len"),
                EvalNugget
                        .from(() -> queryTable.sort(ComparatorSortColumn.asc("ArrCol", arrayLength))),
                new TableComparator(queryTable.sort(ComparatorSortColumn.asc("ArrCol", arrayLength)),
                        "comparator",
                        queryTable.update("L=java.lang.reflect.Array.getLength(ArrCol)").sort("L").dropColumns("L"),
                        "len"),
                EvalNugget
                        .from(() -> queryTable.sort(ComparatorSortColumn.asc("ArrCol", arrayLength))),
                EvalNugget.from(() -> queryTable.sort(ComparatorSortColumn.asc("ArrCol", arrayLex))),
                new EvalNuggetInterface() {
                    final Table lexSort =
                            queryTable.sort(ComparatorSortColumn.asc("ArrCol", arrayLex));

                    @Override
                    public void validate(String msg) {
                        final MutableObject<int[]> last = new MutableObject<>();
                        lexSort.columnIterator("ArrCol").forEachRemaining(ia -> {
                            final int[] cv = (int[]) ia;
                            final int[] lv = last.getValue();
                            if (lv == null) {
                                last.setValue(cv);
                            } else {
                                if (Arrays.compare(lv, cv) > 0) {
                                    throw new IllegalStateException(
                                            msg + ": array is not sorted by ArrCol lexicographically.");
                                }
                            }
                        });
                    }

                    @Override
                    public void show() throws IOException {
                        TableTools.showWithRowSet(lexSort);
                    }
                }
        };

        for (numSteps.set(0); numSteps.get() < maxSteps; numSteps.increment()) {
            simulateShiftAwareStep(ctxt + " step == " + numSteps.get(), size, random, queryTable, columnInfo, en);
        }
    }

    /**
     * Test sort performance on a variety of scenarios.
     */
    @Test
    public void testSortPerformance() {
        final long large = 100000000;
        // sequence: 0, 10, 20, 30, ...
        // If increasing sort, always add at end
        // If decreasing sort, always add at beginning
        // Expected performance: very fast. Expect add ratio of 100%, others 0.
        performTests("simple increasing", 1, 0, 0,
                ii -> ii * 10);

        // sequence: 0, -10, -20, -30, -40
        // increasing sort: always add at beginning
        // decreasing sort: always add at end
        // Expected performance: very fast. Expect add ratio of 100%, others 0.
        performTests("simple decreasing", 1, 0, 0,
                ii -> -ii * 10);

        // sequence: 0, -10, 20, -30, 40, -50
        // (both increasing and decreasing sort) alternates between adding at end and adding at beginning
        // Expected performance: very fast. Expect add ratio of 100%, others 0.
        performTests("external alternating", 1, 0, 0,
                ii -> (ii % 2) == 0 ? ii * 10 : -ii * 10);

        // (Just for the sake of the readability of this comment, assume "large" is 100)
        // sequence: 100, -99, 98, -97, 96, -95, 94, -93, ...
        // (both increasing and decreasing sort): always insert at the middle
        // Expected performance: modest (sometimes getting lucky, sometimes being forced to move elements, sometimes
        // being forced to re-spread).
        // Expected performance: medium? Not really sure what numbers to use here. Just going to say 20, 20, 75.
        // The actual numbers will be a function of test size.
        performTests("internal always near median", 20, 20, 100,
                ii -> (ii % 2) == 0 ? large - ii : -large + ii);

        // sequence: large, large+1, large+2, ..., large+9, 0, 1, 2, 3, 4, ...
        // increasing sort: always insert at a position 10 before back
        // decreasing sort: insert at a position further and further away from the front
        // Expected performance: Should be very fast (just moving 10 elements each time).
        // Rationale:
        // In the sort-ascending case, (once things get going), the new elements are to the right of the median, so the
        // code will be operating in the forward direction and always simply push [large...large+9] to the right.
        //
        // In the sort-descending case, (once things get going), the new elements are to the left of the median, so
        // the code will be operating in the reverse direction and always simply push [large+9...large] to the left.
        // Ratios: 1 add, 0 remove, 10 modified.
        performTests("block of 10 at end", 1, 0, 10,
                ii -> ii < 10 ? large + ii : ii - 10);

        // sequence: 0, 1, 2, ..., 9, large, large-1, large-2, ...
        // increasing sort: always insert at a position 10 after front
        // decreasing sort: insert at a position further and further away from the back
        // Expected performance: Should be very fast (just moving 10 elements each time). Similar rationale to the above
        // Ratios: 1 add, 0 remove, 10 modified.
        performTests("block of 10 at beginning", 1, 0, 10,
                ii -> ii < 10 ? ii : large - ii + 10);
    }

    private void performTests(String what, long addedRatioLimit, long removedRatioLimit, long modifiedRatioLimit,
            LongUnaryOperator generator) {
        performTestsInDirection(what, addedRatioLimit, removedRatioLimit, modifiedRatioLimit, generator, true);
        performTestsInDirection(what, addedRatioLimit, removedRatioLimit, modifiedRatioLimit, generator, false);
    }

    private void performTestsInDirection(String what, long addedRatioLimit, long removedRatioLimit,
            long modifiedRatioLimit, LongUnaryOperator generator, boolean ascending) {
        final int numValues = 10000;
        final long[] values = new long[numValues];

        for (int ii = 0; ii < numValues; ++ii) {
            values[ii] = generator.applyAsLong(ii);
        }

        final QueryTable queryTable = TstUtils.testRefreshingTable(i(0).toTracking(),
                col("intCol", values[0]));

        final QueryTable sorted = (QueryTable) (ascending ? queryTable.sort("intCol")
                : queryTable.sortDescending("intCol"));

        final io.deephaven.engine.table.impl.SimpleListener simpleListener =
                new io.deephaven.engine.table.impl.SimpleListener(sorted);
        sorted.addUpdateListener(simpleListener);

        long adds = 0, removes = 0, modifies = 0, shifts = 0, modifiedColumns = 0;

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int ii = 1; ii < values.length; ++ii) {
            final int fii = ii;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(queryTable, i(fii), col("intCol", values[fii]));
                queryTable.notifyListeners(i(fii), i(), i());
            });

            adds += simpleListener.update.added().size();
            removes += simpleListener.update.removed().size();
            modifies += simpleListener.update.modified().size();
            shifts += simpleListener.update.shifted().getEffectiveSize();
            modifiedColumns += simpleListener.update.modifiedColumnSet().size();
        }

        final double denominator = values.length - 1;

        final double addedRatio = adds / denominator;
        final double removedRatio = removes / denominator;
        final double modifiedRatio = modifies / denominator;

        final String description = String.format("\"%s\": sort %s", what, ascending ? "ascending" : "descending");
        System.out.println("Results for: " + description);
        System.out.println("Add Ratio: " + addedRatio);
        System.out.println("Removed Ratio: " + removedRatio);
        System.out.println("Modified Ratio: " + modifiedRatio);

        Assert.leq(addedRatio, "addedRatio", addedRatioLimit, "addedRatioLimit");
        Assert.leq(removedRatio, "removedRatio", removedRatioLimit, "removedRatioLimit");
        Assert.leq(modifiedRatio, "modifiedRatio", modifiedRatioLimit, "modifiedRatioLimit");

        simpleListener.close();
    }

    @Test
    public void testSortIncremental() {
        final QueryTable queryTable = TstUtils.testRefreshingTable(i(1, 2, 4, 6).toTracking(),
                col("Sym", "aa", "bc", "aa", "aa"),
                col("intCol", 10, 20, 30, 50),
                col("doubleCol", 0.1, 0.2, 0.3, 0.5));

        final EvalNuggetInterface[] en = new EvalNuggetInterface[] {
                EvalNugget.from(() -> queryTable.sort("Sym").view("Sym")),
                EvalNugget.from(() -> queryTable.update("x = k").sortDescending("intCol")),
                EvalNugget.from(() -> queryTable.updateView("x = k").sort("Sym", "intCol")),
                EvalNugget.from(() -> queryTable.groupBy("Sym").sort("Sym")),
                EvalNugget.from(() -> queryTable.groupBy("Sym", "intCol").sort("Sym", "intCol")),
                EvalNugget.from(() -> queryTable.sort("Sym").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.sortDescending("intCol").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.sort("Sym", "intCol").update("x=intCol+1")),
                EvalNugget.from(() -> queryTable.groupBy("Sym").sort("Sym").update("x=sum(intCol)")),
                EvalNugget.from(() -> queryTable.groupBy("Sym", "intCol").sort("Sym", "intCol").update("x=intCol+1")),
                new TableComparator(
                        queryTable.updateView("ok=k").sort(List.of(
                                SortColumn.asc(ColumnName.of("Sym")), SortColumn.desc(ColumnName.of("intCol")))),
                        "Single Sort", queryTable.updateView("ok=k").sortDescending("intCol").sort("Sym"),
                        "Double Sort")
        };

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(3, 9), col("Sym", "aa", "aa"), col("intCol", 20, 10), col("doubleCol", 2.1, 2.2));
            queryTable.notifyListeners(i(3, 9), i(), i());
        });
        TstUtils.validate(en);

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(queryTable, i(1, 9), col("Sym", "bc", "aa"), col("intCol", 30, 11), col("doubleCol", 2.1, 2.2));
            queryTable.notifyListeners(i(), i(), i(1, 9));
        });
        TstUtils.validate(en);

        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(queryTable, i(9));
            queryTable.notifyListeners(i(), i(9), i());
        });
        TstUtils.validate(en);

    }

    @Test
    public void testSortFloatIncremental() {
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columnInfo;
        final QueryTable queryTable = getTable(100, random,
                columnInfo = initColumnInfos(new String[] {"intCol", "doubleCol", "floatCol"},
                        new IntGenerator(10, 10000),
                        new DoubleGenerator(0, 1000, 0.1, 0.1, 0.05, 0.05),
                        new FloatGenerator(0, 1000, 0.1, 0.1, 0.05, 0.05)));
        final EvalNugget[] en = new EvalNugget[] {
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sort("doubleCol");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sortDescending("doubleCol");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sort("floatCol");
                    }
                },
                new EvalNugget() {
                    public Table e() {
                        return queryTable.sortDescending("floatCol");
                    }
                }
        };
        final int steps = 50; // 8;
        for (int i = 0; i < steps; i++) {
            simulateShiftAwareStep("floatSort step == " + i, 100, random, queryTable, columnInfo, en);
        }
    }

    @Test
    public void testGrowingMergeReinterpret() {
        final QueryTable table = testRefreshingTable(i(1).toTracking(), col("Sentinel", 1));
        final Table viewed = table.update("Timestamp='2019-04-11T09:30 NY' + (ii * 60L * 1000000000L)");
        final Table sorted = TableTools.merge(viewed, viewed).sortDescending("Timestamp");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int ii = 2; ii < 10000; ++ii) {
            // Use large enough indices that we blow beyond merge's initially reserved 64k key-space.
            final int fii = 8059 * ii;
            updateGraph.runWithinUnitTestCycle(() -> {
                addToTable(table, i(fii), col("Sentinel", fii));
                table.notifyListeners(i(fii), i(), i());
            });
        }

        TableTools.show(sorted);
    }

    @Test
    public void testMergedReintrepret() throws IOException {
        diskBackedTestHarness(this::doReinterpretTest);
    }

    @Test
    public void testMergedReintrepretIncremental() throws IOException {
        diskBackedTestHarness(this::doReinterpretTestIncremental);
    }

    private void doReinterpretTest(Table table) {
        final Table merged = TableTools.merge(table.updateView("Sentinel=Sentinel + 100"), table);

        final Table mergeSorted = merged.sort("Timestamp");

        final IntList sentinels = new IntArrayList();
        mergeSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {100, 0, 104, 4, 108, 8, 101, 1, 105, 5, 109, 9, 102, 2, 106, 6, 103, 3, 107, 7}),
                sentinels);
        sentinels.clear();

        final Table mergeSorted2 = merged.sort("Timestamp");

        mergeSorted2.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {100, 0, 104, 4, 108, 8, 101, 1, 105, 5, 109, 9, 102, 2, 106, 6, 103, 3, 107, 7}),
                sentinels);
        sentinels.clear();

        final Table boolSorted = merged.sort("Truthiness");
        boolSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {102, 105, 108, 2, 5, 8, 101, 104, 107, 1, 4, 7, 100, 103, 106, 109, 0, 3, 6, 9}),
                sentinels);
        sentinels.clear();

        // we are redirecting the union now, which should also be reinterpreted
        final Table boolInverseSorted = boolSorted.sortDescending("Timestamp");
        boolInverseSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {107, 7, 103, 3, 106, 6, 102, 2, 109, 9, 105, 5, 101, 1, 108, 8, 104, 4, 100, 0}),
                sentinels);
        sentinels.clear();
    }

    private void doReinterpretTestIncremental(Table table) {
        final Table merged = TableTools.merge(table.updateView("Sentinel=Sentinel + 100"), table);
        final IncrementalReleaseFilter filter = new IncrementalReleaseFilter(5, 5);
        final Table filtered = merged.where(filter);
        final Table mergeSorted = filtered.sort("Timestamp");
        final Table mergeSorted2 = filtered.sort("Timestamp");
        final Table boolSorted = filtered.sort("Truthiness");
        final Table boolInverseSorted = boolSorted.sortDescending("Timestamp");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        while (filtered.size() < merged.size()) {
            updateGraph.runWithinUnitTestCycle(filter::run);
        }

        final IntList sentinels = new IntArrayList();
        mergeSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {100, 0, 104, 4, 108, 8, 101, 1, 105, 5, 109, 9, 102, 2, 106, 6, 103, 3, 107, 7}),
                sentinels);
        sentinels.clear();

        mergeSorted2.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {100, 0, 104, 4, 108, 8, 101, 1, 105, 5, 109, 9, 102, 2, 106, 6, 103, 3, 107, 7}),
                sentinels);
        sentinels.clear();

        boolSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {102, 105, 108, 2, 5, 8, 101, 104, 107, 1, 4, 7, 100, 103, 106, 109, 0, 3, 6, 9}),
                sentinels);
        sentinels.clear();

        boolInverseSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels",
                new IntArrayList(
                        new int[] {107, 7, 103, 3, 106, 6, 102, 2, 109, 9, 105, 5, 101, 1, 108, 8, 104, 4, 100, 0}),
                sentinels);
        sentinels.clear();
    }

    @Test
    public void testDh11506() {
        final Table x = TableTools.newTable(
                col("Symbol", "B", "B", "B", "B"),
                col("X", "2", "4", "6", "8"),
                intCol("Y", 101, 102, 103, 104));
        final QueryTable y = TstUtils.testRefreshingTable(
                col("Symbol", "B", "B", "B", "B"),
                col("X", "3", "5", "7", "9"),
                intCol("Y", 105, 106, 107, 108));
        final Table xb = x.groupBy("Symbol");
        final Table yb = y.groupBy("Symbol");
        final Table m = TableTools.merge(xb, yb).ungroup();
        final Table ms = m.select();
        final Table s = m.sortDescending("Symbol", "X");
        final Table ss = ms.sortDescending("Symbol", "X");
        TableTools.showWithRowSet(s);
        assertTableEquals(ss, s);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(y, i(10), col("Symbol", "B"), col("X", "5"), intCol("Y", 109));
            y.notifyListeners(i(10), i(), i());
        });
        assertTableEquals(ss, s);
    }

    @Test
    public void testSymbolTableSort() throws IOException {
        diskBackedTestHarness(this::doSymbolTableTest);
    }

    private void doSymbolTableTest(Table table) {
        assertEquals(10, table.size());

        final Table symbolSorted = table.sort("Symbol");
        showWithRowSet(symbolSorted);

        final IntList sentinels = new IntArrayList();
        symbolSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels", new IntArrayList(new int[] {0, 3, 6, 9, 1, 4, 7, 2, 5, 8}), sentinels);
        sentinels.clear();

        final Table tsSorted = table.sort("Timestamp");
        showWithRowSet(tsSorted);
        tsSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels", new IntArrayList(new int[] {0, 4, 8, 1, 5, 9, 2, 6, 3, 7}), sentinels);
        sentinels.clear();

        final Table boolSorted = table.sort("Truthiness");
        showWithRowSet(boolSorted);
        boolSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels", new IntArrayList(new int[] {2, 5, 8, 1, 4, 7, 0, 3, 6, 9}), sentinels);
        sentinels.clear();
    }

    /**
     * A symbol table sort orders nulls as the sort's comparator does, and as natural order does without one, exactly as
     * the same sort of an in-memory column.
     */
    @Test
    public void testSymbolTableSortOrdersNullsByComparator() throws IOException {
        final Table memory = newTable(stringCol("S", "b", null, "a", "b", null, "a", "c"),
                intCol("N", 0, 1, 2, 3, 4, 5, 6));
        final File directory = Files.createTempDirectory("SymbolTableNullOrder").toFile();
        try {
            final String path = new File(directory, "table.parquet").getPath();
            ParquetTools.writeTable(memory, path);
            final Table source = ParquetTools.readTable(path);
            final QueryTable disk = (QueryTable) source.coalesce();
            final Comparator<String> nullsLast = Comparator.nullsLast(Comparator.naturalOrder());
            final Comparator<String> nullsFirst = Comparator.nullsFirst(Comparator.naturalOrder());
            final SortSpec[] specs = {
                    ComparatorSortColumn.asc("S", nullsLast, true),
                    ComparatorSortColumn.desc("S", nullsLast, true),
                    ComparatorSortColumn.asc("S", nullsFirst, true),
                    ComparatorSortColumn.desc("S", nullsFirst, true),
                    SortColumn.asc(ColumnName.of("S")),
                    SortColumn.desc(ColumnName.of("S"))};
            for (final SortSpec spec : specs) {
                assertTableEquals(((QueryTable) memory).sort(spec), disk.sort(spec));
            }
            source.close();
        } finally {
            FileUtils.deleteRecursively(directory);
        }
    }

    /**
     * A sort of a symbol table column of at least megaSortSize rows sorts chunks and merges them, ordering the rows as
     * the same sort of an in-memory column.
     */
    @Test
    public void testSymbolTableSortAtMegaSortSize() throws IOException {
        final Table memory = newTable(stringCol("S", "b", null, "a", "b", null, "a", "c", "a", "c", "b"),
                intCol("N", 0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
        final File directory = Files.createTempDirectory("SymbolTableMegaSort").toFile();
        final int megaSortSize = SortHelpers.megaSortSize;
        final int sortChunkSize = SortHelpers.sortChunkSize;
        try {
            final String path = new File(directory, "table.parquet").getPath();
            ParquetTools.writeTable(memory, path);
            final Table source = ParquetTools.readTable(path);
            final Table disk = source.coalesce();
            SortHelpers.megaSortSize = 4;
            SortHelpers.sortChunkSize = 3;
            assertTableEquals(memory.sort("S"), disk.sort("S"));
            assertTableEquals(memory.sortDescending("S"), disk.sortDescending("S"));
            source.close();
        } finally {
            SortHelpers.megaSortSize = megaSortSize;
            SortHelpers.sortChunkSize = sortChunkSize;
            FileUtils.deleteRecursively(directory);
        }
    }

    @Test
    public void testSymbolTableSortIncremental() throws IOException {
        diskBackedTestHarness(this::doSymbolTableIncrementalTest);
    }

    private void doSymbolTableIncrementalTest(Table table) {
        setExpectError(false);
        assertEquals(10, table.size());

        final TrackingWritableRowSet rowSet = table.getRowSet().subSetByPositionRange(0, 4).toTracking();
        final QueryTable refreshing = new QueryTable(rowSet, table.getColumnSourceMap());
        refreshing.setRefreshing(true);

        final Table symbolSorted = refreshing.sort("Symbol");
        showWithRowSet(symbolSorted);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            final RowSet added1 = table.getRowSet().subSetByPositionRange(4, 10);
            rowSet.insert(added1);
            refreshing.notifyListeners(added1, i(), i());
        });

        showWithRowSet(symbolSorted);

        final IntList sentinels = new IntArrayList();
        symbolSorted.columnIterator("Sentinel").forEachRemaining(sentinel -> sentinels.add((int) sentinel));
        assertEquals("sentinels", new IntArrayList(new int[] {0, 3, 6, 9, 1, 4, 7, 2, 5, 8}), sentinels);
        sentinels.clear();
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

        final Table source = emptyTable(10).updateView("Sentinel=i", "Symbol=syms[i % syms.length]",
                "Timestamp=baseTime+dateOffset[i]*3600L*1000000000L", "Truthiness=booleans[i]");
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
    public void testAlreadySorted() {
        final Table t = emptyTable(10000).update("Key=i");
        final Table s = t.sort("Key");
        assertSame(t.getRowSet(), s.getRowSet());
        final Table sd = t.sortDescending("Key");
        assertNotSame(t.getRowSet(), sd.getRowSet());
    }

    /**
     * Lexicographicaly compares two arrays using Deephaven ordering for the elements.
     */
    public class CaseInsensitiveStringArrayComparator implements Comparator<String[]> {
        @Override
        public int compare(final String[] o1, final String[] o2) {
            if (o1 == o2) {
                return 0;

            }
            if (o1 == null) {
                return -1;
            }
            if (o2 == null) {
                return 1;
            }

            final int len = Math.min(o1.length, o2.length);
            for (int ii = 0; ii < len; ++ii) {
                final int cmp = String.CASE_INSENSITIVE_ORDER.compare(o1[ii], o2[ii]);
                if (cmp != 0) {
                    return cmp;
                }
            }

            return o1.length - o2.length;
        }
    }

    @Test
    public void testStringArrays() {
        // Use the registry for somethign that is not a comparable
        final Table x = TableTools.newTable(intCol("Sentinel", 20, 10, 50, 40, 30, 15, 21),
                col("StrArray", new String[] {"a"}, new String[] {}, new String[] {"b"}, new String[] {"a", "b", "c"},
                        new String[] {"a", "b"}, new String[] {"A"}, new String[] {"a"}));
        final Table s = x.sort("StrArray");
        assertTableEquals(x.sort("Sentinel"), s);

        // Make sure the comaprator still overrides the registry
        final Table s2 = ((QueryTable) x).sort(
                ComparatorSortColumn.asc("StrArray", new CaseInsensitiveStringArrayComparator()));
        assertTableEquals(x.update("Sentinel=Sentinel==15 ? 25 : Sentinel==21 ? 26 : Sentinel").sort("Sentinel")
                .update("Sentinel=Sentinel==25 ? 15 : Sentinel==26 ? 21 : Sentinel"), s2);
    }

    @Test
    public void testIntArray() {
        final Table x = TableTools.newTable(intCol("Sentinel", 20, 10, 50, 40, 30, 15),
                col("IntArray", new int[] {10}, new int[] {}, new int[] {20}, new int[] {10, 20, 30},
                        new int[] {10, 20}, new int[] {QueryConstants.NULL_INT}));
        final Table s = x.sort("IntArray");
        assertTableEquals(x.sort("Sentinel"), s);
    }

    @Test
    public void testDoubleArray() {
        final Table x = TableTools.newTable(intCol("Sentinel", 20, 10, 50, 40, 30, 15, 100, 75),
                col("DoubleArray", new double[] {10}, new double[] {}, new double[] {20}, new double[] {10, 20, 30},
                        new double[] {10, 20}, new double[] {NULL_DOUBLE}, new double[] {Double.NaN},
                        new double[] {Double.POSITIVE_INFINITY}));
        final Table s = x.sort("DoubleArray");
        assertTableEquals(x.sort("Sentinel"), s);
    }

    @Test
    public void testBadComparator() {
        final Table x = TableTools.newTable(intCol("Sentinel", 20, 10, 50, 40, 30, 15, 100, 75),
                col("ObjArray", new Object[] {10}, new Object[] {}, new Object[] {20}, new Object[] {10, 20, 30},
                        new Object[] {10, 20}, new Object[] {NULL_DOUBLE}, new Object[] {Double.NaN},
                        new Object[] {Double.POSITIVE_INFINITY}));
        final IllegalArgumentException iae = org.junit.Assert.assertThrows(IllegalArgumentException.class,
                () -> ((QueryTable) x).sort(ComparatorSortColumn.asc("Sentinel", (o1, o2) -> 0)));
        assertEquals("Sentinel is a primitive column (int), therefore cannot accept a Comparator", iae.getMessage());

        final IllegalArgumentException iae2 =
                org.junit.Assert.assertThrows(IllegalArgumentException.class, () -> x.sort("ObjArray"));
        assertEquals("ObjArray is not a sortable type: class [Ljava.lang.Object;", iae2.getMessage());
    }

    /**
     * A sort whose first column uses an explicit comparator does not mark that column as naturally sorted, so a later
     * natural sort of the column reorders the data. This holds both when the comparator sort reorders rows and when its
     * input is already in comparator order.
     */
    @Test
    public void testComparatorSortDoesNotMarkColumnNaturallySorted() {
        final QueryTable source = (QueryTable) newTable(stringCol("S", "b", "A", "c", "B", "a"));
        final Table caseInsensitive = source.sort(ComparatorSortColumn.asc("S", String.CASE_INSENSITIVE_ORDER));
        assertArrayEquals(new String[] {"A", "a", "b", "B", "c"},
                ColumnVectors.ofObject(caseInsensitive, "S", String.class).toArray());
        assertTrue(SortedColumnsAttribute.getSortedColumns(caseInsensitive).isEmpty());
        assertArrayEquals(new String[] {"A", "B", "a", "b", "c"},
                ColumnVectors.ofObject(caseInsensitive.sort("S"), "S", String.class).toArray());

        final QueryTable reverseOrdered = (QueryTable) newTable(stringCol("S", "c", "b", "a"));
        final Table alreadySorted =
                reverseOrdered.sort(ComparatorSortColumn.asc("S", Comparator.reverseOrder(), true));
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(alreadySorted, "S", String.class).toArray());
        assertTrue(SortedColumnsAttribute.getSortedColumns(alreadySorted).isEmpty());
        assertArrayEquals(new String[] {"a", "b", "c"},
                ColumnVectors.ofObject(alreadySorted.sort("S"), "S", String.class).toArray());
    }

    /**
     * A range filter on the result of a sort whose first column uses an explicit comparator returns exactly the
     * matching rows.
     */
    @Test
    public void testRangeFilterOnComparatorSort() {
        final QueryTable source = (QueryTable) newTable(stringCol("S", "b", "A", "c", "B", "a"));
        final Table reversed = source.sort(ComparatorSortColumn.asc("S", Comparator.reverseOrder(), true));
        assertArrayEquals(new String[] {"c", "b", "a", "B", "A"},
                ColumnVectors.ofObject(reversed, "S", String.class).toArray());
        assertArrayEquals(new String[] {"c", "b", "a"},
                ColumnVectors.ofObject(reversed.where("S >= `a`"), "S", String.class).toArray());
    }

    @Test
    public void testAlreadySortedEmpty() {
        final Table x = TableTools.newTable(intCol("Sentinel"), intCol("Value"));
        final Table s = x.sort("Value");
        assertTrue(s instanceof QueryTable.CopiedTable);
        assertTrue(((QueryTable.CopiedTable) s).checkParent(x));
    }

    @Test
    public void testSymbolTable() throws IOException {
        final TemporaryFolder tempFolder = new TemporaryFolder();
        tempFolder.create();
        try {

            final Random r = new Random(0);
            QueryScope.addParam("random", r);
            QueryScope.addParam("syms", List.of("Apple", "Banana", "Cantaloupe", "apple"));
            final Table t =
                    emptyTable(100_000).update("Row=i", "R=random.nextInt(syms.size())", "Sym=(String)syms.get(R)");

            final String fileName = tempFolder.getRoot().toPath().resolve("dictionary.parquet").toString();
            ParquetTools.writeTable(t, fileName, ParquetInstructions.EMPTY);
            final Table readback = ParquetTools.readTable(fileName);
            assertTableEquals(t, readback);

            final Table dictionarySorted = readback.sort("Sym");
            assertTableEquals(t.sort("Sym"), dictionarySorted);

            final Table resultRows = dictionarySorted.update("NewRow=i").aggBy(
                    List.of(Aggregation.AggMin("MinRow=NewRow"), Aggregation.AggMax("MaxRow=NewRow")),
                    List.of(ColumnName.of("Sym")));
            TableTools.show(resultRows);
            checkMixed(resultRows, false);

            final SortSpec insensitiveSort = ComparatorSortColumn.asc("Sym", String.CASE_INSENSITIVE_ORDER);
            final Table dictionaryComparatorSorted = ((QueryTable) readback.coalesce()).sort(insensitiveSort);

            final Table expectedComparator = ((QueryTable) t).sort(insensitiveSort);
            assertTableEquals(expectedComparator, dictionaryComparatorSorted);

            final Table resultRowsComparator = dictionaryComparatorSorted.update("NewRow=i").aggBy(
                    List.of(Aggregation.AggMin("MinRow=NewRow"), Aggregation.AggMax("MaxRow=NewRow")),
                    List.of(ColumnName.of("Sym")));
            TableTools.show(resultRowsComparator);
            checkMixed(resultRowsComparator, true);
        } finally {
            tempFolder.delete();
        }
    }

    @Test
    public void testOneValuePerPartition() throws IOException {
        final TemporaryFolder tempFolder = new TemporaryFolder();
        tempFolder.create();
        try {
            final String[] syms = new String[] {"Apple", "Cantaloupe", "Banana"};

            final List<Table> constituents = new ArrayList<>();

            for (int ss = 0; ss < syms.length; ++ss) {
                final Table t = emptyTable(1).update("Row=i", "Sym=`" + syms[ss] + "`");
                constituents.add(t);
                final String fileName = tempFolder.getRoot().toPath().resolve("part" + ss + ".parquet").toString();
                ParquetTools.writeTable(t, fileName, ParquetInstructions.EMPTY);
            }
            final Table readback = ParquetTools.readTable(tempFolder.getRoot().toPath().toString());
            TableTools.show(readback);

            final Table dictionarySorted = readback.sort("Sym");
            assertTableEquals(TableTools.merge(constituents).sort("Sym"), dictionarySorted);
        } finally {
            tempFolder.delete();
        }
    }

    public static ZonedDateTime[] toZdtLondon(Instant[] instants) {
        return Arrays.stream(instants).map(vv -> vv.atZone(ZoneId.of("Europe/London"))).toArray(ZonedDateTime[]::new);
    }

    @Test
    public void testInstantArray() {
        Instant lt_a = DateTimeUtils.parseInstant("2024-01-01T00:00:00 NY");
        Instant a = DateTimeUtils.parseInstant("2025-01-01T00:00:00 NY");
        Instant b = DateTimeUtils.parseInstant("2025-02-01T00:00:00 NY");
        Instant c = DateTimeUtils.parseInstant("2025-03-01T00:00:00 NY");
        final Table x = TableTools.newTable(intCol("Sentinel", 20, 10, 50, 40, 30, 15, 21),
                col("InstArray", new Instant[] {a}, new Instant[] {}, new Instant[] {b}, new Instant[] {a, b, c},
                        new Instant[] {a, b}, new Instant[] {lt_a}, new Instant[] {a}));
        final Table s = x.sort("InstArray");
        assertTableEquals(x.sort("Sentinel"), s);

        final Table y = x.update("ZD=" + QueryTableSortTest.class.getCanonicalName() + ".toZdtLondon(InstArray)");
        final Table s2 = y.sort("ZD");
        assertTableEquals(y.sort("Sentinel"), s2);
    }

    /**
     * A long column source over a LongArraySource that counts the scalar current-value reads of one watched row key.
     */
    private static final class WatchedKeyCountingLongSource extends AbstractColumnSource<Long>
            implements MutableColumnSourceGetDefaults.ForLong {
        private final LongArraySource inner;
        private long watchedKey = -1;
        private long watchedKeyGets;

        WatchedKeyCountingLongSource(final LongArraySource inner) {
            super(long.class);
            this.inner = inner;
        }

        void watch(final long rowKey) {
            watchedKey = rowKey;
            watchedKeyGets = 0;
        }

        @Override
        public long getLong(final long rowKey) {
            if (rowKey == watchedKey) {
                ++watchedKeyGets;
            }
            return inner.getLong(rowKey);
        }

        @Override
        public long getPrevLong(final long rowKey) {
            return inner.getPrevLong(rowKey);
        }

        @Override
        public FillContext makeFillContext(final int chunkCapacity, final SharedContext sharedContext) {
            return inner.makeFillContext(chunkCapacity, sharedContext);
        }

        @Override
        public void fillChunk(@NotNull final FillContext context,
                @NotNull final WritableChunk<? super Values> destination, @NotNull final RowSequence rowSequence) {
            inner.fillChunk(context, destination, rowSequence);
        }

        @Override
        public void fillPrevChunk(@NotNull final FillContext context,
                @NotNull final WritableChunk<? super Values> destination, @NotNull final RowSequence rowSequence) {
            inner.fillPrevChunk(context, destination, rowSequence);
        }

        @Override
        public boolean isImmutable() {
            return false;
        }
    }

    /**
     * Placing an added row into a refreshing sort's result reads that row's sort value with at most one scalar get,
     * however many binary search probes the placement takes.
     */
    @Test
    public void testPlacementReadsAddedValueOnce() {
        final int size = 100_000;
        final LongArraySource values = new LongArraySource();
        values.ensureCapacity(size + 3);
        for (int ii = 0; ii < size; ++ii) {
            values.set(ii, 2L * ii);
        }
        values.startTrackingPrevValues();
        final WatchedKeyCountingLongSource counting = new WatchedKeyCountingLongSource(values);
        final TrackingWritableRowSet rowSet = RowSetFactory.flat(size).toTracking();
        final QueryTable source = new QueryTable(rowSet, Collections.singletonMap("V", counting));
        source.setRefreshing(true);
        final Table sorted = source.sort("V");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        final LongBinaryOperator addInCycle = (rowKey, value) -> {
            updateGraph.runWithinUnitTestCycle(() -> {
                values.set(rowKey, value);
                rowSet.insert(rowKey);
                source.notifyListeners(i(rowKey), i(), i());
            });
            return counting.watchedKeyGets;
        };
        // place rows at the back and the middle of the result first, so the last placement probes a spread layout
        addInCycle.applyAsLong(size, 2L * size + 1);
        addInCycle.applyAsLong(size + 1, size + 1);
        counting.watch(size + 2);
        final long gets = addInCycle.applyAsLong(size + 2, size + 9);
        assertEquals(size + 3, sorted.size());
        assertTrue("placing one added row read its sort value with " + gets + " scalar gets", gets <= 1);
        assertTableEquals(source.snapshot().sort("V"), sorted);
    }

    private static void checkMixed(final Table resultRows, final boolean mixed) {
        final Table upperCase = resultRows.where("Sym=`Apple`");
        final Table lowerCase = resultRows.where("Sym=`apple`");
        final int maxUpper = upperCase.integerColumnIterator("MaxRow").intStream().toArray()[0];
        System.out.println("Max Apple: " + maxUpper);
        final int minLower = lowerCase.integerColumnIterator("MinRow").intStream().toArray()[0];
        System.out.println("Min apple: " + minLower);
        if (!mixed) {
            assertTrue(maxUpper < minLower);
        } else {
            assertFalse(maxUpper < minLower);
        }
    }
}
