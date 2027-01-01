//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.clientsupport.gotorow;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.SortedColumnsAttribute;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.SafeCloseable;
import org.junit.Rule;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.List;

import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_FLOAT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;


public class SeekRowTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    /**
     * Helper to verify that a given value can not be found no matter which row is started from
     *
     * @param t the table to search
     * @param impossibleValue a value that isn't present in the table
     */
    public static void assertNotFound(int impossibleValue, Table t) {
        // ensure we can't find values that don't exist
        for (int i = 0; i < t.size(); i++) {
            assertSeekPosition(t, impossibleValue, true, i, -1);
            assertSeekPosition(t, impossibleValue, false, i, -1);
        }
    }

    /**
     * Helper to run SeekRow and validate that the discovered row is what was expected. Validates the
     * {@code expectedPosition} before running, to ensure test data makes sense.
     *
     * @param t the table to search
     * @param seekValue the value to search for
     * @param seekForward true to seek forward, false to seek backward
     * @param currentPosition the position to start searching
     * @param expectedPosition the next expected position of the seek value
     */
    private static void assertSeekPosition(Table t, int seekValue, boolean seekForward, int currentPosition,
            int expectedPosition) {
        if (expectedPosition != -1) {
            // Confirm that the expected position matches
            assertEquals(seekValue, t.flatten().getColumnSource("num").getInt(expectedPosition));
        } else {
            // Confirm that the value actually doesn't exist
            assertTrue(t.where("num" + "=" + seekValue).isEmpty());
        }
        // Actually perform the requested assertion
        SeekRow seek = new SeekRow(currentPosition, "num", seekValue, false, false, !seekForward);
        assertEquals(expectedPosition, seek.seek(t));
    }

    /**
     * Helper to seek from every row in a table, and assert that a valid value can be found in a valid position from
     * each.
     *
     * @param t the table to search
     * @param seekValue the value to search for
     * @param forwardPositions expected positions when searching forward, indexed on starting row
     * @param backwardPositions expected positions when searching backwards, indexed on starting row
     */
    private static void assertSeekPositionAllRows(Table t, int seekValue, int[] forwardPositions,
            int[] backwardPositions) {
        assertEquals(t.size(), forwardPositions.length);
        assertEquals(t.size(), backwardPositions.length);
        for (int i = 0; i < t.size(); i++) {
            // seek from the current position, confirm we get the expected position
            assertSeekPosition(t, seekValue, true, i, forwardPositions[i]);
            assertSeekPosition(t, seekValue, false, i, backwardPositions[i]);
        }
    }

    /**
     * Helper to run asserts for int rows that are already sorted at initialization
     *
     * @param data the data, must be sorted in ascending order already
     * @param seekValue the value to search for
     * @param ascForwardPositions expected positions when searching forwards for ascending data
     * @param ascBackwardPositions expected positions when searching backwards for ascending data
     * @param descForwardPositions expected positions when searching forwards for descending data
     * @param descBackwardPositions expected positions when searching backwards for descending data
     */
    private static void assertNaturallySorted(int[] data, int seekValue,
            int[] ascForwardPositions, int[] ascBackwardPositions,
            int[] descForwardPositions, int[] descBackwardPositions) {
        // ascending tables
        Table ascUnsorted = TableTools.newTable(intCol("num", data));
        Table ascSorted = ascUnsorted.sort("num");
        // reverse data to be in descending
        for (int i = 0; i < data.length / 2; i++) {
            int tmp = data[i];
            data[i] = data[data.length - i - 1];
            data[data.length - i - 1] = tmp;
        }
        // descending tables
        Table descUnsorted = TableTools.newTable(intCol("num", data));
        Table descSorted = descUnsorted.sortDescending("num");

        assertSeekPositionAllRows(ascUnsorted, seekValue, ascForwardPositions, ascBackwardPositions);
        assertSeekPositionAllRows(ascSorted, seekValue, ascForwardPositions, ascBackwardPositions);
        assertSeekPositionAllRows(descUnsorted, seekValue, descForwardPositions, descBackwardPositions);
        assertSeekPositionAllRows(descSorted, seekValue, descForwardPositions, descBackwardPositions);
    }

    @Test
    public void emptyTable() {
        Table t = TableTools.newTable(intCol("num"));

        assertSeekPosition(t, 1, true, 0, -1);
        assertSeekPosition(t, 1, false, 0, -1);

        // repeat with sorted
        t = t.sort("num");
        assertSeekPosition(t, 1, true, 0, -1);
        assertSeekPosition(t, 1, false, 0, -1);
    }

    @Test
    public void singleRow() {
        Table t = TableTools.newTable(intCol("num", 1));
        assertSeekPosition(t, 1, true, 0, 0);
        assertSeekPosition(t, 1, false, 0, 0);

        assertSeekPosition(t, 100, false, 0, -1);
        assertSeekPosition(t, 100, true, 0, -1);

        // repeat with sorted
        t = t.sort("num");
        assertSeekPosition(t, 1, true, 0, 0);
        assertSeekPosition(t, 1, false, 0, 0);

        assertSeekPosition(t, 100, false, 0, -1);
        assertSeekPosition(t, 100, true, 0, -1);

        // repeat with sorted descending
        t = t.sortDescending("num");
        assertSeekPosition(t, 1, true, 0, 0);
        assertSeekPosition(t, 1, false, 0, 0);

        assertSeekPosition(t, 100, false, 0, -1);
        assertSeekPosition(t, 100, true, 0, -1);
    }

    @Test
    public void mono1() {
        assertNaturallySorted(
                new int[] {1}, 1,
                new int[] {0},
                new int[] {0},
                new int[] {0},
                new int[] {0});
    }

    @Test
    public void mono2() {
        assertNaturallySorted(
                new int[] {1, 1}, 1,
                new int[] {1, 0},
                new int[] {1, 0},
                new int[] {1, 0},
                new int[] {1, 0});
    }

    @Test
    public void mono3() {
        assertNaturallySorted(
                new int[] {1, 1, 1}, 1,
                new int[] {1, 2, 0},
                new int[] {2, 0, 1},
                new int[] {1, 2, 0},
                new int[] {2, 0, 1});
    }

    @Test
    public void start1() {
        assertNaturallySorted(
                new int[] {1, 2}, 1,
                new int[] {0, 0},
                new int[] {0, 0},
                new int[] {1, 1},
                new int[] {1, 1});
    }

    @Test
    public void start2() {
        assertNaturallySorted(
                new int[] {1, 1, 2}, 1,
                new int[] {1, 0, 0},
                new int[] {1, 0, 1},
                new int[] {1, 2, 1},
                new int[] {2, 2, 1});
    }

    @Test
    public void start3() {
        assertNaturallySorted(
                new int[] {1, 1, 1, 2}, 1,
                new int[] {1, 2, 0, 0},
                new int[] {2, 0, 1, 2},
                new int[] {1, 2, 3, 1},
                new int[] {3, 3, 1, 2});
    }

    @Test
    public void middle1() {
        assertNaturallySorted(
                new int[] {1, 2, 3}, 2,
                new int[] {1, 1, 1},
                new int[] {1, 1, 1},
                new int[] {1, 1, 1},
                new int[] {1, 1, 1});
    }

    @Test
    public void middle2() {
        assertNaturallySorted(
                new int[] {1, 2, 2, 3}, 2,
                new int[] {1, 2, 1, 1},
                new int[] {2, 2, 1, 2},
                new int[] {1, 2, 1, 1},
                new int[] {2, 2, 1, 2});
    }

    @Test
    public void middle3() {
        assertNaturallySorted(
                new int[] {1, 2, 2, 2, 3}, 2,
                new int[] {1, 2, 3, 1, 1},
                new int[] {3, 3, 1, 2, 3},
                new int[] {1, 2, 3, 1, 1},
                new int[] {3, 3, 1, 2, 3});
    }

    @Test
    public void end1() {
        assertNaturallySorted(
                new int[] {1, 2}, 2,
                new int[] {1, 1},
                new int[] {1, 1},
                new int[] {0, 0},
                new int[] {0, 0});
    }

    @Test
    public void end2() {
        assertNaturallySorted(
                new int[] {1, 2, 2}, 2,
                new int[] {1, 2, 1},
                new int[] {2, 2, 1},
                new int[] {1, 0, 0},
                new int[] {1, 0, 1});
    }

    @Test
    public void end3() {
        assertNaturallySorted(
                new int[] {1, 2, 2, 2}, 2,
                new int[] {1, 2, 3, 1},
                new int[] {3, 3, 1, 2},
                new int[] {1, 2, 0, 0},
                new int[] {2, 0, 1, 2});
    }

    @Test
    public void notFound() {
        assertNaturallySorted(
                new int[] {2, 4, 6}, 1,
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1});
        assertNaturallySorted(
                new int[] {2, 4, 6}, 3,
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1});
        assertNaturallySorted(
                new int[] {2, 4, 6}, 5,
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1});
        assertNaturallySorted(
                new int[] {2, 4, 6}, 7,
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1},
                new int[] {-1, -1, -1});
    }

    @Test
    public void unsorted() {
        final Table t = newTable(intCol("num", 3, 1, 1, 2, 3, 1, 1, 2));
        assertSeekPositionAllRows(t, 1,
                new int[] {1, 2, 5, 5, 5, 6, 1, 1},
                new int[] {6, 6, 1, 2, 2, 2, 5, 6});
        assertSeekPositionAllRows(t, 2,
                new int[] {3, 3, 3, 7, 7, 7, 7, 3},
                new int[] {7, 7, 7, 7, 3, 3, 3, 3});
        assertSeekPositionAllRows(t, 3,
                new int[] {4, 4, 4, 4, 0, 0, 0, 0},
                new int[] {4, 0, 0, 0, 0, 4, 4, 4});
    }

    @Test
    public void positionsPastIntegerMaxValue() {
        final long size = 3_000_000_000L;
        final Table data = TableTools.emptyTable(size).view("num = ii");
        final Table sorted = SortedColumnsAttribute.withOrderForColumn(data, "num", SortingOrder.Ascending);
        final long target = size - 10;
        for (final Table t : new Table[] {data, sorted}) {
            assertEquals(target, seek(t, "num", target, target - 5, false, false, false));
            assertEquals(target, seek(t, "num", target, target + 5, false, false, true));
        }
        assertEquals(target, seek(sorted, "num", target, 0, false, false, false));
        assertEquals(target, seek(sorted, "num", target, size - 1, false, false, true));
    }

    private static long seek(Table t, String column, Object seekValue, long startingRow, boolean insensitive,
            boolean contains, boolean isBackward) {
        return new SeekRow(startingRow, column, seekValue, insensitive, contains, isBackward).seek(t);
    }

    /**
     * Asserts that seeking in {@code sorted}, which carries the sorted columns attribute for {@code column}, gives the
     * same position as seeking in the same table without the attribute, from every starting row, in both directions and
     * for every combination of {@code insensitive} and {@code contains}.
     */
    private static void assertSortedMatchesScan(Table sorted, String column, Object... seekValues) {
        assertTrue(SortedColumnsAttribute.getOrderForColumn(sorted, column).isPresent());
        final Table unmarked = sorted.withoutAttributes(List.of(Table.SORTED_COLUMNS_ATTRIBUTE));
        assertTrue(SortedColumnsAttribute.getOrderForColumn(unmarked, column).isEmpty());
        for (final Object seekValue : seekValues) {
            for (long start = 0; start <= sorted.size() + 1; start++) {
                for (final boolean insensitive : new boolean[] {false, true}) {
                    for (final boolean contains : new boolean[] {false, true}) {
                        for (final boolean isBackward : new boolean[] {false, true}) {
                            assertEquals("seekValue=" + seekValue + ", start=" + start + ", insensitive="
                                    + insensitive + ", contains=" + contains + ", isBackward=" + isBackward,
                                    seek(unmarked, column, seekValue, start, insensitive, contains, isBackward),
                                    seek(sorted, column, seekValue, start, insensitive, contains, isBackward));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void sortedContains() {
        final Table t = newTable(stringCol("S", "apple", "banana", "cherry")).sort("S");
        assertEquals(1, seek(t, "S", "an", 0, false, true, false));
        assertEquals(1, seek(t, "S", "an", 2, false, true, true));
        assertEquals(-1, seek(t, "S", "an", 0, false, false, false));
    }

    @Test
    public void sortedInsensitive() {
        final Table t = newTable(stringCol("S", "Banana", "apple", "cherry")).sort("S");
        assertEquals(1, seek(t, "S", "APPLE", 0, true, false, false));
        assertEquals(1, seek(t, "S", "APPLE", 2, true, false, true));
        assertEquals(0, seek(t, "S", "banana", 2, true, false, false));
        assertEquals(-1, seek(t, "S", "APPLE", 0, false, false, false));
    }

    @Test
    public void sortedStringsMatchScan() {
        final Table data = newTable(stringCol("S",
                "banana", null, "Apple", "cherry", "apple", "Banana", "banana", "APPLE", null, "an"));
        final Object[] seekValues = {"apple", "APPLE", "Apple", "banana", "an", "AN", "a", "zzz", "", null};
        assertSortedMatchesScan(data.sort("S"), "S", seekValues);
        assertSortedMatchesScan(data.sortDescending("S"), "S", seekValues);
    }

    @Test
    public void sortedCharSoughtByString() {
        final Table data = newTable(charCol("C", 'b', 'A', 'a', 'c', 'b'));
        final Object[] seekValues = {"a", "A", "b", "B", "z"};
        assertSortedMatchesScan(data.sort("C"), "C", seekValues);
        assertSortedMatchesScan(data.sortDescending("C"), "C", seekValues);
        assertEquals(2, seek(data.sort("C"), "C", "b", 0, false, false, false));
    }

    @Test
    public void sortedSignedZeroMatchesScan() {
        final Table data = newTable(doubleCol("D", 0.0, -0.0, 1.0, -0.0, Double.NaN, 0.0, NULL_DOUBLE, -1.0, 0.0,
                Double.NaN, NULL_DOUBLE));
        final Object[] seekValues = {0.0, -0.0, 1.0, -1.0, Double.NaN, 2.0, null};
        assertSortedMatchesScan(data.sort("D"), "D", seekValues);
        assertSortedMatchesScan(data.sortDescending("D"), "D", seekValues);

        final Table floats = newTable(floatCol("F", 0.0f, -0.0f, 1.0f, -0.0f, Float.NaN, 0.0f, NULL_FLOAT));
        final Object[] floatSeekValues = {0.0f, -0.0f, 1.0f, Float.NaN, 2.0f, null};
        assertSortedMatchesScan(floats.sort("F"), "F", floatSeekValues);
        assertSortedMatchesScan(floats.sortDescending("F"), "F", floatSeekValues);

        // as in the query language, -0.0 equals 0.0; a seek for NaN finds NaN
        final Table unsorted = newTable(doubleCol("D", 1.0, -0.0, 0.0, Double.NaN));
        assertEquals(1, seek(unsorted, "D", 0.0, 0, false, false, false));
        assertEquals(2, seek(unsorted, "D", -0.0, 1, false, false, false));
        assertEquals(3, seek(unsorted, "D", Double.NaN, 0, false, false, false));
        assertEquals(3, seek(unsorted.sort("D"), "D", Double.NaN, 0, false, false, false));

        // a floating point seek value matches nothing in a column of another type
        final Table ints = newTable(intCol("num", 1, 2));
        assertEquals(-1, seek(ints, "num", Double.NaN, 0, false, false, false));
        assertEquals(-1, seek(ints.sort("num"), "num", 1.0, 0, false, false, false));
        assertEquals(-1, seek(ints, "num", Float.NaN, 0, false, false, true));
    }

    @Test
    public void sortedBigDecimalMatchesScan() {
        final Table data = newTable(col("B", new BigDecimal("1.00"), new BigDecimal("2"), new BigDecimal("1.0"),
                new BigDecimal("1"), null, new BigDecimal("1.0")));
        final Object[] seekValues = {new BigDecimal("1.0"), new BigDecimal("1.00"), new BigDecimal("1"),
                new BigDecimal("2.0"), new BigDecimal("2"), new BigDecimal("3")};
        assertSortedMatchesScan(data.sort("B"), "B", seekValues);
        assertSortedMatchesScan(data.sortDescending("B"), "B", seekValues);

        // as in the query language, a BigDecimal 1.0 equals 1.00
        assertEquals(2, seek(data, "B", new BigDecimal("1"), 0, false, false, false));
        assertEquals(0, seek(data, "B", new BigDecimal("1.0"), 5, false, false, false));
    }

    @Test
    public void containsOnNonStringColumn() {
        final Table data = newTable(intCol("num", 3, 1, 2, 1));
        assertEquals(1, seek(data, "num", 1, 3, false, true, false));
        assertEquals(0, seek(data.sort("num"), "num", 1, 3, true, true, false));
        assertSortedMatchesScan(data.sort("num"), "num", 1, 2, 4);
    }

    @Test
    public void largeRowKeys() {
        final long base = 1L << 31;
        final Table data = TstUtils.testTable(
                i(base - 2, base, base + 1, (1L << 32) + 7, 3L << 32, (3L << 32) + 1).toTracking(),
                intCol("num", 1, 2, 2, 3, 5, 8));
        final Table sorted = SortedColumnsAttribute.withOrderForColumn(data, "num", SortingOrder.Ascending);
        for (final Table t : new Table[] {data, sorted}) {
            assertEquals(1, seek(t, "num", 2, 0, false, false, false));
            assertEquals(2, seek(t, "num", 2, 1, false, false, false));
            assertEquals(1, seek(t, "num", 2, 2, false, false, false));
            assertEquals(2, seek(t, "num", 2, 1, false, false, true));
            assertEquals(3, seek(t, "num", 3, 0, false, false, false));
            assertEquals(4, seek(t, "num", 5, 0, false, false, true));
            assertEquals(5, seek(t, "num", 8, 5, false, false, false));
            assertEquals(-1, seek(t, "num", 4, 0, false, false, false));
        }
        assertSortedMatchesScan(sorted, "num", 0, 1, 2, 3, 4, 5, 8, 9);
    }

    @Test
    public void seekDuringUpdateUsesPreviousState() {
        final Table data = TstUtils.testRefreshingTable(i(10, 20, 30).toTracking(),
                stringCol("S", "a", "b", "c"));
        final Table sorted = SortedColumnsAttribute.withOrderForColumn(data, "S", SortingOrder.Ascending);
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        try (final SafeCloseable ignored = updateGraph::completeCycleForUnitTests) {
            updateGraph.startCycleForUnitTests(false);
            TstUtils.removeRows(data, i(10));
            for (final Table t : new Table[] {data, sorted}) {
                assertEquals(2, seek(t, "S", "c", 0, false, false, false));
                assertEquals(2, seek(t, "S", "c", 0, false, true, false));
                assertEquals(0, seek(t, "S", "a", 2, false, false, false));
                assertEquals(1, seek(t, "S", "B", 0, true, false, true));
            }
            updateGraph.markSourcesRefreshedForUnitTests();
        }

        for (final Table t : new Table[] {data, sorted}) {
            assertEquals(1, seek(t, "S", "c", 0, false, false, false));
            assertEquals(-1, seek(t, "S", "a", 0, false, false, false));
            assertEquals(0, seek(t, "S", "B", 1, true, false, true));
        }
    }
}
