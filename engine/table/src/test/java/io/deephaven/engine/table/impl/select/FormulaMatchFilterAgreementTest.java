//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import org.junit.Test;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static io.deephaven.engine.util.TableTools.booleanCol;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.util.QueryConstants.NULL_CHAR;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static io.deephaven.util.QueryConstants.NULL_LONG;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * Pins that {@code where("Col == v")} and {@code where("Col in v")} (both {@code MatchFilter} today) keep the same rows
 * as each other, as the mirrored {@code v == Col}, and as the same comparison in a {@link ConditionFilter}; likewise
 * {@code !=} and {@code not in}. Also pins where they differ by design: NaN, and literals of another type.
 */
public class FormulaMatchFilterAgreementTest extends FormulaBackendTestBase {

    // Row 2 is null in every column; D's row 3 is NaN.
    private static Table source() {
        return TableTools.newTable(stringCol("S", "a", "b", null, "B"), charCol("C", 'a', 'b', NULL_CHAR, 'B'),
                intCol("I", 1, 2, NULL_INT, 3), longCol("L", 1, 2, NULL_LONG, 3),
                doubleCol("D", 1.0, 2.5, NULL_DOUBLE, Double.NaN), booleanCol("B", true, false, null, true));
    }

    private static List<Long> complement(final List<Long> kept) {
        return LongStream.range(0, 4).boxed().filter(p -> !kept.contains(p)).collect(Collectors.toList());
    }

    private static void assertAgree(final String col, final String literal, final Long... expected) {
        final List<Long> kept = List.of(expected);
        final Table source = source();
        for (final String filter : List.of(col + " == " + literal, col + " in " + literal, literal + " == " + col)) {
            assertEquals(filter, kept, wherePositions(source, filter));
        }
        assertEquals("ConditionFilter " + col + " == " + literal, kept,
                filterPositions(source, col + " == " + literal));
        final List<Long> rest = complement(kept);
        for (final String filter : List.of(col + " != " + literal, col + " not in " + literal)) {
            assertEquals(filter, rest, wherePositions(source, filter));
        }
        assertEquals("ConditionFilter " + col + " != " + literal, rest,
                filterPositions(source, col + " != " + literal));
    }

    @Test
    public void eachTypeAgrees() {
        assertAgree("S", "`b`", 1L);
        assertAgree("S", "`B`", 3L);
        assertAgree("C", "'b'", 1L);
        assertAgree("I", "2", 1L);
        assertAgree("L", "2", 1L);
        assertAgree("D", "2.5", 1L);
        assertAgree("B", "true", 0L, 3L);
        assertAgree("B", "false", 1L);
    }

    @Test
    public void nullsAgree() {
        for (final String col : List.of("S", "C", "I", "L", "D", "B")) {
            assertAgree(col, "null", 2L);
        }
        assertAgree("I", "NULL_INT", 2L);
        assertAgree("D", "NULL_DOUBLE", 2L);
    }

    @Test
    public void severalValuesAgreeWithOr() {
        final Table source = source();
        assertEquals(List.of(0L, 1L), wherePositions(source, "S in `a`, `b`"));
        assertEquals(List.of(0L, 1L), filterPositions(source, "S == `a` || S == `b`"));
        assertEquals(List.of(0L, 1L), wherePositions(source, "I in 1, 2"));
        assertEquals(List.of(0L, 1L), filterPositions(source, "I == 1 || I == 2"));
        assertEquals(List.of(1L, 3L), wherePositions(source, "S icase in `b`"));
    }

    // By design: == follows IEEE 754 (NaN equals nothing), in matches NaN.
    @Test
    public void nanEqualsIsIeeeInMatches() {
        final Table source = source();
        assertEquals(List.of(), wherePositions(source, "D == NaN"));
        assertEquals(List.of(), wherePositions(source, "NaN == D"));
        assertEquals(List.of(0L, 1L, 2L, 3L), wherePositions(source, "D != NaN"));
        assertEquals(List.of(), filterPositions(source, "D == Double.NaN"));
        assertEquals(List.of(3L), wherePositions(source, "D in NaN"));
        assertEquals(List.of(0L, 1L, 2L), wherePositions(source, "D not in NaN"));
    }

    // By design: == with a literal the column type cannot take gives the ConditionFilter's answer; in rejects it.
    @Test
    public void otherTypeLiteralEqualsFallsBackInRejects() {
        final Table source = source();
        for (final Object[] c : new Object[][] {{"I", "1.5", List.of()}, {"I", "2.0", List.of(1L)},
                {"I", "2L", List.of(1L)}, {"L", "2L", List.of(1L)}, {"I", "`2`", List.of()}, {"S", "2", List.of()},
                {"C", "`b`", List.of()}}) {
            final String eq = c[0] + " == " + c[1];
            assertEquals(eq, c[2], wherePositions(source, eq));
            assertEquals("mirrored " + eq, c[2], wherePositions(source, c[1] + " == " + c[0]));
            assertEquals("ConditionFilter " + eq, c[2], filterPositions(source, eq));
            for (final String op : List.of(" in ", " not in ")) {
                assertThrows(c[0] + op + c[1], IllegalArgumentException.class,
                        () -> wherePositions(source, c[0] + op + c[1]));
            }
        }
    }
}
