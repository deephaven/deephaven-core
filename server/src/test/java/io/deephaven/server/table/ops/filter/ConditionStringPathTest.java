//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.table.ops.filter;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.proto.backplane.grpc.CaseSensitivity;
import io.deephaven.proto.backplane.grpc.CompareCondition.CompareOperation;
import io.deephaven.proto.backplane.grpc.Condition;
import io.deephaven.proto.backplane.grpc.Reference;
import io.deephaven.proto.backplane.grpc.Value;
import io.deephaven.server.table.ops.FilterTableGrpcImpl;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.and;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.compare;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.invoke;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.literal;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.not;
import static io.deephaven.server.table.ops.filter.FilterTestUtils.reference;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pins the rows kept by each gRPC {@link Condition} that the server prints back to a string and compiles as a formula
 * filter, directly or as the failover of a match or range filter. Each goes through the same normalization as
 * {@link FilterTableGrpcImpl}, so a formula backend that breaks this path fails here.
 */
public class ConditionStringPathTest {

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    /** Row 2 is null in every column; D is NaN in row 3. */
    private static Table source() {
        return TableTools.newTable(
                stringCol("S", "a", "b", null, "B"),
                intCol("I", 1, 2, NULL_INT, 3),
                intCol("J", 1, 0, NULL_INT, 4),
                doubleCol("D", 1.0, 2.5, NULL_DOUBLE, Double.NaN));
    }

    /** {@code condition}, normalized and built as the gRPC filter handler does, keeps rows {@code expected}. */
    private static void assertRows(final Condition condition, final Long... expected) {
        final Table source = source();
        final Condition finished = FilterTableGrpcImpl.finishConditions(List.of(condition)).get(0);
        final String printed = FilterPrinter.print(finished);
        final List<Long> rows = new ArrayList<>();
        try {
            source.where(FilterFactory.makeFilter(source.getDefinition(), finished)).getRowSet()
                    .forAllRowKeys(rows::add);
        } catch (final RuntimeException e) {
            throw new AssertionError(printed + " threw", e);
        }
        assertEquals(printed, List.of(expected), rows);
    }

    private static Condition isNull(final String column) {
        return NormalizeFilterUtil.doIsNull(Reference.newBuilder().setColumnName(column).build());
    }

    private static Condition compareIgnoreCase(final CompareOperation operation, final Value lhs, final Value rhs) {
        return compare(operation, CaseSensitivity.IGNORE_CASE, lhs, rhs);
    }

    @Test
    public void isNullAndItsNegation() {
        assertRows(isNull("S"), 2L);
        assertRows(isNull("I"), 2L);
        assertRows(isNull("D"), 2L);
        assertRows(not(isNull("S")), 0L, 1L, 3L);
        assertRows(not(isNull("I")), 0L, 1L, 3L);
    }

    @Test
    public void invokeOnAReference() {
        final Condition startsWithA = invoke("startsWith", reference("S"), literal("a"));
        assertRows(and(not(isNull("S")), startsWithA), 0L);
        assertRows(and(not(isNull("S")), not(startsWithA)), 1L, 3L);
    }

    // The server adds no null check for a method invoked on a reference; the client must.
    @Test
    public void invokeOnANullReferenceThrows() {
        try {
            assertRows(invoke("startsWith", reference("S"), literal("a")));
            fail("S.startsWith(\"a\") on a null S: nothing thrown");
        } catch (final AssertionError e) {
            Throwable cause = e.getCause();
            while (cause != null && !(cause instanceof NullPointerException)) {
                cause = cause.getCause();
            }
            assertTrue("S.startsWith(\"a\") on a null S: expected a NullPointerException cause, got " + e,
                    cause != null);
        }
    }

    @Test
    public void invokeAStaticMethod() {
        assertRows(invoke("isNaN", null, reference("D")), 3L);
        assertRows(invoke("isNull", null, reference("I")), 2L);
    }

    // Normalized to equalsIgnoreCase with a null check on each reference.
    @Test
    public void equalsIgnoringCase() {
        assertRows(compareIgnoreCase(CompareOperation.EQUALS, reference("S"), literal("b")), 1L, 3L);
        assertRows(compareIgnoreCase(CompareOperation.EQUALS, literal("b"), reference("S")), 1L, 3L);
        assertRows(compareIgnoreCase(CompareOperation.EQUALS, reference("S"), reference("S")), 0L, 1L, 2L, 3L);
    }

    // Printed as "I == J" and so on; the match or range filter fails over to a formula filter. Null equals null.
    @Test
    public void compareTwoReferences() {
        assertRows(compare(CompareOperation.EQUALS, reference("I"), reference("J")), 0L, 2L);
        assertRows(compare(CompareOperation.NOT_EQUALS, reference("I"), reference("J")), 1L, 3L);
        assertRows(compare(CompareOperation.LESS_THAN, reference("I"), reference("J")), 3L);
        assertRows(compare(CompareOperation.GREATER_THAN_OR_EQUAL, reference("I"), reference("J")), 0L, 1L, 2L);
    }

    @Test
    public void compareTwoLiterals() {
        assertRows(compare(CompareOperation.LESS_THAN, literal(1), literal(2)), 0L, 1L, 2L, 3L);
        assertRows(compare(CompareOperation.LESS_THAN, literal(2), literal(1)));
        assertRows(compare(CompareOperation.EQUALS, literal(1), literal(1)), 0L, 1L, 2L, 3L);
        assertRows(compare(CompareOperation.EQUALS, literal("a"), literal("a")), 0L, 1L, 2L, 3L);
    }
}
