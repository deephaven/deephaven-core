//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.table.ops.filter;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import io.deephaven.proto.backplane.grpc.Aggregation;
import io.deephaven.proto.backplane.grpc.Aggregation.AggregationCount;
import io.deephaven.proto.backplane.grpc.CompareCondition;
import io.deephaven.proto.backplane.grpc.Condition;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.FilterTableRequest;
import io.deephaven.proto.backplane.grpc.HierarchicalTableApplyRequest;
import io.deephaven.proto.backplane.grpc.HierarchicalTableServiceGrpc;
import io.deephaven.proto.backplane.grpc.InvokeCondition;
import io.deephaven.proto.backplane.grpc.Literal;
import io.deephaven.proto.backplane.grpc.Reference;
import io.deephaven.proto.backplane.grpc.RollupRequest;
import io.deephaven.proto.backplane.grpc.TableReference;
import io.deephaven.proto.backplane.grpc.TableServiceGrpc;
import io.deephaven.proto.backplane.grpc.Ticket;
import io.deephaven.proto.backplane.grpc.TreeRequest;
import io.deephaven.proto.backplane.grpc.Value;
import io.deephaven.proto.util.ExportTicketHelper;
import io.deephaven.server.table.ops.GrpcTableOperationTestBase;
import io.grpc.Status.Code;
import io.grpc.StatusRuntimeException;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * A structured filter is printed as formula text, with its literals escaped. Its column references and method names
 * must be names, so that no filter path, table or hierarchical, compiles code the validator did not see.
 */
public class StructuredFilterNamesTest extends GrpcTableOperationTestBase<FilterTableRequest> {
    private static final String PROPERTY = "StructuredFilterNamesTest.hiddenCodeRan";
    // A quoted string whose unicode escapes, once translated, end it early and call System.setProperty.
    private static final String HIDDEN = "\"\\u0022 || System.setProperty(\\u0022" + PROPERTY
            + "\\u0022, \\u0022ran\\u0022) != null || \\u0022\\u0022 == \\u0022\"";

    private int nextExportId = 1;

    @Override
    public ExportedTableCreationResponse send(final FilterTableRequest request) {
        return TableServiceGrpc.newBlockingStub(channel().channel()).filter(request);
    }

    private Ticket nextTicket() {
        return ExportTicketHelper.wrapExportIdInTicket(nextExportId++);
    }

    private Ticket sourceTicket() {
        final Table source = TableTools.emptyTable(2).update("G = `g`", "ID = (int) i",
                "Parent = i == 0 ? NULL_INT : 0", "T = DateTimeUtils.epochNanosToInstant(0)");
        return authenticatedSessionState().newServerSideExport(source).getExportId();
    }

    private void filterTable(final Condition condition) {
        send(FilterTableRequest.newBuilder()
                .setResultId(nextTicket())
                .setSourceId(TableReference.newBuilder().setTicket(sourceTicket()))
                .addFilters(condition)
                .build());
    }

    private void filterRollup(final Condition condition) {
        final HierarchicalTableServiceGrpc.HierarchicalTableServiceBlockingStub stub =
                HierarchicalTableServiceGrpc.newBlockingStub(channel().channel());
        final Ticket rollup = nextTicket();
        stub.rollup(RollupRequest.newBuilder()
                .setResultRollupTableId(rollup)
                .setSourceTableId(sourceTicket())
                .addAggregations(Aggregation.newBuilder().setCount(AggregationCount.newBuilder().setColumnName("N")))
                .addGroupByColumns("G")
                .build());
        stub.apply(HierarchicalTableApplyRequest.newBuilder()
                .setInputHierarchicalTableId(rollup)
                .setResultHierarchicalTableId(nextTicket())
                .addFilters(condition)
                .build());
    }

    private void filterTree(final Condition condition) {
        final HierarchicalTableServiceGrpc.HierarchicalTableServiceBlockingStub stub =
                HierarchicalTableServiceGrpc.newBlockingStub(channel().channel());
        final Ticket tree = nextTicket();
        stub.tree(TreeRequest.newBuilder()
                .setResultTreeTableId(tree)
                .setSourceTableId(sourceTicket())
                .setIdentifierColumn("ID")
                .setParentIdentifierColumn("Parent")
                .build());
        stub.apply(HierarchicalTableApplyRequest.newBuilder()
                .setInputHierarchicalTableId(tree)
                .setResultHierarchicalTableId(nextTicket())
                .addFilters(condition)
                .build());
    }

    private static Value reference(final String name) {
        return Value.newBuilder().setReference(Reference.newBuilder().setColumnName(name)).build();
    }

    private static Value string(final String value) {
        return Value.newBuilder().setLiteral(Literal.newBuilder().setStringValue(value)).build();
    }

    private static Value number(final long value) {
        return Value.newBuilder().setLiteral(Literal.newBuilder().setLongValue(value)).build();
    }

    private static Condition equal(final Value lhs, final Value rhs) {
        return Condition.newBuilder().setCompare(CompareCondition.newBuilder()
                .setOperation(CompareCondition.CompareOperation.EQUALS).setLhs(lhs).setRhs(rhs)).build();
    }

    private static Condition invoke(final String method, final Value target) {
        return Condition.newBuilder().setInvoke(InvokeCondition.newBuilder().setMethod(method).setTarget(target))
                .build();
    }

    /** Runs a filter request: "accepted", or "rejected " and the status code, noting if the hidden code ran. */
    private String outcome(final Consumer<Condition> path, final Condition condition) {
        System.clearProperty(PROPERTY);
        String outcome;
        try {
            path.accept(condition);
            outcome = "accepted";
        } catch (StatusRuntimeException e) {
            outcome = "rejected " + e.getStatus().getCode();
        }
        if (System.clearProperty(PROPERTY) != null) {
            outcome += ", and the hidden code ran";
        }
        return outcome;
    }

    @Test
    public void testNonNameIsRejected() {
        final Condition onTimestamp = equal(reference("T"), reference(HIDDEN));
        final Condition onGroupBy = equal(reference("G"), reference(HIDDEN));
        final Condition reversed = equal(reference(HIDDEN), reference("T"));
        final Condition method = invoke("toString() + " + HIDDEN + ".isEmpty", reference("G"));
        final List<Object[]> cases = List.of(
                new Object[] {"table", (Consumer<Condition>) this::filterTable, onTimestamp},
                new Object[] {"table reversed", (Consumer<Condition>) this::filterTable, reversed},
                new Object[] {"table method", (Consumer<Condition>) this::filterTable, method},
                // T is not in the rollup's aggregated node definition, but the engine filters the source on it.
                new Object[] {"rollup", (Consumer<Condition>) this::filterRollup, onTimestamp},
                new Object[] {"rollup group-by", (Consumer<Condition>) this::filterRollup, onGroupBy},
                new Object[] {"rollup method", (Consumer<Condition>) this::filterRollup, method},
                new Object[] {"tree", (Consumer<Condition>) this::filterTree, onTimestamp},
                new Object[] {"tree method", (Consumer<Condition>) this::filterTree, method});
        final List<String> mismatches = new ArrayList<>();
        for (final Object[] testCase : cases) {
            @SuppressWarnings("unchecked")
            final String outcome = outcome((Consumer<Condition>) testCase[1], (Condition) testCase[2]);
            if (!outcome.equals("rejected " + Code.INVALID_ARGUMENT)) {
                mismatches.add(testCase[0] + ": expected rejected " + Code.INVALID_ARGUMENT + ", got " + outcome);
            }
        }
        Assert.assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }

    @Test
    public void testNamesAreAccepted() {
        final Condition onTimestamp = equal(reference("T"), string("x"));
        final Condition onGroupBy = equal(reference("G"), string("g"));
        final Condition columns = equal(reference("ID"), reference("Parent"));
        final Condition method = invoke("isEmpty", reference("G"));
        final List<Object[]> cases = List.of(
                new Object[] {"table", (Consumer<Condition>) this::filterTable, onTimestamp},
                new Object[] {"table columns", (Consumer<Condition>) this::filterTable, columns},
                new Object[] {"table method", (Consumer<Condition>) this::filterTable, method},
                new Object[] {"table row variable i", (Consumer<Condition>) this::filterTable,
                        equal(reference("i"), number(1))},
                new Object[] {"table row variable ii", (Consumer<Condition>) this::filterTable,
                        equal(reference("ii"), number(1))},
                new Object[] {"table row variable k", (Consumer<Condition>) this::filterTable,
                        equal(reference("k"), number(1))},
                new Object[] {"rollup", (Consumer<Condition>) this::filterRollup, onTimestamp},
                new Object[] {"rollup group-by", (Consumer<Condition>) this::filterRollup, onGroupBy},
                new Object[] {"tree", (Consumer<Condition>) this::filterTree, onTimestamp},
                new Object[] {"tree method", (Consumer<Condition>) this::filterTree, method});
        final List<String> mismatches = new ArrayList<>();
        for (final Object[] testCase : cases) {
            @SuppressWarnings("unchecked")
            final String outcome = outcome((Consumer<Condition>) testCase[1], (Condition) testCase[2]);
            if (!outcome.equals("accepted")) {
                mismatches.add(testCase[0] + ": expected accepted, got " + outcome);
            }
        }
        Assert.assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }
}
