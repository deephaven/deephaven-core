//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.hierarchicaltable;

import io.deephaven.api.agg.Aggregation;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.util.TableTools;
import io.deephaven.proto.backplane.grpc.Condition;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.HierarchicalTableApplyRequest;
import io.deephaven.proto.backplane.grpc.HierarchicalTableApplyResponse;
import io.deephaven.proto.backplane.grpc.HierarchicalTableServiceGrpc;
import io.deephaven.proto.backplane.grpc.InvokeCondition;
import io.deephaven.proto.backplane.grpc.Literal;
import io.deephaven.proto.backplane.grpc.Reference;
import io.deephaven.proto.backplane.grpc.RollupNodeType;
import io.deephaven.proto.backplane.grpc.SearchCondition;
import io.deephaven.proto.backplane.grpc.Selectable;
import io.deephaven.proto.backplane.grpc.Ticket;
import io.deephaven.proto.backplane.grpc.UpdateViewRequest;
import io.deephaven.proto.backplane.grpc.Value;
import io.deephaven.proto.util.ExportTicketHelper;
import io.deephaven.server.session.SessionState.ExportObject;
import io.deephaven.server.table.ops.GrpcTableOperationTestBase;
import io.grpc.Status.Code;
import io.grpc.StatusRuntimeException;
import org.junit.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.failBecauseExceptionWasNotThrown;

/**
 * {@code HierarchicalTableService#apply} on a rollup must validate each update view and format view against the
 * definition of the node it is recorded on, and each filter against the source definition, because those are the
 * definitions the engine compiles them against.
 * <p>
 * The rollup used here gives two names a different type in the source than in the aggregated nodes:
 * <ul>
 * <li>{@code A} is a {@code String} in the source and an {@code ArrayList} in the aggregated nodes
 * ({@code AggFirst("A = L")}).</li>
 * <li>{@code C} is an {@code ArrayList} in the source and a {@code String} in the aggregated nodes
 * ({@code AggFirst("C = S")}).</li>
 * </ul>
 * The parsed validator permits {@code String.contains} and forbids {@code ArrayList.contains}, so validating against
 * the wrong definition admits a call that the engine compiles as {@code ArrayList.contains}.
 */
public class RollupApplyValidationTest extends GrpcTableOperationTestBase<HierarchicalTableApplyRequest> {

    private static final Ticket RESULT = ExportTicketHelper.wrapExportIdInTicket(1);

    @Override
    public ExportedTableCreationResponse send(HierarchicalTableApplyRequest request) {
        // Not used; apply returns a HierarchicalTableApplyResponse rather than an ExportedTableCreationResponse.
        throw new UnsupportedOperationException();
    }

    private HierarchicalTableApplyResponse apply(HierarchicalTableApplyRequest request) {
        return HierarchicalTableServiceGrpc.newBlockingStub(channel().channel()).apply(request);
    }

    private Ticket rollupTicket(final boolean includeConstituents) {
        final Table source = TableTools.emptyTable(10).update(
                "Key = ii % 2",
                "I = ii",
                "A = `abc`",
                "L = new java.util.ArrayList()",
                "S = `xyz`",
                "C = new java.util.ArrayList()");
        final RollupTable rollup = source.rollup(
                List.of(Aggregation.AggFirst("A = L", "C = S"), Aggregation.AggSum("Total = I")),
                includeConstituents, "Key");
        final ExportObject<RollupTable> export = authenticatedSessionState().newServerSideExport(rollup);
        return export.getExportId();
    }

    private static UpdateViewRequest view(final String raw, final RollupNodeType nodeType) {
        return UpdateViewRequest.newBuilder()
                .setColumnSpec(Selectable.newBuilder().setRaw(raw).build())
                .setNodeType(nodeType)
                .build();
    }

    private static Condition invoke(final String column, final String method, final String stringArgument) {
        return Condition.newBuilder()
                .setInvoke(InvokeCondition.newBuilder()
                        .setMethod(method)
                        .setTarget(Value.newBuilder()
                                .setReference(Reference.newBuilder().setColumnName(column).build())
                                .build())
                        .addArguments(Value.newBuilder()
                                .setLiteral(Literal.newBuilder().setStringValue(stringArgument).build())
                                .build())
                        .build())
                .build();
    }

    private HierarchicalTableApplyRequest.Builder request(final boolean includeConstituents) {
        return HierarchicalTableApplyRequest.newBuilder()
                .setResultHierarchicalTableId(RESULT)
                .setInputHierarchicalTableId(rollupTicket(includeConstituents));
    }

    private void assertAccepted(final HierarchicalTableApplyRequest request) {
        assertThat(apply(request)).isNotNull();
        release(RESULT);
    }

    private void assertRejected(final HierarchicalTableApplyRequest request) {
        try {
            apply(request);
            release(RESULT);
            failBecauseExceptionWasNotThrown(StatusRuntimeException.class);
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Code.INVALID_ARGUMENT);
        }
    }

    @Test
    public void aggregatedUpdateViewValidatedAgainstAggregatedNodeType() {
        assertRejected(request(false)
                .addUpdateViews(view("X = A.contains(`x`)", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void constituentUpdateViewValidatedAgainstConstituentNodeType() {
        // In the constituent nodes, C is the source's ArrayList.
        assertRejected(request(true)
                .addUpdateViews(view("X = C.contains(`x`)", RollupNodeType.CONSTITUENT))
                .build());
    }

    @Test
    public void aggregatedFormatViewValidatedAgainstAggregatedNodeType() {
        assertRejected(request(false)
                .addFormatViews(view("A = A.contains(`x`) ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void formatViewValidatedAfterUpdateViewsOfTheSameRequest() {
        // S is a String in the source, but not an aggregated column until the update view makes it an ArrayList.
        assertRejected(request(false)
                .addUpdateViews(view("S = A", RollupNodeType.AGGREGATED))
                .addFormatViews(view("S = S.contains(`x`) ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void updateViewCannotReadFormattingColumnOfEarlierApply() {
        // the engine applies update views before formats, so a formatting column is not an update view input
        final HierarchicalTableApplyResponse formatted = apply(request(false)
                .addFormatViews(view("Total = Total > 10 ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .build());
        assertThat(formatted).isNotNull();
        final Ticket secondResult = ExportTicketHelper.wrapExportIdInTicket(2);
        try {
            apply(HierarchicalTableApplyRequest.newBuilder()
                    .setResultHierarchicalTableId(secondResult)
                    .setInputHierarchicalTableId(RESULT)
                    .addUpdateViews(view("X = Total__TABLE_STYLE_FORMAT + 1L", RollupNodeType.AGGREGATED))
                    .build());
            release(secondResult);
            failBecauseExceptionWasNotThrown(StatusRuntimeException.class);
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Code.INVALID_ARGUMENT);
        } finally {
            release(RESULT);
        }
    }

    @Test
    public void constituentUpdateViewCanReadSourceFormattingColumn() {
        final Table source = TableTools.emptyTable(10).update("Key = ii % 2", "I = ii")
                .formatColumns("I = I > 2 ? `RED` : `GREEN`");
        final RollupTable rollup = source.rollup(List.of(Aggregation.AggSum("Total = I")), true, "Key");
        final Ticket input = authenticatedSessionState().newServerSideExport(rollup).getExportId();
        assertAccepted(HierarchicalTableApplyRequest.newBuilder()
                .setResultHierarchicalTableId(RESULT)
                .setInputHierarchicalTableId(input)
                .addUpdateViews(view("X = I__TABLE_STYLE_FORMAT + 1L", RollupNodeType.CONSTITUENT))
                .build());
    }

    @Test
    public void updateViewCanReadUpdateViewOfEarlierApply() {
        final HierarchicalTableApplyResponse first = apply(request(false)
                .addUpdateViews(view("Doubled = Total * 2", RollupNodeType.AGGREGATED))
                .build());
        assertThat(first).isNotNull();
        final Ticket secondResult = ExportTicketHelper.wrapExportIdInTicket(2);
        try {
            assertThat(apply(HierarchicalTableApplyRequest.newBuilder()
                    .setResultHierarchicalTableId(secondResult)
                    .setInputHierarchicalTableId(RESULT)
                    .addUpdateViews(view("Quadrupled = Doubled * 2", RollupNodeType.AGGREGATED))
                    .build())).isNotNull();
            release(secondResult);
        } finally {
            release(RESULT);
        }
    }

    @Test
    public void redefinedUpdateViewIsValidated() {
        // the first X is replaced by the second, but the engine still evaluates it
        assertRejected(request(false)
                .addUpdateViews(view("X = A.contains(`x`)", RollupNodeType.AGGREGATED))
                .addUpdateViews(view("X = 1", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void redefinedUpdateViewsSucceed() {
        assertAccepted(request(false)
                .addUpdateViews(view("X = Total", RollupNodeType.AGGREGATED))
                .addUpdateViews(view("X = X * 2", RollupNodeType.AGGREGATED))
                .addUpdateViews(view("S = `abc`", RollupNodeType.AGGREGATED))
                .addUpdateViews(view("S = S.length() + X", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void aggregatedFormatViewWithCrossRowDependenciesRejected() {
        // a format with constant-offset array access is recompiled from a rewritten formula when it is applied
        assertRejected(request(false)
                .addFormatViews(view("Total = Total_[i - 1] > 0 ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void constituentFormatViewWithCrossRowDependenciesRejected() {
        assertRejected(request(true)
                .addFormatViews(view("I = I_.size() > 1 ? `RED` : `GREEN`", RollupNodeType.CONSTITUENT))
                .build());
    }

    private static Condition search(final String searchString) {
        return Condition.newBuilder()
                .setSearch(SearchCondition.newBuilder().setSearchString(searchString).build())
                .build();
    }

    @Test
    public void searchExpandsOverGroupByColumnsOnly() {
        // Exchange is a String in the source: an aggregation input of the first rollup, and a column that the second
        // rollup does not aggregate. A search must not use it in either.
        final Table source = TableTools.newTable(
                TableTools.stringCol("Sym", "abc", "abc", "xyz"),
                TableTools.stringCol("Exchange", "abc", "NYSE", "abc"),
                TableTools.intCol("Size", 1, 2, 3));
        final List<RollupTable> rollups = List.of(
                source.rollup(List.of(Aggregation.AggCountDistinct("Exchange"), Aggregation.AggSum("Size")), false,
                        "Sym"),
                source.rollup(List.of(Aggregation.AggSum("Size")), false, "Sym"));
        for (int ii = 0; ii < rollups.size(); ++ii) {
            final RollupTable rollup = rollups.get(ii);
            final Ticket input = authenticatedSessionState().newServerSideExport(rollup).getExportId();
            final Ticket result = ExportTicketHelper.wrapExportIdInTicket(2 + ii);
            assertThat(apply(HierarchicalTableApplyRequest.newBuilder()
                    .setResultHierarchicalTableId(result)
                    .setInputHierarchicalTableId(input)
                    .addFilters(search("abc"))
                    .build())).isNotNull();
            try {
                final RollupTable filtered =
                        authenticatedSessionState().<RollupTable>getExport(result, "result").get();
                // filtering the group-by columns keeps the source; any other filter re-aggregates a filtered source
                assertThat(filtered.getSource()).isSameAs(rollup.getSource());
            } finally {
                release(result);
            }
        }
    }

    @Test
    public void filterValidatedAgainstSourceDefinition() {
        assertRejected(request(false)
                .addFilters(invoke("C", "contains", "x"))
                .build());
    }

    @Test
    public void updateViewOnAggregationOutputSucceeds() {
        assertAccepted(request(false)
                .addUpdateViews(view("Doubled = Total * 2", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void formatViewsOnUpdateViewOutputSucceed() {
        assertAccepted(request(false)
                .addUpdateViews(view("Doubled = Total * 2", RollupNodeType.AGGREGATED))
                .addFormatViews(view("Doubled = Doubled > 10 ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .addFormatViews(view("Total = Decimal(`0.00`)", RollupNodeType.AGGREGATED))
                .build());
    }

    @Test
    public void stringMethodsOnStringColumnsSucceed() {
        assertAccepted(request(true)
                .addUpdateViews(view("X = C.contains(`x`)", RollupNodeType.AGGREGATED))
                .addUpdateViews(view("X = A.contains(`x`)", RollupNodeType.CONSTITUENT))
                .addFormatViews(view("C = C.contains(`x`) ? `RED` : `GREEN`", RollupNodeType.AGGREGATED))
                .addFilters(invoke("A", "contains", "x"))
                .build());
    }
}
