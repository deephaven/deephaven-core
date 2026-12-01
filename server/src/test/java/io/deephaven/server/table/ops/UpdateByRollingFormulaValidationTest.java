//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.table.ops;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.TableReference;
import io.deephaven.proto.backplane.grpc.UpdateByRequest;
import io.deephaven.proto.backplane.grpc.UpdateByRequest.UpdateByOperation;
import io.deephaven.proto.backplane.grpc.UpdateByRequest.UpdateByOperation.UpdateByColumn;
import io.deephaven.proto.backplane.grpc.UpdateByRequest.UpdateByOperation.UpdateByColumn.UpdateBySpec;
import io.deephaven.proto.backplane.grpc.UpdateByRequest.UpdateByOperation.UpdateByColumn.UpdateBySpec.UpdateByRollingFormula;
import io.deephaven.proto.backplane.grpc.UpdateByWindowScale;
import io.deephaven.proto.backplane.grpc.UpdateByWindowScale.UpdateByWindowTicks;
import io.deephaven.proto.backplane.grpc.UpdateByWindowScale.UpdateByWindowTime;
import io.deephaven.proto.util.ExportTicketHelper;
import io.grpc.Status.Code;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Server-level regression tests for the {@code UpdateByGrpcImpl} rolling-formula validation, specifically the
 * param-token substitution used to build the string the
 * {@link io.deephaven.engine.validation.ColumnExpressionValidator} inspects. The validator must substitute the token
 * exactly as the engine's {@code BaseRollingFormulaOperator} does (via {@code FormulaUtil.replaceFormulaTokens} — a
 * literal, token-aware replace), NOT with {@code String.replaceAll}, which would treat the user-supplied token as a
 * regex.
 */
public class UpdateByRollingFormulaValidationTest extends GrpcTableOperationTestBase<UpdateByRequest> {

    @Override
    public ExportedTableCreationResponse send(UpdateByRequest request) {
        return channel().tableBlocking().updateBy(request);
    }

    private static UpdateByWindowScale ticksScale(double ticks) {
        return UpdateByWindowScale.newBuilder()
                .setTicks(UpdateByWindowTicks.newBuilder().setTicks(ticks).build())
                .build();
    }

    private static UpdateByWindowScale timeScale(String column, long nanos) {
        return UpdateByWindowScale.newBuilder()
                .setTime(UpdateByWindowTime.newBuilder().setColumn(column).setNanos(nanos).build())
                .build();
    }

    private UpdateByRequest rollingFormulaRequest(String formula, String paramToken, String matchPair) {
        return rollingFormulaRequest(TableTools.emptyTable(100).view("Key=ii % 2", "Value=(int)ii"),
                ticksScale(5), ticksScale(0), formula, paramToken, matchPair);
    }

    private UpdateByRequest rollingFormulaRequest(
            Table source,
            UpdateByWindowScale reverseWindowScale,
            UpdateByWindowScale forwardWindowScale,
            String formula,
            String paramToken,
            String matchPair) {
        final TableReference ref = ref(source);
        final UpdateByColumn.Builder column = UpdateByColumn.newBuilder()
                .setSpec(UpdateBySpec.newBuilder()
                        .setRollingFormula(UpdateByRollingFormula.newBuilder()
                                .setReverseWindowScale(reverseWindowScale)
                                .setForwardWindowScale(forwardWindowScale)
                                .setFormula(formula)
                                .setParamToken(paramToken)
                                .build())
                        .build());
        if (matchPair != null) {
            column.addMatchPairs(matchPair);
        }
        return UpdateByRequest.newBuilder()
                .setResultId(ExportTicketHelper.wrapExportIdInTicket(1))
                .setSourceId(ref)
                .addOperations(UpdateByOperation.newBuilder().setColumn(column.build()).build())
                .addGroupByColumns("Key")
                .build();
    }

    /**
     * A param token consisting of regex metacharacters ({@code .+}) that does not appear as a literal token in the
     * formula, paired with a forbidden-but-side-effect-free method ({@code Runtime.getRuntime()}) that runs
     * successfully if compiled. With the old {@code String.replaceAll} substitution, {@code .+} matches (and replaces)
     * the entire formula, so the validator inspects a benign column reference ({@code Out=Value}) and admits the
     * request; the engine then compiles and runs the untouched forbidden formula — a validation bypass. With
     * token-aware literal substitution, the token does not match, the validator inspects the real formula, and rejects
     * it. So this fails (the request succeeds) on the unfixed path and passes only once the bypass is closed.
     */
    @Test
    public void rollingFormulaRegexParamTokenDoesNotHideDisallowedExpression() {
        final UpdateByRequest request = rollingFormulaRequest(
                "Runtime.getRuntime().hashCode()", ".+", "Out=Value");
        // The validator runs at export time, so its rejection is sanitized to "Details Logged w/ID"; a synchronous
        // request error (e.g. a bad window scale) would surface with its raw message instead, so this also confirms
        // the failure is the deferred ColumnExpressionValidator rather than earlier request validation.
        assertError(request, Code.INVALID_ARGUMENT, "Details Logged w/ID");
    }

    /**
     * A benign rolling formula whose param token is a substring of an unrelated identifier in the formula
     * ({@code sum}); a naive {@code replaceAll} would corrupt {@code sum} into {@code s<input>m}, breaking validation
     * of an otherwise valid request. Token-aware substitution only replaces the standalone token, so this validates and
     * builds successfully.
     */
    @Test
    public void rollingFormulaTokenInsideIdentifierStillSucceeds() {
        final UpdateByRequest request = rollingFormulaRequest("sum(u)", "u", "Out=Value");
        final ExportedTableCreationResponse response = send(request);
        assertThat(response.getSuccess()).isTrue();
        release(response);
    }

    /**
     * The engine compiles a param-token formula against a definition that holds only the param column, so the name of a
     * group-by column in the formula resolves through the query scope, not to the column. Here the query scope binds
     * {@code Key} to a {@link StringBuilder}, whose {@code length()} the validator forbids, while the {@code Key}
     * column is a {@code String}, whose {@code length()} it permits. Validating against the group-by columns admits the
     * request; validating against the definition the engine compiles against rejects it.
     */
    @Test
    public void rollingFormulaGroupByColumnNameIsValidatedAsTheEngineResolvesIt() {
        getExecutionContext().getQueryScope().putParam("Key", new StringBuilder("abc"));
        final UpdateByRequest request = rollingFormulaRequest(
                TableTools.emptyTable(100).view("Key=ii % 2 == 0 ? `A` : `B`", "Value=(int)ii"),
                ticksScale(5), ticksScale(0), "sum(x) + Key.length()", "x", "Out=Value");
        assertError(request, Code.INVALID_ARGUMENT, "Details Logged w/ID");
    }

    /**
     * With a time-based window and no match pairs, the engine applies the formula to every column except the group-by
     * columns and the timestamp column. The formula {@code sum(x)} does not compile for the {@code Instant} timestamp
     * column, so validating that column would reject a request that the engine runs.
     */
    @Test
    public void rollingFormulaTimeWindowSkipsTimestampColumn() {
        final UpdateByRequest request = rollingFormulaRequest(
                TableTools.emptyTable(100).view("Key=ii % 2",
                        "Timestamp=DateTimeUtils.epochNanosToInstant(ii * 1_000_000_000L)", "Value=(int)ii"),
                timeScale("Timestamp", 5_000_000_000L), timeScale("Timestamp", 0), "sum(x)", "x", null);
        final ExportedTableCreationResponse response = send(request);
        assertThat(response.getSuccess()).isTrue();
        release(response);
    }
}
