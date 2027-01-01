//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.hierarchicaltable;

import com.google.rpc.Code;
import io.deephaven.api.ColumnName;
import io.deephaven.api.Selectable;
import io.deephaven.api.SortColumn;
import io.deephaven.api.Strings;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.filter.Filter;
import io.deephaven.auth.codegen.impl.HierarchicalTableServiceContextualAuthWiring;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.hierarchical.HierarchicalTable;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.hierarchical.TreeTable;
import io.deephaven.engine.table.impl.BaseGridAttributes;
import io.deephaven.engine.table.impl.by.AggregationProcessor;
import io.deephaven.engine.table.impl.hierarchical.RollupTableImpl;
import io.deephaven.engine.table.impl.perf.QueryPerformanceNugget;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.table.impl.select.ConditionFilter;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.engine.table.impl.select.SelectColumnFactory;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.util.TableTools;
import io.deephaven.qst.type.StringType;
import io.deephaven.vector.ObjectVector;
import io.deephaven.extensions.barrage.util.ExportUtil;
import io.deephaven.extensions.barrage.util.GrpcUtil;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.proto.backplane.grpc.*;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.server.auth.AuthorizationProvider;
import io.deephaven.server.grpc.Common;
import io.deephaven.server.grpc.GrpcErrorHelper;
import io.deephaven.server.session.*;
import io.deephaven.server.table.ops.AggregationAdapter;
import io.deephaven.server.table.ops.FilterTableGrpcImpl;
import io.deephaven.server.table.ops.filter.FilterFactory;
import io.deephaven.engine.validation.ColumnExpressionValidator;
import io.deephaven.util.SafeCloseable;
import io.grpc.stub.StreamObserver;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import javax.inject.Inject;
import java.lang.Object;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class HierarchicalTableServiceGrpcImpl extends HierarchicalTableServiceGrpc.HierarchicalTableServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(HierarchicalTableServiceGrpcImpl.class);

    private final TicketRouter ticketRouter;
    private final SessionService sessionService;
    private final HierarchicalTableServiceContextualAuthWiring authWiring;
    private final TicketResolver.Authorization authTransformation;
    @NotNull
    private final ColumnExpressionValidator columnExpressionValidator;

    private static class UpdateViewRequest {
        final Selectable columnSpec;
        final RollupTable.NodeType nodeType;

        UpdateViewRequest(final Selectable columnSpec, final RollupTable.NodeType nodeType) {
            this.columnSpec = columnSpec;
            this.nodeType = nodeType;
        }
    }

    @Inject
    public HierarchicalTableServiceGrpcImpl(
            @NotNull final TicketRouter ticketRouter,
            @NotNull final SessionService sessionService,
            @NotNull final AuthorizationProvider authorizationProvider,
            @NotNull final ColumnExpressionValidator columnExpressionValidator) {
        this.ticketRouter = ticketRouter;
        this.sessionService = sessionService;
        this.authWiring = authorizationProvider.getHierarchicalTableServiceContextualAuthWiring();
        this.authTransformation = authorizationProvider.getTicketResolverAuthorization();
        this.columnExpressionValidator = columnExpressionValidator;
    }

    @Override
    public void rollup(
            @NotNull final RollupRequest request,
            @NotNull final StreamObserver<RollupResponse> responseObserver) {
        validate(request);

        final SessionState session = sessionService.getCurrentSession();

        final String description = "HierarchicalTableService#rollup(table="
                + ticketRouter.getLogNameFor(request.getSourceTableId(), "sourceTableId") + ")";
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportObject<Table> sourceTableExport =
                    ticketRouter.resolve(session, request.getSourceTableId(), "sourceTableId");

            session.<RollupTable>newExport(request.getResultRollupTableId(), "resultRollupTableId")
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .require(sourceTableExport)
                    .onError(responseObserver)
                    .onSuccess((final RollupTable ignoredResult) -> GrpcUtil.safelyOnNextAndComplete(responseObserver,
                            RollupResponse.getDefaultInstance()))
                    .submit(() -> {
                        final Table sourceTable = sourceTableExport.get();

                        authWiring.checkPermissionRollup(session.getAuthContext(), request, List.of(sourceTable));

                        final Collection<? extends Aggregation> aggregations = request.getAggregationsList().stream()
                                .map(AggregationAdapter::adapt)
                                .collect(Collectors.toList());
                        final boolean includeConstituents = request.getIncludeConstituents();
                        final List<ColumnName> groupByColumns = request.getGroupByColumnsList().stream()
                                .map(ColumnName::of)
                                .collect(Collectors.toList());
                        validateRollupAggregations(request.getAggregationsList(), sourceTable, groupByColumns);
                        final RollupTable result = sourceTable.rollup(
                                aggregations, includeConstituents, groupByColumns);

                        return result;
                    });
        }
    }

    private static void validate(@NotNull final RollupRequest request) {
        GrpcErrorHelper.checkHasField(request, RollupRequest.RESULT_ROLLUP_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, RollupRequest.SOURCE_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        Common.validate(request.getResultRollupTableId());
        Common.validate(request.getSourceTableId());
        request.getAggregationsList().forEach(AggregationAdapter::validate);
    }

    /**
     * Run the user-supplied expressions in a rollup's aggregations through the {@link ColumnExpressionValidator},
     * mirroring the validation {@code AggregateGrpcImpl} performs for {@code TableService/Aggregate}. Only the two
     * rollup aggregation kinds that compile user expressions need checking: {@code AggCountWhere} (filters, compiled
     * against the source definition) and {@code AggFormula} (a formula selectable). {@code AggSpecFormula} is
     * unsupported in rollups, so it never reaches compilation.
     * <p>
     * A rollup compiles each formula once per level: {@code RollupTableImpl.rollupFromBase} reaggregates by
     * progressively shorter prefixes of the group-by columns (base level down to the empty-key root), and
     * {@code AggregationProcessor.prepareFormula} exposes every non-key column as a vector. Since that changes which
     * overload a method call resolves to (e.g. {@code String.compareTo} at a level where a key is scalar vs a vector
     * method once that key is dropped), each formula must be validated against every grouping prefix, not just the
     * base.
     */
    private void validateRollupAggregations(
            @NotNull final List<io.deephaven.proto.backplane.grpc.Aggregation> aggregations,
            @NotNull final Table sourceTable,
            @NotNull final List<ColumnName> groupByColumns) {
        // The per-level prototype definitions, shared across all formula aggregations; built lazily on first use.
        List<TableDefinition> formulaPrototypes = null;
        for (final io.deephaven.proto.backplane.grpc.Aggregation agg : aggregations) {
            if (agg.hasCountWhere()) {
                columnExpressionValidator.validateSelectFilters(
                        agg.getCountWhere().getFiltersList().toArray(String[]::new),
                        sourceTable.getDefinition());
            } else if (agg.hasFormula()) {
                final io.deephaven.proto.backplane.grpc.Selectable selectableGrpc = agg.getFormula().getSelectable();
                switch (selectableGrpc.getTypeCase()) {
                    case RAW: {
                        if (formulaPrototypes == null) {
                            formulaPrototypes = makeRollupFormulaPrototypes(sourceTable, groupByColumns);
                        }
                        final String raw = selectableGrpc.getRaw();
                        for (final TableDefinition prototype : formulaPrototypes) {
                            // A fresh SelectColumn per prototype; validateColumnExpressions initializes it against the
                            // definition, which is stateful and must not be shared across levels.
                            final SelectColumn selectColumn = SelectColumn.of(Selectable.parse(raw));
                            columnExpressionValidator.validateColumnExpressions(
                                    new SelectColumn[] {selectColumn}, new String[] {raw}, prototype);
                        }
                        break;
                    }
                    case TYPE_NOT_SET:
                        // No expression is present, so there is nothing to compile or validate.
                        break;
                    default:
                        // Reject unknown Selectable types rather than skipping them, so a newly added case cannot
                        // reach the engine without passing through the validator.
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                "Unsupported Selectable type (" + selectableGrpc.getTypeCase()
                                        + ") in rollup Aggregation formula.");
                }
            }
        }
    }

    /**
     * Build the formula-validation prototype definition for every rollup level, from the base (grouped by all
     * {@code groupByColumns}) down to the root (grouped by nothing). The levels mirror
     * {@code RollupTableImpl.rollupFromBase}, which reaggregates by progressively shorter prefixes of the group-by
     * columns.
     */
    private static List<TableDefinition> makeRollupFormulaPrototypes(
            @NotNull final Table sourceTable,
            @NotNull final List<ColumnName> groupByColumns) {
        final List<TableDefinition> prototypes = new ArrayList<>(groupByColumns.size() + 1);
        for (int prefixLength = groupByColumns.size(); prefixLength >= 0; --prefixLength) {
            prototypes.add(
                    makeRollupFormulaPrototype(sourceTable, groupByColumns.subList(0, prefixLength)).getDefinition());
        }
        return prototypes;
    }

    /**
     * Build the definition prototype the engine compiles a rollup formula against at a single level, matching
     * {@code AggregationProcessor}'s rollup formula preparation: the source grouped by {@code groupByColumns} (so
     * non-key columns are exposed as vectors), plus the engine's extra rollup formula columns
     * ({@code __FORMULA_DEPTH__} / {@code __FORMULA_KEYS__}), which formulas are permitted to reference.
     */
    private static Table makeRollupFormulaPrototype(
            @NotNull final Table sourceTable,
            @NotNull final Collection<ColumnName> groupByColumns) {
        final String depthName = AggregationProcessor.ROLLUP_FORMULA_DEPTH.name();
        final String keysName = AggregationProcessor.ROLLUP_FORMULA_KEYS.name();
        final Table grouped = TableTools.newTable(sourceTable.getDefinition()).groupBy(groupByColumns);
        // Mirror the engine's putAll(extraColumns): the synthetic columns replace any same-named source columns, so
        // drop those names before appending to avoid a duplicate-name failure in TableDefinition.of.
        final List<ColumnDefinition<?>> definitions = grouped.getDefinition().getColumnStream()
                .filter(cd -> !cd.getName().equals(depthName) && !cd.getName().equals(keysName))
                .collect(Collectors.toCollection(ArrayList::new));
        definitions.add(ColumnDefinition.ofInt(depthName));
        definitions.add(ColumnDefinition.of(keysName, ObjectVector.type(StringType.of())));
        return TableTools.newTable(TableDefinition.of(definitions));
    }

    @Override
    public void tree(
            @NotNull final TreeRequest request,
            @NotNull final StreamObserver<TreeResponse> responseObserver) {
        validate(request);

        final SessionState session = sessionService.getCurrentSession();

        final String description = "HierarchicalTableService#tree(table="
                + ticketRouter.getLogNameFor(request.getSourceTableId(), "sourceTableId") + ")";
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportObject<Table> sourceTableExport =
                    ticketRouter.resolve(session, request.getSourceTableId(), "sourceTableId");

            session.<TreeTable>newExport(request.getResultTreeTableId(), "resultTreeTableId")
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .require(sourceTableExport)
                    .onError(responseObserver)
                    .onSuccess((final TreeTable ignoredResult) -> GrpcUtil.safelyOnNextAndComplete(responseObserver,
                            TreeResponse.getDefaultInstance()))
                    .submit(() -> {
                        final Table sourceTable = sourceTableExport.get();

                        authWiring.checkPermissionTree(session.getAuthContext(), request, List.of(sourceTable));

                        final ColumnName identifierColumn = ColumnName.of(request.getIdentifierColumn());
                        final ColumnName parentIdentifierColumn = ColumnName.of(request.getParentIdentifierColumn());

                        final Table sourceTableToUse;
                        if (request.getPromoteOrphans()) {
                            sourceTableToUse = TreeTable.promoteOrphans(
                                    sourceTable, identifierColumn.name(), parentIdentifierColumn.name());
                        } else {
                            sourceTableToUse = sourceTable;
                        }

                        final TreeTable result = sourceTableToUse.tree(
                                identifierColumn.name(), parentIdentifierColumn.name());

                        return result;
                    });
        }
    }

    private static void validate(@NotNull final TreeRequest request) {
        GrpcErrorHelper.checkHasField(request, TreeRequest.RESULT_TREE_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, TreeRequest.SOURCE_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, TreeRequest.IDENTIFIER_COLUMN_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, TreeRequest.PARENT_IDENTIFIER_COLUMN_FIELD_NUMBER);
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        Common.validate(request.getResultTreeTableId());
        Common.validate(request.getSourceTableId());
    }

    @Override
    public void apply(
            @NotNull final HierarchicalTableApplyRequest request,
            @NotNull final StreamObserver<HierarchicalTableApplyResponse> responseObserver) {
        validate(request);

        final SessionState session = sessionService.getCurrentSession();

        final String description = "HierarchicalTableService#apply(table="
                + ticketRouter.getLogNameFor(request.getInputHierarchicalTableId(), "inputHierarchicalTableId") + ")";
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportObject<HierarchicalTable<?>> inputHierarchicalTableExport =
                    ticketRouter.resolve(session, request.getInputHierarchicalTableId(), "inputHierarchicalTableId");

            session.<HierarchicalTable<?>>newExport(request.getResultHierarchicalTableId(), "resultHierarchicalTableId")
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .require(inputHierarchicalTableExport)
                    .onError(responseObserver)
                    .onSuccess((final HierarchicalTable<?> ignoredResult) -> GrpcUtil.safelyOnNextAndComplete(
                            responseObserver,
                            HierarchicalTableApplyResponse.getDefaultInstance()))
                    .submit(() -> {
                        final HierarchicalTable<?> inputHierarchicalTable = inputHierarchicalTableExport.get();

                        authWiring.checkPermissionApply(session.getAuthContext(), request,
                                List.of(inputHierarchicalTable.getSource()));

                        if (request.getFiltersCount() == 0
                                && request.getSortsCount() == 0
                                && request.getUpdateViewsCount() == 0
                                && request.getFormatViewsCount() == 0) {
                            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "No operations specified");
                        }
                        final Collection<Condition> finishedConditions = request.getFiltersCount() == 0
                                ? null
                                : FilterTableGrpcImpl.finishConditions(request.getFiltersList());

                        final Collection<SortColumn> translatedSorts =
                                translateAndValidateSorts(request, (BaseGridAttributes<?, ?>) inputHierarchicalTable);

                        final HierarchicalTable<?> result;
                        if (inputHierarchicalTable instanceof RollupTable) {
                            final Collection<UpdateViewRequest> translatedUpdateViews = translateUpdateViews(request);
                            final Collection<UpdateViewRequest> translatedFormatViews = translateFormatViews(request);

                            // For a rollup table, we require format and update views to be applied to a specific node
                            // and will not translate from one to another.

                            RollupTable rollupTable = (RollupTable) inputHierarchicalTable;
                            // Order to follow is updateView, format, sort, filter. Each view is validated against the
                            // definition of the node it is recorded on, including the operations recorded before it.
                            if (translatedUpdateViews != null) {
                                // extract the Aggregated update views
                                final Collection<Selectable> aggregatedUpdateViews =
                                        updateViewsForNodeType(translatedUpdateViews, RollupTable.NodeType.Aggregated);
                                validateUpdateViews(aggregatedUpdateViews, ((RollupTableImpl) rollupTable)
                                        .getUpdateViewInputDefinition(RollupTable.NodeType.Aggregated));
                                final RollupTable.NodeOperationsRecorder aggregatedViews =
                                        rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                                                .updateView(aggregatedUpdateViews);
                                if (rollupTable.includesConstituents()) {
                                    // extract the Constituent update views
                                    final Collection<Selectable> constituentUpdateViews = updateViewsForNodeType(
                                            translatedUpdateViews, RollupTable.NodeType.Constituent);
                                    validateUpdateViews(constituentUpdateViews, ((RollupTableImpl) rollupTable)
                                            .getUpdateViewInputDefinition(RollupTable.NodeType.Constituent));

                                    final RollupTable.NodeOperationsRecorder constituentViews =
                                            rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Constituent)
                                                    .updateView(constituentUpdateViews);
                                    rollupTable = rollupTable.withNodeOperations(aggregatedViews, constituentViews);
                                } else {
                                    rollupTable = rollupTable.withNodeOperations(aggregatedViews);
                                }
                            }
                            if (translatedFormatViews != null) {
                                // extract the Aggregated format views
                                final String[] aggregatedFormatViews =
                                        formatViewsForNodeType(translatedFormatViews, RollupTable.NodeType.Aggregated);
                                validateFormatViews(aggregatedFormatViews,
                                        rollupTable.getNodeDefinition(RollupTable.NodeType.Aggregated));
                                final RollupTable.NodeOperationsRecorder aggregatedFormats =
                                        rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                                                .formatColumns(aggregatedFormatViews);
                                if (rollupTable.includesConstituents()) {
                                    // extract the Constituent format views
                                    final String[] constituentFormatViews = formatViewsForNodeType(
                                            translatedFormatViews, RollupTable.NodeType.Constituent);
                                    validateFormatViews(constituentFormatViews,
                                            rollupTable.getNodeDefinition(RollupTable.NodeType.Constituent));

                                    final RollupTable.NodeOperationsRecorder constituentViews =
                                            rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Constituent)
                                                    .formatColumns(constituentFormatViews);
                                    rollupTable = rollupTable.withNodeOperations(aggregatedFormats, constituentViews);
                                } else {
                                    rollupTable = rollupTable.withNodeOperations(aggregatedFormats);
                                }
                            }
                            if (finishedConditions != null) {
                                // RollupTableImpl.initializeAndValidateFilters compiles the filters against the source
                                // definition. A search expands over the group-by columns only: the other source columns
                                // are either aggregation inputs, which a rollup filter may not use, or would make the
                                // rollup re-aggregate the filtered source.
                                final TableDefinition sourceDefinition = rollupTable.getSource().getDefinition();
                                final Set<String> groupByColumns = rollupTable.getGroupByColumns().stream()
                                        .map(ColumnName::name).collect(Collectors.toSet());
                                final TableDefinition searchDefinition = TableDefinition.of(sourceDefinition
                                        .getColumnStream()
                                        .filter(cd -> groupByColumns.contains(cd.getName()))
                                        .collect(Collectors.toList()));
                                final Collection<? extends WhereFilter> filters =
                                        makeWhereFilters(finishedConditions, searchDefinition, sourceDefinition);
                                RollupTableImpl.initializeAndValidateFilters(
                                        rollupTable.getSource(),
                                        rollupTable.getAggregations(),
                                        filters,
                                        message -> Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, message));
                                rollupTable = rollupTable.withFilter(Filter.and(filters));
                            }
                            if (translatedSorts != null) {
                                RollupTable.NodeOperationsRecorder aggregatedSorts =
                                        rollupTable.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated);
                                aggregatedSorts = aggregatedSorts.sort(translatedSorts);
                                if (rollupTable.includesConstituents()) {
                                    final RollupTable.NodeOperationsRecorder constituentSorts = rollupTable
                                            .translateAggregatedNodeOperationsForConstituentNodes(aggregatedSorts);
                                    rollupTable = rollupTable.withNodeOperations(aggregatedSorts, constituentSorts);
                                } else {
                                    rollupTable = rollupTable.withNodeOperations(aggregatedSorts);
                                }
                            }
                            result = rollupTable;
                        } else if (inputHierarchicalTable instanceof TreeTable) {
                            TreeTable treeTable = (TreeTable) inputHierarchicalTable;
                            if (finishedConditions != null) {
                                // TreeTableImpl.withFilter compiles the filters against the source definition.
                                final TableDefinition sourceDefinition = treeTable.getSource().getDefinition();
                                treeTable = treeTable.withFilter(Filter.and(
                                        makeWhereFilters(finishedConditions, sourceDefinition, sourceDefinition)));
                            }
                            if (translatedSorts != null) {
                                TreeTable.NodeOperationsRecorder treeSorts = treeTable.makeNodeOperationsRecorder();
                                treeSorts = treeSorts.sort(translatedSorts);
                                treeTable = treeTable.withNodeOperations(treeSorts);
                            }
                            result = treeTable;
                        } else {
                            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                    "Input is not a supported HierarchicalTable type");
                        }

                        return result;
                    });
        }
    }

    private static void validate(@NotNull final HierarchicalTableApplyRequest request) {
        GrpcErrorHelper.checkHasField(request, HierarchicalTableApplyRequest.RESULT_HIERARCHICAL_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, HierarchicalTableApplyRequest.INPUT_HIERARCHICAL_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        Common.validate(request.getResultHierarchicalTableId());
        Common.validate(request.getInputHierarchicalTableId());
    }

    @NotNull
    /**
     * Make and validate the filters for {@code finishedConditions}.
     *
     * @param finishedConditions the conditions
     * @param searchDefinition the columns that a search condition expands over
     * @param filterDefinition the definition the engine compiles the filters against
     * @return the filters
     */
    private List<WhereFilter> makeWhereFilters(
            @NotNull final Collection<Condition> finishedConditions,
            @NotNull final TableDefinition searchDefinition,
            @NotNull final TableDefinition filterDefinition) {
        final List<WhereFilter> whereFilters = finishedConditions.stream()
                .map(condition -> FilterFactory.makeFilter(searchDefinition, condition))
                .collect(Collectors.toList());
        columnExpressionValidator.validateWhereFilters(whereFilters, filterDefinition);
        return whereFilters;
    }

    @Nullable
    private static Collection<SortColumn> translateAndValidateSorts(
            @NotNull final HierarchicalTableApplyRequest request,
            @NotNull final BaseGridAttributes<?, ?> inputHierarchicalTable) {
        if (request.getSortsCount() == 0) {
            return null;
        }
        return HierarchicalTableGrpcHelper.translateAndValidateSorts(request.getSortsList(),
                inputHierarchicalTable::getSortableColumns);
    }

    private static RollupTable.NodeType translateNodeType(final RollupNodeType nodeType) {
        switch (nodeType) {
            case AGGREGATED:
                return RollupTable.NodeType.Aggregated;
            case CONSTITUENT:
                return RollupTable.NodeType.Constituent;
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unsupported or unknown node type: " + nodeType);
        }
    }

    @Nullable
    private static Collection<UpdateViewRequest> translateUpdateViews(
            @NotNull final HierarchicalTableApplyRequest request) {
        if (request.getUpdateViewsCount() == 0) {
            return null;
        }
        return translateViews(request.getUpdateViewsList());
    }

    @Nullable
    private static Collection<UpdateViewRequest> translateFormatViews(
            @NotNull final HierarchicalTableApplyRequest request) {
        if (request.getFormatViewsCount() == 0) {
            return null;
        }
        return translateViews(request.getFormatViewsList());
    }

    private static Collection<UpdateViewRequest> translateViews(
            @NotNull final Collection<io.deephaven.proto.backplane.grpc.UpdateViewRequest> views) {
        return views.stream()
                .map(uvr -> new UpdateViewRequest(
                        AggregationAdapter.adapt(uvr.getColumnSpec()),
                        translateNodeType(uvr.getNodeType())))
                .collect(Collectors.toList());
    }

    private static Collection<Selectable> updateViewsForNodeType(
            @NotNull final Collection<UpdateViewRequest> views,
            @NotNull final RollupTable.NodeType nodeType) {
        return views.stream()
                .filter(uvr -> uvr.nodeType == nodeType)
                .map(uvr -> uvr.columnSpec)
                .collect(Collectors.toList());
    }

    private static String[] formatViewsForNodeType(
            @NotNull final Collection<UpdateViewRequest> views,
            @NotNull final RollupTable.NodeType nodeType) {
        return views.stream()
                .filter(uvr -> uvr.nodeType == nodeType)
                .map(uvr -> Strings.of(uvr.columnSpec))
                .toArray(String[]::new);
    }

    /**
     * Validate update views against the {@link RollupTableImpl#getUpdateViewInputDefinition definition} they are
     * compiled against on the node they are recorded on.
     */
    private void validateUpdateViews(
            @NotNull final Collection<Selectable> updateViews,
            @NotNull final TableDefinition updateViewInputDefinition) {
        if (updateViews.isEmpty()) {
            return;
        }
        final String[] columnSpecs = updateViews.stream().map(Strings::of).toArray(String[]::new);
        final SelectColumn[] expressions = SelectColumn.from(updateViews);
        columnExpressionValidator.validateColumnExpressions(expressions, columnSpecs, updateViewInputDefinition);
    }

    /**
     * Validate format views against the definition of the node they are recorded on. Each format view is validated as
     * the formatting column that {@link SelectColumnFactory#getFormatExpression(String)} compiles.
     */
    private void validateFormatViews(
            @NotNull final String[] formatViews,
            @NotNull final TableDefinition nodeDefinition) {
        if (formatViews.length == 0) {
            return;
        }
        final SelectColumn[] expressions = new SelectColumn[formatViews.length];
        final String[] originalExpressions = new String[formatViews.length];
        for (int ii = 0; ii < formatViews.length; ++ii) {
            final SelectColumnFactory.FormatExpression formatExpression =
                    SelectColumnFactory.parseFormatExpression(formatViews[ii]);
            expressions[ii] = formatExpression.toSelectColumn();
            // Validators that re-parse the original expression, such as MethodNameColumnExpressionValidator, check
            // the formula from the request; the ColorUtil.toLong wrapper of a style column is not part of it.
            originalExpressions[ii] = formatExpression.columnName() + "=" + formatExpression.userFormula();
        }
        columnExpressionValidator.validateColumnExpressions(expressions, originalExpressions, nodeDefinition);
    }

    @Override
    public void view(
            @NotNull final HierarchicalTableViewRequest request,
            @NotNull final StreamObserver<HierarchicalTableViewResponse> responseObserver) {
        validate(request);

        final SessionState session = sessionService.getCurrentSession();

        final boolean usedExisting;
        final Ticket targetTicket;
        switch (request.getTargetCase()) {
            case HIERARCHICAL_TABLE_ID:
                usedExisting = false;
                targetTicket = request.getHierarchicalTableId();
                break;
            case EXISTING_VIEW_ID:
                usedExisting = true;
                targetTicket = request.getExistingViewId();
                break;
            case TARGET_NOT_SET:
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "No target specified");
        }

        final String description = "HierarchicalTableService#view(table="
                + ticketRouter.getLogNameFor(targetTicket, "targetTableId") + ")";
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportBuilder<HierarchicalTableView> resultExportBuilder =
                    session.newExport(request.getResultViewId(), "resultViewId");

            final SessionState.ExportObject<?> targetExport =
                    ticketRouter.resolve(session, targetTicket, "targetTableId");

            final SessionState.ExportObject<Table> keyTableExport;
            if (request.hasExpansions()) {
                keyTableExport = ticketRouter.resolve(
                        session, request.getExpansions().getKeyTableId(), "expansions.keyTableId");
                resultExportBuilder.require(targetExport, keyTableExport);
            } else {
                keyTableExport = null;
                resultExportBuilder.require(targetExport);
            }

            resultExportBuilder
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .onError(responseObserver)
                    .onSuccess((final HierarchicalTableView ignoredResult) -> GrpcUtil.safelyOnNextAndComplete(
                            responseObserver,
                            HierarchicalTableViewResponse.getDefaultInstance()))
                    .submit(() -> {
                        final Table keyTable = keyTableExport == null ? null : keyTableExport.get();
                        final Object target = targetExport.get();
                        final HierarchicalTableView targetExistingView = usedExisting
                                ? (HierarchicalTableView) target
                                : null;
                        final HierarchicalTable<?> targetHierarchicalTable = usedExisting
                                ? targetExistingView.getHierarchicalTable()
                                : (HierarchicalTable<?>) target;

                        authWiring.checkPermissionView(session.getAuthContext(), request, keyTable == null
                                ? List.of(targetHierarchicalTable.getSource())
                                : List.of(keyTable, targetHierarchicalTable.getSource()));

                        final HierarchicalTableView result;
                        if (usedExisting) {
                            if (keyTable != null) {
                                result = HierarchicalTableView.makeFromExistingView(
                                        targetExistingView,
                                        keyTable,
                                        request.getExpansions().hasKeyTableActionColumn()
                                                ? ColumnName.of(request.getExpansions().getKeyTableActionColumn())
                                                : null);
                            } else {
                                result = HierarchicalTableView.makeFromExistingView(targetExistingView);
                            }
                        } else {
                            if (keyTable != null) {
                                result = HierarchicalTableView.makeFromHierarchicalTable(
                                        targetHierarchicalTable,
                                        keyTable,
                                        request.getExpansions().hasKeyTableActionColumn()
                                                ? ColumnName.of(request.getExpansions().getKeyTableActionColumn())
                                                : null);
                            } else {
                                result = HierarchicalTableView.makeFromHierarchicalTable(targetHierarchicalTable);
                            }
                        }

                        return result;
                    });
        }
    }

    private static void validate(@NotNull final HierarchicalTableViewRequest request) {
        GrpcErrorHelper.checkHasField(request, HierarchicalTableViewRequest.RESULT_VIEW_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasOneOf(request, "target");
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        switch (request.getTargetCase()) {
            case HIERARCHICAL_TABLE_ID:
                Common.validate(request.getHierarchicalTableId());
                break;
            case EXISTING_VIEW_ID:
                Common.validate(request.getExistingViewId());
                break;
            case TARGET_NOT_SET:
                // noinspection ThrowableNotThrown
                Assert.statementNeverExecuted("No target specified, despite prior validation");
                break;
            default:
                throw Exceptions.statusRuntimeException(Code.INTERNAL, String.format("%s has unexpected target case %s",
                        request.getDescriptorForType().getFullName(), request.getTargetCase()));
        }
    }

    @Override
    public void exportSource(
            @NotNull final HierarchicalTableSourceExportRequest request,
            @NotNull final StreamObserver<ExportedTableCreationResponse> responseObserver) {
        validate(request);

        final SessionState session = sessionService.getCurrentSession();

        final String description = "HierarchicalTableService#exportSource(table="
                + ticketRouter.getLogNameFor(request.getHierarchicalTableId(), "hierarchicalTableId") + ")";
        final QueryPerformanceRecorder queryPerformanceRecorder = QueryPerformanceRecorder.newQuery(
                description, session.getSessionId(), QueryPerformanceNugget.DEFAULT_FACTORY);

        try (final SafeCloseable ignored = queryPerformanceRecorder.startQuery()) {
            final SessionState.ExportObject<HierarchicalTable<?>> hierarchicalTableExport =
                    ticketRouter.resolve(session, request.getHierarchicalTableId(), "hierarchicalTableId");

            session.<Table>newExport(request.getResultTableId(), "resultTableId")
                    .queryPerformanceRecorder(queryPerformanceRecorder)
                    .require(hierarchicalTableExport)
                    .onError(responseObserver)
                    .onSuccess((final Table transformedResult) -> GrpcUtil.safelyOnNextAndComplete(responseObserver,
                            ExportUtil.buildTableCreationResponse(request.getResultTableId(), transformedResult)))
                    .submit(() -> {
                        final HierarchicalTable<?> hierarchicalTable = hierarchicalTableExport.get();

                        final Table result = hierarchicalTable.getSource();
                        authWiring.checkPermissionExportSource(session.getAuthContext(), request, List.of(result));

                        return result;
                    });
        }
    }

    private static void validate(@NotNull final HierarchicalTableSourceExportRequest request) {
        GrpcErrorHelper.checkHasField(request, HierarchicalTableSourceExportRequest.RESULT_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasField(request, HierarchicalTableSourceExportRequest.HIERARCHICAL_TABLE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        Common.validate(request.getResultTableId());
        Common.validate(request.getHierarchicalTableId());
    }
}
