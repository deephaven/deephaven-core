//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.hierarchical;

import io.deephaven.api.Selectable;
import io.deephaven.api.SortColumn;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.engine.table.impl.select.analyzers.SelectAndViewAnalyzer;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.SafeCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * {@link RollupTable.NodeOperationsRecorder} implementation.
 */
class RollupNodeOperationsRecorder extends BaseNodeOperationsRecorder<RollupTable.NodeOperationsRecorder>
        implements RollupTable.NodeOperationsRecorder {

    private final TableDefinition updateViewBaseDefinition;
    private final Collection<? extends SelectColumn> recordedUpdateViews;
    private final RollupTable.NodeType nodeType;

    /**
     * @param updateViewBaseDefinition the definition that the update views recorded here build on: the node table
     *        before any node operations, plus the update views already recorded on the table this recorder is made from
     * @param definition the node definition of the table this recorder is made from
     * @param nodeType the node type
     */
    RollupNodeOperationsRecorder(
            @NotNull final TableDefinition updateViewBaseDefinition,
            @NotNull final TableDefinition definition,
            @NotNull final RollupTable.NodeType nodeType) {
        this(updateViewBaseDefinition, definition, definition, nodeType, List.of(), List.of(), List.of(), List.of());
    }

    private RollupNodeOperationsRecorder(
            @NotNull final TableDefinition updateViewBaseDefinition,
            @NotNull final TableDefinition creationDefinition,
            @NotNull final TableDefinition definition,
            @NotNull final RollupTable.NodeType nodeType,
            @NotNull final Collection<? extends SelectColumn> recordedFormats,
            @NotNull final Collection<SortColumn> recordedSorts,
            @NotNull final Collection<? extends SelectColumn> recordedAbsoluteViews,
            @NotNull final Collection<? extends SelectColumn> recordedUpdateViews) {
        super(creationDefinition, definition, recordedFormats, recordedSorts, recordedAbsoluteViews);
        this.updateViewBaseDefinition = updateViewBaseDefinition;
        this.recordedUpdateViews = recordedUpdateViews;
        this.nodeType = nodeType;
    }

    RollupTable.NodeType getNodeType() {
        return nodeType;
    }

    @Override
    public boolean isEmpty() {
        return super.isEmpty() && recordedUpdateViews.isEmpty();
    }

    Collection<? extends SelectColumn> getRecordedUpdateViews() {
        return recordedUpdateViews;
    }

    static Table applyUpdateViews(
            @Nullable final RollupNodeOperationsRecorder nodeOperations,
            @NotNull final Table input) {
        if (nodeOperations != null && !nodeOperations.getRecordedUpdateViews().isEmpty()) {
            return input.updateView(copyToApply(nodeOperations.getRecordedUpdateViews()));
        }
        return input;
    }

    /**
     * The definition that recorded update views are compiled against: the node table before any node operations, plus
     * the recorded update views. Formats are applied to a node after its update views, so their columns are not
     * included.
     *
     * @return the definition that a new update view is compiled against
     */
    TableDefinition getUpdateViewInputDefinition() {
        if (getRecordedUpdateViews().isEmpty()) {
            return updateViewBaseDefinition;
        }
        try (final SafeCloseable ignored = LivenessScopeStack.open()) {
            return TableTools.newTable(updateViewBaseDefinition).updateView(copyToApply(getRecordedUpdateViews()))
                    .getDefinition();
        }
    }

    @Override
    TableDefinition getResultDefinition() {
        if (getRecordedUpdateViews().isEmpty()) {
            // No new column definitions will be created
            return super.getResultDefinition();
        }
        // Apply the recorded update views and then the recorded formats, in the order applyNodeFormatsAndFilters uses
        try (final SafeCloseable ignored = LivenessScopeStack.open()) {
            final Table withUpdateViews =
                    TableTools.newTable(getInitialDefinition()).updateView(copyToApply(getRecordedUpdateViews()));
            return (getRecordedFormats().isEmpty()
                    ? withUpdateViews
                    : withUpdateViews.updateView(copyToApply(getRecordedFormats()))).getDefinition();
        }
    }

    @Override
    RollupTable.NodeOperationsRecorder withFormats(@NotNull final Stream<? extends SelectColumn> formats) {
        return new RollupNodeOperationsRecorder(updateViewBaseDefinition, getCreationDefinition(),
                getResultDefinition(),
                nodeType,
                mergeFormats(getRecordedFormats().stream(), formats),
                getRecordedSorts(),
                getRecordedAbsoluteViews(),
                getRecordedUpdateViews());
    }

    @Override
    RollupTable.NodeOperationsRecorder withSorts(
            @NotNull final Stream<SortColumn> sorts,
            @NotNull final Stream<? extends SelectColumn> absoluteViews) {
        // Arguably, we might want to look for duplicate absolute views, but that would imply that there were also
        // duplicative sorts, which we don't really expect to happen.
        return new RollupNodeOperationsRecorder(updateViewBaseDefinition, getCreationDefinition(),
                getResultDefinition(),
                nodeType,
                getRecordedFormats(),
                mergeSortColumns(getRecordedSorts().stream(), sorts),
                mergeAbsoluteViews(getRecordedAbsoluteViews().stream(), absoluteViews),
                getRecordedUpdateViews());
    }

    private RollupTable.NodeOperationsRecorder withUpdateView(@NotNull final Stream<? extends SelectColumn> columns) {
        return new RollupNodeOperationsRecorder(updateViewBaseDefinition, getCreationDefinition(),
                getResultDefinition(),
                nodeType,
                getRecordedFormats(),
                getRecordedSorts(),
                getRecordedAbsoluteViews(),
                mergeUpdateViews(getRecordedUpdateViews().stream(), columns));
    }

    /**
     * Every update view is kept, in order, and applied with a single {@code updateView}: as there, a column may read an
     * earlier column of the same name, and replaces it in the result.
     */
    private static Collection<? extends SelectColumn> mergeUpdateViews(
            @NotNull final Stream<? extends SelectColumn> uvs1, @NotNull final Stream<? extends SelectColumn> uvs2) {
        return Stream.concat(uvs1, uvs2).collect(Collectors.toList());
    }

    public RollupTable.NodeOperationsRecorder updateView(String... columns) {
        return updateView(Selectable.from(columns));
    }

    public RollupTable.NodeOperationsRecorder updateView(Collection<Selectable> columns) {
        final TableDefinition definition = getResultDefinition();
        final Set<String> existingColumns = definition.getColumnNameSet();
        for (final Selectable column : columns) {
            if (existingColumns.contains(column.newColumn().name())) {
                throw new IllegalArgumentException("Column " + column.newColumn().name() + " already exists");
            }
        }
        final UpdateViewRecordingTableAdapter adapter =
                new UpdateViewRecordingTableAdapter(getUpdateViewInputDefinition());
        adapter.updateView(columns);
        return adapter.hasSelectColumns() ? withUpdateView(adapter.selectColumns()) : self();
    }

    /**
     * Accumulate {@code added} onto the node operations of a table.
     *
     * @param existing the node operations already on the table for {@code added}'s node type, or {@code null}
     * @param added the node operations to accumulate, which must have been made from a table with the same node
     *        definition
     * @param nodeDefinition the table's node definition for {@code added}'s node type
     * @return the accumulated node operations
     */
    static RollupNodeOperationsRecorder accumulate(
            @Nullable final RollupNodeOperationsRecorder existing,
            @NotNull final RollupNodeOperationsRecorder added,
            @NotNull final TableDefinition nodeDefinition) {
        added.checkCreatedFrom(nodeDefinition);
        return existing == null ? added : existing.withOperations(added);
    }

    private RollupNodeOperationsRecorder withOperations(@NotNull final RollupNodeOperationsRecorder other) {
        if (nodeType != other.nodeType) {
            throw new IllegalArgumentException(
                    "Incompatible operation recorders; compatible recorders must have the same node type");
        }
        if (other.isEmpty()) {
            return this;
        }
        if (isEmpty()) {
            return other;
        }
        return new RollupNodeOperationsRecorder(updateViewBaseDefinition, getCreationDefinition(),
                getResultDefinition(),
                nodeType,
                mergeFormats(getRecordedFormats().stream(), other.getRecordedFormats().stream()),
                mergeSortColumns(getRecordedSorts().stream(), other.getRecordedSorts().stream()),
                mergeAbsoluteViews(getRecordedAbsoluteViews().stream(), other.getRecordedAbsoluteViews().stream()),
                mergeUpdateViews(getRecordedUpdateViews().stream(), other.getRecordedUpdateViews().stream()));
    }

    /**
     * Adapter for recording updateView operations, specific to the {@link RollupNodeOperationsRecorder}.
     */
    private static final class UpdateViewRecordingTableAdapter extends RecordingTableAdapter {

        private Collection<? extends Selectable> columns;

        private UpdateViewRecordingTableAdapter(@NotNull final TableDefinition definition) {
            super(definition);
        }

        @Override
        public Table updateView(@NotNull final Collection<? extends Selectable> columns) {
            this.columns = columns;
            return this;
        }

        private boolean hasSelectColumns() {
            return !columns.isEmpty();
        }

        private Stream<? extends SelectColumn> selectColumns() {
            final SelectColumn[] selectColumns = SelectColumn.from(columns);
            SelectAndViewAnalyzer.initializeSelectColumns(getDefinition().getColumnNameMap(), selectColumns);
            // Enforce no virtual row variables are used.
            List<SelectColumn> invalidColumns = Arrays.asList(selectColumns).stream()
                    .filter(SelectColumn::hasVirtualRowVariables).collect(Collectors.toList());
            if (!invalidColumns.isEmpty()) {
                throw new IllegalArgumentException(
                        "updateView does not support virtual row variables. Invalid columns: " + invalidColumns);
            }
            return Stream.of(selectColumns);
        }
    }
}
