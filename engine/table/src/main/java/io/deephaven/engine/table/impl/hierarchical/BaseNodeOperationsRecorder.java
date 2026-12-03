//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.hierarchical;

import io.deephaven.api.Selectable;
import io.deephaven.api.SortColumn;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.hierarchical.TreeTable;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.engine.table.impl.select.analyzers.SelectAndViewAnalyzer;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.util.ColumnFormatting;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.SafeCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Base class for implementations of {@link RollupTable.NodeOperationsRecorder} and
 * {@link TreeTable.NodeOperationsRecorder}.
 */
abstract class BaseNodeOperationsRecorder<TYPE> {

    private final TableDefinition creationDefinition;
    private final TableDefinition initialDefinition;

    private final Collection<? extends SelectColumn> recordedFormats;
    private final Collection<SortColumn> recordedSorts;
    private final Collection<? extends SelectColumn> recordedAbsoluteViews;

    volatile TableDefinition resultDefinition;

    /**
     * @param creationDefinition the node definition of the table this recorder was made from, including that table's
     *        own node operations but none of the operations recorded here. Fluent copies keep it unchanged;
     *        {@link #checkCreatedFrom(TableDefinition)} compares it with the node definition of the table this
     *        recorder's operations are to be applied to.
     * @param definition the definition that {@link #getResultDefinition()} applies the recorded operations to. For a
     *        recorder made directly from a table it is the same as {@code creationDefinition}; a fluent copy is given
     *        the result definition of the recorder it was copied from, which may already contain columns that the
     *        recorded operations add.
     * @param recordedFormats the format columns recorded so far
     * @param recordedSorts the sorts recorded so far
     * @param recordedAbsoluteViews the absolute value views that the recorded sorts require
     */
    BaseNodeOperationsRecorder(
            @NotNull final TableDefinition creationDefinition,
            @NotNull final TableDefinition definition,
            @NotNull final Collection<? extends SelectColumn> recordedFormats,
            @NotNull final Collection<SortColumn> recordedSorts,
            @NotNull final Collection<? extends SelectColumn> recordedAbsoluteViews) {
        this.creationDefinition = creationDefinition;
        this.initialDefinition = definition;
        this.recordedFormats = recordedFormats;
        this.recordedSorts = recordedSorts;
        this.recordedAbsoluteViews = recordedAbsoluteViews;
    }

    /**
     * @return the node definition of the table this recorder was made from; the recorded operations apply to a node
     *         table with this definition
     */
    TableDefinition getCreationDefinition() {
        return creationDefinition;
    }

    /**
     * Check that this recorder was made from a table whose node definition is {@code nodeDefinition}, so that its
     * operations were compiled and checked against the nodes they are to be applied to.
     *
     * @param nodeDefinition the node definition of the table this recorder's operations are to be applied to
     */
    void checkCreatedFrom(@NotNull final TableDefinition nodeDefinition) {
        if (!creationDefinition.equals(nodeDefinition)) {
            throw new IllegalArgumentException(
                    "Incompatible operation recorders; compatible recorders must be created from the same table");
        }
    }

    /**
     * @return the definition that {@link #getResultDefinition()} applies the recorded operations to
     */
    TableDefinition getInitialDefinition() {
        return initialDefinition;
    }

    public boolean isEmpty() {
        return recordedFormats.isEmpty()
                && recordedSorts.isEmpty()
                && recordedAbsoluteViews.isEmpty();
    }

    Collection<? extends SelectColumn> getRecordedFormats() {
        return recordedFormats;
    }

    Collection<SortColumn> getRecordedSorts() {
        return recordedSorts;
    }

    Collection<? extends SelectColumn> getRecordedAbsoluteViews() {
        return recordedAbsoluteViews;
    }

    /**
     * Copy recorded columns to apply them to a table. Applying a column binds it to that table's row set and column
     * sources, and every node table and definition computation applies the same recorded columns, possibly on different
     * threads, so each must bind its own copies. A copy keeps the original's compiled formula.
     *
     * @param columns the recorded columns
     * @return copies of {@code columns}
     */
    static List<SelectColumn> copyToApply(@NotNull final Collection<? extends SelectColumn> columns) {
        return columns.stream().map(SelectColumn::copy).collect(Collectors.toList());
    }

    static Table applyFormats(
            @Nullable final BaseNodeOperationsRecorder<?> nodeOperations,
            @NotNull final Table input) {
        if (nodeOperations != null && !nodeOperations.getRecordedFormats().isEmpty()) {
            return input.updateView(copyToApply(nodeOperations.getRecordedFormats()));
        }
        return input;
    }

    static Table applySorts(@Nullable final BaseNodeOperationsRecorder<?> nodeOperations, @NotNull final Table input) {
        if (nodeOperations != null && !nodeOperations.getRecordedSorts().isEmpty()) {
            return (nodeOperations.getRecordedAbsoluteViews().isEmpty()
                    ? input
                    : input.updateView(copyToApply(nodeOperations.getRecordedAbsoluteViews())))
                    .sort(nodeOperations.getRecordedSorts());
        }
        // NB: We don't bother to drop the absolute columns; nothing gets to consume the output node tables directly.
        return input;
    }

    TableDefinition getResultDefinition() {
        TableDefinition localResult;
        if ((localResult = resultDefinition) != null) {
            return localResult;
        }
        synchronized (this) {
            if ((localResult = resultDefinition) != null) {
                return localResult;
            }
            if (getRecordedFormats().isEmpty()) {
                // No new column definitions will be created
                return resultDefinition = initialDefinition;
            }
            try (final SafeCloseable ignored = LivenessScopeStack.open()) {
                return resultDefinition =
                        TableTools.newTable(initialDefinition).updateView(copyToApply(getRecordedFormats()))
                                .getDefinition();
            }
        }
    }

    TYPE self() {
        // noinspection unchecked
        return (TYPE) this;
    }

    abstract TYPE withFormats(@NotNull Stream<? extends SelectColumn> formats);

    abstract TYPE withSorts(
            @NotNull Stream<SortColumn> sorts,
            @NotNull final Stream<? extends SelectColumn> absoluteViews);

    static Collection<? extends SelectColumn> mergeFormats(
            @NotNull final Stream<? extends SelectColumn> fs1,
            @NotNull final Stream<? extends SelectColumn> fs2) {
        return Stream.concat(fs1, fs2).collect(Collectors.toList());
    }

    static Collection<SortColumn> mergeSortColumns(
            @NotNull final Stream<SortColumn> scs1,
            @NotNull final Stream<SortColumn> scs2) {
        // Note that we order the new sorts before the old sorts, because they take precedence; that is, we want the
        // effect of sorting previously sorted input.
        // Note also that we also collapse repeated sorts on the same column, picking the first occurrence as it
        // takes precedence.
        return new ArrayList<>(Stream.concat(scs2, scs1)
                .collect(Collectors.toMap(sc -> sc.column().name(), sc -> sc, (scA, scB) -> scA, LinkedHashMap::new))
                .values());
    }

    static Collection<? extends SelectColumn> mergeAbsoluteViews(
            @NotNull final Stream<? extends SelectColumn> avs1, @NotNull final Stream<? extends SelectColumn> avs2) {
        // Note that we want one distinct result per name, and we are intentionally prioritizing "older" views
        return new ArrayList<>(Stream.concat(avs1, avs2).collect(Collectors.toMap(
                SelectColumn::getName, sc -> sc, (sc1, sc2) -> sc1, LinkedHashMap::new)).values());
    }

    public TYPE formatColumns(String... columnFormats) {
        final FormatRecordingTableAdapter adapter = new FormatRecordingTableAdapter(getResultDefinition());
        adapter.formatColumns(columnFormats);
        return adapter.hasSelectColumns() ? withFormats(adapter.selectColumns()) : self();
    }

    public TYPE formatRowWhere(String condition, String formula) {
        final FormatRecordingTableAdapter adapter = new FormatRecordingTableAdapter(getResultDefinition());
        adapter.formatRowWhere(condition, formula);
        return adapter.hasSelectColumns() ? withFormats(adapter.selectColumns()) : self();
    }

    public TYPE formatColumnWhere(String columnName, String condition, String formula) {
        final FormatRecordingTableAdapter adapter = new FormatRecordingTableAdapter(getResultDefinition());
        adapter.formatColumnWhere(columnName, condition, formula);
        return adapter.hasSelectColumns() ? withFormats(adapter.selectColumns()) : self();
    }

    public TYPE sort(String... columnsToSortBy) {
        final SortRecordingTableAdapter adapter = new SortRecordingTableAdapter(getResultDefinition());
        adapter.sort(columnsToSortBy);
        return adapter.hasSortColumns() ? withSorts(adapter.sortColumns(), adapter.absoluteSelectColumns()) : self();
    }

    public TYPE sortDescending(String... columnsToSortBy) {
        final SortRecordingTableAdapter adapter = new SortRecordingTableAdapter(getResultDefinition());
        adapter.sortDescending(columnsToSortBy);
        return adapter.hasSortColumns() ? withSorts(adapter.sortColumns(), adapter.absoluteSelectColumns()) : self();
    }

    public TYPE sort(Collection<SortColumn> columnsToSortBy) {
        final SortRecordingTableAdapter adapter = new SortRecordingTableAdapter(getResultDefinition());
        adapter.sort(columnsToSortBy);
        return adapter.hasSortColumns() ? withSorts(adapter.sortColumns(), adapter.absoluteSelectColumns()) : self();
    }

    static abstract class RecordingTableAdapter implements TableAdapter {

        private final TableDefinition definition;
        private final UpdateGraph updateGraph;

        RecordingTableAdapter(@NotNull final TableDefinition definition) {
            this.updateGraph = ExecutionContext.getContext().getUpdateGraph();
            this.definition = definition;
        }

        @Override
        public final TableDefinition getDefinition() {
            return definition;
        }

        @Override
        public UpdateGraph getUpdateGraph() {
            return updateGraph;
        }
    }

    private static final class FormatRecordingTableAdapter extends RecordingTableAdapter {

        private Collection<? extends Selectable> formatColumns;

        private FormatRecordingTableAdapter(@NotNull final TableDefinition definition) {
            super(definition);
        }

        @Override
        public Table updateView(@NotNull final Collection<? extends Selectable> columns) {
            // NB: This is only reachable from formatColumns right now.
            if (!columns.stream()
                    .map(selectable -> selectable.newColumn().name())
                    .allMatch(ColumnFormatting::isFormattingColumn)) {
                throw new UnsupportedOperationException("Invalid formatting columns found in " + columns);
            }
            this.formatColumns = columns;
            return this;
        }

        private boolean hasSelectColumns() {
            return !formatColumns.isEmpty();
        }

        private Stream<? extends SelectColumn> selectColumns() {
            final SelectColumn[] selectColumns = SelectColumn.from(formatColumns);
            SelectAndViewAnalyzer.initializeSelectColumns(getDefinition().getColumnNameMap(), selectColumns);
            // A format is evaluated against each node table separately, and a format with constant-offset array access
            // is recompiled against that table from a rewritten formula each time it is applied.
            final List<SelectColumn> invalidColumns = Arrays.stream(selectColumns)
                    .filter(SelectColumn::hasCrossRowDependencies).collect(Collectors.toList());
            if (!invalidColumns.isEmpty()) {
                throw new IllegalArgumentException(
                        "formatColumns does not support cross-row dependencies (virtual row variables or column "
                                + "arrays). Invalid columns: " + invalidColumns);
            }
            return Stream.of(selectColumns);
        }
    }

    private static final class SortRecordingTableAdapter extends RecordingTableAdapter {

        private Collection<SortColumn> sortColumns;
        private boolean hasAbsoluteSelectColumns;

        private SortRecordingTableAdapter(@NotNull final TableDefinition definition) {
            super(definition);
        }

        @Override
        public Table sort(@NotNull final Collection<SortColumn> columnsToSortBy) {
            final Set<String> existingColumns = getDefinition().getColumnNames().stream()
                    .filter(column -> !ColumnFormatting.isFormattingColumn(column))
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            final List<String> unknownColumns = columnsToSortBy.stream()
                    .map(sc -> sc.column().name())
                    .map(cn -> {
                        if (AbsoluteSortColumnConventions.isAbsoluteColumnName(cn)) {
                            hasAbsoluteSelectColumns = true;
                            return AbsoluteSortColumnConventions.absoluteColumnNameToBaseName(cn);
                        }
                        return cn;
                    })
                    .filter(column -> !existingColumns.contains(column))
                    .collect(Collectors.toList());
            if (!unknownColumns.isEmpty()) {
                throw new NoSuchColumnException(existingColumns, unknownColumns);
            }

            for (final SortColumn sc : columnsToSortBy) {
                String columnName = sc.column().name();
                if (AbsoluteSortColumnConventions.isAbsoluteColumnName(columnName)) {
                    columnName = AbsoluteSortColumnConventions.absoluteColumnNameToBaseName(columnName);
                }
                final ColumnDefinition<Object> defToSort = getDefinition().getColumn(columnName);
                final Class<Object> dataType = defToSort.getDataType();
                if (!dataType.isPrimitive() && !Comparable.class.isAssignableFrom(dataType)
                        && ComparatorRegistry.INSTANCE.getComparator(dataType) == null) {
                    throw new NotSortableColumnException(columnName + " is not a sortable type: " + dataType);
                }
            }

            this.sortColumns = columnsToSortBy;
            return this;
        }

        private boolean hasSortColumns() {
            return !sortColumns.isEmpty();
        }

        private Stream<SortColumn> sortColumns() {
            return sortColumns.stream();
        }

        private Stream<? extends SelectColumn> absoluteSelectColumns() {
            if (!hasAbsoluteSelectColumns) {
                return Stream.empty();
            }
            // We might want to build generalized updateView node-operations support in order to support features like
            // custom columns in the future. For now, we've plumbed absolute column value sorting via naming
            // conventions. Note that we simply avoid telling the client about these columns when sending schemas, so we
            // have no need to drop them post-sort.

            final QueryCompilerRequestProcessor.BatchProcessor compilationProcessor =
                    QueryCompilerRequestProcessor.batch();

            final SelectColumn[] columns = sortColumns.stream()
                    .map(sc -> sc.column().name())
                    .filter(AbsoluteSortColumnConventions::isAbsoluteColumnName)
                    .map(cn -> {
                        final String baseColumnName = AbsoluteSortColumnConventions.absoluteColumnNameToBaseName(cn);
                        final Selectable selectable = AbsoluteSortColumnConventions.makeSelectable(cn, baseColumnName);
                        final SelectColumn selectColumn = SelectColumn.of(selectable);
                        selectColumn.initDef(Map.of(baseColumnName, getDefinition().getColumn(baseColumnName)),
                                compilationProcessor);
                        return selectColumn;
                    }).toArray(SelectColumn[]::new);

            compilationProcessor.compile();
            return Stream.of(columns);
        }
    }
}
