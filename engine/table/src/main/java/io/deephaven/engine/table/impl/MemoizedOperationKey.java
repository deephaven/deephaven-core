//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.api.*;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.StateReclamation;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.select.*;
import io.deephaven.engine.table.impl.sources.regioned.SymbolTableSource;
import org.jetbrains.annotations.NotNull;

import java.lang.ref.WeakReference;
import java.util.*;

/**
 * Indices for memoized operations on QueryTable.
 * <p>
 * When a null key is returned from one of the static methods; the operation will not be memoized (e.g., if we might
 * depend on the query scope; we can't memoize the operation).
 */
public abstract class MemoizedOperationKey {
    /**
     * Returns true if the attributes are compatible for this operation. If two table are identical, but for attributes
     * many of the operations can be reused. In cases where they can, it would be wasteful to reapply them.
     *
     * @param oldAttributes the attributes on the table that already is memoized
     * @param newAttributes the attributes on the table this is not yet memoized
     *
     * @return true if the attributes are compatible for this operation.
     */
    boolean attributesCompatible(Map<String, Object> oldAttributes, Map<String, Object> newAttributes) {
        // this is the safe default
        return false;
    }

    /**
     * Returns the Copy type for this operation.
     *
     * @return the attribute copy type that should be used when transferring a memoized table across a copy.
     */
    BaseTable.CopyAttributeOperation copyType() {
        throw new UnsupportedOperationException();
    }

    BaseTable.CopyAttributeOperation getParentCopyType() {
        return BaseTable.CopyAttributeOperation.None;
    }

    /**
     * Whether {@link #getParentCopyType()} is exactly the attributes the operation sets on its result. If so, a copy's
     * memoized result takes those attributes from its parent's result, in place of the copy's own values, and a result
     * a copy computes for its parent takes the parent's values of the other attributes that {@link #copyType()} copies.
     *
     * @return true if the parent copy type is exactly the attributes the operation sets on its result
     */
    boolean parentCopyTypeIsResultAttributes() {
        return false;
    }

    abstract static class AttributeAgnosticMemoizedOperationKey extends MemoizedOperationKey {
        @Override
        boolean attributesCompatible(Map<String, Object> oldAttributes, Map<String, Object> newAttributes) {
            return true;
        }

        @Override
        abstract BaseTable.CopyAttributeOperation copyType();
    }

    abstract static class BlinkIncompatibleMemoizedOperationKey extends MemoizedOperationKey {
        @Override
        boolean attributesCompatible(Map<String, Object> oldAttributes, Map<String, Object> newAttributes) {
            return BlinkTableTools.hasBlink(oldAttributes) == BlinkTableTools.hasBlink(newAttributes);
        }

        @Override
        abstract BaseTable.CopyAttributeOperation copyType();
    }

    public interface Provider {
        MemoizedOperationKey getMemoKey();
    }

    static MemoizedOperationKey selectUpdateViewOrUpdateView(SelectColumn[] selectColumn,
            SelectUpdateViewOrUpdateView.Flavor flavor) {
        if (isMemoizable(selectColumn)) {
            return new SelectUpdateViewOrUpdateView(selectColumn, flavor);
        } else {
            return null;
        }
    }

    public static MemoizedOperationKey flatten() {
        return Flatten.FLATTEN_INSTANCE;
    }

    static MemoizedOperationKey sort(SortSpec[] sortColumns) {
        return new Sort(sortColumns);
    }

    static MemoizedOperationKey ungroup(final boolean nullFill, String[] columns) {
        return new Ungroup(nullFill, columns);
    }

    static MemoizedOperationKey dropColumns(String[] columns) {
        return new DropColumns(columns);
    }

    static MemoizedOperationKey filter(WhereFilter[] filters) {
        if (Arrays.stream(filters).allMatch(WhereFilter::canMemoize)) {
            return new Filter(filters);
        }
        return null;
    }

    public static MemoizedOperationKey reverse() {
        return Reverse.REVERSE_INSTANCE;
    }

    public static MemoizedOperationKey tree(String idColumn, String parentColumn) {
        return new Tree(idColumn, parentColumn);
    }

    public static MemoizedOperationKey aggBy(
            Collection<? extends Aggregation> aggregations,
            boolean preserveEmpty,
            Table initialGroups,
            Collection<? extends ColumnName> groupByColumns) {
        return aggBy(aggregations, preserveEmpty, initialGroups, groupByColumns, StateReclamation.configured());
    }

    public static MemoizedOperationKey aggBy(
            Collection<? extends Aggregation> aggregations,
            boolean preserveEmpty,
            Table initialGroups,
            Collection<? extends ColumnName> groupByColumns,
            StateReclamation stateReclamation) {
        return new AggBy(new ArrayList<>(aggregations), preserveEmpty, initialGroups, new ArrayList<>(groupByColumns),
                stateReclamation);
    }

    public static MemoizedOperationKey partitionBy(boolean dropKeys, Collection<? extends ColumnName> groupByColumns) {
        return new PartitionBy(dropKeys, new ArrayList<>(groupByColumns));
    }

    public static MemoizedOperationKey rollup(Collection<? extends Aggregation> aggregations,
            Collection<? extends ColumnName> groupByColumns, boolean includeConstituents) {
        return new Rollup(new AggBy(new ArrayList<>(aggregations), false, null, new ArrayList<>(groupByColumns),
                StateReclamation.configured()),
                includeConstituents);
    }

    public static MemoizedOperationKey blinkToAppendOnly(final long sizeLimit, @NotNull final Object key) {
        return new BlinkToAppendOnly(sizeLimit, key);
    }

    private static boolean isMemoizable(SelectColumn[] selectColumn) {
        return Arrays.stream(selectColumn)
                .allMatch(sc -> sc instanceof SourceColumn || sc instanceof ReinterpretedColumn);
    }

    private static class Flatten extends AttributeAgnosticMemoizedOperationKey {
        static final Flatten FLATTEN_INSTANCE = new Flatten();

        @Override
        public int hashCode() {
            return getClass().hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Flatten;
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Flatten;
        }
    }

    static class SelectUpdateViewOrUpdateView extends AttributeAgnosticMemoizedOperationKey {
        public enum Flavor {
            Select, Update, View, UpdateView
        }

        private final SelectColumn[] selectColumns;
        private final Flavor flavor;

        private SelectUpdateViewOrUpdateView(SelectColumn[] selectColumns, Flavor flavor) {
            this.selectColumns = selectColumns;
            this.flavor = flavor;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final SelectUpdateViewOrUpdateView selectOrView = (SelectUpdateViewOrUpdateView) other;

            return flavor == selectOrView.flavor && Arrays.equals(selectColumns, selectOrView.selectColumns);
        }

        @Override
        public int hashCode() {
            return Objects.hash(flavor, Arrays.hashCode(selectColumns));
        }


        @Override
        BaseTable.CopyAttributeOperation copyType() {
            switch (flavor) {
                case View:
                case UpdateView:
                    return BaseTable.CopyAttributeOperation.View;

                case Select:
                case Update:
                    // turns out select doesn't copy attributes, maybe we should more accurately codify that
                    return BaseTable.CopyAttributeOperation.None;

                default:
                    throw new UnsupportedOperationException("Unexpected flavor " + flavor);
            }
        }
    }

    static class DropColumns extends AttributeAgnosticMemoizedOperationKey {
        private final String[] columns;

        private DropColumns(String[] columns) {
            this.columns = Arrays.copyOf(columns, columns.length);
            Arrays.sort(this.columns);
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final DropColumns dropColumns = (DropColumns) other;

            return Arrays.equals(columns, dropColumns.columns);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(columns);
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.DropColumns;
        }
    }

    private static class Sort extends MemoizedOperationKey {
        private final SortSpec[] sortColumns;

        private Sort(SortSpec[] sortColumns) {
            this.sortColumns = sortColumns;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final Sort sort = (Sort) other;

            return Arrays.equals(sortColumns, sort.sortColumns);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(sortColumns);
        }

        /**
         * The sort depends on two attributes of its source: blink, which selects the blink sort, and the sortable
         * columns, which the sort is checked against. Tables that agree on both share a memoized sort.
         */
        @Override
        boolean attributesCompatible(Map<String, Object> oldAttributes, Map<String, Object> newAttributes) {
            final String parentRestrictions = (String) oldAttributes.get(Table.SORTABLE_COLUMNS_ATTRIBUTE);
            final String newRestrictions = (String) newAttributes.get(Table.SORTABLE_COLUMNS_ATTRIBUTE);

            return BlinkTableTools.hasBlink(oldAttributes) == BlinkTableTools.hasBlink(newAttributes)
                    && Objects.equals(parentRestrictions, newRestrictions);
        }


        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Sort;
        }

        @Override
        BaseTable.CopyAttributeOperation getParentCopyType() {
            return BaseTable.CopyAttributeOperation.SortCopy;
        }

        @Override
        boolean parentCopyTypeIsResultAttributes() {
            return true;
        }
    }

    private static class Reverse extends AttributeAgnosticMemoizedOperationKey {
        static final Reverse REVERSE_INSTANCE = new Reverse();

        @Override
        public boolean equals(final Object other) {
            return other != null && getClass() == other.getClass();
        }

        @Override
        public int hashCode() {
            return getClass().hashCode();
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Reverse;
        }
    }

    private static class Filter extends AttributeAgnosticMemoizedOperationKey {
        private final WhereFilter[] filters;

        private Filter(WhereFilter[] filters) {
            this.filters = filters;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final Filter filter = (Filter) other;
            return Arrays.equals(filters, filter.filters);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(filters);
        }


        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Filter;
        }
    }

    private static class Tree extends MemoizedOperationKey {
        private final String idColumn;
        private final String parentColumn;


        private Tree(String idColumn, String parentColumn) {
            this.idColumn = idColumn;
            this.parentColumn = parentColumn;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final Tree tree = (Tree) other;
            return Objects.equals(idColumn, tree.idColumn) &&
                    Objects.equals(parentColumn, tree.parentColumn);
        }

        @Override
        public int hashCode() {
            return Objects.hash(idColumn, parentColumn);
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Tree;
        }

        @Override
        BaseTable.CopyAttributeOperation getParentCopyType() {
            return BaseTable.CopyAttributeOperation.TreeCopy;
        }
    }

    private static class AggBy extends BlinkIncompatibleMemoizedOperationKey {

        private final List<? extends Aggregation> aggregations;
        private final boolean preserveEmpty;
        private final WeakReference<Table> initialGroups;
        private final List<? extends ColumnName> groupByColumns;
        private final StateReclamation stateReclamation;

        private final int cachedHashCode;

        private AggBy(
                List<? extends Aggregation> aggregations,
                boolean preserveEmpty,
                Table initialGroups,
                List<? extends ColumnName> groupByColumns,
                StateReclamation stateReclamation) {
            this.aggregations = aggregations;
            this.preserveEmpty = preserveEmpty;
            this.initialGroups = initialGroups == null ? null : new WeakReference<>(initialGroups);
            this.groupByColumns = groupByColumns;
            this.stateReclamation = stateReclamation;

            int hash = aggregations.hashCode();
            hash = 31 * hash + Boolean.hashCode(preserveEmpty);
            hash = 31 * hash + System.identityHashCode(initialGroups);
            hash = 31 * hash + groupByColumns.hashCode();
            hash = 31 * hash + stateReclamation.hashCode();
            this.cachedHashCode = hash;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            AggBy aggBy = (AggBy) other;
            return aggregations.equals(aggBy.aggregations)
                    && preserveEmpty == aggBy.preserveEmpty
                    && equalWeakRefsByReferentIdentity(initialGroups, aggBy.initialGroups)
                    && groupByColumns.equals(aggBy.groupByColumns)
                    && stateReclamation.equals(aggBy.stateReclamation);
        }

        @Override
        public int hashCode() {
            return cachedHashCode;
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.None;
        }
    }

    static class PartitionBy extends MemoizedOperationKey {

        private final boolean dropKeys;
        private final List<? extends ColumnName> groupByColumns;

        private PartitionBy(boolean dropKeys, List<? extends ColumnName> groupByColumns) {
            this.dropKeys = dropKeys;
            this.groupByColumns = groupByColumns;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            PartitionBy that = (PartitionBy) other;
            return dropKeys == that.dropKeys && groupByColumns.equals(that.groupByColumns);
        }

        @Override
        public int hashCode() {
            int result = (dropKeys ? 1 : 0);
            result = 31 * result + groupByColumns.hashCode();
            return result;
        }
    }

    private static class Rollup extends BlinkIncompatibleMemoizedOperationKey {

        private final AggBy aggBy;
        private final boolean includeConstituents;

        Rollup(AggBy aggBy, boolean includeConstituents) {
            this.includeConstituents = includeConstituents;
            this.aggBy = aggBy;
        }

        @Override
        public int hashCode() {
            return 31 * aggBy.hashCode() + Boolean.hashCode(includeConstituents);
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final Rollup rollup = (Rollup) other;
            return includeConstituents == rollup.includeConstituents && Objects.equals(aggBy, rollup.aggBy);
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.Rollup;
        }

        @Override
        BaseTable.CopyAttributeOperation getParentCopyType() {
            return BaseTable.CopyAttributeOperation.RollupCopy;
        }
    }

    public static MemoizedOperationKey symbolTable(@NotNull final SymbolTableSource<?> symbolTableSource,
            final boolean useLookupCaching) {
        return new SymbolTable(symbolTableSource, useLookupCaching);
    }

    private static final class SymbolTable extends MemoizedOperationKey {

        private final SymbolTableSource<?> symbolTableSource;
        private final boolean useLookupCaching;

        private SymbolTable(@NotNull final SymbolTableSource<?> symbolTableSource, final boolean useLookupCaching) {
            this.symbolTableSource = symbolTableSource;
            this.useLookupCaching = useLookupCaching;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final SymbolTable that = (SymbolTable) other;
            // NB: We use the symbolTableSource's identity for comparison
            return symbolTableSource == that.symbolTableSource && useLookupCaching == that.useLookupCaching;
        }

        @Override
        public int hashCode() {
            return 31 * System.identityHashCode(symbolTableSource) + Boolean.hashCode(useLookupCaching);
        }
    }

    private static final class WouldMatch extends AttributeAgnosticMemoizedOperationKey {
        private final String[] names;
        private final WhereFilter[] filters;

        private WouldMatch(String[] names, WhereFilter[] filters) {
            this.names = names;
            this.filters = filters;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final WouldMatch wouldMatch = (WouldMatch) other;
            return Arrays.equals(names, wouldMatch.names) && Arrays.equals(filters, wouldMatch.filters);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(names) ^ Arrays.hashCode(filters);
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.WouldMatch;
        }
    }

    public static MemoizedOperationKey wouldMatch(String[] names, WhereFilter... filters) {
        if (Arrays.stream(filters).allMatch(WhereFilter::canMemoize)) {
            return new WouldMatch(names, filters);
        }
        return null;
    }

    private static class CrossJoin extends MemoizedOperationKey {
        /**
         * The left table attributes that determine the attributes of any cross join result. A cross join result carries
         * only these attributes and {@link #STATIC_RIGHT_RESULT_ATTRIBUTE_SOURCES}, and
         * {@link BaseTable.CopyAttributeOperation#CrossJoinCopy} copies each of them.
         */
        private static final List<String> RESULT_ATTRIBUTE_SOURCES = List.of(
                Table.BLINK_TABLE_ATTRIBUTE,
                Table.COLUMN_DESCRIPTIONS_ATTRIBUTE);

        /**
         * The left table attributes that determine the attributes of a cross join result only when the right table is
         * static; a refreshing right table can add rows anywhere in the result.
         */
        private static final List<String> STATIC_RIGHT_RESULT_ATTRIBUTE_SOURCES = List.of(
                Table.ADD_ONLY_TABLE_ATTRIBUTE,
                Table.APPEND_ONLY_TABLE_ATTRIBUTE);

        private final WeakReference<Table> rightTableReference;
        private final MatchPair[] columnsToMatch;
        private final MatchPair[] columnsToAdd;
        private final int numRightBitsToReserve;
        private final boolean rightRefreshing;
        private final int cachedHashCode;

        CrossJoin(final Table rightTable, final MatchPair[] columnsToMatch,
                final MatchPair[] columnsToAdd, final int numRightBitsToReserve) {
            this.rightTableReference = new WeakReference<>(rightTable);
            this.columnsToMatch = columnsToMatch;
            this.columnsToAdd = columnsToAdd;
            this.numRightBitsToReserve = numRightBitsToReserve;
            this.rightRefreshing = rightTable.isRefreshing();

            // precompute hash as right table may disappear
            int hash = Integer.hashCode(numRightBitsToReserve);
            hash = 31 * hash + System.identityHashCode(rightTable);
            hash = 31 * hash + Arrays.hashCode(columnsToMatch);
            hash = 31 * hash + Arrays.hashCode(columnsToAdd);
            this.cachedHashCode = hash;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final CrossJoin crossJoin = (CrossJoin) other;
            return equalWeakRefsByReferentIdentity(rightTableReference, crossJoin.rightTableReference) &&
                    numRightBitsToReserve == crossJoin.numRightBitsToReserve &&
                    Arrays.equals(columnsToMatch, crossJoin.columnsToMatch) &&
                    Arrays.equals(columnsToAdd, crossJoin.columnsToAdd);
        }

        @Override
        public int hashCode() {
            return cachedHashCode;
        }

        @Override
        boolean attributesCompatible(Map<String, Object> oldAttributes, Map<String, Object> newAttributes) {
            return RESULT_ATTRIBUTE_SOURCES.stream()
                    .allMatch(attrName -> Objects.equals(oldAttributes.get(attrName), newAttributes.get(attrName)))
                    && (rightRefreshing || STATIC_RIGHT_RESULT_ATTRIBUTE_SOURCES.stream()
                            .allMatch(attrName -> Objects.equals(oldAttributes.get(attrName),
                                    newAttributes.get(attrName))));
        }

        @Override
        BaseTable.CopyAttributeOperation getParentCopyType() {
            return BaseTable.CopyAttributeOperation.CrossJoinCopy;
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.None;
        }
    }

    public static MemoizedOperationKey crossJoin(final Table rightTable, final MatchPair[] columnsToMatch,
            final MatchPair[] columnsToAdd, final int numRightBitsToReserve) {
        return new CrossJoin(rightTable, columnsToMatch, columnsToAdd, numRightBitsToReserve);
    }

    private static class RangeJoin extends AttributeAgnosticMemoizedOperationKey {

        private final WeakReference<Table> rightTableReference;
        private final JoinMatch[] exactMatches;
        private final RangeJoinMatch rangeMatch;
        private final Aggregation[] aggregations;

        private final int cachedHashCode;

        private RangeJoin(
                @NotNull final Table rightTable,
                @NotNull final Collection<? extends JoinMatch> exactMatches,
                @NotNull final RangeJoinMatch rangeMatch,
                @NotNull final Collection<? extends Aggregation> aggregations) {
            this.rightTableReference = new WeakReference<>(rightTable);
            this.exactMatches = exactMatches.toArray(JoinMatch[]::new);
            this.rangeMatch = rangeMatch;
            this.aggregations = aggregations.toArray(Aggregation[]::new);

            // precompute hash as right table may disappear
            int hash = System.identityHashCode(rightTable);
            hash = 31 * hash + Arrays.hashCode(this.exactMatches);
            hash = 31 * hash + rangeMatch.hashCode();
            hash = 31 * hash + Arrays.hashCode(this.aggregations);
            this.cachedHashCode = hash;
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            final RangeJoin otherRangeJoin = (RangeJoin) other;
            return equalWeakRefsByReferentIdentity(rightTableReference, otherRangeJoin.rightTableReference) &&
                    Arrays.equals(exactMatches, otherRangeJoin.exactMatches) &&
                    rangeMatch.equals(otherRangeJoin.rangeMatch) &&
                    Arrays.equals(aggregations, otherRangeJoin.aggregations);
        }

        @Override
        public int hashCode() {
            return cachedHashCode;
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.None;
        }
    }

    public static MemoizedOperationKey rangeJoin(
            @NotNull final Table rightTable,
            @NotNull final Collection<? extends JoinMatch> exactMatches,
            @NotNull final RangeJoinMatch rangeMatch,
            @NotNull final Collection<? extends Aggregation> aggregations) {
        return new RangeJoin(rightTable, exactMatches, rangeMatch, aggregations);
    }

    protected static boolean equalWeakRefsByReferentIdentity(final WeakReference<?> r1, final WeakReference<?> r2) {
        if (r1 == r2) {
            return true;
        }
        if (r1 == null || r2 == null) {
            return false;
        }
        final Object t1 = r1.get();
        final Object t2 = r2.get();
        if (t1 == null || t2 == null) {
            return false;
        }
        return t1 == t2;
    }

    private static class BlinkToAppendOnly extends AttributeAgnosticMemoizedOperationKey {
        private final long sizeLimit;
        private final Object key;

        private BlinkToAppendOnly(final long sizeLimit, @NotNull final Object key) {
            this.sizeLimit = sizeLimit;
            this.key = Objects.requireNonNull(key);
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final BlinkToAppendOnly blinkToAppendOnly = (BlinkToAppendOnly) other;

            return sizeLimit == blinkToAppendOnly.sizeLimit && key.equals(blinkToAppendOnly.key);
        }

        @Override
        public int hashCode() {
            return 31 * key.hashCode() + Long.hashCode(sizeLimit);
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.None;
        }
    }

    private static class Ungroup extends AttributeAgnosticMemoizedOperationKey {
        private final boolean nullFill;
        private final HashSet<String> columns;

        private Ungroup(boolean nullFill, String[] columns) {
            this.nullFill = nullFill;
            this.columns = new HashSet<>(Arrays.asList(columns));
        }

        @Override
        public boolean equals(final Object other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            final Ungroup ungroup = (Ungroup) other;

            return nullFill == ungroup.nullFill && columns.equals(ungroup.columns);
        }

        @Override
        public int hashCode() {
            return Boolean.hashCode(nullFill) ^ columns.hashCode();
        }

        @Override
        BaseTable.CopyAttributeOperation copyType() {
            return BaseTable.CopyAttributeOperation.None;
        }
    }
}
