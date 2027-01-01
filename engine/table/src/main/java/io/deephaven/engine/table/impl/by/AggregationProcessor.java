//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.api.*;
import io.deephaven.api.agg.*;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.api.agg.spec.AggSpecAbsSum;
import io.deephaven.api.agg.spec.AggSpecApproximatePercentile;
import io.deephaven.api.agg.spec.AggSpecAvg;
import io.deephaven.api.agg.spec.AggSpecCountDistinct;
import io.deephaven.api.agg.spec.AggSpecDistinct;
import io.deephaven.api.agg.spec.AggSpecFirst;
import io.deephaven.api.agg.spec.AggSpecFormula;
import io.deephaven.api.agg.spec.AggSpecFreeze;
import io.deephaven.api.agg.spec.AggSpecGroup;
import io.deephaven.api.agg.spec.AggSpecLast;
import io.deephaven.api.agg.spec.AggSpecMax;
import io.deephaven.api.agg.spec.AggSpecMedian;
import io.deephaven.api.agg.spec.AggSpecMin;
import io.deephaven.api.agg.spec.AggSpecPercentile;
import io.deephaven.api.agg.spec.AggSpecSortedFirst;
import io.deephaven.api.agg.spec.AggSpecSortedLast;
import io.deephaven.api.agg.spec.AggSpecStd;
import io.deephaven.api.agg.spec.AggSpecSum;
import io.deephaven.api.agg.spec.AggSpecTDigest;
import io.deephaven.api.agg.spec.AggSpecUnique;
import io.deephaven.api.agg.spec.AggSpecVar;
import io.deephaven.api.agg.spec.AggSpecWAvg;
import io.deephaven.api.agg.spec.AggSpecWSum;
import io.deephaven.api.object.UnionObject;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.*;
import io.deephaven.engine.table.impl.by.rollup.NullColumns;
import io.deephaven.engine.table.impl.by.rollup.RollupAggregation;
import io.deephaven.engine.table.impl.by.rollup.RollupAggregationOutputs;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ByteChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ByteRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.CharChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.CharRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.DoubleChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.DoubleRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.FloatChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.FloatRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.IntChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.IntRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.LongChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.LongRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ObjectChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ObjectRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ShortChunkedCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.count.ShortRollupCountDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ByteChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ByteRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.CharChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.CharRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.DoubleChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.DoubleRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.FloatChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.FloatRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.IntChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.IntRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.LongChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.LongRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ObjectChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ObjectRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ShortChunkedDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.distinct.ShortRollupDistinctOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ByteChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ByteChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ByteRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.CharChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.CharChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.CharRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.DoubleChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.DoubleChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.DoubleRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.FloatChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.FloatChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.FloatRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.IntChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.IntChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.IntRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.LongChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.LongChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.LongRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ObjectChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ObjectChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ObjectRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ShortChunkedAddOnlyUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ShortChunkedUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmcountdistinct.unique.ShortRollupUniqueOperator;
import io.deephaven.engine.table.impl.by.ssmminmax.SsmChunkedMinMaxOperator;
import io.deephaven.engine.table.impl.by.ssmpercentile.SsmChunkedPercentileOperator;
import io.deephaven.engine.table.impl.by.staticpercentile.StaticPercentileOperator;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.sources.IntegerSingleValueSource;
import io.deephaven.engine.table.impl.sources.ObjectSingleValueSource;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.ssms.EqualsConsistentObjectSegmentedSortedMultiset;
import io.deephaven.engine.table.impl.ssms.SegmentedSortedMultiSet;
import io.deephaven.engine.table.impl.util.freezeby.FreezeByCountOperator;
import io.deephaven.engine.table.impl.util.freezeby.FreezeByOperator;
import io.deephaven.qst.type.IntType;
import io.deephaven.qst.type.StringType;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.annotations.FinalDefault;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.util.type.ArrayTypeUtils;
import io.deephaven.vector.ObjectVector;
import io.deephaven.vector.ObjectVectorDirect;
import io.deephaven.vector.VectorFactory;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.*;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.deephaven.engine.table.ChunkSource.WithPrev.ZERO_LENGTH_CHUNK_SOURCE_WITH_PREV_ARRAY;
import static io.deephaven.engine.table.Table.AGGREGATION_ROW_LOOKUP_ATTRIBUTE;
import static io.deephaven.engine.table.impl.by.IterativeChunkedAggregationOperator.ZERO_LENGTH_ITERATIVE_CHUNKED_AGGREGATION_OPERATOR_ARRAY;
import static io.deephaven.engine.table.impl.by.RollupConstants.*;
import static io.deephaven.engine.table.impl.sources.regioned.kernel.BinarySearchKernelHelper.compareConsistentWithEquality;
import static io.deephaven.util.QueryConstants.*;
import static io.deephaven.util.type.TypeUtils.getBoxedType;
import static io.deephaven.util.type.NumericTypeUtils.isFloat;
import static io.deephaven.util.type.NumericTypeUtils.isNumeric;

/**
 * Conversion tool to generate an {@link AggregationContextFactory} for a collection of {@link Aggregation
 * aggregations}.
 */
public class AggregationProcessor implements AggregationContextFactory {

    /**
     * Whether {@link AggSpecMedian} and {@link AggSpecPercentile} aggregations ignore NaN values when the spec does not
     * specify {@code ignoreNaN}.
     */
    @VisibleForTesting
    public static boolean PERCENTILE_IGNORE_NAN =
            Configuration.getInstance().getBooleanWithDefault("AggregationProcessor.percentileIgnoreNaN", false);

    /**
     * Whether {@link AggSpecMin} and {@link AggSpecMax} aggregations ignore NaN values when the spec does not specify
     * {@code ignoreNaN}.
     */
    @VisibleForTesting
    public static boolean MIN_MAX_IGNORE_NAN =
            Configuration.getInstance().getBooleanWithDefault("AggregationProcessor.minMaxIgnoreNaN", false);

    private enum Type {
        // @formatter:off
        NORMAL(false),
        ROLLUP_BASE(true),
        ROLLUP_REAGGREGATED(true),
        TREE_SOURCE_ROW_LOOKUP(false),
        SELECT_DISTINCT(false),
        EXPOSE_GROUP_ROW_SETS(false);
        // @formatter:on

        private final boolean isRollup;

        Type(boolean isRollup) {
            this.isRollup = isRollup;
        }
    }

    private final Collection<? extends Aggregation> aggregations;
    private final Type type;

    /**
     * For {@link Formula formula} aggregations we need a representation of the table definition with the column data
     * types converted to {@link io.deephaven.vector.Vector vectors}. This can be computed once and re-used across all
     * formula aggregations.
     */
    private Map<String, ColumnDefinition<?>> vectorColumnDefinitions;

    /**
     * Convert a collection of {@link Aggregation aggregations} to an {@link AggregationContextFactory}.
     *
     * @param aggregations The {@link Aggregation aggregations}. Must not be further mutated by the caller. Will not be
     *        mutated by {@link AggregationProcessor}.
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forAggregation(
            @NotNull final Collection<? extends Aggregation> aggregations) {
        return new AggregationProcessor(aggregations, Type.NORMAL);
    }

    /**
     * Convert a collection of {@link Aggregation aggregations} to an {@link AggregationContextFactory} for use in
     * computing the base level of a rollup.
     *
     * @param aggregations The {@link Aggregation aggregations}. Must not be further mutated by the caller. Will not be
     *        mutated by {@link AggregationProcessor}.
     * @param includeConstituents Whether constituents should be included via a partition aggregation
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forRollupBase(
            @NotNull final Collection<? extends Aggregation> aggregations,
            final boolean includeConstituents,
            @NotNull final ColumnName rollupColumn) {
        if (aggregations.stream().anyMatch(agg -> agg instanceof Partition)) {
            rollupUnsupported("Partition");
        }
        final Collection<Aggregation> baseAggregations = new ArrayList<>(aggregations.size() + 1);
        baseAggregations.addAll(aggregations);
        baseAggregations.add(includeConstituents
                ? Partition.of(rollupColumn)
                : RollupAggregation.nullColumns(
                        ColumnDefinition.of(rollupColumn.name(), io.deephaven.qst.type.Type.find(Table.class))));
        return new AggregationProcessor(baseAggregations, Type.ROLLUP_BASE);
    }

    /**
     * Convert a collection of {@link Aggregation aggregations} to an {@link AggregationContextFactory} for use in
     * computing a reaggregated level of a rollup.
     *
     * @param aggregations The {@link Aggregation aggregations}. Must not be further mutated by the caller. Will not be
     *        mutated by {@link AggregationProcessor}.
     * @param nullColumns Map of group-by column names and data types to aggregate with a null-column aggregation
     * @param rollupColumn the name of the rollup column in the result, used to traverse to the next lower level nodes
     * @param source the original source table of the rollup (not the table we are reaggregating)
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forRollupReaggregated(
            @NotNull final Collection<? extends Aggregation> aggregations,
            @NotNull final Collection<ColumnDefinition<?>> nullColumns,
            @NotNull final ColumnName rollupColumn,
            @NotNull final Table source) {
        if (aggregations.stream().anyMatch(agg -> agg instanceof Partition)) {
            rollupUnsupported("Partition");
        }
        final Collection<Aggregation> reaggregations = new ArrayList<>(aggregations.size() + 2);
        reaggregations.add(RollupAggregation.nullColumns(nullColumns));
        reaggregations.addAll(aggregations);
        reaggregations.add(Partition.of(rollupColumn));
        return new WithSource(reaggregations, Type.ROLLUP_REAGGREGATED, source);
    }

    /**
     * Convert a collection of {@link Aggregation aggregations} to an {@link AggregationContextFactory} for use in
     * computing a reaggregated table, but without the ability to descend to the lower level (the rollupColumn is null).
     *
     * @param aggregations The {@link Aggregation aggregations}. Must not be further mutated by the caller. Will not be
     *        mutated by {@link AggregationProcessor}.
     * @param nullColumns Map of group-by column names and data types to aggregate with a null-column aggregation
     * @param rollupColumn the name of the rollup column in the result, which is always a null result
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forRollupReaggregatedLeaf(
            @NotNull final Collection<? extends Aggregation> aggregations,
            @NotNull final Collection<ColumnDefinition<?>> nullColumns,
            @NotNull final ColumnName rollupColumn) {
        if (aggregations.stream().anyMatch(agg -> agg instanceof Partition)) {
            rollupUnsupported("Partition");
        }
        final Collection<Aggregation> reaggregations = new ArrayList<>(aggregations.size() + 2);
        reaggregations.add(RollupAggregation.nullColumns(nullColumns));
        reaggregations.addAll(aggregations);
        reaggregations.add(RollupAggregation
                .nullColumns(ColumnDefinition.of(rollupColumn.name(), io.deephaven.qst.type.Type.find(Table.class))));
        return new AggregationProcessor(reaggregations, Type.ROLLUP_REAGGREGATED);
    }

    /**
     * Create a trivial {@link AggregationContextFactory} to implement source-row lookup functionality for
     * {@link Table#tree(String, String) tree}.
     *
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forTreeSourceRowLookup() {
        return new AggregationProcessor(Collections.emptyList(), Type.TREE_SOURCE_ROW_LOOKUP);
    }

    /**
     * Create a trivial {@link AggregationContextFactory} to implement {@link Table#selectDistinct select distinct}.
     *
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forSelectDistinct() {
        return new AggregationProcessor(Collections.emptyList(), Type.SELECT_DISTINCT);
    }

    public static final ColumnName EXPOSED_GROUP_ROW_SETS = ColumnName.of("__EXPOSED_GROUP_ROW_SETS__");

    /**
     * The name of the column we inject into AggFormula to permit the user to vary the formula based on which level of
     * the rollup is being evaluated.
     */
    public static final ColumnName ROLLUP_FORMULA_DEPTH = ColumnName.of("__FORMULA_DEPTH__");
    /**
     * The name of the column we inject into AggFormula to permit the user to vary the formula based on the names of the
     * key columns, by adding them as a {@link io.deephaven.vector.Vector<String>}. Use together with
     * {@code __FORMULA_DEPTH__}.
     */
    public static final ColumnName ROLLUP_FORMULA_KEYS = ColumnName.of("__FORMULA_KEYS__");

    /**
     * The definition of the formula depth and keys column in a rollup.
     */
    private static final Map<String, ColumnDefinition<?>> EXTRA_ROLLUP_FORMULA_DEFINITIONS =
            Map.of(ROLLUP_FORMULA_DEPTH.name(),
                    ColumnDefinition.of(ROLLUP_FORMULA_DEPTH.name(), IntType.of()), ROLLUP_FORMULA_KEYS.name(),
                    ColumnDefinition.of(ROLLUP_FORMULA_KEYS.name(), ObjectVector.type(StringType.of())));

    /**
     * Create a trivial {@link AggregationContextFactory} to {@link Aggregation#AggGroup(String...) group} the input
     * table and expose the group {@link io.deephaven.engine.rowset.RowSet row sets} as {@link #EXPOSED_GROUP_ROW_SETS}.
     *
     * @return The {@link AggregationContextFactory}
     */
    public static AggregationContextFactory forExposeGroupRowSets() {
        return new AggregationProcessor(Collections.emptyList(), Type.EXPOSE_GROUP_ROW_SETS);
    }

    private AggregationProcessor(
            @NotNull final Collection<? extends Aggregation> aggregations,
            @NotNull final Type type) {
        this.aggregations = aggregations;
        this.type = type;
        final String duplicationErrorMessage = (type.isRollup
                ? RollupAggregationOutputs.of(aggregations)
                : AggregationOutputs.of(aggregations))
                .collect(Collectors.groupingBy(ColumnName::name, Collectors.counting())).entrySet()
                .stream()
                .filter(kv -> kv.getValue() > 1)
                .map(kv -> kv.getKey() + " used " + kv.getValue() + " times")
                .collect(Collectors.joining(", "));
        if (!duplicationErrorMessage.isBlank()) {
            throw new IllegalArgumentException("Duplicate output columns found: " + duplicationErrorMessage);
        }
    }

    @Override
    public String toString() {
        return type.name() + ':' + aggregations;
    }

    // -----------------------------------------------------------------------------------------------------------------
    // AggregationContextFactory
    // -----------------------------------------------------------------------------------------------------------------

    @Override
    public AggregationContext makeAggregationContext(
            @NotNull final Table table,
            final boolean requireStateChangeRecorder,
            @NotNull final String... groupByColumnNames) {
        switch (type) {
            case NORMAL:
                return new NormalConverter(table, requireStateChangeRecorder, groupByColumnNames).build();
            case ROLLUP_BASE:
                return new RollupBaseConverter(table, requireStateChangeRecorder, groupByColumnNames).build();
            case ROLLUP_REAGGREGATED:
                return new RollupReaggregatedConverter(table, requireStateChangeRecorder, groupByColumnNames).build();
            case TREE_SOURCE_ROW_LOOKUP:
                return makeSourceRowLookupAggregationContext();
            case SELECT_DISTINCT:
                return makeEmptyAggregationContext(requireStateChangeRecorder);
            case EXPOSE_GROUP_ROW_SETS:
                return makeExposedGroupRowSetAggregationContext(table, requireStateChangeRecorder);
            default:
                throw new UnsupportedOperationException("Unsupported type " + type);
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Converter Framework
    // -----------------------------------------------------------------------------------------------------------------

    private static final PartitionByChunkedOperator.AttributeCopier PARTITION_ATTRIBUTE_COPIER =
            (pt, st) -> pt.copyAttributes(st, BaseTable.CopyAttributeOperation.PartitionBy);

    /**
     * Base class for conversion from a collection of {@link Aggregation aggregations} to an {@link AggregationContext}
     * for {@code aggregations}. Accumulates state by visiting each aggregation.
     */
    private abstract class Converter implements Aggregation.Visitor, AggSpec.Visitor {
        final QueryTable table;
        private final boolean requireStateChangeRecorder;
        final String[] groupByColumnNames;

        final boolean isAddOnly;
        final boolean isBlink;

        final List<IterativeChunkedAggregationOperator> operators = new ArrayList<>();
        final List<String[]> inputColumnNames = new ArrayList<>();
        final List<ChunkSource.WithPrev<Values>> inputSources = new ArrayList<>();
        final List<AggregationContextTransformer> transformers = new ArrayList<>();
        final QueryCompilerRequestProcessor.BatchProcessor compilationProcessor = QueryCompilerRequestProcessor.batch();

        List<Pair> resultPairs = List.of();
        int freezeByCountIndex = -1;
        int trackedFirstOrLastIndex = -1;
        boolean partitionFound;

        private Converter(
                @NotNull final Table table,
                final boolean requireStateChangeRecorder,
                @NotNull final String... groupByColumnNames) {
            this.table = (QueryTable) table.coalesce();
            this.requireStateChangeRecorder = requireStateChangeRecorder;
            this.groupByColumnNames = groupByColumnNames;
            isAddOnly = this.table.isAddOnly();
            isBlink = this.table.isBlink();
        }

        AggregationContext build() {
            walkAllAggregations();
            transformers.add(new RowLookupAttributeSetter());
            AggregationContext aggregationContext = makeAggregationContext();
            compilationProcessor.compile();
            return aggregationContext;
        }

        final void walkAllAggregations() {
            for (final Aggregation aggregation : aggregations) {
                aggregation.walk(this);
            }
        }

        @NotNull
        final AggregationContext makeAggregationContext() {
            if (requireStateChangeRecorder && operators.stream().noneMatch(op -> op instanceof StateChangeRecorder)) {
                addNoInputOperator(new CountAggregationOperator(null));
            }
            // noinspection unchecked
            return new AggregationContext(
                    operators.toArray(IterativeChunkedAggregationOperator[]::new),
                    inputColumnNames.toArray(String[][]::new),
                    inputSources.toArray(ChunkSource.WithPrev[]::new),
                    transformers.toArray(AggregationContextTransformer[]::new));
        }

        final void unsupportedForBlinkTables(@NotNull final String operationName) {
            if (!isBlink) {
                return;
            }
            throw new UnsupportedOperationException(String.format(
                    "Blink tables do not support Agg%s; use BlinkTableTools.blinkToAppendOnly to accumulate full history",
                    operationName));
        }

        final void multiplePartitionsUnsupported() {
            if (!partitionFound) {
                partitionFound = true;
                return;
            }
            throw new UnsupportedOperationException("Only one AggPartition is permitted per aggregation");
        }

        // -------------------------------------------------------------------------------------------------------------
        // Partial Aggregation.Visitor (for cases common to all types)
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public final void visit(@NotNull final Aggregations aggregations) {
            aggregations.aggregations().forEach(a -> a.walk(this));
        }

        @Override
        public final void visit(@NotNull final ColumnAggregation columnAgg) {
            resultPairs = List.of(columnAgg.pair());
            columnAgg.spec().walk(this);
            resultPairs = List.of();
        }

        @Override
        public final void visit(@NotNull final ColumnAggregations columnAggs) {
            resultPairs = columnAggs.pairs();
            columnAggs.spec().walk(this);
            resultPairs = List.of();
        }

        // -------------------------------------------------------------------------------------------------------------
        // Partial AggSpec.Visitor (for cases common to all types)
        // -------------------------------------------------------------------------------------------------------------

        // THIS SPACE INTENTIONALLY LEFT BLANK

        // -------------------------------------------------------------------------------------------------------------
        // Helpers for visitors
        // -------------------------------------------------------------------------------------------------------------

        void addNoInputOperator(@NotNull final IterativeChunkedAggregationOperator operator) {
            addOperator(operator, null, ArrayTypeUtils.EMPTY_STRING_ARRAY);
        }

        @SafeVarargs
        final void addOperator(@NotNull final IterativeChunkedAggregationOperator operator,
                @Nullable final ChunkSource.WithPrev<Values> inputSource,
                @NotNull final Stream<String>... inputColumnNames) {
            addOperator(operator, inputSource,
                    Arrays.stream(inputColumnNames).flatMap(Function.identity()).toArray(String[]::new));
        }

        final void addOperator(@NotNull final IterativeChunkedAggregationOperator operator,
                @Nullable final ChunkSource.WithPrev<Values> inputSource,
                @NotNull final String... inputColumnNames) {
            operators.add(operator);
            this.inputColumnNames.add(inputColumnNames);
            inputSources.add(inputSource);
        }

        final void addBasicOperators(
                BiFunction<Class<?>, String, IterativeChunkedAggregationOperator> operatorFactory) {
            for (final Pair pair : resultPairs) {
                final String inputName = pair.input().name();
                final String resultName = pair.output().name();
                final ColumnSource<?> rawInputSource = table.getColumnSource(inputName);
                final Class<?> type = rawInputSource.getType();
                final ColumnSource<?> inputSource = maybeReinterpretInstantAsLong(rawInputSource);

                addOperator(operatorFactory.apply(type, resultName), inputSource, inputName);
            }
        }

        final void addApproximatePercentileOperators(final double percentile, final double compression) {
            for (final Pair pair : resultPairs) {
                final String inputName = pair.input().name();
                final String resultName = pair.output().name();

                addApproximatePercentileOperator(percentile, compression, inputName, resultName);
            }
        }

        final void addApproximatePercentileOperator(final double percentile, final double compression,
                @NotNull final String inputName, @NotNull final String resultName) {
            final ColumnSource<?> inputSource = table.getColumnSource(inputName);
            final Class<?> type = inputSource.getType();

            final int size = inputSources.size();
            for (int ii = 0; ii < size; ii++) {
                final IterativeChunkedAggregationOperator operator;
                if (inputSources.get(ii) == inputSource &&
                        (operator = operators.get(ii)) instanceof TDigestPercentileOperator) {
                    final TDigestPercentileOperator tDigestOperator = (TDigestPercentileOperator) operator;
                    if (tDigestOperator.compression() == compression) {
                        addOperator(tDigestOperator.makeSecondaryOperator(percentile, resultName), null,
                                inputName);
                        return;
                    }
                }
            }
            addOperator(new TDigestPercentileOperator(type, compression, percentile, resultName), inputSource,
                    inputName);
        }

        final void addFreezeOperators(final boolean onlyAdds) {
            final FreezeByCountOperator countOperator;
            if (freezeByCountIndex >= 0) {
                countOperator = (FreezeByCountOperator) operators.get(freezeByCountIndex);
            } else {
                freezeByCountIndex = operators.size();
                addNoInputOperator(countOperator = new FreezeByCountOperator(onlyAdds));
            }
            addBasicOperators((t, n) -> new FreezeByOperator(t, n, countOperator));
        }

        final void addMinOrMaxOperators(final boolean isMin, final boolean ignoreNaN) {
            for (final Pair pair : resultPairs) {
                final String inputName = pair.input().name();
                final String resultName = pair.output().name();

                addMinOrMaxOperator(isMin, ignoreNaN, inputName, resultName);
            }
        }

        final void addMinOrMaxOperator(final boolean isMin, final boolean ignoreNaN,
                @NotNull final String inputName, @NotNull final String resultName) {
            final ColumnSource<?> rawInputSource = table.getColumnSource(inputName);
            final Class<?> type = rawInputSource.getType();
            final ColumnSource<?> inputSource = maybeReinterpretInstantAsLong(rawInputSource);
            // only float and double can be NaN; clear the flag for other types so min and max always share sets
            final boolean newOperatorIgnoresNaN = ignoreNaN && isFloat(type);

            final int size = inputSources.size();
            for (int ii = 0; ii < size; ii++) {
                if (inputSources.get(ii) != inputSource) {
                    continue;
                }
                final IterativeChunkedAggregationOperator operator = operators.get(ii);
                // a secondary operator reads the sets of the existing operator, so both must agree on whether the sets
                // hold NaN values
                if (operator instanceof SsmChunkedMinMaxOperator
                        && ((SsmChunkedMinMaxOperator) operator).ignoresNaN() == newOperatorIgnoresNaN) {
                    final Collection<? extends ColumnSource<?>> resultColumns = operator.getResultColumns().values();
                    Assert.eq(1, "1", resultColumns.size(), "SsmChunkedMinMaxOperator.resultColumns.size()");
                    final Class<?> existingOperatorType = resultColumns.iterator().next().getType();
                    if (existingOperatorType == type) {
                        final SsmChunkedMinMaxOperator minMaxOperator = (SsmChunkedMinMaxOperator) operator;
                        addOperator(minMaxOperator.makeSecondaryOperator(isMin, resultName), null, inputName);
                        return;
                    }
                }
            }
            addOperator(makeMinOrMaxOperator(type, resultName, isMin, newOperatorIgnoresNaN, isAddOnly || isBlink),
                    inputSource,
                    inputName);
        }

        final IterativeChunkedAggregationOperator makePercentileOperator(final Class<?> type, final String name,
                final double percentile, final boolean averageEvenlyDivided, final boolean ignoreNaN,
                final boolean onlyAdds) {
            if (!table.isRefreshing()) {
                // with no group-by columns, the one group receives every row of the table
                return StaticPercentileOperator.make(type, compareConsistentWithEquality(type), percentile,
                        averageEvenlyDivided, ignoreNaN, name, groupByColumnNames.length == 0 ? table.size() : 0);
            }
            return new SsmChunkedPercentileOperator(type, compareConsistentWithEquality(type), percentile,
                    averageEvenlyDivided, ignoreNaN, onlyAdds, name);
        }

        final void addFirstOrLastOperators(final boolean isFirst, final String exposeRedirectionAs) {
            if (exposeRedirectionAs != null) {
                unsupportedForBlinkTables((isFirst ? "First" : "Last") +
                        " with exposed row redirections (e.g. for rollup(), AggFirstRowKey, or AggLastRowKey)");
            }
            final MatchPair[] resultMatchPairs = MatchPair.fromPairs(resultPairs);
            final IterativeChunkedAggregationOperator operator;
            if (table.isRefreshing()) {
                if (isAddOnly) {
                    operator = new AddOnlyFirstOrLastChunkedOperator(isFirst, resultMatchPairs, table,
                            exposeRedirectionAs);
                } else if (isBlink) {
                    operator = isFirst
                            ? new BlinkFirstChunkedOperator(resultMatchPairs, table)
                            : new BlinkLastChunkedOperator(resultMatchPairs, table);
                } else {
                    if (trackedFirstOrLastIndex >= 0) {
                        operator = ((FirstOrLastChunkedOperator) operators.get(trackedFirstOrLastIndex))
                                .makeSecondaryOperator(isFirst, resultMatchPairs, table, exposeRedirectionAs);
                    } else {
                        trackedFirstOrLastIndex = operators.size();
                        operator = new FirstOrLastChunkedOperator(isFirst, resultMatchPairs, table,
                                exposeRedirectionAs);
                    }
                }
            } else {
                operator = new StaticFirstOrLastChunkedOperator(isFirst, resultMatchPairs, table, exposeRedirectionAs);
            }
            addNoInputOperator(operator);
        }

        final void addSortedFirstOrLastOperator(@NotNull final List<SortColumn> sortColumns, final boolean isFirst,
                final String exposeRedirectionAs) {
            if (exposeRedirectionAs != null) {
                unsupportedForBlinkTables((isFirst ? "SortedFirst" : "SortedLast") +
                        " with exposed row redirections (e.g. for rollup())");
            }
            final String[] sortColumnNames = sortColumns.stream().map(sc -> {
                descendingSortedFirstOrLastUnsupported(sc, isFirst);
                return sc.column().name();
            }).toArray(String[]::new);
            final ChunkSource.WithPrev<Values> inputSource;
            final Class<?> inputType;
            if (sortColumnNames.length == 1) {
                final ColumnSource<?> sortSource = table.getColumnSource(sortColumnNames[0]);
                inputSource = sortSource;
                inputType = sortSource.getType();
            } else {
                // Combine the sort columns into one Object column, because our underlying SSA does not handle multiple
                // sort columns. The typed tuples of two or three columns compare their elements as sort does, and so
                // does the ArrayTuple of more columns, except for float and double elements, which it compares by
                // compareTo; a key compares those as sort does.
                final ColumnSource<?>[] sortSources =
                        Arrays.stream(sortColumnNames).map(table::getColumnSource).toArray(ColumnSource[]::new);
                final boolean floatingPoint = Arrays.stream(sortSources)
                        .anyMatch(cs -> cs.getChunkType() == ChunkType.Float || cs.getChunkType() == ChunkType.Double);
                inputSource = sortSources.length > 3 && floatingPoint
                        ? new SortedFirstOrLastKeySource(sortSources)
                        : TupleSourceFactory.makeTupleSource(sortSources);
                // tuples and keys order their elements by compareTo but test them for equality with equals
                inputType = Object.class;
            }
            addOperator(
                    makeSortedFirstOrLastOperator(inputSource.getChunkType(), inputType, isFirst,
                            aggregations.size() > 1, MatchPair.fromPairs(resultPairs), table, exposeRedirectionAs),
                    inputSource, sortColumnNames);
        }

        final void descendingSortedFirstOrLastUnsupported(@NotNull final SortColumn sortColumn, final boolean isFirst) {
            if (sortColumn.isAscending()) {
                return;
            }
            throw new UnsupportedOperationException(String.format("%s does not support sort order in %s",
                    isFirst ? "SortedFirst" : "SortedLast", sortColumn));
        }

        final void addWeightedAvgOrSumOperator(
                @NotNull final String weightName,
                final boolean isSum,
                final boolean exposeInternal,
                final boolean onlyAdds) {
            final ColumnSource<?> weightSource = table.getColumnSource(weightName);
            final boolean weightSourceIsFloatingPoint;
            if (isInteger(weightSource.getChunkType())) {
                weightSourceIsFloatingPoint = false;
            } else if (isFloatingPoint(weightSource.getChunkType())) {
                weightSourceIsFloatingPoint = true;
            } else {
                throw new UnsupportedOperationException(
                        String.format("Invalid type %s in weight column %s for AggW%s",
                                weightSource.getType(), weightName, isSum ? "Sum" : "Avg"));
            }

            final MutableBoolean anyIntegerResults = new MutableBoolean();
            final MutableBoolean anyFloatingPointResults = new MutableBoolean();
            final List<WeightedOpResult> results = resultPairs.stream().map(pair -> {
                final ColumnSource<?> inputSource = table.getColumnSource(pair.input().name());
                final WeightedOpResultType resultType;
                if (isInteger(inputSource.getChunkType())) {
                    if (!weightSourceIsFloatingPoint && isSum) {
                        anyIntegerResults.setTrue();
                        resultType = WeightedOpResultType.INTEGER;
                    } else {
                        anyFloatingPointResults.setTrue();
                        resultType = WeightedOpResultType.FLOATING_POINT;
                    }
                } else if (isFloatingPoint(inputSource.getChunkType())) {
                    anyFloatingPointResults.setTrue();
                    resultType = WeightedOpResultType.FLOATING_POINT;
                } else {
                    throw new UnsupportedOperationException(
                            String.format("Invalid type %s in column %s for AggW%s weighted by %s",
                                    inputSource.getType(), pair.input().name(), isSum ? "Sum" : "Avg", weightName));
                }
                return new WeightedOpResult(pair, resultType, inputSource);
            }).collect(Collectors.toList());

            final LongWeightRecordingInternalOperator longWeightOperator;
            if (anyIntegerResults.booleanValue()) {
                longWeightOperator = new LongWeightRecordingInternalOperator(weightSource.getChunkType());
                addOperator(longWeightOperator, weightSource, Stream.of(weightName),
                        results.stream().filter(r -> r.type == WeightedOpResultType.INTEGER)
                                .map(r -> r.pair.input().name()));
            } else {
                longWeightOperator = null;
            }

            final DoubleWeightRecordingInternalOperator doubleWeightOperator;
            if (anyFloatingPointResults.booleanValue()) {
                doubleWeightOperator = new DoubleWeightRecordingInternalOperator(weightSource.getChunkType());
                addOperator(doubleWeightOperator, weightSource, Stream.of(weightName),
                        results.stream().filter(r -> r.type == WeightedOpResultType.FLOATING_POINT)
                                .map(r -> r.pair.input().name()));
            } else {
                doubleWeightOperator = null;
            }

            results.forEach(r -> {
                final IterativeChunkedAggregationOperator resultOperator;
                if (isSum) {
                    if (r.type == WeightedOpResultType.INTEGER) {
                        resultOperator = new LongChunkedWeightedSumOperator(
                                r.source.getChunkType(), longWeightOperator, onlyAdds, r.pair.output().name());
                    } else {
                        resultOperator = new DoubleChunkedWeightedSumOperator(
                                r.source.getChunkType(), doubleWeightOperator, onlyAdds, r.pair.output().name());
                    }
                } else {
                    resultOperator = new ChunkedWeightedAverageOperator(r.source.getChunkType(),
                            doubleWeightOperator, r.pair.output().name(), exposeInternal, onlyAdds);
                }
                addOperator(resultOperator, r.source, r.pair.input().name(), weightName);
            });
        }

        final void addCountWhereOperator(@NotNull CountWhere countWhere) {
            final WhereFilter[] whereFilters = WhereFilter.fromInternal(countWhere.filter());

            final Map<String, RecordingInternalOperator> inputColumnRecorderMap = new HashMap<>();
            final List<RecordingInternalOperator> recorderList = new ArrayList<>();
            final List<RecordingInternalOperator[]> filterRecorderList = new ArrayList<>();

            // Verify all the columns in the where filters are present in the table and valid for use.
            for (final WhereFilter whereFilter : whereFilters) {
                whereFilter.init(table.getDefinition());
                if (whereFilter.isRefreshing()) {
                    throw new UnsupportedOperationException("AggCountWhere does not support refreshing filters");
                }

                // Compute which recording operators this filter will use.
                final List<String> inputColumnNames = whereFilter.getColumns();
                final int inputColumnCount = whereFilter.getColumns().size();
                final RecordingInternalOperator[] recorders = new RecordingInternalOperator[inputColumnCount];
                for (int ii = 0; ii < inputColumnCount; ++ii) {
                    final String inputColumnName = inputColumnNames.get(ii);
                    final RecordingInternalOperator recorder =
                            inputColumnRecorderMap.computeIfAbsent(inputColumnName, k -> {
                                // Create a recording operator for the column and add it to the list of operators.
                                final ColumnSource<?> inputSource = table.getColumnSource(inputColumnName);
                                final RecordingInternalOperator newRecorder =
                                        new RecordingInternalOperator(inputColumnName, inputSource);
                                recorderList.add(newRecorder);
                                return newRecorder;
                            });
                    recorders[ii] = recorder;
                }
                filterRecorderList.add(recorders);
            }

            final RecordingInternalOperator[] recorders = recorderList.toArray(RecordingInternalOperator[]::new);
            final RecordingInternalOperator[][] filterRecorders =
                    filterRecorderList.toArray(RecordingInternalOperator[][]::new);
            final String[] inputColumnNames =
                    inputColumnRecorderMap.keySet().toArray(ArrayTypeUtils.EMPTY_STRING_ARRAY);

            // Add the recording operators, making them dependent on all input columns so they all are populated if any
            // are modified
            for (final RecordingInternalOperator recorder : recorders) {
                addOperator(recorder, recorder.getInputColumnSource(), inputColumnNames);
            }
            addOperator(new CountWhereOperator(countWhere.column().name(), whereFilters, recorders, filterRecorders),
                    null, inputColumnNames);
        }

        /**
         * @return the index of an existing group by operator, or -1 if no operator was found
         */
        int existingGroupByOperatorIndex() {
            for (int ii = 0; ii < operators.size(); ++ii) {
                if (operators.get(ii) instanceof GroupByChunkedOperator) {
                    return ii;
                }
            }
            return -1;
        }

        /**
         * @return the index of an existing group by reaggregation operator, or -1 if no operator was found
         */
        int existingGroupByReaggregateIndex() {
            for (int ii = 0; ii < operators.size(); ++ii) {
                if (operators.get(ii) instanceof GroupByReaggregateOperator) {
                    return ii;
                }
            }
            return -1;
        }

        /**
         * Ensures that the existing GroupByChunkedOperator has the required input/output columns
         * 
         * @param createExtraPairs When true, create all of the pairs for the group by operator. When false, if there
         *        are any inputs that match the pairs we'll pass the operator through. The AggGroup aggregation can't
         *        just tack pairs onto an existing operator, because the order would be incorrect. Formulas in a rollup
         *        don't expose the results of the shared grouping, so just tacking them on is fine.
         * @param hideExtras true if the extra pairs should be hidden from results, false otherwise
         */
        GroupByChunkedOperator ensureGroupByOperator(final QueryTable table,
                final int existingOperatorIndex,
                final String exposeRowSetAs,
                final MatchPair[] matchPairs,
                final boolean createExtraPairs,
                final boolean hideExtras) {
            boolean recreate = false;
            final GroupByChunkedOperator existing = (GroupByChunkedOperator) operators.get(existingOperatorIndex);
            if (exposeRowSetAs != null) {
                if (existing.getExposedRowSetsAs() == null) {
                    recreate = true;
                } else {
                    if (!existing.getExposedRowSetsAs().equals(exposeRowSetAs)) {
                        throw new UnsupportedOperationException(
                                "AggGroupBy cannot have inconsistent exposed row redirections names: " +
                                        existing.getExposedRowSetsAs() + " != " + exposeRowSetAs);
                    }
                }
            }
            final List<MatchPair> newPairs = new ArrayList<>(Arrays.asList(existing.getAggregatedColumnPairs()));
            List<String> existingHidden = existing.getHiddenResults();
            final List<String> hiddenResults = new ArrayList<>(existingHidden == null ? List.of() : existingHidden);
            for (MatchPair matchPair : matchPairs) {
                final String input = matchPair.input().name();
                if (Arrays.stream(existing.getAggregatedColumnPairs()).noneMatch(p -> p.input().name().equals(input))) {
                    // we didn't have this in the input at all
                    newPairs.add(matchPair);
                    hiddenResults.add(matchPair.output().name());
                    recreate = true;
                } else if (createExtraPairs
                        && Arrays.stream(existing.getAggregatedColumnPairs()).noneMatch(p -> p.equals(matchPair))) {
                    newPairs.add(matchPair);
                    if (hideExtras) {
                        hiddenResults.add(matchPair.output().name());
                    }
                    recreate = true;
                }
            }
            if (!recreate) {
                // we're totally satisfied with the existing operator for use with a secondary operator that pulls an
                // output from it to the desired name
                return existing;
            }

            final String newExposeRowsetName = exposeRowSetAs == null ? existing.getExposedRowSetsAs() : exposeRowSetAs;
            final MatchPair[] newMatchPairArray = newPairs.toArray(MatchPair[]::new);
            final GroupByChunkedOperator newOperator =
                    new GroupByChunkedOperator(table, true, newExposeRowsetName, hiddenResults, newMatchPairArray);

            // any formula operators that used the old group by operator must be updated
            for (IterativeChunkedAggregationOperator operator : operators) {
                if (operator instanceof FormulaMultiColumnChunkedOperator) {
                    ((FormulaMultiColumnChunkedOperator) operator).updateGroupBy(newOperator, false);
                } else if (operator instanceof FormulaChunkedOperator) {
                    ((FormulaChunkedOperator) operator).updateGroupBy(newOperator, false);
                }
            }

            operators.set(existingOperatorIndex, newOperator);
            return newOperator;
        }

        /**
         * Make sure the group by reaggregate operator at existingOperatorIndex has the needed outputs.
         * 
         * @return the existing operator; or a new one that has suitable outputs.
         */
        GroupByReaggregateOperator ensureGroupByReaggregateOperator(final QueryTable table,
                final int existingOperatorIndex,
                final String exposeRowSetAs,
                final MatchPair[] matchPairs) {
            boolean recreate = false;
            final GroupByReaggregateOperator existing =
                    (GroupByReaggregateOperator) operators.get(existingOperatorIndex);
            if (exposeRowSetAs != null) {
                if (existing.getExposedRowSetsAs() == null) {
                    recreate = true;
                } else {
                    if (!existing.getExposedRowSetsAs().equals(exposeRowSetAs)) {
                        throw new UnsupportedOperationException(
                                "AggGroupBy cannot have inconsistent exposed row redirections names: " +
                                        existing.getExposedRowSetsAs() + " != " + exposeRowSetAs);
                    }
                }
            }
            final List<MatchPair> newPairs = new ArrayList<>(Arrays.asList(existing.getAggregatedColumnPairs()));
            List<String> existingHidden = existing.getHiddenResults();
            final List<String> hiddenResults = new ArrayList<>(existingHidden == null ? List.of() : existingHidden);
            for (MatchPair matchPair : matchPairs) {
                final String input = matchPair.input().name();
                if (Arrays.stream(existing.getAggregatedColumnPairs()).noneMatch(p -> p.input().name().equals(input))) {
                    newPairs.add(matchPair);
                    hiddenResults.add(matchPair.output().name());
                    recreate = true;
                }
            }
            if (!recreate) {
                // we're totally satisfied with the existing operator for use with a secondary operator that pulls an
                // output from it to the desired name
                return existing;
            }

            final String newExposeRowsetName = exposeRowSetAs == null ? existing.getExposedRowSetsAs() : exposeRowSetAs;
            final MatchPair[] newMatchPairArray = newPairs.toArray(MatchPair[]::new);
            final GroupByReaggregateOperator newOperator =
                    new GroupByReaggregateOperator(table, true, newExposeRowsetName, hiddenResults, newMatchPairArray);

            // any formula operators that used the old group by operator must be updated
            for (IterativeChunkedAggregationOperator operator : operators) {
                // Only FormulaMultiColumn operators need to be adjusted, a FormulaChunkedOperator cannot participate
                // in a rollup.
                if (operator instanceof FormulaMultiColumnChunkedOperator) {
                    ((FormulaMultiColumnChunkedOperator) operator).updateGroupBy(newOperator, false);
                }
            }

            operators.set(existingOperatorIndex, newOperator);
            return newOperator;
        }

        @NotNull
        PrepareFormulaResult prepareFormula(SelectColumn selectColumn,
                final TableDefinition tableDefinition,
                final Map<String, ColumnDefinition<?>> extraColumns) {
            // Get or create a column definition map composed of vectors of the original column types (or scalars when
            // part of the key columns).
            final Set<String> groupByColumnSet = Set.of(groupByColumnNames);

            maybeInitializeVectorColumns(groupByColumnSet, tableDefinition, extraColumns);

            // Get the input column names from the formula and provide them to the groupBy operator
            final String[] allInputColumns =
                    selectColumn.initDef(vectorColumnDefinitions, compilationProcessor).toArray(String[]::new);

            final Map<Boolean, List<String>> partitioned = Arrays.stream(allInputColumns)
                    .collect(Collectors.partitioningBy(
                            o -> groupByColumnSet.contains(o) || ROLLUP_FORMULA_DEPTH.name().equals(o)
                                    || ROLLUP_FORMULA_KEYS.name().equals(o)));
            final String[] inputKeyColumns = partitioned.get(true).toArray(String[]::new);
            final String[] inputNonKeyColumns = partitioned.get(false).toArray(String[]::new);

            validateSelectColumnForFormula(selectColumn);

            return new PrepareFormulaResult(inputKeyColumns, inputNonKeyColumns);
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Standard Aggregations
    // -----------------------------------------------------------------------------------------------------------------

    /**
     * Implementation class for conversion from a collection of {@link Aggregation aggregations} to an
     * {@link AggregationContext} for standard aggregations. Accumulates state by visiting each aggregation.
     */
    private final class NormalConverter extends Converter {
        /**
         * Whether the operators only ever receive additions: static and add-only inputs never remove or modify rows,
         * and aggregations of blink inputs ignore removals. Operators may then omit the state those changes need.
         */
        private final boolean onlyAdds;

        private NormalConverter(
                @NotNull final Table table,
                final boolean requireStateChangeRecorder,
                @NotNull final String... groupByColumnNames) {
            super(table, requireStateChangeRecorder, groupByColumnNames);
            onlyAdds = isAddOnly || isBlink;
        }

        // -------------------------------------------------------------------------------------------------------------
        // Aggregation.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final Count count) {
            addNoInputOperator(new CountAggregationOperator(count.column().name()));
        }

        @Override
        public void visit(@NotNull final CountWhere countWhere) {
            addCountWhereOperator(countWhere);
        }

        @Override
        public void visit(@NotNull final FirstRowKey firstRowKey) {
            addFirstOrLastOperators(true, firstRowKey.column().name());
        }

        @Override
        public void visit(@NotNull final LastRowKey lastRowKey) {
            addFirstOrLastOperators(false, lastRowKey.column().name());
        }

        @Override
        public void visit(@NotNull final Partition partition) {
            multiplePartitionsUnsupported();
            unsupportedForBlinkTables("Partition");
            addNoInputOperator(new PartitionByChunkedOperator(
                    table,
                    partition.includeGroupByColumns() ? table : (QueryTable) table.dropColumns(groupByColumnNames),
                    partition.column().name(),
                    PARTITION_ATTRIBUTE_COPIER,
                    groupByColumnNames));
        }

        @Override
        public void visit(@NotNull final Formula formula) {
            unsupportedForBlinkTables("Formula");
            validateFormulaIsNotReaggregating(formula);
            final SelectColumn selectColumn = SelectColumn.of(formula.selectable());

            final PrepareFormulaResult prepareFormula = prepareFormula(selectColumn, table.getDefinition(), Map.of());

            final GroupByChunkedOperator groupByChunkedOperator;
            final int existingGroupByOperatorIndex = existingGroupByOperatorIndex();
            if (existingGroupByOperatorIndex >= 0) {
                // if we have an existing group by operator, then use it (or update it to reflect our input columns)
                groupByChunkedOperator = ensureGroupByOperator(table, existingGroupByOperatorIndex, null,
                        makeSymmetricMatchPairs(prepareFormula.inputNonKeyColumns), false, false);
            } else {
                groupByChunkedOperator =
                        makeGroupByOperatorForFormula(makeSymmetricMatchPairs(prepareFormula.inputNonKeyColumns), table,
                                null);
            }

            final FormulaMultiColumnChunkedOperator op = new FormulaMultiColumnChunkedOperator(table,
                    groupByChunkedOperator, existingGroupByOperatorIndex < 0, selectColumn,
                    prepareFormula.inputKeyColumns, null, null, null);
            addNoInputOperator(op);
        }

        // -------------------------------------------------------------------------------------------------------------
        // AggSpec.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final AggSpecAbsSum absSum) {
            addBasicOperators((t, n) -> makeSumOperator(t, n, true, onlyAdds));
        }

        @Override
        public void visit(@NotNull final AggSpecApproximatePercentile approxPct) {
            addApproximatePercentileOperators(approxPct.percentile(),
                    approxPct.compression().orElse(TDigestPercentileOperator.COMPRESSION_DEFAULT));
        }

        @Override
        public void visit(@NotNull final AggSpecAvg avg) {
            addBasicOperators((t, n) -> makeAvgOperator(t, n, false, onlyAdds));
        }

        @Override
        public void visit(@NotNull final AggSpecCountDistinct countDistinct) {
            addBasicOperators((t, n) -> makeCountDistinctOperator(t, compareConsistentWithEquality(t), n,
                    countDistinct.countNulls(), false, false));
        }

        @Override
        public void visit(@NotNull final AggSpecDistinct distinct) {
            addBasicOperators((t, n) -> makeDistinctOperator(t, compareConsistentWithEquality(t), n,
                    distinct.includeNulls(), false, false));
        }

        @Override
        public void visit(@NotNull final AggSpecFirst first) {
            addFirstOrLastOperators(true, null);
        }

        @Override
        public void visit(@NotNull final AggSpecFormula formula) {
            unsupportedForBlinkTables("Formula");
            // Note: we do not attempt to reuse the groupBy operator for the deprecated "each" formula, we only reuse
            // them for the new-style multi-column formula operators
            final GroupByChunkedOperator groupByChunkedOperator = new GroupByChunkedOperator(table, false, null, null,
                    resultPairs.stream().map(pair -> MatchPair.of((Pair) pair.input())).toArray(MatchPair[]::new));
            final FormulaChunkedOperator formulaChunkedOperator = new FormulaChunkedOperator(groupByChunkedOperator,
                    true, formula.formula(), formula.paramToken(), compilationProcessor,
                    MatchPair.fromPairs(resultPairs));
            addNoInputOperator(formulaChunkedOperator);
        }

        @Override
        public void visit(AggSpecFreeze freeze) {
            addFreezeOperators(onlyAdds);
        }

        @Override
        public void visit(@NotNull final AggSpecGroup group) {
            unsupportedForBlinkTables("Group");

            final int existingOperator = existingGroupByOperatorIndex();
            if (existingOperator >= 0) {
                // Reuse the operator, adding a result extractor for the new result pairs
                GroupByChunkedOperator existing =
                        ensureGroupByOperator(table, existingOperator, null, MatchPair.fromPairs(resultPairs), false,
                                false);
                addNoInputOperator(existing.resultExtractor(resultPairs));
            } else {
                addNoInputOperator(
                        new GroupByChunkedOperator(table, true, null, null, MatchPair.fromPairs(resultPairs)));
            }
        }

        @Override
        public void visit(@NotNull final AggSpecLast last) {
            addFirstOrLastOperators(false, null);
        }

        @Override
        public void visit(@NotNull final AggSpecMax max) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addMinOrMaxOperators(false, max.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecMedian median) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addBasicOperators(
                    (t, n) -> makePercentileOperator(t, n, 0.50d, median.averageEvenlyDivided(),
                            median.ignoreNaN().orElse(PERCENTILE_IGNORE_NAN), onlyAdds));
        }

        @Override
        public void visit(@NotNull final AggSpecMin min) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addMinOrMaxOperators(true, min.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecPercentile pct) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addBasicOperators(
                    (t, n) -> makePercentileOperator(t, n, pct.percentile(), pct.averageEvenlyDivided(),
                            pct.ignoreNaN().orElse(PERCENTILE_IGNORE_NAN), onlyAdds));
        }

        @Override
        public void visit(@NotNull final AggSpecSortedFirst sortedFirst) {
            addSortedFirstOrLastOperator(sortedFirst.columns(), true, null);
        }

        @Override
        public void visit(@NotNull final AggSpecSortedLast sortedLast) {
            addSortedFirstOrLastOperator(sortedLast.columns(), false, null);
        }

        @Override
        public void visit(@NotNull final AggSpecStd std) {
            addBasicOperators((t, n) -> makeVarOrStdOperator(t, n, true, false, onlyAdds));
        }

        @Override
        public void visit(@NotNull final AggSpecSum sum) {
            addBasicOperators((t, n) -> makeSumOperator(t, n, false, onlyAdds));
        }

        public void visit(@NotNull final AggSpecTDigest tDigest) {
            addBasicOperators((t, n) -> new TDigestPercentileOperator(t,
                    tDigest.compression().orElse(TDigestPercentileOperator.COMPRESSION_DEFAULT), n,
                    ArrayTypeUtils.EMPTY_DOUBLE_ARRAY, ArrayTypeUtils.EMPTY_STRING_ARRAY));
        }

        @Override
        public void visit(@NotNull final AggSpecUnique unique) {
            addBasicOperators((t, n) -> makeUniqueOperator(t, compareConsistentWithEquality(t), n,
                    unique.includeNulls(), null, unique.nonUniqueSentinel().orElse(null), false, onlyAdds, false,
                    null));
        }

        @Override
        public void visit(@NotNull final AggSpecWAvg wAvg) {
            addWeightedAvgOrSumOperator(wAvg.weight().name(), false, false, onlyAdds);
        }

        @Override
        public void visit(@NotNull final AggSpecWSum wSum) {
            addWeightedAvgOrSumOperator(wSum.weight().name(), true, false, onlyAdds);
        }

        @Override
        public void visit(@NotNull final AggSpecVar var) {
            addBasicOperators((t, n) -> makeVarOrStdOperator(t, n, false, false, onlyAdds));
        }
    }

    /**
     * AggFormula SelectColumns read the rows of one bucket, so they are not permitted to have
     * {@link SelectColumn#hasCrossRowDependencies() cross-row dependencies} (virtual row variables or column arrays);
     * verify that.
     */
    private static void validateSelectColumnForFormula(SelectColumn selectColumn) {
        if (selectColumn.hasCrossRowDependencies()) {
            throw new IllegalArgumentException("AggFormula cannot use cross-row dependencies (virtual row variables or "
                    + "column arrays): " + selectColumn);
        }
    }

    /**
     * Don't let AggFormula formulas reaggregate except in a rollup.
     */
    private static void validateFormulaIsNotReaggregating(Formula formula) {
        if (formula.reaggregateAggregatedValues()) {
            throw new IllegalArgumentException("AggFormula does not support reaggregating except in a rollup.");
        }
    }

    /**
     * Setup the column definitions for a formula.
     * 
     * @param groupByColumnSet group by columns are passed through unchanged (as scalars)
     * @param definition the definition of our source table
     * @param extraColumns extra columns to add (for formula depth)
     */
    private void maybeInitializeVectorColumns(Set<String> groupByColumnSet, final TableDefinition definition,
            Map<String, ColumnDefinition<?>> extraColumns) {
        if (vectorColumnDefinitions != null) {
            return;
        }
        vectorColumnDefinitions = new LinkedHashMap<>();
        definition.getColumnStream().forEach(cd -> {
            ColumnDefinition<?> resultDefinition;
            if (groupByColumnSet.contains(cd.getName())) {
                resultDefinition = cd;
            } else {
                resultDefinition = ColumnDefinition.ofVector(
                        cd.getName(),
                        VectorFactory.forElementType(cd.getDataType()).vectorType(),
                        cd.getDataType());
            }
            vectorColumnDefinitions.put(cd.getName(), resultDefinition);
        });
        vectorColumnDefinitions.putAll(extraColumns);
    }


    private @NotNull GroupByChunkedOperator makeGroupByOperatorForFormula(final MatchPair[] pairs,
            final QueryTable table, final String exposedRowsets) {
        final boolean register = exposedRowsets != null;
        return new GroupByChunkedOperator(table, register, exposedRowsets, null, pairs);
    }

    /**
     * Convert the array of column names to MatchPairs of the form {@code Col_GRP__ROLLUP__}
     *
     * @param cols the columns to convert
     * @return the mangled name matchpairs
     */
    private static MatchPair @NotNull [] makeMangledMatchPairs(String[] cols) {
        return Arrays
                .stream(cols).map(col -> new MatchPair(col + ROLLUP_GRP_COLUMN_ID + ROLLUP_COLUMN_SUFFIX, col))
                .toArray(MatchPair[]::new);
    }

    /**
     * Convert the array of strings to MatchPairs of the form Col=Col
     *
     * @param columns the columns to convert to MatchPairs
     * @return an array of MatchPairs
     */
    private static MatchPair @NotNull [] makeSymmetricMatchPairs(String[] columns) {
        return Arrays.stream(columns).map(col -> new MatchPair(col, col)).toArray(MatchPair[]::new);
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Rollup Unsupported Operations
    // -----------------------------------------------------------------------------------------------------------------

    private interface UnsupportedRollupAggregations extends RollupAggregation.Visitor, AggSpec.Visitor {

        // -------------------------------------------------------------------------------------------------------------
        // RollupAggregation.Visitor for unsupported aggregations
        // -------------------------------------------------------------------------------------------------------------

        @Override
        @FinalDefault
        default void visit(@NotNull final FirstRowKey firstRowKey) {
            rollupUnsupported("FirstRowKey");
        }

        @Override
        @FinalDefault
        default void visit(@NotNull final LastRowKey lastRowKey) {
            rollupUnsupported("LastRowKey");
        }

        // -------------------------------------------------------------------------------------------------------------
        // AggSpec.Visitor for unsupported column aggregation specs
        // -------------------------------------------------------------------------------------------------------------

        @Override
        @FinalDefault
        default void visit(@NotNull final AggSpecApproximatePercentile approxPct) {
            rollupUnsupported("ApproximatePercentile");
        }

        @Override
        default void visit(AggSpecFreeze freeze) {
            rollupUnsupported("Freeze");
        }

        @Override
        @FinalDefault
        default void visit(@NotNull final AggSpecFormula formula) {
            rollupUnsupported("Formula");
        }

        @Override
        @FinalDefault
        default void visit(@NotNull final AggSpecMedian median) {
            rollupUnsupported("Median");
        }

        @Override
        @FinalDefault
        default void visit(@NotNull final AggSpecPercentile pct) {
            rollupUnsupported("Percentile");
        }

        @Override
        @FinalDefault
        default void visit(@NotNull final AggSpecTDigest tDigest) {
            rollupUnsupported("TDigest");
        }
    }

    private static void rollupUnsupported(@NotNull final String operationName) {
        throw new UnsupportedOperationException(String.format("Agg%s is not supported for rollup()", operationName));
    }

    private static void rollupUnsupported(@NotNull final String operationName, final int ticket) {
        throw new UnsupportedOperationException(String.format(
                "Agg%s is not supported for rollup(), see https://github.com/deephaven/deephaven-core/issues/%d",
                operationName, ticket));
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Rollup Base-level Aggregations
    // -----------------------------------------------------------------------------------------------------------------

    /**
     * Implementation class for conversion from a collection of {@link Aggregation aggregations} to an
     * {@link AggregationContext} for rollup base aggregations.
     */
    private final class RollupBaseConverter extends Converter
            implements RollupAggregation.Visitor, UnsupportedRollupAggregations {

        private int nextColumnIdentifier = 0;

        private RollupBaseConverter(
                @NotNull final Table table,
                final boolean requireStateChangeRecorder,
                @NotNull final String... groupByColumnNames) {
            super(table, requireStateChangeRecorder, groupByColumnNames);
        }

        @Override
        AggregationContext build() {
            final AggregationContext resultContext = super.build();
            return resultContext;
        }

        // -------------------------------------------------------------------------------------------------------------
        // RollupAggregation.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final Count count) {
            addNoInputOperator(new CountAggregationOperator(count.column().name()));
        }

        @Override
        public void visit(@NotNull final CountWhere countWhere) {
            addCountWhereOperator(countWhere);
        }

        @Override
        public void visit(@NotNull final NullColumns nullColumns) {
            transformers.add(new NullColumnAggregationTransformer(nullColumns.resultColumns()));
        }

        @Override
        public void visit(@NotNull final Partition partition) {
            multiplePartitionsUnsupported();
            unsupportedForBlinkTables("Partition for rollup with constituents included");
            if (!partition.includeGroupByColumns()) {
                throw new UnsupportedOperationException("Rollups never drop group-by columns when partitioning");
            }
            final PartitionByChunkedOperator partitionOperator = new PartitionByChunkedOperator(table,
                    table, partition.column().name(), PARTITION_ATTRIBUTE_COPIER, groupByColumnNames);

            addNoInputOperator(partitionOperator);
        }

        @Override
        public void visit(AggSpecGroup group) {
            unsupportedForBlinkTables("Group for rollup");

            final int indexOfExistingOperator = existingGroupByOperatorIndex();
            if (indexOfExistingOperator >= 0) {
                // share the existing operator for groupBy in a rollup base
                final GroupByChunkedOperator existing = ensureGroupByOperator(table, indexOfExistingOperator,
                        EXPOSED_GROUP_ROW_SETS.name(), MatchPair.fromPairs(resultPairs), false, false);
                addNoInputOperator(existing.resultExtractor(resultPairs));
            } else {
                addNoInputOperator(new GroupByChunkedOperator(table, true, EXPOSED_GROUP_ROW_SETS.name(),
                        null,
                        MatchPair.fromPairs(resultPairs)));
            }
        }

        @Override
        public void visit(Formula formula) {
            unsupportedForBlinkTables("Formula for rollup");

            final SelectColumn selectColumn = SelectColumn.of(formula.selectable());

            final PrepareFormulaResult prepareFormula =
                    prepareFormula(selectColumn, table.getDefinition(), EXTRA_ROLLUP_FORMULA_DEFINITIONS);

            final GroupByChunkedOperator groupByChunkedOperator;
            final boolean delegate;

            final int existingGroupByOperatorIndex = existingGroupByOperatorIndex();
            final MatchPair[] mangledMatchPairs = makeMangledMatchPairs(prepareFormula.inputNonKeyColumns);

            if (formula.reaggregateAggregatedValues()) {
                if (existingGroupByOperatorIndex >= 0) {
                    groupByChunkedOperator =
                            ensureGroupByOperator(table, existingGroupByOperatorIndex, null, mangledMatchPairs, true,
                                    true);
                    delegate = false;
                } else {
                    // When we are reaggregating, we do not expose the rowsets, because the next level creates a
                    // completely fresh operator
                    groupByChunkedOperator = makeGroupByOperatorForFormula(mangledMatchPairs, table, null);
                    // the operator is not added, so there is delegation
                    delegate = true;
                }
            } else {
                if (existingGroupByOperatorIndex >= 0) {
                    groupByChunkedOperator = ensureGroupByOperator(table, existingGroupByOperatorIndex,
                            EXPOSED_GROUP_ROW_SETS.name(), mangledMatchPairs, true, false);
                    delegate = false;
                } else {
                    // When we do not reaggregate, the next level needs access to our exposed group row sets
                    groupByChunkedOperator =
                            makeGroupByOperatorForFormula(mangledMatchPairs, table, EXPOSED_GROUP_ROW_SETS.name());
                    addNoInputOperator(groupByChunkedOperator);
                    // we added the operator, so we cannot delegate
                    delegate = false;
                }
            }

            final IntegerSingleValueSource depthSource = new IntegerSingleValueSource();
            depthSource.set(groupByColumnNames.length);

            // noinspection rawtypes
            final ObjectSingleValueSource<ObjectVector<String>> keyNameSource =
                    (ObjectSingleValueSource) new ObjectSingleValueSource<>(ObjectVector.class, String.class);
            keyNameSource.set(new ObjectVectorDirect<>(groupByColumnNames));

            final FormulaMultiColumnChunkedOperator op = new FormulaMultiColumnChunkedOperator(table,
                    groupByChunkedOperator, delegate, selectColumn, prepareFormula.inputKeyColumns, null, depthSource,
                    keyNameSource);
            addNoInputOperator(op);
        }

        // -------------------------------------------------------------------------------------------------------------
        // AggSpec.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final AggSpecAbsSum absSum) {
            addBasicOperators((t, n) -> makeSumOperator(t, n, true, false));
        }

        @Override
        public void visit(@NotNull final AggSpecAvg avg) {
            addBasicOperators((t, n) -> makeAvgOperator(t, n, true, false));
        }

        @Override
        public void visit(@NotNull final AggSpecCountDistinct countDistinct) {
            addBasicOperators((t, n) -> makeCountDistinctOperator(t, compareConsistentWithEquality(t), n,
                    countDistinct.countNulls(), true, false));
        }

        @Override
        public void visit(@NotNull final AggSpecDistinct distinct) {
            addBasicOperators((t, n) -> makeDistinctOperator(t, compareConsistentWithEquality(t), n,
                    distinct.includeNulls(), true, false));
        }

        @Override
        public void visit(@NotNull final AggSpecFirst first) {
            addFirstOrLastOperators(true, makeRedirectionName(nextColumnIdentifier++));
        }

        @Override
        public void visit(@NotNull final AggSpecLast last) {
            addFirstOrLastOperators(false, makeRedirectionName(nextColumnIdentifier++));
        }

        @Override
        public void visit(@NotNull final AggSpecMax max) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addMinOrMaxOperators(false, max.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecMin min) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            addMinOrMaxOperators(true, min.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecSortedFirst sortedFirst) {
            addSortedFirstOrLastOperator(sortedFirst.columns(), true, makeRedirectionName(nextColumnIdentifier++));
        }

        @Override
        public void visit(@NotNull final AggSpecSortedLast sortedLast) {
            addSortedFirstOrLastOperator(sortedLast.columns(), false, makeRedirectionName(nextColumnIdentifier++));
        }

        @Override
        public void visit(@NotNull final AggSpecStd std) {
            addBasicOperators((t, n) -> makeVarOrStdOperator(t, n, true, true, false));
        }

        @Override
        public void visit(@NotNull final AggSpecSum sum) {
            addBasicOperators((t, n) -> makeSumOperator(t, n, false, false));
        }

        @Override
        public void visit(@NotNull final AggSpecUnique unique) {
            addBasicOperators((t, n) -> makeUniqueOperator(t, compareConsistentWithEquality(t), n,
                    unique.includeNulls(), null, unique.nonUniqueSentinel().orElse(null), true, false, false, null));
        }

        @Override
        public void visit(@NotNull final AggSpecWSum wSum) {
            // Weighted sum does not need to expose internal columns to re-aggregate.
            addWeightedAvgOrSumOperator(wSum.weight().name(), true, false, false);
        }

        @Override
        public void visit(@NotNull final AggSpecWAvg wAvg) {
            // Weighted average needs access internal columns to re-aggregate.
            addWeightedAvgOrSumOperator(wAvg.weight().name(), false, true, false);
        }

        @Override
        public void visit(@NotNull final AggSpecVar var) {
            addBasicOperators((t, n) -> makeVarOrStdOperator(t, n, false, true, false));
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Rollup Reaggregated Aggregations
    // -----------------------------------------------------------------------------------------------------------------

    @FunctionalInterface
    private interface SsmBackOperatorFactory {
        IterativeChunkedAggregationOperator apply(
                @NotNull ColumnSource<SegmentedSortedMultiSet<?>> ssmSource,
                @NotNull ColumnSource<?> priorResultSource,
                @NotNull String resultName);
    }

    /**
     * Implementation class for conversion from a collection of {@link Aggregation aggregations} to an
     * {@link AggregationContext} for rollup reaggregated (not base level) aggregations.
     */
    private final class RollupReaggregatedConverter extends Converter
            implements RollupAggregation.Visitor, UnsupportedRollupAggregations {

        private int nextColumnIdentifier = 0;

        private RollupReaggregatedConverter(
                @NotNull final Table table,
                final boolean requireStateChangeRecorder,
                @NotNull final String... groupByColumnNames) {
            super(table, requireStateChangeRecorder, groupByColumnNames);
        }

        // -------------------------------------------------------------------------------------------------------------
        // RollupAggregation.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final Count count) {
            final String resultName = count.column().name();
            final ColumnSource<?> resultSource = table.getColumnSource(resultName);
            addOperator(makeSumOperator(resultSource.getType(), resultName, false, false), resultSource, resultName);
        }

        @Override
        public void visit(@NotNull final CountWhere countWhere) {
            final String resultName = countWhere.column().name();
            final ColumnSource<?> resultSource = table.getColumnSource(resultName);
            addOperator(makeSumOperator(resultSource.getType(), resultName, false, false), resultSource, resultName);
        }

        @Override
        public void visit(@NotNull final NullColumns nullColumns) {
            transformers.add(new NullColumnAggregationTransformer(nullColumns.resultColumns()));
        }

        @Override
        public void visit(@NotNull final Partition partition) {
            multiplePartitionsUnsupported();
            if (!partition.includeGroupByColumns()) {
                throw new UnsupportedOperationException("Rollups never drop group-by columns when partitioning");
            }

            final List<String> columnsToDrop = table.getDefinition().getColumnStream().map(ColumnDefinition::getName)
                    .filter(cn -> cn.endsWith(ROLLUP_COLUMN_SUFFIX)).collect(Collectors.toList());
            final QueryTable adjustedTable = columnsToDrop.isEmpty()
                    ? table
                    : (QueryTable) table.dropColumns(columnsToDrop);
            final PartitionByChunkedOperator partitionOperator = new PartitionByChunkedOperator(
                    table, adjustedTable, partition.column().name(), PARTITION_ATTRIBUTE_COPIER, groupByColumnNames);

            addNoInputOperator(partitionOperator);
        }

        @Override
        public void visit(AggSpecGroup group) {
            final ColumnSource<?> groupRowSet = table.getColumnSource(EXPOSED_GROUP_ROW_SETS.name());
            final MatchPair[] pairs = new MatchPair[resultPairs.size()];
            for (int ii = 0; ii < resultPairs.size(); ++ii) {
                pairs[ii] = new MatchPair(resultPairs.get(ii).output().name(), resultPairs.get(ii).output().name());
            }
            final int existingGroupByOperatorIndex = existingGroupByReaggregateIndex();
            if (existingGroupByOperatorIndex >= 0) {
                final GroupByReaggregateOperator existing = ensureGroupByReaggregateOperator(table,
                        existingGroupByOperatorIndex, EXPOSED_GROUP_ROW_SETS.name(), pairs);
                addNoInputOperator(existing.resultExtractor(resultPairs));
            } else {
                addOperator(new GroupByReaggregateOperator(table, true, EXPOSED_GROUP_ROW_SETS.name(), null, pairs),
                        groupRowSet,
                        EXPOSED_GROUP_ROW_SETS.name());
            }
        }

        @Override
        public void visit(Formula formula) {
            final SelectColumn selectColumn = SelectColumn.of(formula.selectable());

            final TableDefinition sourceDefinition;
            if (formula.reaggregateAggregatedValues()) {
                sourceDefinition = table.getDefinition();
            } else {
                sourceDefinition = ((WithSource) AggregationProcessor.this).source.getDefinition();
            }

            final PrepareFormulaResult prepareFormula = prepareFormula(selectColumn,
                    sourceDefinition, EXTRA_ROLLUP_FORMULA_DEFINITIONS);

            final Map<String, String> renames = new HashMap<>();
            final MatchPair[] groupPairs = new MatchPair[prepareFormula.inputNonKeyColumns.length];

            for (int ii = 0; ii < prepareFormula.inputNonKeyColumns.length; ++ii) {
                final String mangledColumn =
                        prepareFormula.inputNonKeyColumns[ii] + ROLLUP_GRP_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                if (table.hasColumns(mangledColumn)) {
                    groupPairs[ii] = new MatchPair(mangledColumn, mangledColumn);
                    renames.put(mangledColumn, prepareFormula.inputNonKeyColumns[ii]);
                } else {
                    // reagg uses the output name
                    groupPairs[ii] = new MatchPair(mangledColumn, prepareFormula.inputNonKeyColumns[ii]);
                    // we are not changing the input column name, so don't need the rename
                    renames.put(prepareFormula.inputNonKeyColumns[ii], prepareFormula.inputNonKeyColumns[ii]);
                }
            }

            // we need to make sure the returned type is consistent with the source table
            final Class<?> returnedType = selectColumn.getReturnedType();
            final Class<?> returnedComponentType = selectColumn.getReturnedComponentType();
            final String name = selectColumn.getName();
            final ColumnSource<?> parentSource = table.getColumnSource(name);
            final Class<?> expectedType = parentSource.getType();
            final Class<?> expectedComponentType = parentSource.getComponentType();
            if (!expectedType.equals(returnedType)) {
                throw new IllegalArgumentException(
                        "Inconsistent return type in rollup for Formula column '" + name + "': previous level was "
                                + expectedType + ", but level " + groupByColumnNames.length + " is " + returnedType);
            }
            if (!Objects.equals(expectedComponentType, returnedComponentType)) {
                throw new IllegalArgumentException("Inconsistent return component type in rollup for Formula column '"
                        + name + "': previous level was " + expectedComponentType + ", but level "
                        + groupByColumnNames.length + " is " + returnedComponentType);
            }

            final IntegerSingleValueSource depthSource = new IntegerSingleValueSource();
            depthSource.set(groupByColumnNames.length);
            final ObjectSingleValueSource<ObjectVector<String>> keyNameSource =
                    (ObjectSingleValueSource) new ObjectSingleValueSource<>(ObjectVector.class, String.class);
            keyNameSource.set(new ObjectVectorDirect<>(groupByColumnNames));

            if (formula.reaggregateAggregatedValues()) {
                GroupByChunkedOperator groupByOperator;

                /*
                 * There is no point looking for an existing {@link GroupByChunkedOperator}. Because we are
                 * reaggregating; an existing AggGroup would use the {@link GroupByReaggregateOperator}, and any
                 * formulas would have a delegated operator that is not exposed.
                 */
                final List<String> hiddenPairs =
                        Arrays.stream(groupPairs).map(mp -> mp.left().name()).collect(Collectors.toList());
                groupByOperator = new GroupByChunkedOperator(table, false, null, hiddenPairs, groupPairs);

                // everything gets hidden
                final FormulaMultiColumnChunkedOperator op =
                        new FormulaMultiColumnChunkedOperator(table, groupByOperator,
                                true, selectColumn, prepareFormula.inputKeyColumns, renames, depthSource,
                                keyNameSource);

                addOperator(op, null, prepareFormula.inputNonKeyColumns);
            } else {
                final ColumnSource<?> groupRowSet = table.getColumnSource(EXPOSED_GROUP_ROW_SETS.name());
                GroupByReaggregateOperator groupByOperator;

                final int existingIndex = existingGroupByReaggregateIndex();
                if (existingIndex >= 0) {
                    groupByOperator = ensureGroupByReaggregateOperator(table, existingIndex,
                            EXPOSED_GROUP_ROW_SETS.name(), groupPairs);
                } else {
                    groupByOperator =
                            new GroupByReaggregateOperator(table, true, EXPOSED_GROUP_ROW_SETS.name(), null,
                                    groupPairs);
                    addOperator(groupByOperator, groupRowSet, EXPOSED_GROUP_ROW_SETS.name());
                }

                final FormulaMultiColumnChunkedOperator op =
                        new FormulaMultiColumnChunkedOperator(table, groupByOperator,
                                false, selectColumn, prepareFormula.inputKeyColumns, renames, depthSource,
                                keyNameSource);
                addOperator(op, groupRowSet, EXPOSED_GROUP_ROW_SETS.name());
            }
        }


        // -------------------------------------------------------------------------------------------------------------
        // AggSpec.Visitor
        // -------------------------------------------------------------------------------------------------------------

        @Override
        public void visit(@NotNull final AggSpecAbsSum absSum) {
            reaggregateAsSum();
        }

        @Override
        public void visit(@NotNull final AggSpecAvg avg) {
            reaggregateAvgOperator();
        }

        @Override
        public void visit(@NotNull final AggSpecCountDistinct countDistinct) {
            reaggregateSsmBackedOperator((ssmSrc, priorResultSrc, n) -> makeCountDistinctOperator(
                    ssmSrc.getComponentType(), ssmsEqualsConsistent(ssmSrc), n, countDistinct.countNulls(), true,
                    true));
        }

        @Override
        public void visit(@NotNull final AggSpecDistinct distinct) {
            reaggregateSsmBackedOperator((ssmSrc, priorResultSrc, n) -> makeDistinctOperator(
                    priorResultSrc.getComponentType(), ssmsEqualsConsistent(ssmSrc), n, distinct.includeNulls(), true,
                    true));
        }

        @Override
        public void visit(@NotNull final AggSpecFirst first) {
            reaggregateFirstOrLastOperator(true);
        }

        @Override
        public void visit(@NotNull final AggSpecLast last) {
            reaggregateFirstOrLastOperator(false);
        }

        @Override
        public void visit(@NotNull final AggSpecMax max) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            reaggregateMinOrMaxOperators(false, max.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecMin min) {
            // fall back to the global default when the spec leaves ignoreNaN unset
            reaggregateMinOrMaxOperators(true, min.ignoreNaN().orElse(MIN_MAX_IGNORE_NAN));
        }

        @Override
        public void visit(@NotNull final AggSpecSortedFirst sortedFirst) {
            reaggregateSortedFirstOrLastOperator(sortedFirst.columns(), true);
        }

        @Override
        public void visit(@NotNull final AggSpecSortedLast sortedLast) {
            reaggregateSortedFirstOrLastOperator(sortedLast.columns(), false);
        }

        @Override
        public void visit(@NotNull final AggSpecStd std) {
            reaggregateStdOrVarOperators(true);
        }

        @Override
        public void visit(@NotNull final AggSpecSum sum) {
            reaggregateAsSum();
        }

        @Override
        public void visit(@NotNull final AggSpecUnique unique) {
            // The unique reaggregation reads each constituent's value column plus its singletonCount column (which
            // classifies the constituent as empty, uniquely a single value, or non-unique) rather than its SSM.
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();
                final ColumnSource<?> rawValueSource = table.getColumnSource(resultName);
                // Need both the raw value source and the reinterpreted one: Instant aggregates as long, so the
                // operator reads long chunks, but the raw type is what picks the operator and its Instant result type.
                final ColumnSource<?> valueSource = maybeReinterpretInstantAsLong(rawValueSource);
                final String singletonCountName =
                        resultName + ROLLUP_DISTINCT_SSM_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final ColumnSource<?> singletonCountSource = table.getColumnSource(singletonCountName);
                final Class<?> rawValueType = rawValueSource.getType();
                final IterativeChunkedAggregationOperator operator = makeUniqueOperator(rawValueType,
                        compareConsistentWithEquality(rawValueType), resultName, unique.includeNulls(), null,
                        unique.nonUniqueSentinel().orElse(null), true, false, true, singletonCountSource);
                addOperator(operator, valueSource, resultName, singletonCountName);
            }
        }

        @Override
        public void visit(@NotNull final AggSpecWSum wSum) {
            reaggregateAsSum();
        }

        @Override
        public void visit(@NotNull final AggSpecWAvg wAvg) {
            reaggregateWAvgOperator();
        }


        @Override
        public void visit(@NotNull final AggSpecVar var) {
            reaggregateStdOrVarOperators(false);
        }

        private void reaggregateAsSum() {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();
                final ColumnSource<?> resultSource = table.getColumnSource(resultName);

                addOperator(makeSumOperator(resultSource.getType(), resultName, false, false), resultSource,
                        resultName);
            }
        }

        private void reaggregateSsmBackedOperator(@NotNull final SsmBackOperatorFactory operatorFactory) {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();
                final String ssmName = resultName + ROLLUP_DISTINCT_SSM_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final ColumnSource<SegmentedSortedMultiSet<?>> ssmSource = table.getColumnSource(ssmName);
                final ColumnSource<?> priorResultSource = table.getColumnSource(resultName);
                final IterativeChunkedAggregationOperator operator = operatorFactory.apply(
                        ssmSource, priorResultSource, resultName);

                addOperator(operator, ssmSource, ssmName);
            }
        }

        private void reaggregateFirstOrLastOperator(final boolean isFirst) {
            final ColumnName redirectionColumnName = ColumnName.of(makeRedirectionName(nextColumnIdentifier++));
            resultPairs = Stream.concat(
                    resultPairs.stream().map(Pair::output),
                    Stream.of(redirectionColumnName))
                    .collect(Collectors.toList());
            addSortedFirstOrLastOperator(List.of(SortColumn.asc(redirectionColumnName)), isFirst, null);
        }

        private void reaggregateSortedFirstOrLastOperator(
                @NotNull final List<SortColumn> sortColumns, final boolean isFirst) {
            // Carry the originating source row key forward, exactly as First/Last does, so this re-aggregation breaks
            // sort-value ties by the original row key instead of by this level's row keys. The child level exposed its
            // selected source row key under this same name (the identifier sequence matches across levels); we re-sort
            // by the sort columns with that carried row key appended as the final, tie-breaking sort column, and add it
            // to resultPairs so it is re-exposed (redirected from the child) for the next level up.
            final ColumnName redirectionColumnName = ColumnName.of(makeRedirectionName(nextColumnIdentifier++));
            resultPairs = Stream.concat(
                    resultPairs.stream().map(Pair::output),
                    Stream.of(redirectionColumnName))
                    .collect(Collectors.toList());
            final List<SortColumn> reaggregationSortColumns = Stream.concat(
                    sortColumns.stream(),
                    Stream.of(SortColumn.asc(redirectionColumnName)))
                    .collect(Collectors.toList());
            addSortedFirstOrLastOperator(reaggregationSortColumns, isFirst, null);
        }

        private void reaggregateMinOrMaxOperators(final boolean isMin, final boolean ignoreNaN) {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();
                addMinOrMaxOperator(isMin, ignoreNaN, resultName, resultName);
            }
        }

        private void reaggregateAvgOperator() {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();

                final String runningSumName = resultName + ROLLUP_RUNNING_SUM_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final Class<?> runningSumType = table.getColumnSource(runningSumName).getType();

                final String nonNullCountName = resultName + ROLLUP_NONNULL_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final LongChunkedSumOperator nonNullCountOp = addAndGetLongSumOperator(nonNullCountName);

                final String nanCountName = resultName + ROLLUP_NAN_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;

                if (table.hasColumns(nanCountName)) {
                    final DoubleChunkedSumOperator runningSumOp = addAndGetDoubleSumOperator(runningSumName);

                    final LongChunkedSumOperator nanCountOp = addAndGetLongSumOperator(nanCountName);

                    final String piCountName = resultName + ROLLUP_PI_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                    final LongChunkedSumOperator piCountOp = addAndGetLongSumOperator(piCountName);

                    final String niCountName = resultName + ROLLUP_NI_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                    final LongChunkedSumOperator niCountOp = addAndGetLongSumOperator(niCountName);

                    final Class<?> resultType = table.getColumnSource(resultName).getType();
                    if (resultType == float.class) {
                        addOperator(new FloatChunkedReAvgOperator(resultName,
                                runningSumOp, nonNullCountOp, nanCountOp, piCountOp, niCountOp),
                                null, nonNullCountName, runningSumName, nanCountName, piCountName, niCountName);
                    } else { // resultType == double.class
                        addOperator(new DoubleChunkedReAvgOperator(resultName,
                                runningSumOp, nonNullCountOp, nanCountOp, piCountOp, niCountOp),
                                null, nonNullCountName, runningSumName, nanCountName, piCountName, niCountName);
                    }
                } else if (BigInteger.class.isAssignableFrom(runningSumType)) {
                    final BigIntegerChunkedSumOperator runningSumOp = addAndGetBigIntegerSumOperator(runningSumName);
                    addOperator(new BigIntegerChunkedReAvgOperator(resultName, runningSumOp, nonNullCountOp),
                            null, nonNullCountName, runningSumName);
                } else if (BigDecimal.class.isAssignableFrom(runningSumType)) {
                    final BigDecimalChunkedSumOperator runningSumOp = addAndGetBigDecimalSumOperator(runningSumName);
                    addOperator(new BigDecimalChunkedReAvgOperator(resultName, runningSumOp, nonNullCountOp),
                            null, nonNullCountName, runningSumName);
                } else {
                    final LongChunkedSumOperator runningSumOp = addAndGetLongSumOperator(runningSumName);
                    addOperator(new IntegralChunkedReAvgOperator(resultName, runningSumOp, nonNullCountOp),
                            null, nonNullCountName, runningSumName);
                }
            }
        }

        private void reaggregateWAvgOperator() {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();

                // Make a recording operator for the sum of weights column
                final String sumOfWeightsName = resultName + ROLLUP_SUM_WEIGHTS_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final ColumnSource<?> sumOfWeightsSource = table.getColumnSource(sumOfWeightsName);

                final DoubleWeightRecordingInternalOperator doubleWeightOperator =
                        new DoubleWeightRecordingInternalOperator(sumOfWeightsSource.getChunkType());
                addOperator(doubleWeightOperator, sumOfWeightsSource, resultName, sumOfWeightsName);

                final ColumnSource<?> weightedAveragesSource = table.getColumnSource(resultName);

                // The sum of weights column is directly usable as the weights for the WAvg re-aggregation.
                final IterativeChunkedAggregationOperator resultOperator = new ChunkedWeightedAverageOperator(
                        weightedAveragesSource.getChunkType(), doubleWeightOperator, resultName, true, false);

                addOperator(resultOperator, weightedAveragesSource, resultName, sumOfWeightsName);
            }
        }

        private void reaggregateStdOrVarOperators(final boolean isStd) {
            for (final Pair pair : resultPairs) {
                final String resultName = pair.output().name();

                final String runningSumName = resultName + ROLLUP_RUNNING_SUM_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final Class<?> runningSumType = table.getColumnSource(runningSumName).getType();

                final String runningSum2Name = resultName + ROLLUP_RUNNING_SUM2_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;

                final String nonNullCountName = resultName + ROLLUP_NONNULL_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                final LongChunkedSumOperator nonNullCountOp = addAndGetLongSumOperator(nonNullCountName);

                final String nanCountName = resultName + ROLLUP_NAN_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;

                if (table.hasColumns(nanCountName)) {
                    final DoubleChunkedSumOperator runningSumOp = addAndGetDoubleSumOperator(runningSumName);
                    final DoubleChunkedSumOperator runningSum2Op = addAndGetDoubleSumOperator(runningSum2Name);

                    final LongChunkedSumOperator nanCountOp = addAndGetLongSumOperator(nanCountName);

                    final String piCountName = resultName + ROLLUP_PI_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                    final LongChunkedSumOperator piCountOp = addAndGetLongSumOperator(piCountName);

                    final String niCountName = resultName + ROLLUP_NI_COUNT_COLUMN_ID + ROLLUP_COLUMN_SUFFIX;
                    final LongChunkedSumOperator niCountOp = addAndGetLongSumOperator(niCountName);

                    addOperator(new FloatChunkedReVarOperator(resultName, isStd, runningSumOp, runningSum2Op,
                            nonNullCountOp, nanCountOp, piCountOp, niCountOp), null,
                            nonNullCountName, runningSumName, runningSum2Name, nanCountName, piCountName, niCountName);
                } else if (BigInteger.class.isAssignableFrom(runningSumType)) {
                    final BigIntegerChunkedSumOperator runningSumOp = addAndGetBigIntegerSumOperator(runningSumName);
                    final BigIntegerChunkedSumOperator runningSum2Op = addAndGetBigIntegerSumOperator(runningSum2Name);
                    addOperator(new BigIntegerChunkedReVarOperator(resultName, isStd,
                            runningSumOp, runningSum2Op, nonNullCountOp),
                            null, nonNullCountName, runningSumName, runningSum2Name);
                } else if (BigDecimal.class.isAssignableFrom(runningSumType)) {
                    final BigDecimalChunkedSumOperator runningSumOp = addAndGetBigDecimalSumOperator(runningSumName);
                    final BigDecimalChunkedSumOperator runningSum2Op = addAndGetBigDecimalSumOperator(runningSum2Name);
                    addOperator(new BigDecimalChunkedReVarOperator(resultName, isStd,
                            runningSumOp, runningSum2Op, nonNullCountOp),
                            null, nonNullCountName, runningSumName, runningSum2Name);
                } else {
                    final DoubleChunkedSumOperator runningSumOp = addAndGetDoubleSumOperator(runningSumName);
                    final DoubleChunkedSumOperator runningSum2Op = addAndGetDoubleSumOperator(runningSum2Name);
                    addOperator(new IntegralChunkedReVarOperator(resultName, isStd,
                            runningSumOp, runningSum2Op, nonNullCountOp),
                            null, nonNullCountName, runningSumName, runningSum2Name);
                }
            }
        }

        private BigDecimalChunkedSumOperator addAndGetBigDecimalSumOperator(@NotNull final String inputColumnName) {
            return getAndAddBasicOperator(n -> new BigDecimalChunkedSumOperator(false, false, n), inputColumnName);
        }

        private BigIntegerChunkedSumOperator addAndGetBigIntegerSumOperator(@NotNull final String inputColumnName) {
            return getAndAddBasicOperator(n -> new BigIntegerChunkedSumOperator(false, false, n), inputColumnName);
        }

        private DoubleChunkedSumOperator addAndGetDoubleSumOperator(@NotNull final String inputColumnName) {
            return getAndAddBasicOperator(n -> new DoubleChunkedSumOperator(false, false, n), inputColumnName);
        }

        private LongChunkedSumOperator addAndGetLongSumOperator(@NotNull final String inputColumnName) {
            return getAndAddBasicOperator(n -> new LongChunkedSumOperator(false, false, n), inputColumnName);
        }

        private <OP_TYPE extends IterativeChunkedAggregationOperator> OP_TYPE getAndAddBasicOperator(
                @NotNull final Function<String, OP_TYPE> opFactory, @NotNull final String inputColumnName) {
            OP_TYPE operator = opFactory.apply(inputColumnName);
            addOperator(operator, table.getColumnSource(inputColumnName), inputColumnName);
            return operator;
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Basic Helpers
    // -----------------------------------------------------------------------------------------------------------------

    private static AggregationContext makeSourceRowLookupAggregationContext() {
        // NB: UniqueRowKeyChunkedOperator is a StateChangeRecorder
        Assert.assertion(StateChangeRecorder.class.isAssignableFrom(UniqueRowKeyChunkedOperator.class),
                "StateChangeRecorder.class.isAssignableFrom(UniqueRowKeyChunkedOperator.class)");
        // noinspection unchecked
        return new AggregationContext(
                new IterativeChunkedAggregationOperator[] {
                        new UniqueRowKeyChunkedOperator(TreeConstants.SOURCE_ROW_LOOKUP_ROW_KEY_COLUMN.name())},
                new String[][] {ArrayTypeUtils.EMPTY_STRING_ARRAY},
                new ChunkSource.WithPrev[] {null},
                new AggregationContextTransformer[] {new RowLookupAttributeSetter()});
    }

    private static AggregationContext makeEmptyAggregationContext(final boolean requireStateChangeRecorder) {
        if (requireStateChangeRecorder) {
            // noinspection unchecked
            return new AggregationContext(
                    new IterativeChunkedAggregationOperator[] {new CountAggregationOperator(null)},
                    new String[][] {ArrayTypeUtils.EMPTY_STRING_ARRAY},
                    new ChunkSource.WithPrev[] {null});
        }
        // noinspection unchecked
        return new AggregationContext(
                ZERO_LENGTH_ITERATIVE_CHUNKED_AGGREGATION_OPERATOR_ARRAY,
                ArrayTypeUtils.EMPTY_STRING_ARRAY_ARRAY,
                ZERO_LENGTH_CHUNK_SOURCE_WITH_PREV_ARRAY);
    }

    private static AggregationContext makeExposedGroupRowSetAggregationContext(
            @NotNull final Table inputTable,
            final boolean requireStateChangeRecorder) {
        final QueryTable inputQueryTable = (QueryTable) inputTable.coalesce();
        if (requireStateChangeRecorder) {
            // noinspection unchecked
            return new AggregationContext(
                    new IterativeChunkedAggregationOperator[] {
                            new GroupByChunkedOperator(inputQueryTable, true, EXPOSED_GROUP_ROW_SETS.name(), null),
                            new CountAggregationOperator(null)
                    },
                    new String[][] {ArrayTypeUtils.EMPTY_STRING_ARRAY, ArrayTypeUtils.EMPTY_STRING_ARRAY},
                    new ChunkSource.WithPrev[] {null, null},
                    new AggregationContextTransformer[] {new RowLookupAttributeSetter()});
        }
        // noinspection unchecked
        return new AggregationContext(
                new IterativeChunkedAggregationOperator[] {
                        new GroupByChunkedOperator(inputQueryTable, true, EXPOSED_GROUP_ROW_SETS.name(), null)
                },
                new String[][] {ArrayTypeUtils.EMPTY_STRING_ARRAY},
                new ChunkSource.WithPrev[] {null},
                new AggregationContextTransformer[] {new RowLookupAttributeSetter()});
    }

    private static ColumnSource<?> maybeReinterpretInstantAsLong(@NotNull final ColumnSource<?> inputSource) {
        // noinspection unchecked
        return inputSource.getType() == Instant.class
                ? ReinterpretUtils.instantToLongSource((ColumnSource<Instant>) inputSource)
                : inputSource;
    }

    private static boolean isFloatingPoint(@NotNull final ChunkType chunkType) {
        return chunkType == ChunkType.Float
                || chunkType == ChunkType.Double;
    }

    private static boolean isInteger(@NotNull final ChunkType chunkType) {
        return chunkType == ChunkType.Char
                || chunkType == ChunkType.Byte
                || chunkType == ChunkType.Short
                || chunkType == ChunkType.Int
                || chunkType == ChunkType.Long;
    }

    private enum WeightedOpResultType {
        INTEGER, FLOATING_POINT
    }

    private static class WeightedOpResult {

        private final Pair pair;
        private final WeightedOpResultType type;
        private final ColumnSource<?> source;

        private WeightedOpResult(@NotNull final Pair pair, @NotNull final WeightedOpResultType type,
                @NotNull final ColumnSource<?> source) {
            this.pair = pair;
            this.type = type;
            this.source = source;
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Operator Construction Helpers (e.g. to multiplex on input/output data type)
    // -----------------------------------------------------------------------------------------------------------------

    /**
     * @param onlyAdds whether the operator only ever receives additions, so it may omit the state that removals and
     *        modifications need
     */
    private static IterativeChunkedAggregationOperator makeSumOperator(
            @NotNull final Class<?> type,
            @NotNull final String name,
            final boolean isAbsolute,
            final boolean onlyAdds) {
        if (type == Boolean.class || type == boolean.class) {
            return new BooleanChunkedSumOperator(onlyAdds, name);
        } else if (type == Byte.class || type == byte.class) {
            return new ByteChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Character.class || type == char.class) {
            return new CharChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Double.class || type == double.class) {
            return new DoubleChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Float.class || type == float.class) {
            return new FloatChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Integer.class || type == int.class) {
            return new IntChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Long.class || type == long.class) {
            return new LongChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == Short.class || type == short.class) {
            return new ShortChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == BigInteger.class) {
            return new BigIntegerChunkedSumOperator(isAbsolute, onlyAdds, name);
        } else if (type == BigDecimal.class) {
            return new BigDecimalChunkedSumOperator(isAbsolute, onlyAdds, name);
        }
        throw new UnsupportedOperationException("Unsupported type " + type);
    }

    private static IterativeChunkedAggregationOperator makeMinOrMaxOperator(
            @NotNull final Class<?> type,
            @NotNull final String name,
            final boolean isMin,
            final boolean ignoreNaN,
            final boolean isBlinkOrAddOnly) {
        if (!isBlinkOrAddOnly) {
            return new SsmChunkedMinMaxOperator(type, compareConsistentWithEquality(type), isMin, ignoreNaN, name);
        }
        if (type == Byte.class || type == byte.class) {
            return new ByteChunkedAddOnlyMinMaxOperator(isMin, name);
        } else if (type == Character.class || type == char.class) {
            return new CharChunkedAddOnlyMinMaxOperator(isMin, name);
        } else if (type == Double.class || type == double.class) {
            return new DoubleChunkedAddOnlyMinMaxOperator(ignoreNaN, isMin, name);
        } else if (type == Float.class || type == float.class) {
            return new FloatChunkedAddOnlyMinMaxOperator(ignoreNaN, isMin, name);
        } else if (type == Integer.class || type == int.class) {
            return new IntChunkedAddOnlyMinMaxOperator(isMin, name);
        } else if (type == Long.class || type == long.class || type == Instant.class) {
            return new LongChunkedAddOnlyMinMaxOperator(type, isMin, name);
        } else if (type == Short.class || type == short.class) {
            return new ShortChunkedAddOnlyMinMaxOperator(isMin, name);
        } else if (type == Boolean.class || type == boolean.class) {
            return new BooleanChunkedAddOnlyMinMaxOperator(isMin, name);
        } else {
            return new ObjectChunkedAddOnlyMinMaxOperator(type, isMin, name);
        }
    }

    /**
     * A reaggregated rollup level merges the sets of the level below into its own, so it adopts the equality decision
     * with which those sets were created, and every level of the rollup holds sets of one family. An Object set column
     * has the data type of the sets it holds (see
     * {@link io.deephaven.engine.table.impl.by.ssmcountdistinct.ObjectSsmBackedSource}); other set columns ignore the
     * decision.
     *
     * @param ssmSource the set column of the level below
     * @return true when the sets of the level below are EqualsConsistentObject sets
     */
    private static boolean ssmsEqualsConsistent(@NotNull final ColumnSource<?> ssmSource) {
        return ssmSource.getType() == EqualsConsistentObjectSegmentedSortedMultiset.class;
    }

    private static IterativeChunkedAggregationOperator makeCountDistinctOperator(
            @NotNull final Class<?> type,
            final boolean equalsConsistent,
            @NotNull final String name,
            final boolean countNulls,
            final boolean exposeInternal,
            final boolean reaggregated) {
        if (type == Byte.class || type == byte.class) {
            return reaggregated
                    ? new ByteRollupCountDistinctOperator(name, countNulls)
                    : new ByteChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Character.class || type == char.class) {
            return reaggregated
                    ? new CharRollupCountDistinctOperator(name, countNulls)
                    : new CharChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Double.class || type == double.class) {
            return reaggregated
                    ? new DoubleRollupCountDistinctOperator(name, countNulls)
                    : new DoubleChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Float.class || type == float.class) {
            return reaggregated
                    ? new FloatRollupCountDistinctOperator(name, countNulls)
                    : new FloatChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Integer.class || type == int.class) {
            return reaggregated
                    ? new IntRollupCountDistinctOperator(name, countNulls)
                    : new IntChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Long.class || type == long.class || type == Instant.class) {
            return reaggregated
                    ? new LongRollupCountDistinctOperator(name, countNulls)
                    : new LongChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else if (type == Short.class || type == short.class) {
            return reaggregated
                    ? new ShortRollupCountDistinctOperator(name, countNulls)
                    : new ShortChunkedCountDistinctOperator(name, countNulls, exposeInternal);
        } else {
            return reaggregated
                    ? new ObjectRollupCountDistinctOperator(type, equalsConsistent, name, countNulls)
                    : new ObjectChunkedCountDistinctOperator(type, equalsConsistent, name, countNulls, exposeInternal);
        }
    }

    private static IterativeChunkedAggregationOperator makeDistinctOperator(
            @NotNull final Class<?> type,
            final boolean equalsConsistent,
            @NotNull final String name,
            final boolean includeNulls,
            final boolean exposeInternal,
            final boolean reaggregated) {
        if (type == Byte.class || type == byte.class) {
            return reaggregated
                    ? new ByteRollupDistinctOperator(name, includeNulls)
                    : new ByteChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else if (type == Character.class || type == char.class) {
            return reaggregated
                    ? new CharRollupDistinctOperator(name, includeNulls)
                    : new CharChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else if (type == Double.class || type == double.class) {
            return reaggregated
                    ? new DoubleRollupDistinctOperator(name, includeNulls)
                    : new DoubleChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else if (type == Float.class || type == float.class) {
            return reaggregated
                    ? new FloatRollupDistinctOperator(name, includeNulls)
                    : new FloatChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else if (type == Integer.class || type == int.class) {
            return reaggregated
                    ? new IntRollupDistinctOperator(name, includeNulls)
                    : new IntChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else if (type == Long.class || type == long.class || type == Instant.class) {
            return reaggregated
                    ? new LongRollupDistinctOperator(type, name, includeNulls)
                    : new LongChunkedDistinctOperator(type, name, includeNulls, exposeInternal);
        } else if (type == Short.class || type == short.class) {
            return reaggregated
                    ? new ShortRollupDistinctOperator(name, includeNulls)
                    : new ShortChunkedDistinctOperator(name, includeNulls, exposeInternal);
        } else {
            return reaggregated
                    ? new ObjectRollupDistinctOperator(type, equalsConsistent, name, includeNulls)
                    : new ObjectChunkedDistinctOperator(type, equalsConsistent, name, includeNulls, exposeInternal);
        }
    }

    private static IterativeChunkedAggregationOperator makeUniqueOperator(
            @NotNull final Class<?> type,
            final boolean equalsConsistent,
            @NotNull final String resultName,
            final boolean includeNulls,
            @SuppressWarnings("SameParameterValue") final UnionObject onlyNullsSentinel,
            final UnionObject nonUniqueSentinel,
            final boolean exposeInternal,
            final boolean onlyAdds,
            final boolean reaggregated,
            final ColumnSource<?> constituentSingletonCount) {
        checkType(resultName, "Only Nulls Sentinel", type, onlyNullsSentinel);
        checkType(resultName, "Non Unique Sentinel", type, nonUniqueSentinel);
        if (type == Byte.class || type == byte.class) {
            final byte onsAsType = UnionObjectUtils.byteValue(onlyNullsSentinel);
            final byte nusAsType = UnionObjectUtils.byteValue(nonUniqueSentinel);
            return reaggregated
                    ? new ByteRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new ByteChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new ByteChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Character.class || type == char.class) {
            final char onsAsType = UnionObjectUtils.charValue(onlyNullsSentinel);
            final char nusAsType = UnionObjectUtils.charValue(nonUniqueSentinel);
            return reaggregated
                    ? new CharRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new CharChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new CharChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Double.class || type == double.class) {
            final double onsAsType = UnionObjectUtils.doubleValue(onlyNullsSentinel);
            final double nusAsType = UnionObjectUtils.doubleValue(nonUniqueSentinel);
            return reaggregated
                    ? new DoubleRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new DoubleChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new DoubleChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Float.class || type == float.class) {
            final float onsAsType = UnionObjectUtils.floatValue(onlyNullsSentinel);
            final float nusAsType = UnionObjectUtils.floatValue(nonUniqueSentinel);
            return reaggregated
                    ? new FloatRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new FloatChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new FloatChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Integer.class || type == int.class) {
            final int onsAsType = UnionObjectUtils.intValue(onlyNullsSentinel);
            final int nusAsType = UnionObjectUtils.intValue(nonUniqueSentinel);
            return reaggregated
                    ? new IntRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new IntChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new IntChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Long.class || type == long.class || type == Instant.class) {
            final long onsAsType;
            final long nusAsType;
            if (type == Instant.class) {
                onsAsType = instantNanosValue(onlyNullsSentinel);
                nusAsType = instantNanosValue(nonUniqueSentinel);
            } else {
                onsAsType = UnionObjectUtils.longValue(onlyNullsSentinel);
                nusAsType = UnionObjectUtils.longValue(nonUniqueSentinel);
            }
            return reaggregated
                    ? new LongRollupUniqueOperator(type, resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new LongChunkedAddOnlyUniqueOperator(type, resultName, includeNulls, onsAsType, nusAsType)
                            : new LongChunkedUniqueOperator(type, resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        } else if (type == Short.class || type == short.class) {
            final short onsAsType = UnionObjectUtils.shortValue(onlyNullsSentinel);
            final short nusAsType = UnionObjectUtils.shortValue(nonUniqueSentinel);
            return reaggregated
                    ? new ShortRollupUniqueOperator(resultName, onsAsType, nusAsType, constituentSingletonCount)
                    : onlyAdds
                            ? new ShortChunkedAddOnlyUniqueOperator(resultName, includeNulls, onsAsType, nusAsType)
                            : new ShortChunkedUniqueOperator(resultName, includeNulls, exposeInternal, onsAsType,
                                    nusAsType);
        }
        final Object onsAsType = maybeConvertType(type, onlyNullsSentinel);
        final Object nusAsType = maybeConvertType(type, nonUniqueSentinel);
        return reaggregated
                ? new ObjectRollupUniqueOperator(type, equalsConsistent, resultName, onsAsType, nusAsType,
                        constituentSingletonCount)
                : onlyAdds
                        ? new ObjectChunkedAddOnlyUniqueOperator(type, equalsConsistent, resultName, includeNulls,
                                onsAsType, nusAsType)
                        : new ObjectChunkedUniqueOperator(type, equalsConsistent, resultName, includeNulls,
                                exposeInternal, onsAsType, nusAsType);
    }

    private static long instantNanosValue(UnionObject obj) {
        return obj == null ? NULL_LONG : DateTimeUtils.epochNanos(obj.expect(Instant.class));
    }

    private static void checkType(@NotNull final String name, @NotNull final String valueIntent,
            @NotNull Class<?> expected, final UnionObject obj) {
        final Object value = obj == null ? null : obj.unwrap();
        expected = getBoxedType(expected);
        if (value != null && !expected.isAssignableFrom(value.getClass())) {
            if (isNumeric(expected) && isNumeric(value.getClass())) {
                if (isNumericallyCompatible((Number) value, expected)) {
                    return;
                }
                throw new IllegalArgumentException(
                        String.format("For result column %s the %s %s is out of range for %s",
                                name, valueIntent, value, expected.getName()));
            }
            throw new IllegalArgumentException(
                    String.format("For result column %s the %s must be of type %s but is %s",
                            name, valueIntent, expected.getName(), value.getClass().getName()));
        }
    }

    private static Object maybeConvertType(@NotNull Class<?> expected, final UnionObject obj) {
        // We expect that checkType was already called and didn't throw...
        if (obj == null) {
            return null;
        }
        final Object value = obj.unwrap();
        if (expected.isAssignableFrom(value.getClass())) {
            return value;
        }
        if (expected == BigInteger.class) {
            return NumericConverter.lookup(value.getClass()).toBigInteger((Number) value);
        }
        return NumericConverter.lookup(value.getClass()).toBigDecimal((Number) value);
    }

    private interface NumericConverter {
        BigInteger toBigInteger(@Nullable final Number value);

        BigDecimal toBigDecimal(@Nullable final Number value);

        private static NumericConverter lookup(@NotNull final Class<?> numberClass) {
            final IntegralType integralType = IntegralType.lookup(numberClass);
            if (integralType != null) {
                return integralType;
            }
            return FloatingPointType.lookup(numberClass);
        }
    }

    private enum IntegralType implements NumericConverter {
        // @formatter:off
        BYTE      (n -> BigInteger.valueOf(n.byteValue()),  MIN_BYTE,  MAX_BYTE ),
        SHORT     (n -> BigInteger.valueOf(n.shortValue()), MIN_SHORT, MAX_SHORT),
        INTEGER   (n -> BigInteger.valueOf(n.intValue()),   MIN_INT,   MAX_INT  ),
        LONG      (n -> BigInteger.valueOf(n.longValue()),  MIN_LONG,  MAX_LONG ),
        BIGINTEGER(n -> (BigInteger) n,                     null,      null     );
        // @formatter:on

        private final Function<Number, BigInteger> toBigInteger;
        private final BigInteger lowerBound;
        private final BigInteger upperBound;

        IntegralType(@NotNull final Function<Number, BigInteger> toBigInteger,
                @Nullable final Number lowerBound,
                @Nullable final Number upperBound) {
            this.toBigInteger = toBigInteger;
            this.lowerBound = toBigInteger(lowerBound);
            this.upperBound = toBigInteger(upperBound);
        }

        @Override
        public BigInteger toBigInteger(@Nullable final Number value) {
            return value == null ? null : toBigInteger.apply(value);
        }

        @Override
        public BigDecimal toBigDecimal(@Nullable final Number value) {
            return value == null ? null : new BigDecimal(toBigInteger.apply(value));
        }

        private boolean inRange(@Nullable final BigInteger value) {
            if (value == null) {
                return true;
            }
            return (lowerBound == null || lowerBound.compareTo(value) <= 0) &&
                    (upperBound == null || upperBound.compareTo(value) >= 0);
        }

        private static IntegralType lookup(@NotNull final Class<?> numberClass) {
            try {
                return valueOf(numberClass.getSimpleName().toUpperCase());
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
    }

    private enum FloatingPointType implements NumericConverter {
        // @formatter:off
        FLOAT(     n -> BigDecimal.valueOf(n.floatValue()),   MIN_FINITE_FLOAT,  MAX_FINITE_FLOAT ),
        DOUBLE(    n -> BigDecimal.valueOf(n.doubleValue()), MIN_FINITE_DOUBLE, MAX_FINITE_DOUBLE),
        BIGDECIMAL(n -> (BigDecimal) n,                      null,              null             );
        // @formatter:on

        private final Function<Number, BigDecimal> toBigDecimal;
        private final BigDecimal lowerBound;
        private final BigDecimal upperBound;

        FloatingPointType(@NotNull final Function<Number, BigDecimal> toBigDecimal,
                @Nullable final Number lowerBound,
                @Nullable final Number upperBound) {
            this.toBigDecimal = toBigDecimal;
            this.lowerBound = toBigDecimal(lowerBound);
            this.upperBound = toBigDecimal(upperBound);
        }

        @Override
        public BigInteger toBigInteger(@Nullable final Number value) {
            return value == null ? null : toBigDecimal.apply(value).toBigIntegerExact();
        }

        @Override
        public BigDecimal toBigDecimal(@Nullable final Number value) {
            return value == null ? null : toBigDecimal.apply(value);
        }

        private boolean inRange(@Nullable final BigDecimal value) {
            if (value == null) {
                return true;
            }
            return (lowerBound == null || lowerBound.compareTo(value) <= 0) &&
                    (upperBound == null || upperBound.compareTo(value) >= 0);
        }

        private static FloatingPointType lookup(@NotNull final Class<?> numberClass) {
            try {
                return valueOf(numberClass.getSimpleName().toUpperCase());
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
    }

    private static boolean isNumericallyCompatible(@NotNull final Number value,
            @NotNull final Class<?> expected) {
        final NumericConverter valueConverter = NumericConverter.lookup(value.getClass());
        if (valueConverter == null) {
            // value is not a recognized type
            return false;
        }

        final IntegralType expectedIntegralType = IntegralType.lookup(expected);
        if (expectedIntegralType != null) {
            // expected is a recognized integral type, just check range as a big int
            try {
                return expectedIntegralType.inRange(valueConverter.toBigInteger(value));
            } catch (ArithmeticException e) {
                // value is a floating point number with a fractional part
                return false;
            }
        }

        final FloatingPointType expectedFloatingPointType = FloatingPointType.lookup(expected);
        if (expectedFloatingPointType == null) {
            // expected is not a recognized type
            return false;
        }

        // check range as a big decimal
        if (expectedFloatingPointType.inRange(valueConverter.toBigDecimal(value))) {
            return true;
        }

        // value might be out of range, or might not be finite...
        if (expectedFloatingPointType == FloatingPointType.BIGDECIMAL ||
                (valueConverter != FloatingPointType.FLOAT && valueConverter != FloatingPointType.DOUBLE)) {
            // no way to represent NaN or infinity, so value is just out of range
            return false;
        }

        // if we're not finite, we can cast to a float or double successfully
        return !Double.isFinite(value.doubleValue());
    }

    /**
     * @param onlyAdds whether the operator only ever receives additions, so it may omit the state that removals need
     */
    private static IterativeChunkedAggregationOperator makeAvgOperator(
            @NotNull final Class<?> type,
            @NotNull final String name,
            final boolean exposeInternal,
            final boolean onlyAdds) {
        if (type == Byte.class || type == byte.class) {
            return new ByteChunkedAvgOperator(name, exposeInternal);
        } else if (type == Character.class || type == char.class) {
            return new CharChunkedAvgOperator(name, exposeInternal);
        } else if (type == Double.class || type == double.class) {
            return new DoubleChunkedAvgOperator(name, exposeInternal, onlyAdds);
        } else if (type == Float.class || type == float.class) {
            return new FloatChunkedAvgOperator(name, exposeInternal, onlyAdds);
        } else if (type == Integer.class || type == int.class) {
            return new IntChunkedAvgOperator(name, exposeInternal);
        } else if (type == Long.class || type == long.class) {
            return new LongChunkedAvgOperator(name, exposeInternal);
        } else if (type == Short.class || type == short.class) {
            return new ShortChunkedAvgOperator(name, exposeInternal);
        } else if (type == BigInteger.class) {
            return new BigIntegerChunkedAvgOperator(name, exposeInternal);
        } else if (type == BigDecimal.class) {
            return new BigDecimalChunkedAvgOperator(name, exposeInternal);
        }
        throw new UnsupportedOperationException("Unsupported type " + type);
    }

    /**
     * @param onlyAdds whether the operator only ever receives additions, so it may omit the state that removals need
     */
    private static IterativeChunkedAggregationOperator makeVarOrStdOperator(
            @NotNull final Class<?> type,
            @NotNull final String name,
            final boolean isStd,
            final boolean exposeInternal,
            final boolean onlyAdds) {
        if (type == Byte.class || type == byte.class) {
            return new ByteChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == Character.class || type == char.class) {
            return new CharChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == Double.class || type == double.class) {
            return new DoubleChunkedVarOperator(isStd, name, exposeInternal, onlyAdds);
        } else if (type == Float.class || type == float.class) {
            return new FloatChunkedVarOperator(isStd, name, exposeInternal, onlyAdds);
        } else if (type == Integer.class || type == int.class) {
            return new IntChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == Long.class || type == long.class) {
            return new LongChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == Short.class || type == short.class) {
            return new ShortChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == BigInteger.class) {
            return new BigIntegerChunkedVarOperator(isStd, name, exposeInternal);
        } else if (type == BigDecimal.class) {
            return new BigDecimalChunkedVarOperator(isStd, name, exposeInternal);
        }
        throw new UnsupportedOperationException("Unsupported type " + type);
    }

    static IterativeChunkedAggregationOperator makeSortedFirstOrLastOperator(
            @NotNull final ChunkType chunkType,
            @NotNull final Class<?> dataType,
            final boolean isFirst,
            final boolean multipleAggs,
            @NotNull final MatchPair[] resultPairs,
            @NotNull final QueryTable sourceTable,
            final String exposeRedirectionAs) {
        if (sourceTable.isAddOnly()) {
            // @formatter:off
            switch (chunkType) {
                case Boolean: throw new UnsupportedOperationException("Columns never use boolean chunks");
                case    Char: return new CharAddOnlySortedFirstOrLastChunkedOperator(  isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case    Byte: return new ByteAddOnlySortedFirstOrLastChunkedOperator(  isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case   Short: return new ShortAddOnlySortedFirstOrLastChunkedOperator( isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case     Int: return new IntAddOnlySortedFirstOrLastChunkedOperator(   isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case    Long: return new LongAddOnlySortedFirstOrLastChunkedOperator(  isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case   Float: return new FloatAddOnlySortedFirstOrLastChunkedOperator( isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case  Double: return new DoubleAddOnlySortedFirstOrLastChunkedOperator(isFirst, resultPairs, sourceTable, exposeRedirectionAs);
                case  Object: return new ObjectAddOnlySortedFirstOrLastChunkedOperator(isFirst, resultPairs, sourceTable, exposeRedirectionAs);
            }
            // @formatter:on
        }
        if (sourceTable.isBlink()) {
            // @formatter:off
            switch (chunkType) {
                case Boolean: throw new UnsupportedOperationException("Columns never use boolean chunks");
                case    Char: return new CharBlinkSortedFirstOrLastChunkedOperator(  isFirst, multipleAggs, resultPairs, sourceTable);
                case    Byte: return new ByteBlinkSortedFirstOrLastChunkedOperator(  isFirst, multipleAggs, resultPairs, sourceTable);
                case   Short: return new ShortBlinkSortedFirstOrLastChunkedOperator( isFirst, multipleAggs, resultPairs, sourceTable);
                case     Int: return new IntBlinkSortedFirstOrLastChunkedOperator(   isFirst, multipleAggs, resultPairs, sourceTable);
                case    Long: return new LongBlinkSortedFirstOrLastChunkedOperator(  isFirst, multipleAggs, resultPairs, sourceTable);
                case   Float: return new FloatBlinkSortedFirstOrLastChunkedOperator( isFirst, multipleAggs, resultPairs, sourceTable);
                case  Double: return new DoubleBlinkSortedFirstOrLastChunkedOperator(isFirst, multipleAggs, resultPairs, sourceTable);
                case  Object: return new ObjectBlinkSortedFirstOrLastChunkedOperator(isFirst, multipleAggs, resultPairs, sourceTable);
            }
            // @formatter:on
        }
        return new SortedFirstOrLastChunkedOperator(chunkType, dataType, isFirst, resultPairs, sourceTable,
                exposeRedirectionAs);
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Rollup and Tree Structure Helpers
    // -----------------------------------------------------------------------------------------------------------------

    private static String makeRedirectionName(final int columnIdentifier) {
        return ROW_REDIRECTION_PREFIX + columnIdentifier + ROLLUP_COLUMN_SUFFIX;
    }

    private static class RowLookupAttributeSetter implements AggregationContextTransformer {

        private AggregationRowLookup rowLookup;

        private RowLookupAttributeSetter() {}

        @Override
        public QueryTable transformResult(@NotNull final QueryTable table) {
            table.setAttribute(AGGREGATION_ROW_LOOKUP_ATTRIBUTE, rowLookup);
            return table;
        }

        @Override
        public void supplyRowLookup(@NotNull final Supplier<AggregationRowLookup> rowLookupFactory) {
            this.rowLookup = rowLookupFactory.get();
        }
    }

    public static AggregationRowLookup getRowLookup(@NotNull final Table aggregationResult) {
        final Object value = aggregationResult.getAttribute(AGGREGATION_ROW_LOOKUP_ATTRIBUTE);
        Assert.neqNull(value, "aggregation result row lookup");
        return (AggregationRowLookup) value;
    }

    private static class WithSource extends AggregationProcessor {
        private final @NotNull Table source;

        private WithSource(@NotNull Collection<? extends Aggregation> aggregations, @NotNull Type type,
                @NotNull Table source) {
            super(aggregations, type);
            this.source = source;
        }
    }

    private static class PrepareFormulaResult {
        public final String[] inputKeyColumns;
        public final String[] inputNonKeyColumns;

        public PrepareFormulaResult(String[] inputKeyColumns, String[] inputNonKeyColumns) {
            this.inputKeyColumns = inputKeyColumns;
            this.inputNonKeyColumns = inputNonKeyColumns;
        }
    }
}
