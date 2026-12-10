//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.UncheckedDeephavenException;
import io.deephaven.base.verify.Assert;
import io.deephaven.base.verify.Require;
import io.deephaven.chunk.*;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.PoisonedOperationInitializer;
import io.deephaven.engine.primitive.iterator.CloseableIterator;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSequenceFactory;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.DataIndexOptions;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.sort.MultiColumnMegaMergeKernel;
import io.deephaven.engine.table.impl.sort.LongSortKernel;
import io.deephaven.engine.table.impl.sort.MultiColumnSortKernel;
import io.deephaven.engine.table.impl.sort.findruns.FindRunsKernel;
import io.deephaven.engine.table.impl.sort.megamerge.MegaMergeKernelFactory;
import io.deephaven.engine.table.impl.sort.permute.PermuteKernel;
import io.deephaven.engine.table.impl.sort.timsort.ComparatorLongTimsortKernel;
import io.deephaven.engine.table.impl.sort.timsort.LongIntTimsortKernel;
import io.deephaven.engine.table.impl.perf.BasePerformanceEntry;
import io.deephaven.engine.table.impl.perf.QueryPerformanceRecorder;
import io.deephaven.engine.table.impl.sort.timsort.ParallelTimsort;
import io.deephaven.engine.table.impl.sort.timsort.indirect.IndirectTimsortKernelFactory;
import io.deephaven.engine.table.impl.sources.*;
import io.deephaven.engine.table.impl.sources.regioned.SymbolTableSource;
import io.deephaven.engine.table.impl.util.ContiguousWritableRowRedirection;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.engine.table.impl.util.OperationInitializerJobScheduler;
import io.deephaven.engine.table.impl.util.GroupedWritableRowRedirection;
import io.deephaven.engine.table.impl.util.LongColumnSourceWritableRowRedirection;
import io.deephaven.engine.table.impl.util.RowRedirection;
import io.deephaven.engine.table.impl.util.StaticWrappedRowSetRowRedirection;
import io.deephaven.engine.table.impl.util.WritableRowRedirection;
import io.deephaven.engine.table.iterators.ChunkedColumnIterator;
import io.deephaven.engine.updategraph.OperationInitializer;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import io.deephaven.engine.table.impl.util.hash.NullableLongLongMaps;
import io.deephaven.util.datastructures.SizeException;
import io.deephaven.util.mutable.MutableInt;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableArray;
import io.deephaven.util.type.ArrayTypeUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.IntFunction;
import java.util.function.LongPredicate;
import java.util.stream.IntStream;

import static io.deephaven.engine.table.impl.SortHelpers.AllowSymbolTable.ALLOW_SYMBOL_TABLE;

public class SortHelpers {

    /**
     * Whether symbol tables should be permitted.
     */
    enum AllowSymbolTable {
        /**
         * Allow the symbol table to be used.
         */
        ALLOW_SYMBOL_TABLE(true),
        /**
         * Do not allow the symbol table to be used.
         */
        DISALLOW_SYMBOL_TABLE(false),
        ;

        private final boolean allowed;

        AllowSymbolTable(final boolean allowed) {
            this.allowed = allowed;
        }

        boolean allowed() {
            return SORT_BY_SYMBOL_TABLE && allowed;
        }
    }

    public static boolean SORT_BY_SYMBOL_TABLE =
            Configuration.getInstance().getBooleanWithDefault("QueryTable.sortBySymbolTable", true);

    /**
     * If we have more than this many entries per group, instead of creating a large flat row redirection, we create a
     * row redirection that is composed of the group indices and an accumulated cardinality cache. This can save a
     * significant amount of memory when the groups are large and storing them using our RowSet structure is more
     * efficient.
     */
    public static int groupedRedirectionThreshold =
            Configuration.getInstance().getIntegerWithDefault("SortHelpers.groupedRedirectionThreshold", 32);

    /**
     * When the sort is greater than or equal to than megaSortSize, instead of sorting one large chunk, we will sort
     * individual chunks of sortChunkSize and then merge them into ArrayBackedColumnSources with a
     * MultiColumnMegaMergeKernel.
     * <p>
     * There are some boundary conditions in the chunk sizing math that make Integer.MAX_VALUE fail; you could probably
     * back off to Integer.MAX_VALUE - 32 safely. We're being very conservative with 1 << 30 instead.
     */
    @VisibleForTesting
    static int megaSortSize = Configuration.getInstance().getIntegerWithDefault("QueryTable.megaSortSize", 1 << 30);
    /**
     * The size of each chunk of a sort in a mega-merge based sort.
     */
    @VisibleForTesting
    static int sortChunkSize = Configuration.getInstance().getIntegerWithDefault("QueryTable.sortChunkSize", 1 << 30);

    /**
     * The minimum number of rows in each segment of a parallel sort. A parallel sort is split into at most the
     * {@link OperationInitializer#parallelismFactor() parallelism factor} of the current context's operation
     * initializer, using fewer (larger) segments when the parallelism factor would make the segments smaller than this.
     */
    public static long parallelSortSegmentSize = Configuration.getInstance()
            .getLongWithDefault("QueryTable.parallelSortSegmentSize", 1L << 18);

    /**
     * The most rows a ticking sort holds. Its initial sort maps the rows with an array, which a sort of at least
     * {@link #megaSortSize} rows does not produce, and its reverse lookup holds at most
     * {@link NullableLongLongMaps#MAXIMUM_SIZE} rows.
     */
    static long maximumTickingSortSize() {
        return Math.min(megaSortSize - 1L, NullableLongLongMaps.MAXIMUM_SIZE);
    }

    /**
     * Throws a {@link SizeException} when a ticking sort of size rows exceeds {@link #maximumTickingSortSize()}.
     */
    static void checkTickingSortSize(final long size) {
        final long maximumSize = maximumTickingSortSize();
        if (size > maximumSize) {
            throw new SizeException("Cannot sort a ticking table", size, maximumSize);
        }
    }

    /**
     * The minimum average number of rows per group of a data index, on the leading sort columns or on all of them, for
     * a sort to use the index. With smaller groups, the generated kernel sorts every column.
     */
    @VisibleForTesting
    static int minimumIndexGroupSize =
            Configuration.getInstance().getIntegerWithDefault("SortHelpers.minimumIndexGroupSize", 4);

    /**
     * Whether the groups of a data index with indexSize groups over rowCount rows average at least
     * {@link #minimumIndexGroupSize} rows, so that the sort uses the index.
     */
    static boolean indexGroupsLargeEnough(final long indexSize, final long rowCount) {
        return indexSize * minimumIndexGroupSize <= rowCount;
    }

    interface SortMapping extends LongSizedDataStructure {
        long size();

        long[] getArrayMapping();

        boolean forEachLong(LongPredicate consumer);

        RowRedirection makeHistoricalRowRedirection();
    }

    final static class ArraySortMapping implements SortMapping {
        /**
         * The total size of the mapping.
         */
        final int size;

        /**
         * The mapping as an array.
         */
        @NotNull
        final long[] mapping;

        private ArraySortMapping(long[] mapping) {
            size = mapping.length;
            this.mapping = mapping;
        }

        @Override
        public long size() {
            return size;
        }

        @NotNull
        public long[] getArrayMapping() {
            return Require.neqNull(mapping, "mapping");
        }

        @Override
        public boolean forEachLong(LongPredicate consumer) {
            for (int ii = 0; ii < mapping.length; ++ii) {
                if (!consumer.test(mapping[ii])) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public WritableRowRedirection makeHistoricalRowRedirection() {
            return new ContiguousWritableRowRedirection(mapping);
        }
    }

    final static class ColumnSourceSortMapping implements SortMapping {
        /**
         * The total size of the mapping.
         */
        final long size;

        /**
         * The mapping as a column source, in locations 0..size-1
         */
        final LongArraySource columnSource;

        private ColumnSourceSortMapping(LongArraySource columnSource, long size) {
            this.size = size;
            this.columnSource = columnSource;
        }

        @Override
        public long size() {
            return size;
        }

        /**
         * A mapping of this size exists only for sorts of at least {@link #megaSortSize} rows, which a ticking sort,
         * whose initial sort requires an array mapping, does not support.
         */
        @NotNull
        public long[] getArrayMapping() {
            throw new SizeException("Cannot sort a ticking table", size, megaSortSize - 1);
        }

        @Override
        public boolean forEachLong(LongPredicate consumer) {
            assert null != columnSource;
            for (long ii = 0; ii < size; ++ii) {
                if (!consumer.test(columnSource.getLong(ii))) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public WritableRowRedirection makeHistoricalRowRedirection() {
            return new LongColumnSourceWritableRowRedirection(columnSource);
        }
    }

    final static class IndexedSortMapping implements SortMapping {
        private final long size;
        private final long[] groupSize;
        private final RowSet[] groups;

        private IndexedSortMapping(long size, long[] groupSize, RowSet[] groups) {
            this.size = size;
            this.groupSize = groupSize;
            this.groups = groups;
        }

        @Override
        public long size() {
            return size;
        }

        @NotNull
        public long[] getArrayMapping() {
            if (size <= Integer.MAX_VALUE) {
                final long[] mapping = new long[(int) size];
                final MutableInt pos = new MutableInt(0);
                forEachLong(idx -> {
                    mapping[pos.getAndIncrement()] = idx;
                    return true;
                });
                return mapping;
            } else {
                throw new SizeException("Cannot sort a ticking or blink table", size);
            }
        }

        @Override
        public boolean forEachLong(LongPredicate consumer) {
            for (int ii = 0; ii < groups.length; ++ii) {
                if (!groups[ii].forEachRowKey(consumer::test)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public WritableRowRedirection makeHistoricalRowRedirection() {
            return new GroupedWritableRowRedirection(size, groupSize, groups);
        }
    }

    static private final SortMapping EMPTY_SORT_MAPPING = new ArraySortMapping(ArrayTypeUtils.EMPTY_LONG_ARRAY);

    private static boolean allTrue(final boolean[] values) {
        for (final boolean value : values) {
            if (!value) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSkippableConstantSortColumn(
            final ColumnSource<Comparable<?>> columnSource,
            final boolean comparatorRespectsEquality) {
        return comparatorRespectsEquality && columnSource instanceof RowKeyAgnosticChunkSource;
    }

    /**
     * The indices of the sort columns that actually participate in a sort. Columns whose source is row-key agnostic are
     * dropped: every row holds the same value, so the column cannot disambiguate any pair of rows. A column is only
     * dropped when its comparator respects equality; a comparator with respectsEquality=false may still rely on the
     * column's sort pass for tie-handling order.
     */
    static int[] effectiveSortColumns(
            final ColumnSource<Comparable<?>>[] columnsToSortBy,
            final boolean[] comparatorsRespectEquality) {
        return IntStream.range(0, columnsToSortBy.length)
                .filter(ii -> !isSkippableConstantSortColumn(columnsToSortBy[ii], comparatorsRespectEquality[ii]))
                .toArray();
    }

    /**
     * Resolve (compiling on demand if necessary) the multi-column sort kernels that {@link #getSortedKeys} will use for
     * these sort columns, so that a later sort on a thread whose ExecutionContext cannot compile — an update graph
     * thread — finds the kernels already cached. The row-key agnostic columns that getSortedKeys drops are dropped here
     * too, so the shape prepared is the shape used. When the sort may use a data index on its first indexedColumns
     * effective columns, the kernel for the remaining columns, which sorts the rows of each index group, is prepared as
     * well.
     *
     * @param indexedColumns the number of leading effective sort columns keyed by the sort's data index, or 0 when the
     *        sort has no data index
     * @param megaSortOnUpdate whether a later sort may sort {@link #megaSortSize} rows or more, as a blink table's sort
     *        does when an update adds that many rows; the multi-column merge kernel of a mega sort is then compiled too
     */
    static void prepareSortKernel(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] columnsToSortBy,
            final Comparator[] comparators,
            final boolean[] comparatorsRespectEquality,
            final int indexedColumns,
            final boolean megaSortOnUpdate) {
        final int[] survivors = effectiveSortColumns(columnsToSortBy, comparatorsRespectEquality);
        if (survivors.length == 0) {
            return;
        }
        final ChunkType[] chunkTypes = new ChunkType[survivors.length];
        final SortingOrder[] effectiveOrder = new SortingOrder[survivors.length];
        final Comparator[] effectiveComparators = new Comparator[survivors.length];
        for (int dst = 0; dst < survivors.length; ++dst) {
            final int ii = survivors[dst];
            chunkTypes[dst] = columnsToSortBy[ii].getChunkType();
            effectiveOrder[dst] = order[ii];
            effectiveComparators[dst] = comparators[ii];
        }
        IndirectTimsortKernelFactory.prepareKernel(chunkTypes, effectiveOrder, effectiveComparators);
        if (indexedColumns > 0) {
            IndirectTimsortKernelFactory.prepareKernel(
                    Arrays.copyOfRange(chunkTypes, indexedColumns, survivors.length),
                    Arrays.copyOfRange(effectiveOrder, indexedColumns, survivors.length),
                    Arrays.copyOfRange(effectiveComparators, indexedColumns, survivors.length));
        }
        if (megaSortOnUpdate) {
            MegaMergeKernelFactory.prepareKernel(chunkTypes, effectiveOrder, effectiveComparators);
        }
    }

    /**
     * SortMapping that emits the input RowSet's row keys in their natural order without allocating an array up front.
     * Used when every sort column is row-key agnostic, so the sort is a no-op.
     */
    final static class IdentitySortMapping implements SortMapping {
        private final RowSet rowSet;

        private IdentitySortMapping(@NotNull final RowSet rowSet) {
            this.rowSet = rowSet;
        }

        @Override
        public long size() {
            return rowSet.size();
        }

        @Override
        @NotNull
        public long[] getArrayMapping() {
            if (rowSet.size() > (long) Integer.MAX_VALUE) {
                throw new SizeException("Cannot sort a ticking or blink table", rowSet.size());
            }
            final long[] mapping = new long[rowSet.intSize()];
            rowSet.fillRowKeyChunk(WritableLongChunk.writableChunkWrap(mapping));
            return mapping;
        }

        @Override
        public boolean forEachLong(LongPredicate consumer) {
            return rowSet.forEachRowKey(consumer::test);
        }

        @Override
        public RowRedirection makeHistoricalRowRedirection() {
            return new StaticWrappedRowSetRowRedirection(rowSet);
        }
    }

    /**
     * Note that if usePrev is true, then rowSetToSort is the previous RowSet; not the current RowSet, and we should not
     * need to call prev().
     */
    static SortMapping getSortedKeys(
            SortingOrder[] order,
            ColumnSource<Comparable<?>>[] originalColumnsToSortBy,
            ColumnSource<Comparable<?>>[] columnsToSortBy,
            Comparator[] comparators,
            boolean[] comparatorsRespectEquality,
            final DataIndex dataIndex,
            final RowSet rowSetToSort,
            final boolean usePrev,
            final AllowSymbolTable allowSymbolTable) {
        if (rowSetToSort.isEmpty()) {
            return EMPTY_SORT_MAPPING;
        }

        final int[] survivors = effectiveSortColumns(columnsToSortBy, comparatorsRespectEquality);
        if (survivors.length == 0) {
            return new IdentitySortMapping(rowSetToSort);
        }
        if (survivors.length < columnsToSortBy.length) {
            final SortingOrder[] newOrder = new SortingOrder[survivors.length];
            // noinspection unchecked
            final ColumnSource<Comparable<?>>[] newOriginalColumnsToSortBy = new ColumnSource[survivors.length];
            // noinspection unchecked
            final ColumnSource<Comparable<?>>[] newColumnsToSortBy = new ColumnSource[survivors.length];
            final Comparator[] newComparators = new Comparator[survivors.length];
            final boolean[] newComparatorsRespectEquality = new boolean[survivors.length];
            for (int dst = 0; dst < survivors.length; ++dst) {
                final int ii = survivors[dst];
                newOrder[dst] = order[ii];
                newOriginalColumnsToSortBy[dst] = originalColumnsToSortBy[ii];
                newColumnsToSortBy[dst] = columnsToSortBy[ii];
                newComparators[dst] = comparators[ii];
                newComparatorsRespectEquality[dst] = comparatorsRespectEquality[ii];
            }
            order = newOrder;
            originalColumnsToSortBy = newOriginalColumnsToSortBy;
            columnsToSortBy = newColumnsToSortBy;
            comparators = newComparators;
            comparatorsRespectEquality = newComparatorsRespectEquality;
        }

        if (dataIndex != null
                && allTrue(comparatorsRespectEquality)
                && dataIndex.keyColumnNames().size() == columnsToSortBy.length
                && indexGroupsLargeEnough(dataIndex.table(DataIndexOptions.USING_PARTIAL_TABLE).size(),
                        rowSetToSort.size())) {
            return getSortMappingIndexed(order, originalColumnsToSortBy, comparators, comparatorsRespectEquality,
                    dataIndex, rowSetToSort, usePrev);
        }

        if (columnsToSortBy.length == 1) {
            if (allowSymbolTable.allowed() && columnsToSortBy[0] instanceof SymbolTableSource
                    && ((SymbolTableSource<Comparable<?>>) columnsToSortBy[0]).hasSymbolTable(rowSetToSort)) {
                return doSymbolTableMapping(order[0], columnsToSortBy[0], comparators[0], comparatorsRespectEquality[0],
                        rowSetToSort, usePrev);
            } else {
                return getSortMappingOne(order[0], columnsToSortBy[0], comparators[0], rowSetToSort, usePrev);
            }
        }

        return getSortMappingMulti(order, originalColumnsToSortBy, columnsToSortBy, comparators,
                comparatorsRespectEquality, dataIndex,
                rowSetToSort, usePrev);
    }

    /**
     * Maps the packed symbol IDs of a symbol table column to sort ranks. Null maps to its own rank, nullRank; the ranks
     * of the distinct symbols are numbered around it.
     */
    private static class SparseSymbolMapping {
        private final int maxMapping;
        private final int minTrailing;
        private final int[][] lookupTable;
        private final int nullRank;

        private SparseSymbolMapping(int maxMapping, int minTrailing, int[][] lookupTable, int nullRank) {
            this.maxMapping = maxMapping;
            this.minTrailing = minTrailing;
            this.lookupTable = lookupTable;
            this.nullRank = nullRank;
        }

        private int getMaxMapping() {
            return maxMapping;
        }

        private byte lookupByte(long symTabId) {
            return (byte) lookupInt(symTabId);
        }

        private short lookupShort(long symTabId) {
            return (short) lookupInt(symTabId);
        }

        private int lookupInt(long symTabId) {
            if (symTabId == QueryConstants.NULL_LONG) {
                return nullRank;
            }
            return doIntLookup(symTabId);
        }

        private int doIntLookup(long symTabId) {
            final int region = (int) (symTabId >> (32 + minTrailing));
            final int id = (int) symTabId;
            return lookupTable[region][id];
        }

        /**
         * Create the mapping of each packed symbol ID in originalSymbol to the rank of its distinct value, from the
         * value's position in sorted order in mappedIndex. Null has nullRank; values that sort above null are adjusted
         * to be one more than the ordering without nulls.
         */
        private static SparseSymbolMapping createMapping(
                @NotNull final LongChunk<Values> originalSymbol,
                @NotNull final LongChunk<Values> mappedIndex,
                final int nullRank) {
            // figure out what the maximum region is, and determine how many bits of it there are
            int maxUpperPart = 0;
            int minTrailing = 32;
            for (int ii = 0; ii < originalSymbol.size(); ++ii) {
                final long symTabId = originalSymbol.get(ii);
                final long upperPart = (symTabId >> 32);
                maxUpperPart = Math.max(maxUpperPart, (int) upperPart);
                minTrailing = Math.min(minTrailing, Integer.numberOfTrailingZeros((int) upperPart));
            }
            final int maxShiftedRegion = maxUpperPart >> minTrailing;
            if (minTrailing == 32) {
                // this means we only found a zero region, in which case we do not want to shift by 64, but rather by
                // zero to just truncate the region entirely
                Assert.eqZero(maxShiftedRegion, "maxShiftedRegion");
                minTrailing = 0;
            }

            // each region that holds symbols gets a row of its own largest dictionary position plus one; a region that
            // holds none gets no row
            final int[] maxSymbolByRegion = new int[maxShiftedRegion + 1];
            Arrays.fill(maxSymbolByRegion, -1);
            for (int ii = 0; ii < originalSymbol.size(); ++ii) {
                final long symTabId = originalSymbol.get(ii);
                final int region = (int) (symTabId >> (32 + minTrailing));
                maxSymbolByRegion[region] = Math.max(maxSymbolByRegion[region], (int) symTabId);
            }
            final int[][] lookupTable = new int[maxShiftedRegion + 1][];
            for (int region = 0; region <= maxShiftedRegion; ++region) {
                if (maxSymbolByRegion[region] >= 0) {
                    lookupTable[region] = new int[maxSymbolByRegion[region] + 1];
                }
            }

            // maxMapping ends up being the largest rank, at most the number of unique values that we have. We compute
            // it so that we can map symbol IDs to these unique integers using the narrowest primitive sorting kernel
            // possible.
            int maxMapping = nullRank;

            for (int ii = 0; ii < originalSymbol.size(); ++ii) {
                final long symTabId = originalSymbol.get(ii);
                final int region = (int) (symTabId >> (32 + minTrailing));
                final int id = (int) symTabId;
                final int position = Math.toIntExact(mappedIndex.get(ii));
                final int mappedId = position >= nullRank ? position + 1 : position;
                maxMapping = Math.max(maxMapping, mappedId);
                lookupTable[region][id] = mappedId;
            }

            return new SparseSymbolMapping(maxMapping, minTrailing, lookupTable, nullRank);
        }
    }

    private static final String SORTED_INDEX_COLUMN_NAME = "SortedIndex";

    private static SortMapping doSymbolTableMapping(final SortingOrder order,
            final ColumnSource<Comparable<?>> columnSource,
            final Comparator comparator,
            final boolean comparatorRespectsEquality,
            final RowSet rowSet,
            final boolean usePrev) {
        if (rowSet.size() >= megaSortSize) {
            // the symbol table sort sorts every row in one chunk; a sort this large sorts chunks and merges them
            return getSortMappingOne(order, columnSource, comparator, rowSet, usePrev);
        }
        final int sortSize = rowSet.intSize();

        final ColumnSource<Long> reinterpreted = columnSource.reinterpret(long.class);
        final Table symbolTable = ((SymbolTableSource<?>) columnSource).getStaticSymbolTable(rowSet, true);

        if (symbolTable.isEmpty()) {
            // All nulls, so we can just return the row set as the sort mapping
            return new IndexedSortMapping(rowSet.size(), new long[] {rowSet.size()}, new RowSet[] {rowSet});
        }

        if (symbolTable.size() >= sortSize || !comparatorRespectsEquality) {
            // the very first thing we will do is sort the symbol table, using a regular sort; if it is larger than the
            // actual table we care to sort, then it is wasteful to use the symbol table sorting
            //
            // if our comparator does not respect equality, then we cannot use the symbol table sort; because we will
            // be unable to preserve the original order of distinct values in the table
            return getSortMappingOne(order, columnSource, comparator, rowSet, usePrev);
        }

        final QueryTable groupedSymbols = (QueryTable) ((QueryTable) symbolTable)
                .sort(ComparatorSortColumn.asc(SymbolTableSource.SYMBOL_COLUMN_NAME, comparator, true))
                .groupBy(SymbolTableSource.SYMBOL_COLUMN_NAME).coalesce();
        final Map<String, ColumnSource<?>> extraColumn;
        if (groupedSymbols.isFlat()) {
            extraColumn = Map.of(SORTED_INDEX_COLUMN_NAME, RowKeyColumnSource.INSTANCE);
        } else {
            extraColumn = Map.of(SORTED_INDEX_COLUMN_NAME, new RowPositionColumnSource(groupedSymbols.getRowSet()));
        }
        final Table idMapping = groupedSymbols.withAdditionalColumns(extraColumn)
                .ungroup()
                .view(SymbolTableSource.ID_COLUMN_NAME, SORTED_INDEX_COLUMN_NAME);

        final int symbolEntries = idMapping.intSize();

        // Read the symbol table values into the unmappedValues chunk. The reinterpreted source provides the region and
        // the symbol ID within the region as a packed long, which we then unpack in the type-specific loops below.
        try (final WritableLongChunk<Values> unmappedValues =
                makeAndFillValues(usePrev, rowSet, reinterpreted).asWritableLongChunk()) {

            // Natural order puts null before every value. A comparator places null itself; it respects equality, so
            // null ties no value. The comparator is asked only when a row to sort holds null.
            final int nullRank = comparator == null || !containsNull(unmappedValues)
                    ? 0
                    : symbolsOrderedBeforeNull(comparator, groupedSymbols);

            final SparseSymbolMapping mapping;
            try (final WritableLongChunk<Values> originalSymbol = WritableLongChunk.makeWritableChunk(symbolEntries);
                    final WritableLongChunk<Values> mappedIndex = WritableLongChunk.makeWritableChunk(symbolEntries)) {
                final ColumnSource<?> idSource = idMapping.getColumnSource(SymbolTableSource.ID_COLUMN_NAME);
                try (final ColumnSource.FillContext idContext = idSource.makeFillContext(symbolEntries)) {
                    idSource.fillChunk(idContext, originalSymbol, idMapping.getRowSet());
                }

                final ColumnSource<?> sortedRowSetSource = idMapping.getColumnSource(SORTED_INDEX_COLUMN_NAME);
                try (final ColumnSource.FillContext sortedIndexContext =
                        sortedRowSetSource.makeFillContext(symbolEntries)) {
                    sortedRowSetSource.fillChunk(sortedIndexContext, mappedIndex, idMapping.getRowSet());
                }

                mapping = SparseSymbolMapping.createMapping(originalSymbol, mappedIndex, nullRank);
            }

            // Mapped values generic is the chunk of unique integer keys for the sort operation, using the narrowest
            // possible primitive type (byte, short, or int).
            final WritableChunk<Any> mappedValuesGeneric;
            final LongSortKernel<Any, RowKeys> sortContext;

            if (mapping.getMaxMapping() <= Byte.MAX_VALUE) {
                final WritableByteChunk<Any> mappedValues;
                mappedValues = WritableByteChunk.makeWritableChunk(rowSet.intSize());
                for (int ii = 0; ii < unmappedValues.size(); ++ii) {
                    // symTabId is the packed ID, null maps to the null rank, other values are pulled apart into
                    // region and id; and then used as offsets in the lookup table to get the unique sorted id and the
                    // mapped value is added to the mappedValues chunk
                    mappedValues.set(ii, mapping.lookupByte(unmappedValues.get(ii)));
                }
                sortContext = LongSortKernel.makeContext(ChunkType.Byte, order, sortSize, false);
                mappedValuesGeneric = mappedValues;
            } else if (mapping.getMaxMapping() <= Short.MAX_VALUE) {
                final WritableShortChunk<Any> mappedValues = WritableShortChunk.makeWritableChunk(rowSet.intSize());
                for (int ii = 0; ii < unmappedValues.size(); ++ii) {
                    // symTabId is the packed ID, null maps to the null rank, other values are pulled apart into
                    // region and id; and then used as offsets in the lookup table to get the unique sorted id and the
                    // mapped value is added to the mappedValues chunk
                    mappedValues.set(ii, mapping.lookupShort(unmappedValues.get(ii)));
                }
                sortContext = LongSortKernel.makeContext(ChunkType.Short, order, sortSize, false);
                mappedValuesGeneric = mappedValues;
            } else {
                final WritableIntChunk<Any> mappedValues = WritableIntChunk.makeWritableChunk(rowSet.intSize());
                for (int ii = 0; ii < unmappedValues.size(); ++ii) {
                    // symTabId is the packed ID, null maps to the null rank, other values are pulled apart into
                    // region and id; and then used as offsets in the lookup table to get the unique sorted id and the
                    // mapped value is added to the mappedValues chunk
                    mappedValues.set(ii, mapping.lookupInt(unmappedValues.get(ii)));

                }
                sortContext = LongSortKernel.makeContext(ChunkType.Int, order, sortSize, false);
                mappedValuesGeneric = mappedValues;
            }

            // Fill a chunk that is Writable, and does not have an ordered tag with the row keys that we are sorting,
            // the RowSet would do something very similar inside
            // io.deephaven.engine.table.impl.util.RowSequence.asRowKeyChunk; but provides a LongChunk<OrderedRowKeys>
            // as its return.
            final long[] rowKeysArray = new long[sortSize];
            final WritableLongChunk<RowKeys> rowKeys = WritableLongChunk.writableChunkWrap(rowKeysArray);
            rowSet.fillRowKeyChunk(rowKeys);
            sortContext.sort(rowKeys, mappedValuesGeneric);
            sortContext.close();
            mappedValuesGeneric.close();

            return new ArraySortMapping(rowKeysArray);
        }
    }

    private static boolean containsNull(@NotNull final LongChunk<Values> packedSymbolIds) {
        for (int ii = 0; ii < packedSymbolIds.size(); ++ii) {
            if (packedSymbolIds.get(ii) == QueryConstants.NULL_LONG) {
                return true;
            }
        }
        return false;
    }

    /**
     * The number of distinct values in sortedSymbols, a symbol table sorted by comparator, that comparator orders
     * before null.
     */
    private static int symbolsOrderedBeforeNull(
            @NotNull final Comparator comparator,
            @NotNull final Table sortedSymbols) {
        final ColumnSource<?> symbols = sortedSymbols.getColumnSource(SymbolTableSource.SYMBOL_COLUMN_NAME);
        final RowSet symbolRows = sortedSymbols.getRowSet();
        int low = 0;
        int high = symbolRows.intSize();
        while (low < high) {
            final int middle = (low + high) >>> 1;
            // noinspection unchecked
            if (comparator.compare(symbols.get(symbolRows.get(middle)), null) < 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    private static SortMapping getSortMappingOne(final SortingOrder order,
            final ColumnSource<Comparable<?>> columnSource,
            final Comparator comparator,
            final RowSet rowSet,
            final boolean usePrev) {
        final long sortSize = rowSet.size();

        if (sortSize >= megaSortSize) {
            // noinspection unchecked
            return doMegaSort(new SortingOrder[] {order}, new ColumnSource[] {columnSource},
                    new Comparator[] {comparator}, rowSet, usePrev, sortSize);
        } else {
            return new ArraySortMapping(
                    doChunkSortingOne(order, columnSource, comparator, rowSet, usePrev, (int) sortSize));
        }
    }

    /**
     * Sort at least {@link #megaSortSize} rows by one or more columns, each in its natural order or the order of its
     * comparator, into a mapping backed by a column source of row keys.
     * <p>
     * The rows are sorted in chunks of {@link #sortChunkSize} rows by every sort column. Each sorted chunk is merged by
     * a {@link MultiColumnMegaMergeKernel} into the sorted row keys and an array source of each sort column's values.
     * The chunks are in row key order, and the chunk sorts and the merges are stable, so rows that tie on every column
     * remain in row key order.
     *
     * @throws UnsupportedOperationException if a column's chunk type has no merge kernel, or the merge kernel for the
     *         columns would have a method of more parameter slots than the JVM allows
     */
    @NotNull
    private static SortMapping doMegaSort(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] columnSources,
            @NotNull final Comparator[] comparators,
            final RowSet rowSet,
            final boolean usePrev,
            final long sortSize) {
        final ChunkType[] chunkTypes =
                Arrays.stream(columnSources).map(ColumnSource::getChunkType).toArray(ChunkType[]::new);
        if (!MegaMergeKernelFactory.hasKernel(chunkTypes)) {
            throw new UnsupportedOperationException("Cannot sort more than " + megaSortSize
                    + " rows by columns of chunk types " + Arrays.toString(chunkTypes));
        }
        if (chunkTypes.length > 1) {
            final int parameterSlots = MegaMergeKernelFactory.kernelParameterSlots(chunkTypes, order, comparators);
            if (parameterSlots > MegaMergeKernelFactory.MAXIMUM_PARAMETER_SLOTS) {
                throw new UnsupportedOperationException(
                        "Cannot sort more than " + megaSortSize + " rows by " + chunkTypes.length + " columns");
            }
        }
        final MultiColumnMegaMergeKernel<Values, RowKeys> mergeKernel =
                MegaMergeKernelFactory.makeContext(chunkTypes, order, comparators);

        final LongArraySource sortedKeys = new LongArraySource();
        sortedKeys.ensureCapacity(sortSize, false);
        final WritableColumnSource<?>[] sortedValues = new WritableColumnSource[columnSources.length];
        for (int ci = 0; ci < columnSources.length; ++ci) {
            sortedValues[ci] = ArrayBackedColumnSource.getMemoryColumnSource(chunkTypes[ci]);
            sortedValues[ci].ensureCapacity(sortSize, false);
        }

        long accumulatedSize = 0;
        try (final RowSequence.Iterator rowsIterator = rowSet.getRowSequenceIterator()) {
            while (rowsIterator.hasMore()) {
                final RowSequence chunkRows = rowsIterator.getNextRowSequenceWithLength(sortChunkSize);
                final int chunkSize = chunkRows.intSize();
                // noinspection unchecked
                final WritableChunk<Values>[] values = new WritableChunk[columnSources.length];
                try (final WritableLongChunk<RowKeys> keys = WritableLongChunk.makeWritableChunk(chunkSize)) {
                    chunkRows.fillRowKeyChunk(keys);
                    for (int ci = 0; ci < columnSources.length; ++ci) {
                        values[ci] = makeAndFillValues(usePrev, chunkRows, columnSources[ci]);
                    }
                    sortMegaSortChunk(order, columnSources, chunkTypes, comparators, keys, values);
                    mergeKernel.merge(sortedKeys, sortedValues, 0, accumulatedSize, keys, values);
                    accumulatedSize += chunkSize;
                } finally {
                    SafeCloseable.closeAll(values);
                }
            }
        }

        return new ColumnSourceSortMapping(sortedKeys, sortSize);
    }

    /**
     * Sort one chunk of a mega sort's rows by every sort column, permuting the row keys and each column's values into
     * sorted order. A single column is sorted by the direct kernel, which moves the values with the row keys. Two or
     * more columns are sorted by an indirect kernel, which orders a chunk of positions; the row keys and each column's
     * values are then gathered by those positions, and values[ci] is replaced by the sorted values of column ci.
     */
    private static void sortMegaSortChunk(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] columnSources,
            final ChunkType[] chunkTypes,
            final Comparator[] comparators,
            final WritableLongChunk<RowKeys> keys,
            final WritableChunk<Values>[] values) {
        final int chunkSize = keys.size();
        if (chunkTypes.length == 1) {
            try (final LongSortKernel<Values, RowKeys> sortContext =
                    getSortContext(columnSources[0], order[0], chunkSize, comparators[0], true)) {
                sortContext.sort(keys, values[0]);
            }
            return;
        }
        try (final WritableIntChunk<ChunkPositions> positions = WritableIntChunk.makeWritableChunk(chunkSize)) {
            final int sortSegments = parallelSortSegments(chunkSize);
            if (sortSegments > 1) {
                ParallelTimsort.sortPositions(
                        taskSize -> IndirectTimsortKernelFactory.makeContext(chunkTypes, order, comparators, taskSize),
                        positions, values, sortSegments);
            } else {
                for (int ii = 0; ii < chunkSize; ++ii) {
                    positions.set(ii, ii);
                }
                try (final MultiColumnSortKernel<RowKeys> sortContext =
                        IndirectTimsortKernelFactory.makeContext(chunkTypes, order, comparators, chunkSize)) {
                    sortContext.sortPositions(positions, values, 0, chunkSize);
                }
            }
            try (final WritableLongChunk<RowKeys> unsortedKeys = WritableLongChunk.makeWritableChunk(chunkSize)) {
                unsortedKeys.copyFromChunk(keys, 0, 0, chunkSize);
                PermuteKernel.makePermuteKernel(ChunkType.Long).permuteInput(unsortedKeys, positions, keys);
            }
            for (int ci = 0; ci < chunkTypes.length; ++ci) {
                final WritableChunk<Values> sortedValues = chunkTypes[ci].makeWritableChunk(chunkSize);
                PermuteKernel.makePermuteKernel(chunkTypes[ci]).permuteInput(values[ci], positions, sortedValues);
                values[ci].close();
                values[ci] = sortedValues;
            }
        }
    }

    /**
     * Sorts a single chunk, does not apply any optimizations that would be influenced by a comparator not respecting
     * equality.
     */
    @NotNull
    private static long[] doChunkSortingOne(final SortingOrder order,
            final ColumnSource<Comparable<?>> columnSource,
            final Comparator comparator,
            final RowSequence rowSequence,
            final boolean usePrev,
            final int chunkSize) {
        try (final WritableChunk<Values> values = makeAndFillValues(usePrev, rowSequence, columnSource)) {
            final long[] rowKeysArray = new long[chunkSize];
            final WritableLongChunk<RowKeys> rowKeys = WritableLongChunk.writableChunkWrap(rowKeysArray);
            rowSequence.fillRowKeyChunk(rowKeys);

            if (QueryTable.USE_INDIRECT_SORT_KERNELS) {
                // the factory provides indirect kernels for Object columns, with or without a comparator; primitive
                // columns are declined and use the direct kernels below
                final ChunkType[] chunkTypes = {values.getChunkType()};
                final Comparator[] comparators = {comparator};
                if (IndirectTimsortKernelFactory.hasKernel(chunkTypes, comparators)) {
                    // noinspection unchecked
                    multiColumnSort(chunkTypes, new SortingOrder[] {order}, comparators, rowKeys,
                            new WritableChunk[] {values}, chunkSize);
                    return rowKeysArray;
                }
            }

            final int sortSegments = parallelSortSegments(chunkSize);
            if (sortSegments > 1) {
                // the direct kernels sort segments of the values and row keys in place, merging pairwise
                ParallelTimsort.sortDirect(
                        taskSize -> getSortContext(columnSource, order, taskSize, comparator, false),
                        rowKeys, values, sortSegments);
                return rowKeysArray;
            }

            try (final LongSortKernel<Values, RowKeys> sortContext =
                    getSortContext(columnSource, order, chunkSize, comparator, false)) {
                sortContext.sort(rowKeys, values);
            }

            return rowKeysArray;
        }
    }

    private static @NotNull LongSortKernel<Values, RowKeys> getSortContext(
            final ColumnSource<Comparable<?>> columnSource,
            final SortingOrder order,
            final int chunkSize,
            final Comparator comparator,
            final boolean preserveValues) {
        if (comparator == null) {
            return LongSortKernel.makeContext(columnSource.getChunkType(), order, chunkSize, preserveValues);
        }
        final Comparator useComparator = order == SortingOrder.Ascending ? comparator : comparator.reversed();
        return ComparatorLongTimsortKernel.createContext(chunkSize, useComparator);
    }

    private static SortMapping getSortMappingIndexed(final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] columnSources,
            final Comparator[] comparators,
            final boolean[] comparatorsRespectEquality,
            final DataIndex dataIndex,
            final RowSet rowSet,
            final boolean usePrev) {
        Assert.neqNull(dataIndex, "dataIndex");

        final Table indexTable = dataIndex.table();
        final RowSet indexRowSet = usePrev ? indexTable.getRowSet().prev() : indexTable.getRowSet();
        final ColumnSource<RowSet> redirectedRowSetColumn = indexGroupsInSortOrder(order, columnSources, comparators,
                comparatorsRespectEquality, columnSources.length, dataIndex, indexRowSet, usePrev);

        final boolean fitsIntoArray = rowSet.size() < (long) Integer.MAX_VALUE;
        final long elementsPerGroup = rowSet.size() / indexRowSet.size();
        if (fitsIntoArray && (elementsPerGroup < groupedRedirectionThreshold)) {
            final long[] rowKeysArray = new long[rowSet.intSize()];

            final MutableInt nextOutputOffset = new MutableInt(0);
            try (final RowSequence flat = RowSequenceFactory.forRange(0, indexRowSet.size() - 1);
                    final CloseableIterator<RowSet> groups = ChunkedColumnIterator.make(redirectedRowSetColumn, flat)) {
                groups.forEachRemaining((final RowSet group) -> group
                        .forAllRowKeys(rowKey -> rowKeysArray[nextOutputOffset.getAndIncrement()] = rowKey));
            }

            return new ArraySortMapping(rowKeysArray);
        } else {
            final int indexSize = indexRowSet.intSize();
            final long[] cumulativeSize = new long[indexSize];
            final RowSet[] groupRowSet = new RowSet[indexSize];

            final MutableInt nextGroupOffset = new MutableInt(0);
            try (final RowSequence flat = RowSequenceFactory.forRange(0, indexRowSet.size() - 1);
                    final CloseableIterator<RowSet> groups = ChunkedColumnIterator.make(redirectedRowSetColumn, flat)) {
                groups.forEachRemaining((final RowSet group) -> {
                    final int go = nextGroupOffset.getAndIncrement();
                    cumulativeSize[go] = go == 0 ? group.size() : cumulativeSize[go - 1] + group.size();
                    groupRowSet[go] = group; // No need to copy(): either static, or never used after instantiation
                });
            }

            Assert.eq(cumulativeSize[indexSize - 1], "cumulativeSize[indexSize - 1]", rowSet.size(), "rowSet.size()");
            return new IndexedSortMapping(rowSet.size(), cumulativeSize, groupRowSet);
        }
    }

    /**
     * Returns the number of leading sort columns that are exactly the key columns of dataIndex, so that each of the
     * index's groups holds the rows of one combination of their values. Returns 0 when there is no index, when its key
     * columns are not the leading sort columns, or when a leading column's comparator does not respect equality, since
     * an index group holds equal values while such a comparator may order unequal values as ties.
     */
    private static int indexedColumnCount(
            final DataIndex dataIndex,
            final ColumnSource<Comparable<?>>[] originalColumnSources,
            final boolean[] comparatorsRespectEquality) {
        if (dataIndex == null) {
            return 0;
        }
        final Map<ColumnSource<?>, String> keyColumnNames = dataIndex.keyColumnNamesByIndexedColumn();
        final int indexedColumns = keyColumnNames.size();
        if (indexedColumns > originalColumnSources.length) {
            return 0;
        }
        for (int ci = 0; ci < indexedColumns; ++ci) {
            if (!comparatorsRespectEquality[ci] || !keyColumnNames.containsKey(originalColumnSources[ci])) {
                return 0;
            }
        }
        return indexedColumns;
    }

    /**
     * Returns the RowSet column of the index table, redirected so that its groups are in the order of the first
     * indexedColumns sort columns, which are the index's key columns.
     */
    private static ColumnSource<RowSet> indexGroupsInSortOrder(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] originalColumnSources,
            final Comparator[] comparators,
            final boolean[] comparatorsRespectEquality,
            final int indexedColumns,
            final DataIndex dataIndex,
            final RowSet indexRowSet,
            final boolean usePrev) {
        // noinspection unchecked
        final ColumnSource<Comparable<?>>[] originalIndexKeyColumns = (ColumnSource<Comparable<?>>[]) dataIndex
                .keyColumns(Arrays.copyOf(originalColumnSources, indexedColumns));
        // as in the sort itself, a comparator orders the key column's own values; only a key column in natural order
        // is reinterpreted as the primitive its values order like
        // noinspection unchecked
        final ColumnSource<Comparable<?>>[] indexKeyColumns = new ColumnSource[indexedColumns];
        for (int ii = 0; ii < indexedColumns; ++ii) {
            // noinspection unchecked
            indexKeyColumns[ii] = comparators[ii] == null
                    ? (ColumnSource<Comparable<?>>) ReinterpretUtils
                            .maybeConvertToPrimitive(originalIndexKeyColumns[ii])
                    : originalIndexKeyColumns[ii];
        }
        final SortMapping indexMapping = getSortedKeys(Arrays.copyOf(order, indexedColumns), originalIndexKeyColumns,
                indexKeyColumns, Arrays.copyOf(comparators, indexedColumns),
                Arrays.copyOf(comparatorsRespectEquality, indexedColumns), null, indexRowSet, usePrev,
                ALLOW_SYMBOL_TABLE);

        final ColumnSource<RowSet> rawRowSetColumn =
                dataIndex.table().getColumnSource(dataIndex.rowSetColumnName(), RowSet.class);
        return RedirectedColumnSource.alwaysRedirect(indexMapping.makeHistoricalRowRedirection(),
                usePrev ? rawRowSetColumn.getPrevSource() : rawRowSetColumn);
    }

    private static SortMapping getSortMappingMulti(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] originalColumnSources,
            final ColumnSource<Comparable<?>>[] columnSources,
            @NotNull final Comparator[] comparators,
            @NotNull final boolean[] comparatorsRespectEquality,
            final DataIndex dataIndex,
            final RowSet rowSet,
            boolean usePrev) {
        Assert.gt(columnSources.length, "columnSources.length", 1);
        if (rowSet.size() >= megaSortSize) {
            // the data index paths and the paths below sort arrays of the rows
            return doMegaSort(order, columnSources, comparators, rowSet, usePrev, rowSet.size());
        }
        final int sortSize = rowSet.intSize();

        final long[] rowKeysArray = new long[sortSize];
        final WritableLongChunk<RowKeys> rowKeys = WritableLongChunk.writableChunkWrap(rowKeysArray);

        final boolean firstColumnIndexed = dataIndex != null
                && comparatorsRespectEquality[0]
                && dataIndex.keyColumnNames().size() == 1
                && dataIndex.keyColumnNamesByIndexedColumn().containsKey(originalColumnSources[0]);

        // An index whose groups average fewer than minimumIndexGroupSize rows is not used: getSortedKeys passes over
        // such an index on all the sort columns, and tryIndexGroupSortMapping declines one on leading columns. The
        // generated kernel then sorts every column.
        final int indexedColumns = indexedColumnCount(dataIndex, originalColumnSources, comparatorsRespectEquality);
        final boolean leadingColumnsIndexed = indexedColumns > 0 && indexedColumns < columnSources.length;

        if (QueryTable.USE_INDIRECT_SORT_KERNELS) {
            if (leadingColumnsIndexed) {
                final SortMapping indexedMapping = tryIndexGroupSortMapping(order, originalColumnSources,
                        columnSources, comparators, comparatorsRespectEquality, indexedColumns, dataIndex, rowSet,
                        usePrev, sortSize, rowKeysArray);
                if (indexedMapping != null) {
                    return indexedMapping;
                }
            }
            final SortMapping multiColumnMapping = tryMultiColumnSortMapping(
                    order, columnSources, comparators, rowSet, usePrev, sortSize, rowKeysArray, rowKeys);
            if (multiColumnMapping != null) {
                return multiColumnMapping;
            }
        }

        WritableIntChunk<ChunkPositions> offsetsOut = WritableIntChunk.makeWritableChunk((sortSize + 1) / 2);
        WritableIntChunk<ChunkLengths> lengthsOut = WritableIntChunk.makeWritableChunk((sortSize + 1) / 2);

        ColumnSource<Comparable<?>> columnSource = columnSources[0];

        // Without a generated kernel, sort one column at a time, grouping the first column by its data index when one
        // applies.
        if (firstColumnIndexed) {
            final Table indexTable = dataIndex.table();
            final RowSet indexRowSet = usePrev ? indexTable.getRowSet().prev() : indexTable.getRowSet();
            final ColumnSource<Comparable<?>> originalIndexKeyColumn = indexTable.getColumnSource(
                    dataIndex.keyColumnNamesByIndexedColumn().get(originalColumnSources[0]),
                    originalColumnSources[0].getType());
            // a comparator orders the key column's own values
            // noinspection unchecked
            final ColumnSource<Comparable<?>> indexColumn = comparators[0] == null
                    ? (ColumnSource<Comparable<?>>) ReinterpretUtils.maybeConvertToPrimitive(originalIndexKeyColumn)
                    : originalIndexKeyColumn;

            final SortMapping indexMapping =
                    getSortMappingOne(order[0], indexColumn, comparators[0], indexRowSet, usePrev);

            final String rowSetColumnName = dataIndex.rowSetColumnName();
            final ColumnSource<RowSet> rawRowSetColumn =
                    dataIndex.table().getColumnSource(rowSetColumnName, RowSet.class);
            final ColumnSource<RowSet> redirectedRowSetColumn = RedirectedColumnSource.alwaysRedirect(
                    indexMapping.makeHistoricalRowRedirection(),
                    usePrev ? rawRowSetColumn.getPrevSource() : rawRowSetColumn);

            rowKeys.setSize(0);
            offsetsOut.setSize(0);
            lengthsOut.setSize(0);
            final WritableIntChunk<ChunkPositions> fOffsetsOut = offsetsOut;
            final WritableIntChunk<ChunkLengths> fLengthsOut = lengthsOut;
            try (final RowSequence flat = RowSequenceFactory.forRange(0, indexRowSet.size() - 1);
                    final CloseableIterator<RowSet> groups = ChunkedColumnIterator.make(redirectedRowSetColumn, flat)) {
                groups.forEachRemaining((final RowSet group) -> {
                    if (group.size() > 1) {
                        fOffsetsOut.add(rowKeys.size());
                        fLengthsOut.add(group.intSize());
                    }
                    group.forAllRowKeys(rowKeys::add);
                });
            }
        } else {
            rowSet.fillRowKeyChunk(rowKeys);

            final ChunkType chunkType = columnSource.getChunkType();

            final WritableChunk<Values> values = makeAndFillValues(usePrev, rowSet, columnSource);
            try (final LongSortKernel<Values, RowKeys> sortContext =
                    getSortContext(columnSource, order[0], sortSize, comparators[0], true)) {
                sortContext.sort(rowKeys, values);
            }

            final FindRunsKernel findRunsKernel = FindRunsKernel.getInstance(chunkType, comparators[0]);
            findRunsKernel.findRuns(values, offsetsOut, lengthsOut);
            values.close();
        }
        if (offsetsOut.size() == 0) {
            lengthsOut.close();
            offsetsOut.close();
            return new ArraySortMapping(rowKeysArray);
        }

        final int totalRunLength = sumChunk(lengthsOut);

        final WritableLongChunk<RowKeys> indicesToFetch = WritableLongChunk.makeWritableChunk(totalRunLength);
        final WritableIntChunk<ChunkPositions> originalPositions = WritableIntChunk.makeWritableChunk(totalRunLength);
        final LongIntTimsortKernel.LongIntSortKernelContext<RowKeys, ChunkPositions> sortIndexContext =
                LongIntTimsortKernel.createContext(totalRunLength);

        ChunkType chunkType = columnSources[1].getChunkType();
        int maximumSecondarySize =
                computeIndicesToFetch(rowKeys, offsetsOut, lengthsOut, indicesToFetch, originalPositions);
        WritableChunk<Values> values = fetchSecondaryValues(usePrev, columnSources[1], indicesToFetch,
                originalPositions, sortIndexContext, maximumSecondarySize);
        try (final LongSortKernel<Values, RowKeys> sortContext =
                getSortContext(columnSources[1], order[1], indicesToFetch.size(),
                        comparators[1], columnSources.length != 2)) {
            // and we can sort the stuff within the run now
            sortContext.sort(rowKeys, values, offsetsOut, lengthsOut);
        }

        WritableIntChunk<ChunkPositions> offsetsIn = offsetsOut;
        WritableIntChunk<ChunkLengths> lengthsIn = lengthsOut;
        if (columnSources.length > 2) {
            offsetsOut = WritableIntChunk.makeWritableChunk((totalRunLength + 1) / 2);
            lengthsOut = WritableIntChunk.makeWritableChunk((totalRunLength + 1) / 2);

            for (int columnIndex = 2; columnIndex < columnSources.length; ++columnIndex) {
                columnSource = columnSources[columnIndex];

                // values holds the previous column, whose ties are the runs to sort by this column
                final FindRunsKernel findRunsKernel =
                        FindRunsKernel.getInstance(chunkType, comparators[columnIndex - 1]);
                findRunsKernel.findRuns(values, offsetsIn, lengthsIn, offsetsOut, lengthsOut);
                if (offsetsOut.size() == 0) {
                    break;
                }

                chunkType = columnSource.getChunkType();

                maximumSecondarySize =
                        computeIndicesToFetch(rowKeys, offsetsOut, lengthsOut, indicesToFetch, originalPositions);

                values.close();
                values = fetchSecondaryValues(usePrev, columnSources[columnIndex], indicesToFetch, originalPositions,
                        sortIndexContext, maximumSecondarySize);

                try (final LongSortKernel<Values, RowKeys> sortContext = getSortContext(columnSource,
                        order[columnIndex], indicesToFetch.size(),
                        comparators[columnIndex],
                        columnIndex != columnSources.length - 1)) {
                    // and we can sort the stuff within the run now
                    sortContext.sort(rowKeys, values, offsetsOut, lengthsOut);
                }

                final WritableIntChunk<ChunkPositions> tempOff = offsetsIn;
                final WritableIntChunk<ChunkLengths> tempLen = lengthsIn;

                offsetsIn = offsetsOut;
                lengthsIn = lengthsOut;

                offsetsOut = tempOff;
                lengthsOut = tempLen;
            }

            offsetsIn.close();
            lengthsIn.close();
        }
        values.close();
        lengthsOut.close();
        offsetsOut.close();
        sortIndexContext.close();
        originalPositions.close();
        indicesToFetch.close();

        return new ArraySortMapping(rowKeysArray);
    }

    /**
     * Attempt to sort with the groups of a data index on the leading indexedColumns sort columns. The index table is
     * sorted by those columns, its groups are laid out in that order, and the rows of each group are sorted by the
     * remaining columns; the indexed columns' values are never read. The remaining columns use the kernel that
     * {@link IndirectTimsortKernelFactory} provides for them, as a sort without an index would: the remaining columns
     * are filled once each in row set order, and each group's rows are sorted by their positions in the row set. One
     * remaining primitive or boolean column, for which the factory provides no kernel, is sorted with a direct kernel
     * instead: each group's values are filled in row key order and sorted with the group's row keys. Groups are sorted
     * in parallel when the sort is large enough. Returns null, leaving rowKeysArray unused, when the index's groups are
     * smaller on average than {@link #minimumIndexGroupSize} rows or no kernel is available for the remaining columns.
     */
    @Nullable
    private static SortMapping tryIndexGroupSortMapping(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] originalColumnSources,
            final ColumnSource<Comparable<?>>[] columnSources,
            @NotNull final Comparator[] comparators,
            @NotNull final boolean[] comparatorsRespectEquality,
            final int indexedColumns,
            @NotNull final DataIndex dataIndex,
            final RowSet rowSet,
            final boolean usePrev,
            final int sortSize,
            final long[] rowKeysArray) {
        final Table indexTable = dataIndex.table();
        final RowSet indexRowSet = usePrev ? indexTable.getRowSet().prev() : indexTable.getRowSet();
        final int groupCount = indexRowSet.intSize();
        if (!indexGroupsLargeEnough(groupCount, sortSize)) {
            return null;
        }

        final int remainingColumns = columnSources.length - indexedColumns;
        final ChunkType[] remainingChunkTypes = new ChunkType[remainingColumns];
        final SortingOrder[] remainingOrder = Arrays.copyOfRange(order, indexedColumns, columnSources.length);
        final Comparator[] remainingComparators = Arrays.copyOfRange(comparators, indexedColumns, columnSources.length);
        for (int ci = 0; ci < remainingColumns; ++ci) {
            remainingChunkTypes[ci] = columnSources[indexedColumns + ci].getChunkType();
        }
        final IntFunction<MultiColumnSortKernel<Any>> contextFactory;
        if (IndirectTimsortKernelFactory.hasKernel(remainingChunkTypes, remainingComparators)) {
            contextFactory = size -> IndirectTimsortKernelFactory.makeContext(remainingChunkTypes, remainingOrder,
                    remainingComparators, size);
        } else if (remainingColumns == 1) {
            contextFactory = null;
        } else {
            return null;
        }

        final ColumnSource<RowSet> redirectedRowSetColumn = indexGroupsInSortOrder(order, originalColumnSources,
                comparators, comparatorsRespectEquality, indexedColumns, dataIndex, indexRowSet, usePrev);

        // the groups in the order of the indexed columns, and the offset of each group's rows in the result
        final RowSet[] groups = new RowSet[groupCount];
        final int[] groupOffsets = new int[groupCount + 1];
        final MutableInt nextGroup = new MutableInt(0);
        try (final RowSequence flat = RowSequenceFactory.forRange(0, groupCount - 1);
                final CloseableIterator<RowSet> groupIterator =
                        ChunkedColumnIterator.make(redirectedRowSetColumn, flat)) {
            groupIterator.forEachRemaining((final RowSet group) -> {
                final int gi = nextGroup.getAndIncrement();
                // No need to copy(): either static, or never used after the sort
                groups[gi] = group;
                groupOffsets[gi + 1] = groupOffsets[gi] + group.intSize();
            });
        }
        Assert.eq(groupOffsets[groupCount], "groupOffsets[groupCount]", sortSize, "sortSize");

        if (contextFactory == null) {
            final IndexGroupSorter groupSorter = (firstGroup, endGroup, maximumGroupSize) -> sortIndexGroupsDirect(
                    order[indexedColumns], columnSources[indexedColumns], comparators[indexedColumns], usePrev, groups,
                    groupOffsets, rowKeysArray, firstGroup, endGroup, maximumGroupSize);
            final int sortSegments = parallelSortSegments(sortSize);
            if (sortSegments > 1) {
                sortIndexGroupsParallel(groupSorter, groups, groupOffsets, rowKeysArray, groupCount, sortSize,
                        sortSegments);
            } else {
                sortIndexGroupRange(groupSorter, groups, groupOffsets, rowKeysArray, 0, groupCount);
            }
            return new ArraySortMapping(rowKeysArray);
        }

        // the row key at each row set position, for mapping sorted positions back to row keys
        final long[] rowKeysByPosition = new long[sortSize];
        rowSet.fillRowKeyChunk(WritableLongChunk.writableChunkWrap(rowKeysByPosition));

        // noinspection unchecked
        final WritableChunk<Values>[] values = new WritableChunk[remainingColumns];
        try (final SafeCloseableArray<WritableChunk<Values>> ignored = new SafeCloseableArray<>(values)) {
            for (int ci = 0; ci < remainingColumns; ++ci) {
                values[ci] = makeAndFillValues(usePrev, rowSet, columnSources[indexedColumns + ci]);
            }
            final IndexGroupSorter groupSorter =
                    (firstGroup, endGroup, maximumGroupSize) -> sortIndexGroups(contextFactory, rowSet,
                            groups, groupOffsets, rowKeysByPosition, values, rowKeysArray, firstGroup, endGroup,
                            maximumGroupSize);
            final int sortSegments = parallelSortSegments(sortSize);
            if (sortSegments > 1) {
                sortIndexGroupsParallel(groupSorter, groups, groupOffsets, rowKeysArray, groupCount, sortSize,
                        sortSegments);
            } else {
                sortIndexGroupRange(groupSorter, groups, groupOffsets, rowKeysArray, 0, groupCount);
            }
        }
        return new ArraySortMapping(rowKeysArray);
    }

    /**
     * Write the row keys of groups [firstGroup, endGroup) into their ranges of rowKeysArray, each group's rows sorted
     * by the one remaining sort column. Each group's values are filled in row key order and sorted with a direct kernel
     * that carries the row keys along. The largest group has maximumGroupSize rows, at least 2.
     */
    private static void sortIndexGroupsDirect(
            final SortingOrder order,
            final ColumnSource<Comparable<?>> columnSource,
            final Comparator comparator,
            final boolean usePrev,
            final RowSet[] groups,
            final int[] groupOffsets,
            final long[] rowKeysArray,
            final int firstGroup,
            final int endGroup,
            final int maximumGroupSize) {
        try (final LongSortKernel<Values, RowKeys> sortContext =
                getSortContext(columnSource, order, maximumGroupSize, comparator, false);
                final ColumnSource.FillContext fillContext = columnSource.makeFillContext(maximumGroupSize);
                final WritableChunk<Values> values = columnSource.getChunkType().makeWritableChunk(maximumGroupSize);
                final ResettableWritableLongChunk<RowKeys> groupKeys =
                        ResettableWritableLongChunk.makeResettableChunk()) {
            for (int gi = firstGroup; gi < endGroup; ++gi) {
                final int offset = groupOffsets[gi];
                final int length = groupOffsets[gi + 1] - offset;
                groups[gi].fillRowKeyChunk(groupKeys.resetFromTypedArray(rowKeysArray, offset, length));
                if (length == 1) {
                    continue;
                }
                if (usePrev) {
                    columnSource.fillPrevChunk(fillContext, values, groups[gi]);
                } else {
                    columnSource.fillChunk(fillContext, values, groups[gi]);
                }
                sortContext.sort(groupKeys, values);
            }
        }
    }

    /**
     * Sorts the index groups [firstGroup, endGroup), which no other sorter shares. The largest group has
     * maximumGroupSize rows, at least 2.
     */
    private interface IndexGroupSorter {
        void sortGroups(int firstGroup, int endGroup, int maximumGroupSize);
    }

    /**
     * Write the row keys of groups [firstGroup, endGroup) into their ranges of rowKeysArray in sorted order. A range in
     * which every group has one row is written directly; any other range is sorted by groupSorter.
     */
    private static void sortIndexGroupRange(
            final IndexGroupSorter groupSorter,
            final RowSet[] groups,
            final int[] groupOffsets,
            final long[] rowKeysArray,
            final int firstGroup,
            final int endGroup) {
        int maximumGroupSize = 0;
        for (int gi = firstGroup; gi < endGroup; ++gi) {
            maximumGroupSize = Math.max(maximumGroupSize, groupOffsets[gi + 1] - groupOffsets[gi]);
        }
        if (maximumGroupSize <= 1) {
            for (int gi = firstGroup; gi < endGroup; ++gi) {
                rowKeysArray[groupOffsets[gi]] = groups[gi].firstRowKey();
            }
            return;
        }
        groupSorter.sortGroups(firstGroup, endGroup, maximumGroupSize);
    }

    /**
     * Write the row keys of groups [firstGroup, endGroup) into their ranges of rowKeysArray, each group's rows sorted
     * by the remaining sort columns, whose values are in row set order. The largest group has maximumGroupSize rows, at
     * least 2.
     */
    private static void sortIndexGroups(
            final IntFunction<MultiColumnSortKernel<Any>> contextFactory,
            final RowSet rowSet,
            final RowSet[] groups,
            final int[] groupOffsets,
            final long[] rowKeysByPosition,
            final WritableChunk<Values>[] values,
            final long[] rowKeysArray,
            final int firstGroup,
            final int endGroup,
            final int maximumGroupSize) {
        try (final MultiColumnSortKernel<Any> sortContext = contextFactory.apply(maximumGroupSize);
                final ResettableWritableLongChunk<OrderedRowKeys> groupKeys =
                        ResettableWritableLongChunk.makeResettableChunk();
                final WritableLongChunk<OrderedRowKeys> groupPositions =
                        WritableLongChunk.makeWritableChunk(maximumGroupSize);
                final WritableIntChunk<ChunkPositions> positions =
                        WritableIntChunk.makeWritableChunk(maximumGroupSize)) {
            for (int gi = firstGroup; gi < endGroup; ++gi) {
                final int offset = groupOffsets[gi];
                final int length = groupOffsets[gi + 1] - offset;
                groups[gi].fillRowKeyChunk(groupKeys.resetFromTypedArray(rowKeysArray, offset, length));
                if (length == 1) {
                    continue;
                }
                rowSet.invert(groupKeys, groupPositions);
                positions.setSize(length);
                for (int ii = 0; ii < length; ++ii) {
                    positions.set(ii, (int) groupPositions.get(ii));
                }
                sortContext.sortPositions(positions, values, 0, length);
                for (int ii = 0; ii < length; ++ii) {
                    rowKeysArray[offset + ii] = rowKeysByPosition[positions.get(ii)];
                }
            }
        }
    }

    /**
     * Sort the index groups in parallel tasks, each over a contiguous range of groups holding about the same number of
     * rows. Blocks until every task is complete.
     */
    private static void sortIndexGroupsParallel(
            final IndexGroupSorter groupSorter,
            final RowSet[] groups,
            final int[] groupOffsets,
            final long[] rowKeysArray,
            final int groupCount,
            final int sortSize,
            final int requestedTasks) {
        // task tt sorts the groups that start in rows [tt * sortSize / tasks, (tt + 1) * sortSize / tasks)
        final int[] taskFirstGroups = new int[requestedTasks + 1];
        for (int tt = 1; tt < requestedTasks; ++tt) {
            final int firstRow = (int) ((long) tt * sortSize / requestedTasks);
            final int found = Arrays.binarySearch(groupOffsets, 0, groupCount, firstRow);
            taskFirstGroups[tt] = Math.max(taskFirstGroups[tt - 1], found >= 0 ? found : -found - 1);
        }
        taskFirstGroups[requestedTasks] = groupCount;

        // must be an operation initializer scheduler, not the update graph's: we block on the future; see
        // ParallelTimsort.sortTree
        final JobScheduler jobScheduler = new OperationInitializerJobScheduler();
        final CompletableFuture<Void> waitForSort = new CompletableFuture<>();
        // an Error starting the iteration is rethrown once the tasks already started have finished with the chunks
        Error startError = null;
        try {
            jobScheduler.iterateParallel(
                    ExecutionContext.getContext(),
                    logOutput -> logOutput.append("SortHelpers.sortIndexGroupsParallel"),
                    JobScheduler.DEFAULT_CONTEXT_FACTORY,
                    0, requestedTasks,
                    (context, task, nestedErrorConsumer) -> sortIndexGroupRange(groupSorter, groups, groupOffsets,
                            rowKeysArray, taskFirstGroups[task], taskFirstGroups[task + 1]),
                    () -> waitForSort.complete(null),
                    () -> {
                    },
                    waitForSort::completeExceptionally);
        } catch (final Error e) {
            startError = e;
            waitForSort.completeExceptionally(e);
        }
        try {
            jobScheduler.awaitCompletion(waitForSort);
        } catch (final InterruptedException e) {
            throw new CancellationException("Interrupted while sorting index groups in parallel");
        } catch (final ExecutionException e) {
            if (startError != null) {
                throw startError;
            }
            throw new UncheckedDeephavenException("Exception while sorting index groups in parallel", e.getCause());
        } finally {
            accumulateSchedulerPerformance(jobScheduler);
        }
    }

    /**
     * Attempt to sort all of the key columns in a single pass with a generated multi-column timsort kernel that
     * compares each column in turn (using each column's comparator, when present, in place of the natural ordering),
     * rather than sorting one column at a time with run finding in between. Returns null only when no kernel is
     * available for the column types (e.g., a boolean chunk); the caller then falls back to the one-column-at-a-time
     * path.
     */
    @Nullable
    private static SortMapping tryMultiColumnSortMapping(
            final SortingOrder[] order,
            final ColumnSource<Comparable<?>>[] columnSources,
            @NotNull final Comparator[] comparators,
            final RowSet rowSet,
            final boolean usePrev,
            final int sortSize,
            final long[] rowKeysArray,
            final WritableLongChunk<RowKeys> rowKeys) {
        final ChunkType[] chunkTypes =
                Arrays.stream(columnSources).map(ColumnSource::getChunkType).toArray(ChunkType[]::new);
        if (!IndirectTimsortKernelFactory.hasKernel(chunkTypes, comparators)) {
            return null;
        }
        rowSet.fillRowKeyChunk(rowKeys);
        // noinspection unchecked
        final WritableChunk<Values>[] values = new WritableChunk[columnSources.length];
        try {
            for (int ci = 0; ci < columnSources.length; ++ci) {
                values[ci] = makeAndFillValues(usePrev, rowSet, columnSources[ci]);
            }
            multiColumnSort(chunkTypes, order, comparators, rowKeys, values, sortSize);
        } finally {
            SafeCloseable.closeAll(values);
        }
        return new ArraySortMapping(rowKeysArray);
    }

    /**
     * Sort the row keys by the filled value chunks with a kernel from IndirectTimsortKernelFactory, splitting the sort
     * into parallel segments with pairwise merges when the sort is large enough.
     */
    private static void multiColumnSort(
            final ChunkType[] chunkTypes,
            final SortingOrder[] order,
            final Comparator[] comparators,
            final WritableLongChunk<RowKeys> rowKeys,
            final WritableChunk<Values>[] values,
            final int sortSize) {
        final int sortSegments = parallelSortSegments(sortSize);
        if (sortSegments > 1) {
            ParallelTimsort.sortIndirect(
                    taskSize -> IndirectTimsortKernelFactory.makeContext(chunkTypes, order, comparators, taskSize),
                    rowKeys, values, sortSegments);
            return;
        }
        try (final MultiColumnSortKernel<RowKeys> sortContext =
                IndirectTimsortKernelFactory.makeContext(chunkTypes, order, comparators, sortSize)) {
            sortContext.sort(rowKeys, values);
        }
    }

    private static WritableChunk<Values> fetchSecondaryValues(boolean usePrev, ColumnSource<?> columnSource,
            WritableLongChunk<RowKeys> indicesToFetch, WritableIntChunk<ChunkPositions> originalPositions,
            LongIntTimsortKernel.LongIntSortKernelContext<RowKeys, ChunkPositions> sortIndexContext,
            int maximumSecondarySize) {
        sortIndexContext.sort(originalPositions, indicesToFetch);

        try (final WritableChunk<Values> secondaryValues = makeAndFillValues(usePrev,
                RowSequenceFactory.wrapRowKeysChunkAsRowSequence(WritableLongChunk.downcast(indicesToFetch)),
                columnSource)) {

            final ChunkType chunkType = columnSource.getChunkType();

            // make the big chunk that can hold all the relevant secondary values, in their desired position
            final WritableChunk<Values> values = chunkType.makeWritableChunk(maximumSecondarySize);

            final PermuteKernel permuteKernel = PermuteKernel.makePermuteKernel(chunkType);
            permuteKernel.permute(secondaryValues, originalPositions, values);
            return values;
        }
    }

    private static int computeIndicesToFetch(WritableLongChunk<RowKeys> rowKeys,
            WritableIntChunk<ChunkPositions> offsetsOut, WritableIntChunk<ChunkLengths> lengthsOut,
            WritableLongChunk<RowKeys> indicesToFetch, WritableIntChunk<ChunkPositions> originalPositions) {
        indicesToFetch.setSize(0);
        originalPositions.setSize(0);
        int maximumSecondarySize = 0;
        for (int ii = 0; ii < offsetsOut.size(); ++ii) {
            final int runStart = offsetsOut.get(ii);
            final int runLength = lengthsOut.get(ii);

            maximumSecondarySize = Math.max(maximumSecondarySize, runStart + runLength);

            for (int jj = 0; jj < runLength; ++jj) {
                indicesToFetch.add(rowKeys.get(runStart + jj));
                originalPositions.add(runStart + jj);
            }
        }
        return maximumSecondarySize;
    }

    private static int sumChunk(IntChunk<? extends Any> lengthsOut) {
        int sum = 0;
        for (int ii = 0; ii < lengthsOut.size(); ++ii) {
            sum += lengthsOut.get(ii);
        }
        return sum;
    }

    @NotNull
    private static WritableChunk<Values> makeAndFillValues(boolean usePrev, RowSequence ok,
            ColumnSource<?> columnSource) {
        final int sortSize = LongSizedDataStructure.intSize("SortHelper.makeAndFillValues", ok.size());

        final WritableChunk<Values> values = columnSource.getChunkType().makeWritableChunk(sortSize);
        try {
            final int fillSegments = parallelFillSegments(sortSize);
            if (fillSegments > 1) {
                fillValuesParallel(usePrev, ok, columnSource, values, sortSize, fillSegments);
                return values;
            }

            try (final ColumnSource.FillContext primaryColumnSourceContext =
                    columnSource.makeFillContext(sortSize)) {
                if (usePrev) {
                    columnSource.fillPrevChunk(primaryColumnSourceContext, values, ok);
                } else {
                    columnSource.fillChunk(primaryColumnSourceContext, values, ok);
                }
            }
            return values;
        } catch (final Throwable t) {
            // the caller takes ownership of the chunk only once it is filled
            values.close();
            throw t;
        }
    }

    /**
     * The number of segments to split a values fill of the given size into: one (i.e., no parallelism) when
     * {@link QueryTable#PARALLEL_SORT} is off, {@link QueryTable#MINIMUM_PARALLEL_SORT_ROWS} is non-positive, the fill
     * is smaller than it, or the current thread may not parallelize; otherwise the parallelism factor of the current
     * context's operation initializer.
     */
    private static int parallelFillSegments(final int sortSize) {
        final long minimumSize = QueryTable.MINIMUM_PARALLEL_SORT_ROWS;
        if (!QueryTable.PARALLEL_SORT || minimumSize <= 0 || sortSize < minimumSize) {
            return 1;
        }
        final OperationInitializer operationInitializer = parallelizableOperationInitializer();
        if (operationInitializer == null) {
            return 1;
        }
        return Math.min(sortSize, Math.max(1, operationInitializer.parallelismFactor()));
    }

    /**
     * The current context's operation initializer if it may be used to parallelize a sort, otherwise null. Update graph
     * refresh threads have the poisoned ExecutionContext, whose operation initializer throws rather than answering
     * {@link OperationInitializer#canParallelize()}; a sort listener running there sorts serially.
     */
    private static OperationInitializer parallelizableOperationInitializer() {
        final OperationInitializer operationInitializer = ExecutionContext.getContext().getOperationInitializer();
        if (operationInitializer instanceof PoisonedOperationInitializer || !operationInitializer.canParallelize()) {
            return null;
        }
        return operationInitializer;
    }

    /**
     * The number of segments to split a sort of the given size into: the operation initializer's parallelism factor,
     * limited so that every segment is at least {@link #parallelSortSegmentSize} rows (i.e., biased towards fewer
     * segments); one (no parallelism) when {@link QueryTable#PARALLEL_SORT} is off,
     * {@link QueryTable#MINIMUM_PARALLEL_SORT_ROWS} is non-positive, the sort is smaller than it, or the current thread
     * may not parallelize.
     */
    private static int parallelSortSegments(final int sortSize) {
        final long minimumSize = QueryTable.MINIMUM_PARALLEL_SORT_ROWS;
        if (!QueryTable.PARALLEL_SORT || minimumSize <= 0 || sortSize < minimumSize) {
            return 1;
        }
        final OperationInitializer operationInitializer = parallelizableOperationInitializer();
        if (operationInitializer == null) {
            return 1;
        }
        final long segmentSize = Math.max(1, parallelSortSegmentSize);
        return (int) Math.max(1, Math.min(operationInitializer.parallelismFactor(), sortSize / segmentSize));
    }

    /**
     * Fill the values chunk from the column source in parallel: each segment fills its own slice of the shared output
     * chunk from the corresponding positions of the input row sequence, using its own fill context. Blocks until every
     * segment is complete.
     */
    private static void fillValuesParallel(final boolean usePrev, final RowSequence ok,
            final ColumnSource<?> columnSource, final WritableChunk<Values> values, final int sortSize,
            final int requestedSegments) {
        final int segmentSize = ParallelTimsort.segmentSize(sortSize, requestedSegments);
        final int fillSegments = ParallelTimsort.segmentCount(sortSize, segmentSize);

        // slice the input positions serially; the fills proceed in parallel
        final RowSequence[] segmentRows = new RowSequence[fillSegments];
        try {
            for (int segment = 0; segment < fillSegments; ++segment) {
                final long startPosition = (long) segment * segmentSize;
                segmentRows[segment] =
                        ok.getRowSequenceByPosition(startPosition, Math.min(segmentSize, sortSize - startPosition));
            }

            // must be an operation initializer scheduler, not the update graph's: we block on the future, so tasks
            // may not run on the threads a listener-initiated sort blocks; see ParallelTimsort.sortTree
            final JobScheduler jobScheduler = new OperationInitializerJobScheduler();
            final CompletableFuture<Void> waitForFill = new CompletableFuture<>();
            // an Error starting the iteration is rethrown once the segments already started have finished with the
            // chunk and the row sequences
            Error startError = null;
            try {
                jobScheduler.iterateParallel(
                        ExecutionContext.getContext(),
                        logOutput -> logOutput.append("SortHelpers.fillValuesParallel"),
                        JobScheduler.DEFAULT_CONTEXT_FACTORY,
                        0, fillSegments,
                        (context, segment, nestedErrorConsumer) -> {
                            final int startPosition = segment * segmentSize;
                            final int sliceSize = Math.min(segmentSize, sortSize - startPosition);
                            try (final ColumnSource.FillContext fillContext = columnSource.makeFillContext(sliceSize);
                                    final ResettableWritableChunk<Any> resettableSlice =
                                            columnSource.getChunkType().makeResettableWritableChunk()) {
                                // noinspection unchecked
                                final WritableChunk<Any> slice = resettableSlice.resetFromChunk(
                                        (WritableChunk<Any>) (WritableChunk<?>) values, startPosition, sliceSize);
                                if (usePrev) {
                                    columnSource.fillPrevChunk(fillContext, slice, segmentRows[segment]);
                                } else {
                                    columnSource.fillChunk(fillContext, slice, segmentRows[segment]);
                                }
                            }
                        },
                        () -> waitForFill.complete(null),
                        () -> {
                        },
                        waitForFill::completeExceptionally);
            } catch (final Error e) {
                startError = e;
                waitForFill.completeExceptionally(e);
            }
            try {
                jobScheduler.awaitCompletion(waitForFill);
            } catch (final InterruptedException e) {
                throw new CancellationException("Interrupted while filling sort values in parallel");
            } catch (final ExecutionException e) {
                if (startError != null) {
                    throw startError;
                }
                throw new UncheckedDeephavenException("Exception while filling sort values in parallel", e.getCause());
            } finally {
                accumulateSchedulerPerformance(jobScheduler);
            }
        } finally {
            SafeCloseable.closeAll(segmentRows);
        }
    }

    /**
     * Fold the performance of a scheduler's off-thread tasks into the enclosing operation's performance entry, so that
     * parallel sort work is attributed to the sort. On an {@link OperationInitializerJobScheduler} this waits for every
     * job submitted, which the callers rely on: they release what the jobs use only after calling this.
     */
    public static void accumulateSchedulerPerformance(final JobScheduler jobScheduler) {
        final BasePerformanceEntry baseEntry = jobScheduler.getAccumulatedPerformance();
        if (baseEntry != null) {
            QueryPerformanceRecorder.getInstance().getEnclosingNugget().accumulate(baseEntry);
        }
    }

    @NotNull
    static WritableRowRedirection createSortRowRedirection() {
        final WritableColumnSource<Long> sparseLongSource =
                SparseArrayColumnSource.getSparseMemoryColumnSource(long.class);
        return new LongColumnSourceWritableRowRedirection(sparseLongSource);
    }
}
