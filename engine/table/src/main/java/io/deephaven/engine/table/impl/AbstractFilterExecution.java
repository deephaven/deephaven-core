//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import com.google.common.collect.Streams;
import io.deephaven.base.log.LogOutput;
import io.deephaven.base.verify.Require;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.DataIndex;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.impl.dataindex.DataIndexPushdownManager;
import io.deephaven.engine.table.impl.sort.SortedColumnPushdownManager;
import io.deephaven.engine.table.impl.filter.ExtractBarriers;
import io.deephaven.engine.table.impl.filter.ExtractRespectedBarriers;
import io.deephaven.engine.table.impl.perf.BasePerformanceEntry;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.SafeCloseableArray;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.deephaven.engine.table.impl.PushdownResult.UNSUPPORTED_ACTION_COST;

/**
 * The AbstractFilterExecution incorporates the idea that we have an added and modified RowSet to filter and that there
 * are a resulting pair of added and modified rows representing what was filtered. There is also the possibility that we
 * encounter an exception "exceptionResult" in which case the operation should be considered a failure.
 * <p>
 * The strategy that is used to divide the work is that there is some target split (by default the number of threads in
 * the TableMapTransform or LiveTableMonitor update thread pools) that we will divide our operation into. If there is
 * not enough work (defined by the {@link QueryTable#PARALLEL_WHERE_ROWS_PER_SEGMENT}) for more than one thread, we
 * simply run the operation in the calling thread. After each filter, we "reseed" the operation and recursively divide
 * it. For example, you might imagine we have a sequence of filters like "isBusinessTime" followed by a filter on
 * spread. The isBusinessTime filter would produce unequal results, therefore we do an N-way split on each result set to
 * avoid some threads doing inordinately more work than others.
 * <p>
 * After a unit of work is completed, it percolates the result to its parent. Finally we call a completion routine,
 * which will either notify a downstream table (in the listener case) or set the value of a future (in the
 * initialization case).
 */
abstract class AbstractFilterExecution {

    final BasePerformanceEntry basePerformanceEntry = new BasePerformanceEntry();

    final QueryTable sourceTable;
    final WhereFilter[] filters;

    /**
     * Maps a {@link WhereFilter} to a data index.
     */
    final Map<WhereFilter, DataIndex> filterDataIndexMap;

    final boolean runModifiedFilters;
    final ModifiedColumnSet sourceModColumns;

    /**
     * The added RowSet we are filtering.
     */
    final RowSet addedInput;

    /**
     * The modified RowSet we are filtering.
     */
    final RowSet modifiedInput;

    /**
     * For initial filtering we may need to usePrev.
     */
    final boolean usePrev;

    AbstractFilterExecution(
            @NotNull final QueryTable sourceTable,
            final WhereFilter[] filters,
            @NotNull final Map<WhereFilter, DataIndex> filterDataIndexMap,
            @NotNull final RowSet addedInput,
            @NotNull final RowSet modifiedInput,
            final boolean usePrev,
            final boolean runModifiedFilters,
            @NotNull final ModifiedColumnSet sourceModColumns) {
        this.sourceTable = sourceTable;
        this.filters = filters;
        this.filterDataIndexMap = filterDataIndexMap;
        this.addedInput = addedInput;
        this.modifiedInput = modifiedInput;
        this.usePrev = usePrev;
        this.runModifiedFilters = runModifiedFilters;
        this.sourceModColumns = sourceModColumns;
    }

    /**
     * Retrieve the {@link JobScheduler} to use for this operation.
     */
    abstract JobScheduler jobScheduler();

    /**
     * This is called when a filter has been completed successfully.
     */
    @FunctionalInterface
    public interface FilterComplete {
        /**
         * Called when a filter has been completed successfully.
         *
         * @param adds the added rows resulting from the filter
         * @param mods the modified rows resulting from the filter
         */
        void accept(@NotNull RowSet adds, @NotNull RowSet mods);
    }

    private static void cancelIfInterrupted() {
        if (Thread.interrupted()) {
            throw new CancellationException("interrupted while filtering");
        }
    }

    /**
     * Run the filter specified by this AbstractFilterExecution in parallel
     *
     * @param filter the filter to execute
     * @param input the added input to use for this filter
     * @param onComplete the routine to call after the filter has been successfully executed
     * @param onError the routine to call if a filter raises an exception
     */
    private void doFilterParallel(
            final WhereFilter filter,
            @NotNull final RowSet input,
            final Consumer<WritableRowSet> onComplete,
            final Consumer<Exception> onError) {
        final long inputSize = input.size();
        final WritableRowSet inputCopy = input.copy();

        final int targetSegments = (int) Math.min(getTargetSegments(), (inputSize +
                QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT - 1) / QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT);
        final long targetSize = (inputSize + targetSegments - 1) / targetSegments;

        // noinspection resource
        final WritableRowSet filterResult = RowSetFactory.empty();
        // Whether filterResult has been handed to onComplete, which owns it from then on, even if it throws.
        final MutableBoolean filterResultDelivered = new MutableBoolean();

        jobScheduler().iterateParallel(
                ExecutionContext.getContext(),
                this::appendFilterExecution,
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                0, targetSegments,
                (localContext, idx, nec, resume) -> {
                    cancelIfInterrupted();
                    final long startOffSet = idx * targetSize;
                    final long endOffset = startOffSet + targetSize;
                    // Filter this segment of the input rows.
                    try (
                            final WritableRowSet subset = inputCopy.subSetByPositionRange(startOffSet, endOffset);
                            final WritableRowSet result = filter(filter, subset)) {
                        synchronized (filterResult) {
                            filterResult.subsume(result);
                        }
                    }
                    resume.run();
                },
                () -> {
                    filterResultDelivered.setTrue();
                    onComplete.accept(filterResult);
                },
                inputCopy::close,
                exception -> {
                    try (inputCopy) {
                        if (filterResultDelivered.isFalse()) {
                            filterResult.close();
                        }
                        onError.accept(exception);
                    }
                });
    }

    public LogOutput appendFilterEstimation(LogOutput output) {
        return output.append("FilterEstimation{")
                .append(System.identityHashCode(this)).append(": ");
    }

    public LogOutput appendFilterExecution(LogOutput output) {
        return output.append("FilterExecution{")
                .append(System.identityHashCode(this)).append(": ");
    }

    /**
     * Simple class to hold a stateless filter and some metadata about it.
     */
    private class StatelessFilter implements SafeCloseable {
        /**
         * The index of this filter in the order supplied by the user.
         */
        public final int filterIdx;
        /**
         * The filter to be applied.
         */
        public final WhereFilter filter;
        /**
         * The executor to use for pushdown filtering, or null if pushdown is not supported.
         */
        public final PushdownFilterMatcher pushdownMatcher;
        /**
         * The context to use for pushdown filtering, or null if pushdown is not supported.
         */
        public final PushdownFilterContext context;
        /**
         * The cost of the pushdown filter operation.
         */
        public long pushdownFilterCost = UNSUPPORTED_ACTION_COST;
        /**
         * The result of the pushdown filter operation, or null if pushdown is not supported.
         */
        public PushdownResult pushdownResult;
        /**
         * The barriers declared by this filter.
         */
        public final Collection<Object> declaredBarriers;
        /**
         * The barriers respected by this filter including any implicit recursive dependencies.
         */
        public final Collection<Object> respectedBarriers;

        public StatelessFilter(
                final int filterIdx,
                final WhereFilter filter,
                final PushdownFilterMatcher pushdownMatcher,
                final PushdownFilterContext context,
                final Map<Object, Collection<Object>> barrierDependencies) {
            Require.eqTrue((pushdownMatcher == null) == (context == null),
                    "pushdownExecutor and context must be both null or both non-null");
            this.filterIdx = filterIdx;
            this.filter = filter;
            this.pushdownMatcher = pushdownMatcher;
            this.context = context;
            this.declaredBarriers = ExtractBarriers.of(filter);
            this.respectedBarriers = ExtractRespectedBarriers.stream(filter)
                    .flatMap(barrier -> {
                        final Collection<Object> dependencies = barrierDependencies.get(barrier);
                        if (dependencies == null) {
                            return Stream.of(barrier);
                        }
                        return Streams.concat(Stream.of(barrier), dependencies.stream());
                    })
                    .collect(Collectors.toSet());
        }

        /**
         * Schedules pushdown filter cost estimation for {@link #pushdownMatcher}. After {@link #pushdownFilterCost} has
         * been set (or set to {@link PushdownResult#UNSUPPORTED_ACTION_COST} if pushdown is not supported),
         * {@code onComplete} will be called.
         */
        public void scheduleUpdatePushdownFilterCost(final RowSet selection, final Runnable onComplete,
                final Consumer<Exception> onError) {
            if (pushdownMatcher == null) {
                pushdownFilterCost = UNSUPPORTED_ACTION_COST;
                onComplete.run();
                return;
            }
            pushdownMatcher.estimatePushdownFilterCost(filter, selection, usePrev, context,
                    jobScheduler(), value -> {
                        pushdownFilterCost = value;
                        onComplete.run();
                    }, onError);
        }

        @Override
        public void close() {
            if (context != null) {
                context.close();
            }
            if (pushdownResult != null) {
                pushdownResult.close();
            }
        }
    }

    /**
     * Updates the estimated pushdown cost of the filters starting at the given index, and moves the filter to run next
     * into that index (see {@link #selectNextFilter}). {@code onComplete} is invoked once this is done. If there is an
     * exception during the estimation, selection, or invocation of {@code onComplete}, {@code onError} will be called
     * with that error.
     */
    private void scheduleCostEstimatesAndSelectNext(
            final StatelessFilter[] filters,
            final int startIndex,
            final RowSet selection,
            final Runnable onComplete,
            final Consumer<Exception> onError) {
        jobScheduler().iterateParallel(
                ExecutionContext.getContext(),
                this::appendFilterEstimation,
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                startIndex,
                filters.length - startIndex,
                (taskThreadContext, index, nestedErrorConsumer, resume) -> {
                    filters[index].scheduleUpdatePushdownFilterCost(selection, resume, nestedErrorConsumer);
                },
                () -> {
                    selectNextFilter(filters, startIndex);
                    onComplete.run();
                },
                () -> {
                },
                onError);
    }

    /**
     * Moves the filter to run next into {@code filters[startIndex]}: the cheapest of {@code filters[startIndex..]}, per
     * {@link #COST_ORDER}, that is {@link #isFreeToRun free to run}. The rest of the range is left in no particular
     * order; costs change as the selection shrinks, so they are estimated again, and the next filter selected again,
     * after each filter runs.
     *
     * <p>
     * Barriers are a partial order, so they cannot be folded into a comparator alongside cost; such a comparator is not
     * transitive, and a sort may then run a respecter before its declarer without ever comparing the two, or throw. The
     * order supplied by the user satisfies every barrier (each respected barrier is declared by the filter itself or an
     * earlier one), so some filter is always free to run.
     * </p>
     */
    private static void selectNextFilter(final StatelessFilter[] filters, final int startIndex) {
        if (startIndex >= filters.length) {
            return;
        }
        final Set<Object> pendingBarriers = declaredBarriers(filters, startIndex);
        int next = -1;
        for (int ii = startIndex; ii < filters.length; ++ii) {
            if (isFreeToRun(filters[ii], pendingBarriers)
                    && (next < 0 || COST_ORDER.compare(filters[ii], filters[next]) < 0)) {
                next = ii;
            }
        }
        if (next < 0) {
            throw new IllegalStateException("No filter is free to run among " + Arrays.stream(filters, startIndex,
                    filters.length).map(sf -> sf.filter).collect(Collectors.toList()));
        }
        final StatelessFilter selected = filters[next];
        filters[next] = filters[startIndex];
        filters[startIndex] = selected;
    }

    /**
     * The barriers declared by {@code filters[startIndex..]}.
     */
    private static Set<Object> declaredBarriers(final StatelessFilter[] filters, final int startIndex) {
        final Set<Object> barriers = new HashSet<>();
        for (int ii = startIndex; ii < filters.length; ++ii) {
            barriers.addAll(filters[ii].declaredBarriers);
        }
        return barriers;
    }

    /**
     * Whether {@code filter} may run now: no other pending filter declares a barrier it respects. Barriers are unique,
     * so a pending barrier {@code filter} declares itself is not another filter's.
     *
     * @param filter the filter to check
     * @param pendingBarriers the barriers declared by the filters that have not run yet, {@code filter} included
     */
    private static boolean isFreeToRun(final StatelessFilter filter, final Set<Object> pendingBarriers) {
        return filter.respectedBarriers.stream()
                .noneMatch(barrier -> pendingBarriers.contains(barrier) && !filter.declaredBarriers.contains(barrier));
    }

    /**
     * Orders stateless filters by pushdown cost, breaking ties by the order supplied by the user. This is a total order
     * that ignores barriers; {@link #selectNextFilter} applies it only among filters that barriers allow to run.
     */
    private static final Comparator<StatelessFilter> COST_ORDER = Comparator
            .comparingLong((StatelessFilter sf) -> sf.pushdownFilterCost)
            .thenComparingInt(sf -> sf.filterIdx);

    /**
     * The cost ceiling for the pushdown of {@code filters[filterIdx]}: the cost of the cheapest later filter that could
     * run in its place, that is, one that is free to run while {@code filters[filterIdx]} is still pending. A filter
     * that must wait for it does not lower the ceiling.
     */
    private static long costCeiling(final StatelessFilter[] filters, final int filterIdx) {
        final Set<Object> pendingBarriers = declaredBarriers(filters, filterIdx);
        long ceiling = Long.MAX_VALUE;
        for (int ii = filterIdx + 1; ii < filters.length; ++ii) {
            if (filters[ii].pushdownFilterCost < ceiling && isFreeToRun(filters[ii], pendingBarriers)) {
                ceiling = filters[ii].pushdownFilterCost;
            }
        }
        return ceiling;
    }

    /**
     * Simple extensions to hold either stateless or stateful filter.
     */
    private static class FilterCollection extends ArrayList<WhereFilter> {
    }
    private static class StatelessFilterCollection extends FilterCollection {
    }
    private static class StatefulFilterCollection extends FilterCollection {
    }

    /**
     * Transform an array of {@link WhereFilter filters} into collections of stateful and stateless filters.
     *
     * @param filters the filters to collect
     * @return a list of filter collections
     */
    static List<FilterCollection> collectFilters(WhereFilter[] filters) {
        final List<FilterCollection> filterCollections = new ArrayList<>();
        boolean collectionStateless = true;
        for (final WhereFilter filter : filters) {
            final boolean filterStateless = filter.permitParallelization(); // determines if a filter is stateless
            if (filterCollections.isEmpty() || collectionStateless != filterStateless) {
                filterCollections.add(filterStateless
                        ? new StatelessFilterCollection()
                        : new StatefulFilterCollection());
                collectionStateless = filterStateless;
            }
            filterCollections.get(filterCollections.size() - 1).add(filter);
        }
        return filterCollections;
    }

    /**
     * Execute the final filter (as opposed to the pushdown pre-filters) and pass the result to the consumer.
     */
    private void executeFinalFilter(
            final WhereFilter filter,
            final RowSet input,
            final Consumer<WritableRowSet> resultConsumer,
            final Consumer<Exception> exceptionConsumer) {
        cancelIfInterrupted();
        // Run serially or parallelized?
        final long inputSize = input.size();
        if (!shouldParallelizeFilter(filter, inputSize)) {
            resultConsumer.accept(filter(filter, input));
        } else {
            doFilterParallel(filter, input, resultConsumer, exceptionConsumer);
        }
    }

    /**
     * Execute the stateless filter at the provided index and pass the result to the consumer.
     */
    private void executeStatelessFilter(
            final StatelessFilter[] statelessFilters,
            final int filterIdx,
            final MutableObject<WritableRowSet> localInput,
            final Runnable filterComplete,
            final Consumer<Exception> filterNec) {

        final StatelessFilter sf = Objects.requireNonNull(statelessFilters[filterIdx]);

        // Our ceiling cost is the cost of the cheapest filter that could run instead of this one, or Long.MAX_VALUE if
        // there is none. This will limit the pushdown filters executed during this cycle to this maximum cost.
        final long costCeiling = costCeiling(statelessFilters, filterIdx);

        // Result consumer for normal filtering.
        final Consumer<WritableRowSet> onFilterComplete = (result) -> {
            // Clean up the row sets created by the filter.
            // Store the output as the next filter input.
            replace(localInput, result);
            // This filter is complete, select the next filter and conclude.
            scheduleCostEstimatesAndSelectNext(statelessFilters, filterIdx + 1, localInput.get(), filterComplete,
                    filterNec);
        };

        // Result consumer for push-down filtering.
        final Consumer<PushdownResult> onPushdownComplete = (pushdownResult) -> {
            // Update the context to reflect the filtering already executed..
            sf.context.updateExecutedFilterCost(costCeiling);

            if (pushdownResult.maybeMatch().isEmpty()) {
                try (pushdownResult) {
                    replace(localInput, pushdownResult.match().copy());
                }
                scheduleCostEstimatesAndSelectNext(statelessFilters, filterIdx + 1, localInput.get(),
                        filterComplete, filterNec);
                return;
            }

            // Store the result for later use by the companion regular filter. The stateless filter owns it from here,
            // and closes it when the collection completes or fails.
            if (sf.pushdownResult != null) {
                sf.pushdownResult.close();
            }
            sf.pushdownResult = pushdownResult;

            // We still have some maybe rows, select the next filter again, including the current index.
            scheduleCostEstimatesAndSelectNext(statelessFilters, filterIdx, localInput.get(), () -> {
                // If there is a new filter at the current index, need to evaluate it.
                if (!sf.equals(statelessFilters[filterIdx])) {
                    // Use the union of the match and maybe rows as the input for the next filter.
                    replace(localInput, pushdownResult.match().union(pushdownResult.maybeMatch()));

                    // Do the next round of filtering with the new filter that bubbled up to the current index.
                    executeStatelessFilter(statelessFilters, filterIdx, localInput, filterComplete, filterNec);
                } else {
                    // Leverage push-down results to reduce the chunk filter input.
                    final Consumer<WritableRowSet> localConsumer = (rows) -> {
                        try (final RowSet ignored = rows) {
                            onFilterComplete.accept(rows.union(pushdownResult.match()));
                        }
                    };
                    // Do the final filtering at this position.
                    executeFinalFilter(sf.filter, pushdownResult.maybeMatch(), localConsumer, filterNec);
                }
            }, filterNec);
        };

        final RowSet input = localInput.get();
        if (sf.pushdownMatcher != null && sf.pushdownFilterCost != UNSUPPORTED_ACTION_COST) {
            // Execute the pushdown filter and return.
            sf.pushdownMatcher.pushdownFilter(sf.filter, input, usePrev, sf.context,
                    costCeiling, jobScheduler(), onPushdownComplete, filterNec);
            return;
        }

        if (sf.pushdownResult != null) {
            // Leverage push-down results to reduce the chunk filter input before the final filter.
            final Consumer<WritableRowSet> localConsumer = (rows) -> {
                try (final RowSet ignored = rows) {
                    onFilterComplete.accept(rows.union(sf.pushdownResult.match()));
                }
            };

            sf.pushdownResult.match().retain(input);
            sf.pushdownResult.maybeMatch().retain(input);

            executeFinalFilter(sf.filter, sf.pushdownResult.maybeMatch(), localConsumer, filterNec);
            return;
        }
        executeFinalFilter(sf.filter, input, onFilterComplete, filterNec);
    }

    /**
     * Build the {@link StatelessFilter} for {@code filter}, including its {@link PushdownFilterMatcher} and
     * {@link PushdownFilterContext} when one is available.
     *
     * <p>
     * A failure while building the matcher or the context propagates to the caller and fails the operation, like any
     * other failure during filter execution. The only things that can fail here are broken engine invariants, which
     * should surface rather than silently degrade the query.
     * </p>
     *
     * @param filterIdx the index of this filter in the collection
     * @param filter the filter to build for
     * @param barrierDependencies the inter-barrier dependencies accumulated so far
     * @return the {@code StatelessFilter}, with a pushdown matcher and context if one is available
     */
    private StatelessFilter makePushdownStatelessFilter(
            final int filterIdx,
            final WhereFilter filter,
            final Map<Object, Collection<Object>> barrierDependencies) {
        final List<ColumnSource<?>> filterSources = filter.getColumns().stream()
                .map(sourceTable::getColumnSource)
                .collect(Collectors.toList());

        final PushdownFilterMatcher executor = makePushdownFilterMatcher(filter, filterSources);
        if (executor == null) {
            return new StatelessFilter(filterIdx, filter, null, null, barrierDependencies);
        }
        final PushdownFilterContext context = executor.makePushdownFilterContext(filter, filterSources);
        try {
            return new StatelessFilter(filterIdx, filter, executor, context, barrierDependencies);
        } catch (final Throwable e) {
            // The constructor hashes the filter's barriers, which are arbitrary user objects, so it can fail; nothing
            // owns the context until it returns.
            SafeCloseable.closeAllDuringFailure(e, context);
            throw e;
        }
    }

    /**
     * Build the {@link PushdownFilterMatcher} that answers {@code filter}: the column sources' matcher, with data index
     * and sorted-column support added where those apply. An inverted filter recurses on the filter inside the inversion
     * and inverts the results.
     *
     * @param filter the filter to build for
     * @param filterSources the column sources of the filter's columns
     * @return the matcher, or {@code null} if no pushdown is available
     */
    private PushdownFilterMatcher makePushdownFilterMatcher(
            final WhereFilter filter,
            final List<ColumnSource<?>> filterSources) {
        final WhereFilter wrappedFilter = InvertedPushdownFilterMatcher.extractWrappedFilter(filter);
        if (wrappedFilter == null) {
            // Plain filter: the column sources' matcher, with data index and sorted-column support added if applicable.
            PushdownFilterMatcher executor = PushdownFilterMatcher.getPushdownFilterMatcher(filter, filterSources);
            executor = DataIndexPushdownManager.wrap(filterDataIndexMap.get(filter), executor);
            return SortedColumnPushdownManager.wrap(sourceTable, filter, filterSources, executor);
        }
        // Inverted filter: recurse with the wrapped filter, then wrap the result in an inversion layer. The recursion
        // lets the pushdown evaluate the plain filter quickly, and the inversion layer flips the pushdown results.
        final PushdownFilterMatcher executor = InvertedPushdownFilterMatcher.wrap(wrappedFilter,
                makePushdownFilterMatcher(wrappedFilter, filterSources));
        // Add data index support at this outer level: filterDataIndexMap holds only the where's top-level filters, so
        // the recursive call won't find a matching index. The index processes the inverted filter directly.
        // Sorted-column support is not needed here: the sorted-column matcher does not support an inverted filter, and
        // the recursive call already applied the matcher to the wrapped filter if the column is sorted.
        return DataIndexPushdownManager.wrap(filterDataIndexMap.get(filter), executor);
    }

    /**
     * Execute all stateless filters in the collection and return a row set that contains the rows that match every
     * filter.
     *
     * @param filters the filters to execute
     * @param localInput the input to use for this filter, also stores the result after the filters are executed
     * @param collectionResume the routine to call after the filter has been completely executed
     * @param collectionNec the routine to call if the filter experiences an exception
     */
    private void filterStatelessCollection(
            final List<WhereFilter> filters,
            final MutableObject<WritableRowSet> localInput,
            final Runnable collectionResume,
            final Consumer<Exception> collectionNec) {
        // Create stateless filter objects for the filters in this collection.
        final StatelessFilter[] statelessFilters = new StatelessFilter[filters.size()];

        // To properly respect barriers, we need each StatelessFilter to be aware of any respected barrier including
        // transitive implicit dependencies. For example filter A may respect barrier B, defined in filter B, which
        // respects barrier C, defined in filter C. In this case, filter A should also respect barrier C even though
        // it was not explicitly declared in filter A. We build up the set of implicit and explicit inter-barrier
        // dependencies in a dynamic-programming fashion; by adding all dependent respected barriers by the filter that
        // declares the barrier to any filter that respects it.
        final Map<Object, Collection<Object>> barrierDependencies = new HashMap<>();

        final Map<String, ColumnSource<?>> columnSourceMap = sourceTable.getColumnSourceMap();

        try {
            for (int ii = 0; ii < filters.size(); ii++) {
                final WhereFilter filter = filters.get(ii);
                // Pushdown requires a column source for every filter column; a filter may reference a column that is
                // not present in the source table (e.g. a ClockFilter after the column was narrowed away), in which
                // case we skip pushdown and let regular filter execution handle (and report) the missing column.
                if (!PushdownFilterMatcher.canPushdownFilter(filter)
                        || !columnSourceMap.keySet().containsAll(filter.getColumns())) {
                    statelessFilters[ii] = new StatelessFilter(ii, filter, null, null, barrierDependencies);
                } else {
                    statelessFilters[ii] = makePushdownStatelessFilter(ii, filter, barrierDependencies);
                }
                for (Object barrier : statelessFilters[ii].declaredBarriers) {
                    if (barrierDependencies.containsKey(barrier)) {
                        throw new IllegalArgumentException("Duplicate barrier declared: " + barrier);
                    }
                    barrierDependencies.put(barrier, statelessFilters[ii].respectedBarriers);
                }
            }
        } catch (final Exception ex) {
            informAndCloseAll(collectionNec, ex, statelessFilters);
            return;
        } catch (final Error err) {
            // Cleanup before propagating the error.
            SafeCloseable.closeAllDuringFailure(err, statelessFilters);
            throw err;
        }

        // Estimate the filters' costs, and select the first to run.
        scheduleCostEstimatesAndSelectNext(statelessFilters, 0, localInput.get(),
                // Cost estimation and selection are complete
                () -> {
                    // Iterate serially through the stateless filters in this set. Each filter will successively
                    // restrict the input to the next filter, until we reach the end of the filter chain or no rows
                    // match.
                    jobScheduler().iterateSerial(
                            ExecutionContext.getContext(),
                            this::appendFilterExecution,
                            JobScheduler.DEFAULT_CONTEXT_FACTORY,
                            0, statelessFilters.length,
                            (filterContext, filterIdx, filterNec, filterResume) -> {
                                if (localInput.get().isEmpty()) {
                                    // If there are no rows left to filter, skip this filter.
                                    filterResume.run();
                                    return;
                                }
                                executeStatelessFilter(statelessFilters, filterIdx, localInput, filterResume,
                                        filterNec);
                            },

                            // Jobs have all completed
                            collectionResume,

                            // collectionResume has completed successfully
                            () -> SafeCloseableArray.close(statelessFilters),

                            // Jobs, or collectionResume, has had an error
                            e -> informAndCloseAll(collectionNec, e, statelessFilters));
                },
                // Cost estimation and selection, or _orchestration_ of inner scheduling, failed
                e -> informAndCloseAll(collectionNec, e, statelessFilters));
    }

    private static void informAndCloseAll(final Consumer<Exception> collectionNec, final Exception e,
            final StatelessFilter[] statelessFilters) {
        try (final SafeCloseable ignore = () -> SafeCloseableArray.close(statelessFilters)) {
            collectionNec.accept(e);
        }
    }

    /**
     * Execute all stateful filters in the collection and return a row set that contains the rows that match every
     * filter.
     *
     * @param filters the filters to execute
     * @param localInput the input to use for this filter, also stores the result after the filters are executed
     * @param collectionResume the routine to call after the filter has been completely executed
     * @param collectionNec the routine to call if the filter experiences an exception
     */
    private void filterStatefulCollection(
            final List<WhereFilter> filters,
            final MutableObject<WritableRowSet> localInput,
            final Runnable collectionResume,
            final Consumer<Exception> collectionNec) {
        // Iterate serially through the stateful filters in this set. Each filter will successively
        // restrict the input to the next filter, until we reach the end of the filter chain.
        jobScheduler().iterateSerial(
                ExecutionContext.getContext(),
                this::appendFilterExecution,
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                0, filters.size(),
                (filterContext, filterIdx, filterNec, filterResume) -> {
                    cancelIfInterrupted();
                    final WhereFilter filter = filters.get(filterIdx);
                    // Use the restricted output for the next filter (if this is not the first invocation)
                    final WritableRowSet result = filter(filter, localInput.get());
                    // Clean up the row sets created by the filter.
                    // Store the output as the next filter input.
                    replace(localInput, result);
                    filterResume.run();
                },
                collectionResume,
                () -> {
                },
                collectionNec);
    }

    private WritableRowSet filter(final WhereFilter filter, final RowSet input) {
        // If there are no rows left to filter, skip this filter.
        return input.isEmpty()
                ? RowSetFactory.empty()
                : filter.filter(input, usePrev ? sourceTable.getRowSet().prev() : sourceTable.getRowSet(),
                        sourceTable, usePrev);
    }

    private static void replace(final MutableObject<WritableRowSet> obj, final WritableRowSet result) {
        try (final WritableRowSet ignored = obj.get()) {
            obj.setValue(result);
        }
    }

    /**
     * Execute all filters; this may execute some filters in parallel when appropriate.
     *
     * @param onComplete the routine to call after the filter has been completely executed.
     * @param onError the routine to call if the filter experiences an exception.
     */
    public void scheduleCompletion(
            @NotNull final AbstractFilterExecution.FilterComplete onComplete,
            @NotNull final Consumer<Exception> onError) {

        // Union the added and modified inputs (if needed).
        final WritableRowSet input = runModifiedFilters ? addedInput.union(modifiedInput) : addedInput.copy();

        // Short-circuit if there is no input to filter.
        if (input.isEmpty()) {
            onComplete.accept(RowSetFactory.empty(), RowSetFactory.empty());
            return;
        }

        // Start with the input row sets and narrow with each filter.
        final MutableObject<WritableRowSet> localInput = new MutableObject<>(input);

        // Divide the filters into stateful and stateless filter sets.
        final List<FilterCollection> filterCollections = collectFilters(filters);

        // Iterate serially through the filter collections.
        jobScheduler().iterateSerial(
                ExecutionContext.getContext(),
                this::appendFilterExecution,
                JobScheduler.DEFAULT_CONTEXT_FACTORY,
                0, filterCollections.size(),
                (collectionCtx, collectionIdx, collectionNec, collectionResume) -> {
                    final FilterCollection filterCollection = filterCollections.get(collectionIdx);
                    if (filterCollection instanceof StatelessFilterCollection) {
                        filterStatelessCollection(filterCollection, localInput, collectionResume, collectionNec);
                    } else {
                        filterStatefulCollection(filterCollection, localInput, collectionResume, collectionNec);
                    }
                }, () -> {
                    // Return empty RowSets instead of null.
                    final WritableRowSet result = localInput.get();
                    if (runModifiedFilters) {
                        final WritableRowSet addedResult = result.extract(addedInput);
                        onComplete.accept(addedResult, result);
                    } else {
                        onComplete.accept(result, RowSetFactory.empty());
                    }
                },
                () -> {
                },
                onError);
    }

    /**
     * @return how many ways should we spit execution
     */
    abstract int getTargetSegments();

    /**
     * Should this operation be allowed to run parallelized?
     */
    abstract boolean permitParallelization();

    /**
     * Should a filter of the given size be parallelized or executed within this thread?
     */
    boolean shouldParallelizeFilter(WhereFilter filter, long numberOfRows) {
        return permitParallelization()
                && numberOfRows != 0
                && (QueryTable.FORCE_PARALLEL_WHERE || numberOfRows / 2 > QueryTable.PARALLEL_WHERE_ROWS_PER_SEGMENT)
                && filter.permitParallelization();
    }

    /**
     * Should parallelization be allowed for this operation.
     *
     * @param filters the filters that we are operating on
     *
     * @return true if we should permit parallelization (if any filters can be parallelized)
     */
    static boolean permitParallelization(WhereFilter[] filters) {
        final Boolean threadLocal = QueryTable.isParallelWhereDisabledForThread();
        if (threadLocal != null) {
            return !threadLocal;
        }
        if (QueryTable.DISABLE_PARALLEL_WHERE) {
            return false;
        }
        return Arrays.stream(filters).anyMatch(WhereFilter::permitParallelization);
    }
}
