//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.impl.select.WhereFilter;
import io.deephaven.engine.table.impl.select.WhereFilterDelegating;
import io.deephaven.engine.table.impl.select.WhereFilterInvertedImpl;
import io.deephaven.engine.table.impl.select.WhereFilterWithRespectedBarriersImpl;
import io.deephaven.engine.table.impl.util.JobScheduler;
import io.deephaven.util.annotations.VisibleForTesting;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * A {@link PushdownFilterMatcher} for an inverted filter ({@link WhereFilterInvertedImpl}). The pushdowns recognize
 * only plain filters, such as a {@link io.deephaven.engine.table.impl.select.MatchFilter} or a range filter, and turn
 * down the inverted wrapper. This matcher passes the wrapped filter to a matcher built for the wrapped filter, and
 * inverts each {@link PushdownResult} the wrapped matcher produces.
 *
 * <p>
 * The inversion relies on the contract of {@link WhereFilter#filterInverse filterInverse}, which
 * {@code WhereFilterInvertedImpl} calls to filter: {@code filterInverse} accepts exactly the rows of the selection that
 * {@code filter} rejects. A row that a pushdown proves the wrapped filter rejects therefore matches the inverted
 * filter.
 * </p>
 *
 * <p>
 * The {@code filter} arguments of this matcher's methods are ignored: the wrapped matcher always receives the wrapped
 * filter given at construction, so the context and the pushdown see the same filter.
 * </p>
 */
public final class InvertedPushdownFilterMatcher implements PushdownFilterMatcher {

    /**
     * The filter that the wrapped matcher answers: the filter inside the inversion, with the outer respected barriers.
     */
    private final WhereFilter wrappedFilter;
    /**
     * The matcher for {@link #wrappedFilter}.
     */
    private final PushdownFilterMatcher wrappedMatcher;

    private InvertedPushdownFilterMatcher(
            @NotNull final WhereFilter wrappedFilter,
            @NotNull final PushdownFilterMatcher wrappedMatcher) {
        this.wrappedFilter = wrappedFilter;
        this.wrappedMatcher = wrappedMatcher;
    }

    /**
     * Create a matcher for an inverted filter from the matcher for the filter inside the inversion.
     *
     * @param wrappedFilter the filter inside the inversion, as {@link #extractWrappedFilter(WhereFilter)} returns the
     *        filter
     * @param wrappedMatcher the matcher for {@code wrappedFilter}, or {@code null} if {@code wrappedFilter} cannot be
     *        pushed down
     * @return the matcher for the inverted filter, or {@code null} if {@code wrappedMatcher} is {@code null}
     */
    @Nullable
    public static PushdownFilterMatcher wrap(
            @NotNull final WhereFilter wrappedFilter,
            @Nullable final PushdownFilterMatcher wrappedMatcher) {
        if (wrappedMatcher == null) {
            return null;
        }
        return new InvertedPushdownFilterMatcher(wrappedFilter, wrappedMatcher);
    }

    /**
     * Return the filter that a matcher for the wrapped filter of an inverted filter should answer, or {@code null} if
     * {@code filter} is not an inversion.
     *
     * <p>
     * Wrappers that do not change the accepted rows (see {@link WhereFilterDelegating#maybeUnwrapFilter()}) may enclose
     * the inversion. A {@link WhereFilterWithRespectedBarriersImpl} is kept around the returned filter, because a
     * pushdown evaluates a filter that respects a barrier only on rows still in question. Other such wrappers, such as
     * declared barriers, do not change how a pushdown evaluates the filter and are dropped.
     * </p>
     *
     * @param filter the filter to examine
     * @return the filter inside the inversion, or {@code null} if {@code filter} is not an inversion
     */
    @Nullable
    public static WhereFilter extractWrappedFilter(@NotNull final WhereFilter filter) {
        if (filter instanceof WhereFilterInvertedImpl) {
            return ((WhereFilterInvertedImpl) filter).getWrappedFilter();
        }
        if (filter instanceof WhereFilterWithRespectedBarriersImpl) {
            final WhereFilterWithRespectedBarriersImpl respecting = (WhereFilterWithRespectedBarriersImpl) filter;
            final WhereFilter inner = extractWrappedFilter(respecting.getWrappedFilter());
            return inner == null
                    ? null
                    : WhereFilterWithRespectedBarriersImpl.of(inner, respecting.respectedBarriers());
        }
        if (filter instanceof WhereFilterDelegating
                && ((WhereFilterDelegating) filter).maybeUnwrapFilter() != filter) {
            return extractWrappedFilter(((WhereFilterDelegating) filter).getWrappedFilter());
        }
        return null;
    }

    @Override
    public void estimatePushdownFilterCost(
            final WhereFilter filter,
            final RowSet selection,
            final boolean usePrev,
            final PushdownFilterContext context,
            final JobScheduler jobScheduler,
            final LongConsumer onComplete,
            final Consumer<Exception> onError) {
        wrappedMatcher.estimatePushdownFilterCost(
                wrappedFilter, selection, usePrev, context, jobScheduler, onComplete, onError);
    }

    @Override
    public void pushdownFilter(
            final WhereFilter filter,
            final RowSet selection,
            final boolean usePrev,
            final PushdownFilterContext context,
            final long costCeiling,
            final JobScheduler jobScheduler,
            final Consumer<PushdownResult> onComplete,
            final Consumer<Exception> onError) {
        wrappedMatcher.pushdownFilter(wrappedFilter, selection, usePrev, context, costCeiling, jobScheduler,
                result -> onComplete.accept(invert(selection, result)),
                onError);
    }

    /**
     * The context is the wrapped matcher's own, made for the wrapped filter, so the wrapped matcher tracks the executed
     * filter cost as usual.
     */
    @Override
    public PushdownFilterContext makePushdownFilterContext(
            final WhereFilter filter,
            final List<ColumnSource<?>> filterSources) {
        return wrappedMatcher.makePushdownFilterContext(wrappedFilter, filterSources);
    }

    /**
     * Invert a {@link PushdownResult} of the wrapped filter over {@code selection}, and close {@code result}.
     *
     * <p>
     * The rows the wrapped filter rejects match the inverted filter, the rows that might match the wrapped filter might
     * match the inverted filter, and the rows the wrapped filter matches are dropped.
     * </p>
     *
     * @param selection the selection the wrapped filter's result is over
     * @param result the wrapped filter's result; this method closes it
     * @return the inverted filter's result
     */
    @VisibleForTesting
    static PushdownResult invert(
            @NotNull final RowSet selection,
            @NotNull final PushdownResult result) {
        try (result;
                final WritableRowSet noMatch = selection.minus(result.match())) {
            noMatch.remove(result.maybeMatch());
            return PushdownResult.of(selection, noMatch, result.maybeMatch());
        }
    }
}
