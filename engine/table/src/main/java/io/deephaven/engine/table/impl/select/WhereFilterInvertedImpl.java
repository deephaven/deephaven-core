//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableListener;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.filter.ExtractReindexingFilters;
import io.deephaven.util.annotations.VisibleForTesting;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class WhereFilterInvertedImpl extends WhereFilterDelegatingBase {

    public static WhereFilter of(WhereFilter filter) {
        if (!ExtractReindexingFilters.of(filter).isEmpty()) {
            throw new UnsupportedOperationException(
                    "WhereFilterInvertedImpl does not support ReindexingFilters: " + filter);
        }
        return new WhereFilterInvertedImpl(filter);
    }

    private WhereFilterInvertedImpl(WhereFilter filter) {
        super(filter);
    }

    @Override
    public WhereFilter maybeUnwrapFilter() {
        // This filter inverts the results of the wrapped filter so we can't unwrap.
        return this;
    }

    @NotNull
    @Override
    public WritableRowSet filter(
            @NotNull RowSet selection, @NotNull RowSet fullSet, @NotNull Table table, boolean usePrev) {
        return filter.filterInverse(selection, fullSet, table, usePrev);
    }

    @NotNull
    @Override
    public WritableRowSet filterInverse(
            @NotNull RowSet selection, @NotNull RowSet fullSet, @NotNull Table table, boolean usePrev) {
        return filter.filter(selection, fullSet, table, usePrev);
    }

    @Override
    public void setRecomputeListener(final RecomputeListener result) {
        filter.setRecomputeListener(new InvertedRecomputeListener(result));
    }

    @Override
    public WhereFilter copy() {
        return new WhereFilterInvertedImpl(filter.copy());
    }

    @Override
    public String toString() {
        return "not(" + filter + ")";
    }

    @Override
    public final <T> T walk(Visitor<T> visitor) {
        return visitor.visit(this);
    }

    /**
     * Forwards the wrapped filter's recompute requests to the listener of this filter. The rows the wrapped filter
     * matches are the rows this filter does not match, so a request to re-evaluate the wrapped filter's matched rows is
     * a request to re-evaluate this filter's unmatched rows, and vice versa.
     */
    private static final class InvertedRecomputeListener implements RecomputeListener {
        private final RecomputeListener listener;

        private InvertedRecomputeListener(@NotNull final RecomputeListener listener) {
            this.listener = listener;
        }

        @Override
        public void requestRecompute() {
            listener.requestRecompute();
        }

        @Override
        public void requestRecomputeUnmatched() {
            listener.requestRecomputeMatched();
        }

        @Override
        public void requestRecomputeMatched() {
            listener.requestRecomputeUnmatched();
        }

        @Override
        public void requestRecompute(final RowSet rowSet) {
            listener.requestRecompute(rowSet);
        }

        @Override
        public void requestFailure(@NotNull final Throwable error, @Nullable final TableListener.Entry sourceEntry) {
            listener.requestFailure(error, sourceEntry);
        }

        @NotNull
        @Override
        public QueryTable getTable() {
            return listener.getTable();
        }

        @Override
        public void setIsRefreshing(final boolean refreshing) {
            listener.setIsRefreshing(refreshing);
        }
    }
}
