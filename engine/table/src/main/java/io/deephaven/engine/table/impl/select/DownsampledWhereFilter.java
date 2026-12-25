//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.engine.updategraph.DynamicNode;
import io.deephaven.engine.table.ColumnSource;
import org.jetbrains.annotations.NotNull;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Utilities for downsampling non-ticking time series data within a query. The input table must be sorted by the
 * {@link Instant} column to be used for binning rows.
 * <p>
 * </p>
 * <p>
 * Usage is of the form:
 * {@code downsampledX = x.where(new DownsampledWhereFilter("Timestamp", 5 * DateTimeUtils.MINUTE));}
 * </p>
 */

public class DownsampledWhereFilter extends WhereFilterImpl {
    private final String column;
    private final long binSize;
    private final SampleOrder order;

    /**
     * Enum to use when selecting downsampling behavior:
     * <p>
     * LOWERFIRST is the constant for lowerBin/firstBy.
     * </p>
     * <p>
     * UPPERLAST is the constant for upperBin/lastBy. (Default)
     * </p>
     */
    public enum SampleOrder {
        UPPERLAST, LOWERFIRST
    }

    /**
     * Creates a {@link DownsampledWhereFilter} which can be used in a .where clause to downsample time series rows.
     *
     * @param column {@link Instant} column to use for filtering.
     * @param binSize Size in nanoseconds for the time bins. Constants like {@link DateTimeUtils#MINUTE} are typically
     *        used.
     * @param order {@link SampleOrder} to set desired behavior.
     */
    public DownsampledWhereFilter(String column, long binSize, SampleOrder order) {
        this.column = column;
        this.binSize = binSize;
        this.order = order;
    }

    /**
     * Creates a {@link DownsampledWhereFilter} which can be used in a .where clause to downsample time series rows.
     *
     * @param column {@link Instant} column to use for filtering.
     * @param binSize Size in nanoseconds for the time bins. Constants like {@link DateTimeUtils#MINUTE} are typically
     *        used.
     */
    public DownsampledWhereFilter(String column, long binSize) {
        this.column = column;
        this.binSize = binSize;
        this.order = SampleOrder.UPPERLAST;
    }

    @Override
    public List<String> getColumns() {
        return Collections.singletonList(column);
    }

    @Override
    public List<String> getColumnArrays() {
        return Collections.emptyList();
    }

    @Override
    public void init(@NotNull final TableDefinition tableDefinition) {}

    @NotNull
    @Override
    public WritableRowSet filter(
            @NotNull final RowSet selection,
            @NotNull final RowSet fullSet,
            @NotNull final Table table,
            final boolean usePrev) {
        if (DynamicNode.isDynamicAndIsRefreshing(table)) {
            throw new UnsupportedOperationException("Can not do a DownsampledWhereFilter on a refreshing table!");
        }

        // NB: because our source is not refreshing, we don't care about the previous values

        ColumnSource<Instant> timestampColumn = table.getColumnSource(column);

        RowSetBuilderSequential builder = RowSetFactory.builderSequential();


        RowSet.Iterator it = selection.iterator();
        boolean hasNext = it.hasNext();

        long lastKey = -1;
        Instant lastBin = null;

        while (hasNext) {
            long next = it.nextLong();
            hasNext = it.hasNext();

            Instant timestamp = timestampColumn.get(next);
            Instant bin = (order == SampleOrder.UPPERLAST) ? DateTimeUtils.upperBin(timestamp, binSize)
                    : DateTimeUtils.lowerBin(timestamp, binSize);
            // a null timestamp has a null bin, and all of them form one bin
            final boolean newBin = lastKey == -1 || !Objects.equals(bin, lastBin);
            if (!hasNext) {
                if (order == SampleOrder.UPPERLAST) {
                    if (newBin && lastKey != -1) {
                        builder.appendKey(lastKey);
                    }
                    builder.appendKey(next);
                } else if (newBin) {
                    builder.appendKey(next);
                }
            } else {
                if (newBin) {
                    if (order == SampleOrder.UPPERLAST && lastKey != -1) {
                        builder.appendKey(lastKey);
                    } else if (order == SampleOrder.LOWERFIRST) {
                        builder.appendKey(next);
                    }
                    lastBin = bin;
                }
                lastKey = next;
            }
        }

        return builder.build();
    }

    @Override
    public boolean isSimpleFilter() {
        return true;
    }

    @Override
    public void setRecomputeListener(RecomputeListener listener) {

    }

    @Override
    public DownsampledWhereFilter copy() {
        return new DownsampledWhereFilter(column, binSize, order);
    }

    @Override
    public boolean permitParallelization() {
        return false;
    }

    @Override
    public boolean isSerial() {
        // keeps one row per time bin of the rows that the filters before this filter pass, in order, so no filter
        // written after this filter may run first
        return true;
    }
}
